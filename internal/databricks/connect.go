// Package databricks is a small read-only client for the SQL Statement Execution API. It signs in with
// the official SDK, so every sign-in method of the Databricks CLI and SDKs works, and GoogleOIDC in addition.
package databricks

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/databricks/databricks-sdk-go/config"

	"databricks-finops-agent/internal/policy"
)

// Connection signs requests for one workspace. A failed sign-in is tried again on the next request, so
// a new CLI login works without a restart.
type Connection struct {
	mu   sync.Mutex
	host string
	sign func(*http.Request) error
	open func() (host string, sign func(*http.Request) error, err error)
}

// Connect uses the workspace named by DATABRICKS_HOST or DATABRICKS_CONFIG_PROFILE. One of them must be
// set: a default CLI profile is never picked silently. Nothing is contacted before the first request.
func Connect() (*Connection, error) {
	if strings.TrimSpace(os.Getenv("DATABRICKS_HOST")) == "" && strings.TrimSpace(os.Getenv("DATABRICKS_CONFIG_PROFILE")) == "" {
		return nil, errors.New("set DATABRICKS_HOST or DATABRICKS_CONFIG_PROFILE to choose the Databricks workspace")
	}
	return &Connection{open: func() (string, func(*http.Request) error, error) {
		return open(&config.Config{HTTPTimeoutSeconds: 30, RetryTimeoutSeconds: 30})
	}}, nil
}

func open(cfg *config.Config) (string, func(*http.Request) error, error) {
	if err := cfg.EnsureResolved(); err != nil {
		return "", nil, signInError(err)
	}
	host, err := policy.WorkspaceHost(cfg.Host)
	if err != nil {
		return "", nil, err
	}
	if cfg.AuthType == GoogleOIDC {
		if cfg.Credentials, err = googleStrategy(cfg, host); err != nil {
			return "", nil, err
		}
	}
	return host, func(r *http.Request) error {
		if err := cfg.Authenticate(r); err != nil {
			return signInError(err)
		}
		return nil
	}, nil
}

// signInError drops the configuration dump that the SDK appends: errors reach the model and the browser.
func signInError(err error) error {
	msg, _, _ := strings.Cut(err.Error(), ". Config: ")
	return fmt.Errorf("Databricks sign-in failed: %s", msg)
}

// Host returns the checked https://host of the workspace.
func (c *Connection) Host() (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sign == nil {
		host, sign, err := c.open()
		if err != nil {
			return "", err
		}
		c.host, c.sign = host, sign
	}
	return c.host, nil
}

// Sign adds the credentials, and only to a request for the checked host.
func (c *Connection) Sign(r *http.Request) error {
	host, err := c.Host()
	if err != nil {
		return err
	}
	if "https://"+strings.ToLower(r.URL.Host) != host {
		return fmt.Errorf("%w: %s", policy.ErrHostNotAllowed, r.URL.Host)
	}
	r.Header.Del("Authorization")
	return c.sign(r)
}

// HTTPClient returns a client that signs every request, for model endpoints of the workspace.
func (c *Connection) HTTPClient() *http.Client {
	return &http.Client{Transport: signing{c}, Timeout: 5 * time.Minute, CheckRedirect: noRedirect}
}

type signing struct{ c *Connection }

func (s signing) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	if err := s.c.Sign(r); err != nil {
		return nil, err
	}
	return http.DefaultTransport.RoundTrip(r)
}

// noRedirect keeps requests on the validated URL.
func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
