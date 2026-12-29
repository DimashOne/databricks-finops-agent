package databricks

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/databricks/databricks-sdk-go/config"
)

const testClientID = "11111111-2222-3333-4444-555555555555"

// metadataServer stands in for the Google metadata server and counts the requests for a token.
func metadataServer(t *testing.T, status int, audience string) *int {
	t.Helper()
	calls := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("Metadata-Flavor") != "Google" || r.URL.Path != "/computeMetadata/v1/instance/service-accounts/default/identity" {
			t.Errorf("unexpected metadata request %s", r.URL)
		}
		if got := r.URL.Query().Get("audience"); got != audience {
			t.Errorf("audience %q, want %q", got, audience)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte("google-id-token\n"))
	}))
	t.Cleanup(s.Close)
	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(s.URL, "http://"))
	return &calls
}

func googleConfig(t *testing.T, exchange roundTrip) *config.Config {
	t.Helper()
	t.Setenv("DATABRICKS_CONFIG_FILE", t.TempDir()+"/none")
	return &config.Config{Host: testHost, ClientID: testClientID, AuthType: GoogleOIDC, HTTPTransport: exchange}
}

func signedRequest(t *testing.T, cfg *config.Config) (*http.Request, error) {
	t.Helper()
	_, sign, err := open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	r, _ := http.NewRequest(http.MethodGet, testHost+"/api/2.0/sql/statements/x", nil)
	return r, sign(r)
}

func TestGoogleTokenIsExchangedOnce(t *testing.T) {
	for name, override := range map[string]string{"default audience": "", "own audience": "finops"} {
		t.Run(name, func(t *testing.T) {
			want := testHost + "/oidc/v1/token"
			if override != "" {
				want = override
			}
			metadataCalls := metadataServer(t, http.StatusOK, want)
			exchanges := 0
			cfg := googleConfig(t, func(r *http.Request) (int, any) {
				if strings.HasPrefix(r.URL.Path, "/.well-known/") {
					return http.StatusNotFound, obj{}
				}
				exchanges++
				if r.Method != http.MethodPost || r.URL.String() != testHost+"/oidc/v1/token" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
				}
				_ = r.ParseForm()
				for k, v := range map[string]string{
					"client_id": testClientID, "subject_token": "google-id-token",
					"grant_type":         "urn:ietf:params:oauth:grant-type:token-exchange",
					"subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
				} {
					if r.PostForm.Get(k) != v {
						t.Errorf("%s = %q, want %q", k, r.PostForm.Get(k), v)
					}
				}
				return http.StatusOK, obj{"access_token": "dbx", "token_type": "Bearer", "expires_in": 3600}
			})
			cfg.TokenAudience = override
			_, sign, err := open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				r, _ := http.NewRequest(http.MethodGet, testHost+"/x", nil)
				if err := sign(r); err != nil {
					t.Fatal(err)
				}
				if got := r.Header.Get("Authorization"); got != "Bearer dbx" {
					t.Errorf("Authorization %q", got)
				}
			}
			if exchanges != 1 || *metadataCalls != 1 {
				t.Errorf("%d exchanges, %d metadata calls, want one of each", exchanges, *metadataCalls)
			}
		})
	}
}

func TestGoogleSignInErrors(t *testing.T) {
	noExchange := func(t *testing.T) roundTrip {
		return func(r *http.Request) (int, any) {
			if !strings.HasPrefix(r.URL.Path, "/.well-known/") {
				t.Errorf("unexpected request %s", r.URL)
			}
			return http.StatusNotFound, obj{}
		}
	}
	t.Run("no client ID", func(t *testing.T) {
		t.Setenv("DATABRICKS_CLIENT_ID", "")
		cfg := googleConfig(t, noExchange(t))
		cfg.ClientID = ""
		if _, _, err := open(cfg); err == nil || !strings.Contains(err.Error(), "DATABRICKS_CLIENT_ID") {
			t.Errorf("error %v", err)
		}
	})
	t.Run("no token from Google", func(t *testing.T) {
		metadataServer(t, http.StatusNotFound, testHost+"/oidc/v1/token")
		_, err := signedRequest(t, googleConfig(t, noExchange(t)))
		if err == nil || !strings.Contains(err.Error(), "Google metadata server") {
			t.Errorf("error %v", err)
		}
	})
	t.Run("refused by Databricks", func(t *testing.T) {
		metadataServer(t, http.StatusOK, testHost+"/oidc/v1/token")
		_, err := signedRequest(t, googleConfig(t, func(r *http.Request) (int, any) {
			return http.StatusUnauthorized, obj{"error": "invalid_grant", "error_description": "no matching policy"}
		}))
		if err == nil || !strings.Contains(err.Error(), "no matching policy") {
			t.Fatalf("error %v", err)
		}
		if strings.Contains(err.Error(), "google-id-token") || strings.Contains(err.Error(), testClientID) {
			t.Errorf("the error shows credentials or configuration: %v", err)
		}
	})
}
