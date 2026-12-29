package databricks

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"cloud.google.com/go/compute/metadata"
	"github.com/databricks/databricks-sdk-go/config"
	"github.com/databricks/databricks-sdk-go/config/experimental/auth"
	"github.com/databricks/databricks-sdk-go/config/experimental/auth/oidc"
	"github.com/databricks/databricks-sdk-go/credentials/u2m"
)

// GoogleOIDC is the DATABRICKS_AUTH_TYPE for a server on Google Cloud. The ID token of the attached service
// account is exchanged for a Databricks token, so no secret is stored. The SDK reads such tokens only from
// a file or a variable, and Cloud Run offers neither.
const GoogleOIDC = "google-oidc"

const metadataTimeout = 10 * time.Second

// googleStrategy sends the Google token only to the token endpoint of the checked host.
func googleStrategy(cfg *config.Config, host string) (config.CredentialsStrategy, error) {
	if cfg.ClientID == "" {
		return nil, errors.New("set DATABRICKS_CLIENT_ID to the application ID of the service principal for DATABRICKS_AUTH_TYPE=" + GoogleOIDC)
	}
	endpoint := host + "/oidc/v1/token"
	audience := cfg.TokenAudience
	if audience == "" {
		audience = endpoint
	}
	exchange := oidc.DatabricksOIDCTokenSourceConfig{
		ClientID: cfg.ClientID,
		Host:     host,
		Audience: audience,
		TokenEndpointProvider: func(context.Context) (*u2m.OAuthAuthorizationServer, error) {
			return &u2m.OAuthAuthorizationServer{TokenEndpoint: endpoint}, nil
		},
		IDTokenSource: oidc.IDTokenSourceFn(googleIDToken),
	}
	exchange.SetScopes(cfg.GetScopes())
	return config.NewTokenSourceStrategy(GoogleOIDC, auth.NewRetryingTokenSource(oidc.NewDatabricksOIDCTokenSource(exchange))), nil
}

func googleIDToken(ctx context.Context, audience string) (*oidc.IDToken, error) {
	ctx, cancel := context.WithTimeout(ctx, metadataTimeout)
	defer cancel()
	token, err := metadata.GetWithContext(ctx, "instance/service-accounts/default/identity?audience="+url.QueryEscape(audience))
	if err != nil {
		return nil, fmt.Errorf("no ID token from the Google metadata server: %w", err)
	}
	if token = strings.TrimSpace(token); token == "" {
		return nil, errors.New("the Google metadata server returned an empty ID token")
	}
	return &oidc.IDToken{Value: token}, nil
}
