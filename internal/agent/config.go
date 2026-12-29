package agent

import (
	"cmp"
	"fmt"
	"os"
	"strings"
)

type Provider string

const (
	ProviderGemini    Provider = "gemini"
	ProviderOpenAI    Provider = "openai"
	ProviderAnthropic Provider = "anthropic"
	// ProviderDatabricks uses a model of the workspace, so the data stays on the platform.
	ProviderDatabricks Provider = "databricks"
)

type Config struct {
	Provider Provider
	Model    string

	// Gemini (AI Studio or Vertex AI)
	GoogleAPIKey string
	UseVertexAI  bool
	GCPProject   string
	GCPLocation  string

	// OpenAI (or OpenAI-compatible endpoint)
	OpenAIAPIKey  string
	OpenAIBaseURL string
	OpenAIAPI     string // "responses" | "chat_completions"

	// Anthropic (first-party API or Vertex AI)
	AnthropicAPIKey  string
	AnthropicBackend string // "anthropic" | "vertex"

	IAPAudience string // set when Identity-Aware Proxy is in front of the server

	// Live system tables (optional). The workspace and the sign-in come from the standard DATABRICKS_* variables.
	WarehouseID string // runs and pays for the queries
	CostBasis   string // list or effective
}

func env(name string) string { return strings.TrimSpace(os.Getenv(name)) }

// ConfigFromEnv loads configuration with Gemini as the default provider.
func ConfigFromEnv() Config {
	provider := cmp.Or(Provider(strings.ToLower(env("FINOPS_PROVIDER"))), ProviderGemini)

	return Config{
		Provider:         provider,
		Model:            cmp.Or(env("FINOPS_MODEL"), DefaultModel(provider)),
		GoogleAPIKey:     cmp.Or(env("GOOGLE_API_KEY"), env("GEMINI_API_KEY")),
		UseVertexAI:      strings.EqualFold(env("GOOGLE_GENAI_USE_VERTEXAI"), "true"),
		GCPProject:       env("GOOGLE_CLOUD_PROJECT"),
		GCPLocation:      cmp.Or(env("GOOGLE_CLOUD_LOCATION"), "global"),
		OpenAIAPIKey:     env("OPENAI_API_KEY"),
		OpenAIBaseURL:    env("OPENAI_BASE_URL"),
		OpenAIAPI:        strings.ToLower(env("FINOPS_OPENAI_API")),
		AnthropicAPIKey:  env("ANTHROPIC_API_KEY"),
		AnthropicBackend: strings.ToLower(env("FINOPS_ANTHROPIC_BACKEND")),
		IAPAudience:      env("FINOPS_IAP_AUDIENCE"),
		WarehouseID:      env("DATABRICKS_WAREHOUSE_ID"),
		CostBasis:        strings.ToLower(env("FINOPS_COST_BASIS")),
	}
}

// WithModel applies command-line overrides. A new provider without a model gets its default model.
func (c Config) WithModel(provider, model string) Config {
	if provider != "" {
		c.Provider = Provider(provider)
		c.Model = DefaultModel(c.Provider)
	}
	if model != "" {
		c.Model = model
	}
	return c
}

func DefaultModel(p Provider) string {
	switch p {
	case ProviderOpenAI:
		return "gpt-6-luna"
	case ProviderAnthropic:
		return "claude-sonnet-5-6"
	case ProviderDatabricks:
		return "" // depends on the workspace and region, so it must be named
	default:
		return "gemini-3.8-flash"
	}
}

// Validate checks that provider selection and required credentials are coherent.
func (c Config) Validate() error {
	switch c.Provider {
	case ProviderGemini:
		if c.UseVertexAI {
			if c.GCPProject == "" {
				return fmt.Errorf("GOOGLE_CLOUD_PROJECT is required when GOOGLE_GENAI_USE_VERTEXAI=true")
			}
			return nil
		}
		if c.GoogleAPIKey == "" {
			return fmt.Errorf("set GOOGLE_API_KEY (AI Studio) or GOOGLE_GENAI_USE_VERTEXAI=true + GOOGLE_CLOUD_PROJECT (Vertex AI)")
		}
		return nil
	case ProviderOpenAI:
		if c.OpenAIAPIKey == "" {
			return fmt.Errorf("OPENAI_API_KEY is required when FINOPS_PROVIDER=openai")
		}
		return nil
	case ProviderAnthropic:
		if c.AnthropicBackend == "vertex" {
			if c.GCPProject == "" {
				return fmt.Errorf("GOOGLE_CLOUD_PROJECT is required when FINOPS_ANTHROPIC_BACKEND=vertex")
			}
			return nil
		}
		if c.AnthropicAPIKey == "" {
			return fmt.Errorf("ANTHROPIC_API_KEY is required when FINOPS_PROVIDER=anthropic")
		}
		return nil
	case ProviderDatabricks:
		if c.Model == "" {
			return fmt.Errorf("FINOPS_MODEL is required when FINOPS_PROVIDER=databricks, for example a system.ai model of your workspace")
		}
		return nil
	default:
		return fmt.Errorf("unsupported FINOPS_PROVIDER %q (allowed: gemini, openai, anthropic, databricks)", c.Provider)
	}
}
