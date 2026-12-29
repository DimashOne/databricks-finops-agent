package agent

import (
	"context"
	"fmt"

	"databricks-finops-agent/internal/databricks"

	"google.golang.org/adk/v2/model"
	"google.golang.org/adk/v2/model/anthropicmodel"
	"google.golang.org/adk/v2/model/gemini"
	"google.golang.org/adk/v2/model/openaimodel"
	"google.golang.org/genai"
)

// gatewayPath is the OpenAI-compatible API of the workspace.
const gatewayPath = "/ai-gateway/mlflow/v1"

func NewLLM(ctx context.Context, cfg Config) (model.LLM, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	modelName := cfg.Model
	if modelName == "" {
		modelName = DefaultModel(cfg.Provider)
	}

	switch cfg.Provider {
	case ProviderGemini:
		return gemini.NewModel(ctx, modelName, geminiConfig(cfg))

	case ProviderOpenAI:
		ocfg := &openaimodel.ClientConfig{
			APIKey:  cfg.OpenAIAPIKey,
			BaseURL: cfg.OpenAIBaseURL,
		}
		if cfg.OpenAIAPI == string(openaimodel.APIChatCompletions) {
			ocfg.API = openaimodel.APIChatCompletions
		} else {
			ocfg.API = openaimodel.APIResponses
		}
		return openaimodel.NewModel(ctx, modelName, ocfg)

	case ProviderAnthropic:
		acfg := anthropicmodel.ClientConfig{
			APIKey:   cfg.AnthropicAPIKey,
			Project:  cfg.GCPProject,
			Location: cfg.GCPLocation,
		}
		if cfg.AnthropicBackend == string(anthropicmodel.BackendVertex) {
			acfg.Backend = anthropicmodel.BackendVertex
		} else {
			acfg.Backend = anthropicmodel.BackendAnthropic
		}
		return anthropicmodel.NewModel(ctx, modelName, acfg)

	case ProviderDatabricks:
		conn, err := databricks.Connect()
		if err != nil {
			return nil, err
		}
		host, err := conn.Host()
		if err != nil {
			return nil, err
		}
		client := conn.HTTPClient()
		client.Transport = plainContent{client.Transport}
		return openaimodel.NewModel(ctx, modelName, &openaimodel.ClientConfig{
			APIKey:     "unused", // the HTTP client signs each request with a fresh token
			BaseURL:    host + gatewayPath,
			HTTPClient: client,
			API:        openaimodel.APIChatCompletions,
		})

	default:
		return nil, fmt.Errorf("unsupported provider %q", cfg.Provider)
	}
}

func geminiConfig(cfg Config) *genai.ClientConfig {
	gcfg := &genai.ClientConfig{}
	// Without this the SDK does not retry, and one 429 or 5xx ends the whole turn.
	gcfg.HTTPOptions.RetryOptions = &genai.HTTPRetryOptions{}
	if cfg.UseVertexAI {
		gcfg.Backend = genai.BackendVertexAI
		gcfg.Project = cfg.GCPProject
		gcfg.Location = cfg.GCPLocation
	} else {
		gcfg.Backend = genai.BackendGeminiAPI
		gcfg.APIKey = cfg.GoogleAPIKey
	}
	return gcfg
}
