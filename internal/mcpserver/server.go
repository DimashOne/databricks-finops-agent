package mcpserver

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	demodata "databricks-finops-agent/demo-data"
	"databricks-finops-agent/internal/query"
	"databricks-finops-agent/internal/skills"
	"databricks-finops-agent/internal/tools/costdata"
	"databricks-finops-agent/internal/tools/uploads"
)

const demoSession = "mcp-demo"

// NewServer builds the MCP server. live is nil unless a SQL warehouse is configured.
func NewServer(version string, live *costdata.Live) *mcp.Server {
	srv := mcp.NewServer(&mcp.Implementation{
		Name:    "databricks-finops-agent",
		Version: version,
	}, &mcp.ServerOptions{
		Instructions: "Databricks FinOps Agent MCP server. Analyze cost from the Databricks system tables, check compute for waste, forecast a commitment, look up list prices and read FinOps playbooks. All tools are read-only.",
	})

	uploadStore := uploads.NewStore()
	demoDS, _ := uploadStore.Add(demoSession, demodata.DailySampleName, demodata.DailySampleCSV)
	costs := &costdata.Service{Uploads: uploadStore, Live: live}
	// The caller must see synthetic data for what it is, so an unset source prefers the live source.
	demoNote := " No live source is configured on this server: results describe the built-in synthetic demo data."
	if live != nil {
		demoNote = " Default source: the live system tables. Use source 'upload' for the built-in synthetic demo data."
	}
	source := func(in *costdata.SourceInput) {
		if in.Source == "" && live != nil {
			in.Source = costdata.SourceLive
		}
	}
	readOnly := &mcp.ToolAnnotations{ReadOnlyHint: true}
	mcp.AddTool(srv, &mcp.Tool{
		Name: "analyze_cost_breakdown", Description: costdata.BreakdownDescription + demoNote, Annotations: readOnly,
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in costdata.BreakdownInput) (*mcp.CallToolResult, *costdata.BreakdownOutput, error) {
		source(&in.SourceInput)
		out, err := costs.Breakdown(ctx, demoSession, in)
		return nil, out, err
	})
	mcp.AddTool(srv, &mcp.Tool{
		Name: "analyze_cost_anomalies", Description: costdata.AnomalyDescription + demoNote, Annotations: readOnly,
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in costdata.AnomalyInput) (*mcp.CallToolResult, *costdata.AnomalyOutput, error) {
		source(&in.SourceInput)
		out, err := costs.Anomalies(ctx, demoSession, in)
		return nil, out, err
	})
	mcp.AddTool(srv, &mcp.Tool{
		Name: "analyze_cost_allocation", Description: costdata.AllocationDescription + demoNote, Annotations: readOnly,
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in costdata.AllocationInput) (*mcp.CallToolResult, *costdata.AllocationOutput, error) {
		source(&in.SourceInput)
		out, err := costs.Allocation(ctx, demoSession, in)
		return nil, out, err
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name: "check_compute_waste", Description: costdata.WasteDescription, Annotations: readOnly,
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in costdata.WasteInput) (*mcp.CallToolResult, *costdata.WasteOutput, error) {
		out, err := costs.Waste(ctx, in)
		return nil, out, err
	})
	mcp.AddTool(srv, &mcp.Tool{
		Name: "forecast_commitment", Description: costdata.CommitmentDescription, Annotations: readOnly,
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in costdata.CommitmentInput) (*mcp.CallToolResult, *costdata.CommitmentOutput, error) {
		out, err := costs.Commitment(ctx, in)
		return nil, out, err
	})
	mcp.AddTool(srv, &mcp.Tool{
		Name: "query_list_prices", Description: costdata.PricesDescription, Annotations: readOnly,
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in costdata.PricesInput) (*mcp.CallToolResult, *costdata.PricesOutput, error) {
		out, err := costs.Prices(ctx, in)
		return nil, out, err
	})

	type celArgs struct {
		Expression string `json:"expression" jsonschema:"Sandboxed CEL expression supporting sum(list), avg(list), round2(num)"`
		DataJSON   string `json:"data_json,omitempty" jsonschema:"Optional JSON payload bound to variable 'data'"`
	}
	type celOut struct {
		Result any `json:"result"`
	}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "eval_cel",
		Description: "Evaluate a deterministic CEL FinOps calculation or filter over JSON data.",
		Annotations: readOnly,
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in celArgs) (*mcp.CallToolResult, celOut, error) {
		res, err := query.EvalJSON(ctx, in.Expression, in.DataJSON)
		return nil, celOut{Result: res}, err
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "query_demo_billing",
		Description: "Query the built-in synthetic Databricks billing dataset (filter, group_by, aggregations, sort) to explore FinOps insights without a workspace.",
		Annotations: readOnly,
	}, func(_ context.Context, _ *mcp.CallToolRequest, in uploads.QueryInput) (*mcp.CallToolResult, *uploads.QueryOutput, error) {
		if demoDS == nil {
			return nil, nil, fmt.Errorf("demo dataset unavailable")
		}
		in.FileID = demoDS.ID
		out, err := uploadStore.Query(demoSession, in)
		return nil, out, err
	})

	type skillArgs struct {
		Name string `json:"name,omitempty" jsonschema:"Optional skill name; leave empty to list available playbooks"`
	}
	type skillOut struct {
		Available []string `json:"available"`
		Content   string   `json:"content,omitempty"`
	}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "get_finops_playbook",
		Description: "List or read the embedded Databricks cost playbooks.",
		Annotations: readOnly,
	}, func(_ context.Context, _ *mcp.CallToolRequest, in skillArgs) (*mcp.CallToolResult, skillOut, error) {
		avail := skills.Names()
		name := strings.TrimSpace(in.Name)
		if name == "" {
			return nil, skillOut{Available: avail}, nil
		}
		raw, err := fs.ReadFile(skills.FS(), name+"/SKILL.md")
		if err != nil {
			return nil, skillOut{}, fmt.Errorf("unknown playbook %q (available: %s)", name, strings.Join(avail, ", "))
		}
		return nil, skillOut{Available: avail, Content: string(raw)}, nil
	})

	return srv
}

func RunStdio(ctx context.Context, srv *mcp.Server) error {
	return srv.Run(ctx, &mcp.StdioTransport{})
}

// HTTPHandler takes one call per request. The protocol dropped batches, and one batch could start
// thousands of billed queries while it counts as a single request.
func HTTPHandler(srv *mcp.Server) http.Handler {
	h := mcp.NewStreamableHTTPHandler(func(_ *http.Request) *mcp.Server {
		return srv
	}, &mcp.StreamableHTTPOptions{Stateless: true}) // no session to keep, or to share between users
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := bufio.NewReader(r.Body)
		for {
			c, err := body.ReadByte()
			if err != nil || !strings.ContainsRune(" \t\r\n", rune(c)) {
				if c == '[' {
					http.Error(w, "send one call per request: batches are not supported", http.StatusBadRequest)
					return
				}
				_ = body.UnreadByte()
				break
			}
		}
		r.Body = struct {
			io.Reader
			io.Closer
		}{body, r.Body}
		h.ServeHTTP(w, r)
	})
}
