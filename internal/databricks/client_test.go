package databricks

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

const testHost = "https://acme.cloud.databricks.com"

type roundTrip func(*http.Request) (int, any)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	status, body := f(r)
	raw, _ := json.Marshal(body)
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(string(raw))), Request: r}, nil
}

func testClient(f roundTrip) *Client {
	return &Client{WarehouseID: "0123456789abcdef", Transport: f, pause: time.Millisecond, Conn: &Connection{
		open: func() (string, func(*http.Request) error, error) {
			return testHost, func(r *http.Request) error { r.Header.Set("Authorization", "Bearer t"); return nil }, nil
		},
	}}
}

type obj = map[string]any

func answer(state string, next int, rows ...[]any) obj {
	return obj{"statement_id": "id-1", "status": obj{"state": state},
		"manifest": obj{"schema": obj{"columns": []obj{{"name": "a"}, {"name": "b"}}}},
		"result":   obj{"data_array": rows, "next_chunk_index": next}}
}

func TestQueryPollsAndReadsEveryChunk(t *testing.T) {
	var calls []string
	c := testClient(func(r *http.Request) (int, any) {
		calls = append(calls, r.Method+" "+r.URL.Path)
		if r.Header.Get("Authorization") != "Bearer t" {
			t.Error("the request is not signed")
		}
		switch len(calls) {
		case 1:
			var body obj
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["warehouse_id"] != "0123456789abcdef" || body["row_limit"] != 10.0 || body["on_wait_timeout"] != "CONTINUE" {
				t.Errorf("request %v", body)
			}
			if p := body["parameters"].([]any)[0].(obj); p["name"] != "x" || p["value"] != "1" {
				t.Errorf("parameters %v", p)
			}
			return 200, answer("PENDING", 0)
		case 2:
			return 429, obj{"message": "slow down"}
		case 3:
			return 200, answer("SUCCEEDED", 1, []any{"1", nil})
		default:
			if r.Method == http.MethodPost {
				return 200, answer("SUCCEEDED", 0)
			}
			return 200, obj{"data_array": [][]any{{"2", "x"}}}
		}
	})
	params := []Param{{Name: "x", Type: "STRING", Value: "1"}}
	res, err := c.Query(context.Background(), "SELECT :x", params, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 2 || res.Rows[0]["a"] != "1" || res.Rows[1]["b"] != "x" || res.Cached {
		t.Fatalf("got %+v", res)
	}
	if _, ok := res.Rows[0]["b"]; ok {
		t.Error("NULL must be absent, not an empty string")
	}
	if want := "GET /api/2.0/sql/statements/id-1/result/chunks/1"; calls[len(calls)-1] != want {
		t.Errorf("calls %v", calls)
	}
	n := len(calls)
	if res, err = c.Query(context.Background(), "SELECT :x", params, 10); err != nil || !res.Cached || len(calls) != n {
		t.Errorf("an equal query must come from memory: %+v, %v", res, err)
	}
	params[0].Value = "2"
	if _, err = c.Query(context.Background(), "SELECT :x", params, 10); err != nil || len(calls) == n {
		t.Errorf("another parameter is another query: %v", err)
	}
}

func TestQueryRefusesCutOffAndFailedResults(t *testing.T) {
	cut := answer("SUCCEEDED", 0, []any{"1", "2"})
	cut["manifest"].(obj)["truncated"] = true
	if _, err := testClient(func(*http.Request) (int, any) { return 200, cut }).Query(context.Background(), "SELECT 1", nil, 1); !errors.Is(err, ErrTooManyRows) {
		t.Errorf("got %v", err)
	}
	failed := obj{"statement_id": "i", "status": obj{"state": "FAILED", "error": obj{"error_code": "BAD_REQUEST", "message": "[TABLE_OR_VIEW_NOT_FOUND] no table\n== SQL ==\nSELECT secret"}}}
	_, err := testClient(func(*http.Request) (int, any) { return 200, failed }).Query(context.Background(), "SELECT 1", nil, 1)
	var qe *QueryError
	if !errors.As(err, &qe) || !strings.Contains(err.Error(), "TABLE_OR_VIEW_NOT_FOUND") || strings.Contains(err.Error(), "secret") {
		t.Errorf("got %v", err)
	}
	called := false
	if _, err := testClient(func(*http.Request) (int, any) { called = true; return 200, cut }).Query(context.Background(), "DROP TABLE x", nil, 1); err == nil || called {
		t.Error("a statement that is not a SELECT must not be sent")
	}
}

func TestFailedReadOfASharedTableIsRepeated(t *testing.T) {
	failed := obj{"statement_id": "i", "status": obj{"state": "FAILED", "error": obj{"error_code": "BAD_REQUEST",
		"message": "java.io.FileNotFoundException: Failed to open delta log file: delta-sharing-log:/system.billing.list_prices"}}}
	for failures, wantCalls := range map[int]int{1: 2, 9: sharedReads} {
		calls := 0
		_, err := testClient(func(*http.Request) (int, any) {
			if calls++; calls <= failures {
				return 200, failed
			}
			return 200, answer("SUCCEEDED", 0, []any{"1", "2"})
		}).Query(context.Background(), "SELECT 1", nil, 10)
		if calls != wantCalls || (err == nil) != (failures == 1) {
			t.Errorf("%d failures: %d calls, %v", failures, calls, err)
		}
	}
}

func TestQueryAbandonedDuringSubmissionIsCanceled(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	var calls []string
	c := testClient(func(r *http.Request) (int, any) {
		calls = append(calls, r.URL.Path)
		if len(calls) == 1 {
			stop() // the caller leaves while the server holds the request
			if r.Context().Err() != nil {
				t.Error("the submission was cut off, so the statement ID is lost")
			}
		}
		return 200, answer("RUNNING", 0)
	})
	if _, err := c.Query(ctx, "SELECT 1", nil, 1); !errors.Is(err, context.Canceled) {
		t.Errorf("got %v", err)
	}
	if len(calls) != 2 || calls[1] != "/api/2.0/sql/statements/id-1/cancel" {
		t.Errorf("calls %v", calls)
	}
	calls = nil
	if _, err := c.Query(ctx, "SELECT 1", nil, 1); !errors.Is(err, context.Canceled) || len(calls) != 0 {
		t.Errorf("nothing may be sent for a caller who has left: %v, %v", calls, err)
	}
}

func TestAbandonedQueryIsCanceled(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	canceled := false
	c := testClient(func(r *http.Request) (int, any) {
		if strings.HasSuffix(r.URL.Path, "/cancel") {
			canceled = true
			return 200, obj{}
		}
		stop()
		return 200, answer("RUNNING", 0)
	})
	if _, err := c.Query(ctx, "SELECT 1", nil, 1); !errors.Is(err, context.Canceled) || !canceled {
		t.Errorf("err = %v, canceled = %v", err, canceled)
	}
}

func TestSignInIsTriedAgainAndNeverSentElsewhere(t *testing.T) {
	tries := 0
	conn := &Connection{open: func() (string, func(*http.Request) error, error) {
		if tries++; tries == 1 {
			return "", nil, errors.New("login expired")
		}
		return testHost, func(r *http.Request) error { r.Header.Set("Authorization", "Bearer t"); return nil }, nil
	}}
	if _, err := conn.Host(); err == nil {
		t.Fatal("expected an error")
	}
	req, _ := http.NewRequest(http.MethodGet, testHost+"/x", nil)
	req.Header.Set("Authorization", "Bearer unused")
	if err := conn.Sign(req); err != nil || req.Header.Get("Authorization") != "Bearer t" {
		t.Errorf("after a new login: %v", err)
	}
	other, _ := http.NewRequest(http.MethodGet, "https://evil.example/x", nil)
	if err := conn.Sign(other); err == nil || other.Header.Get("Authorization") != "" {
		t.Error("credentials must not be sent to another host")
	}
}

func TestSettings(t *testing.T) {
	t.Setenv("DATABRICKS_HOST", "")
	t.Setenv("DATABRICKS_CONFIG_PROFILE", "")
	if c, err := NewClient(""); c != nil || err != nil {
		t.Errorf("no warehouse means no live source: %v, %v", c, err)
	}
	if _, err := NewClient("0123456789abcdef"); err == nil {
		t.Error("the workspace must be named; the default profile must not be used")
	}
	t.Setenv("DATABRICKS_HOST", testHost)
	t.Setenv("DATABRICKS_TOKEN", "secret-token")
	t.Setenv("DATABRICKS_CONFIG_FILE", t.TempDir()+"/none")
	if c, err := NewClient("0123456789abcdef"); c == nil || err != nil {
		t.Errorf("got %v, %v", c, err)
	}
	if _, err := NewClient("x'; --"); err == nil {
		t.Error("an invalid warehouse ID must be refused")
	}
	if msg := signInError(errors.New("default auth: no. Config: host=x, client_id=abc")).Error(); strings.Contains(msg, "client_id") {
		t.Errorf("the configuration must not be shown: %s", msg)
	}
}
