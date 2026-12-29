package databricks

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"databricks-finops-agent/internal/policy"
)

const (
	// maxResponseBytes bounds one HTTP response; Databricks aborts inline results above 25 MiB.
	maxResponseBytes = 64 << 20
	serverWait       = 5 * time.Second // the shortest wait of the API: a caller who leaves is noticed only after it
	requestTimeout   = serverWait + 30*time.Second
	queryTimeout     = 6 * time.Minute // a stopped classic warehouse needs several minutes to start
	cancelTimeout    = 10 * time.Second
	attempts         = 4
	sharedReads      = 3 // tries for a statement that hit sharedReadError

	cacheTTL     = 10 * time.Minute
	cacheEntries = 32
	cacheRows    = 200_000 // in all results together

	statements = "/api/2.0/sql/statements/"
)

// ErrTooManyRows means the result exceeds the row cap. A cut-off result would give wrong totals.
var ErrTooManyRows = errors.New("query result exceeds the row cap")

// sharedReadError marks a temporary failure of the platform: parallel queries can fail to open the log of
// a system table while the warehouse loads it for the first time.
const sharedReadError = "Failed to open delta log file: delta-sharing-log:"

// QueryError is a statement that Databricks refused or did not finish.
type QueryError struct{ State, Code, Message string }

func (e *QueryError) Error() string {
	return fmt.Sprintf("Databricks SQL %s: %s: %s", strings.ToLower(e.State), e.Code, e.Message)
}

// Client runs read-only queries on one explicitly configured SQL warehouse.
type Client struct {
	Conn        *Connection
	WarehouseID string
	Transport   http.RoundTripper // replaced in tests; the URL policy applies to every transport

	mu    sync.Mutex
	cache map[string]cached
	pause time.Duration // between polls and retries; zero means one second
}

type cached struct {
	at  time.Time
	res *Result
}

var warehouseID = regexp.MustCompile(`^[A-Za-z0-9-]{8,64}$`)

// NewClient checks the settings. It returns nil when no warehouse is configured.
func NewClient(warehouse string) (*Client, error) {
	if warehouse == "" {
		return nil, nil
	}
	if !warehouseID.MatchString(warehouse) {
		return nil, fmt.Errorf("DATABRICKS_WAREHOUSE_ID %q is not a warehouse ID", warehouse)
	}
	conn, err := Connect()
	if err != nil {
		return nil, err
	}
	return &Client{Conn: conn, WarehouseID: warehouse}, nil
}

type Param struct {
	Name  string `json:"name"`
	Type  string `json:"type"` // STRING, DATE or INT
	Value string `json:"value"`
}

// Result holds rows keyed by column name. NULL cells are absent. Results are shared: do not change them.
type Result struct {
	Rows   []map[string]string
	Cached bool // read from memory, so no warehouse time was used
}

type chunk struct {
	NextChunk int         `json:"next_chunk_index"`
	Data      [][]*string `json:"data_array"`
}

type statement struct {
	ID     string `json:"statement_id"`
	Status struct {
		State string `json:"state"`
		Error struct {
			Code    string `json:"error_code"`
			Message string `json:"message"`
		} `json:"error"`
	} `json:"status"`
	Manifest struct {
		Truncated bool `json:"truncated"`
		Schema    struct {
			Columns []struct {
				Name string `json:"name"`
			} `json:"columns"`
		} `json:"schema"`
	} `json:"manifest"`
	Result chunk `json:"result"`
}

// Query runs one fixed SELECT. Equal queries are answered from memory for ten minutes, because billing
// data changes a few times a day and every query costs warehouse time.
func (c *Client) Query(ctx context.Context, sql string, params []Param, maxRows int) (*Result, error) {
	if err := policy.ValidateReadOnlySQL(sql); err != nil {
		return nil, err
	}
	if params == nil {
		params = []Param{} // the API expects a list
	}
	rawKey, err := json.Marshal([]any{sql, params, maxRows})
	if err != nil {
		return nil, err
	}
	key := string(rawKey)
	if res := c.fromCache(key); res != nil {
		return res, nil
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()

	st, err := c.run(ctx, sql, params, maxRows)
	for try := 1; err == nil && try < sharedReads && strings.Contains(st.Status.Error.Message, sharedReadError); try++ {
		if err = c.sleep(ctx, 1<<try); err == nil {
			st, err = c.run(ctx, sql, params, maxRows)
		}
	}
	if err != nil {
		return nil, err
	}
	if st.Status.State != "SUCCEEDED" {
		return nil, &QueryError{st.Status.State, st.Status.Error.Code, firstLine(st.Status.Error.Message)}
	}
	if st.Manifest.Truncated {
		return nil, fmt.Errorf("%w of %d", ErrTooManyRows, maxRows)
	}

	res := &Result{}
	part := st.Result
	for {
		for _, r := range part.Data {
			if len(r) != len(st.Manifest.Schema.Columns) {
				return nil, errors.New("Databricks returned a row that does not match its schema")
			}
			row := make(map[string]string, len(r))
			for i, v := range r {
				if v != nil {
					row[st.Manifest.Schema.Columns[i].Name] = *v
				}
			}
			res.Rows = append(res.Rows, row)
		}
		if part.NextChunk == 0 {
			break
		}
		next := part.NextChunk
		part = chunk{}
		if err := c.do(ctx, http.MethodGet, statements+url.PathEscape(st.ID)+"/result/chunks/"+strconv.Itoa(next), nil, &part); err != nil {
			return nil, err
		}
		if part.NextChunk != 0 && part.NextChunk <= next {
			return nil, errors.New("Databricks returned result chunks out of order")
		}
	}
	c.toCache(key, res)
	return res, nil
}

// run submits a statement and waits until it ends.
func (c *Client) run(ctx context.Context, sql string, params []Param, maxRows int) (statement, error) {
	var st statement
	if err := ctx.Err(); err != nil {
		return st, err
	}
	// Without the statement ID nothing can be canceled, so the submission ends even if the caller leaves.
	submit, stop := context.WithTimeout(context.WithoutCancel(ctx), requestTimeout)
	defer stop()
	err := c.do(submit, http.MethodPost, statements, map[string]any{
		"warehouse_id": c.WarehouseID, "statement": sql, "parameters": params,
		"wait_timeout": fmt.Sprintf("%ds", int(serverWait.Seconds())), "on_wait_timeout": "CONTINUE",
		"disposition": "INLINE", "format": "JSON_ARRAY", "row_limit": maxRows,
	}, &st)
	if err != nil {
		return st, err
	}
	if err := c.wait(ctx, &st); err != nil {
		c.cancel(ctx, st.ID)
		return st, err
	}
	return st, nil
}

// wait polls a statement until it ends.
func (c *Client) wait(ctx context.Context, st *statement) error {
	id := st.ID
	for polls := 0; st.Status.State == "PENDING" || st.Status.State == "RUNNING"; polls++ {
		// Long queries and warehouse starts are polled less often: from every second down to every five.
		if err := c.sleep(ctx, min(1+polls/10, 5)); err != nil {
			return fmt.Errorf("stopped waiting for the query, for at most %s: %w", queryTimeout, err)
		}
		next := statement{}
		if err := c.do(ctx, http.MethodGet, statements+url.PathEscape(id), nil, &next); err != nil {
			return err
		}
		*st = next
		st.ID = id
	}
	return nil
}

// firstLine drops query text and stack traces that can follow an error message.
func firstLine(s string) string {
	s, _, _ = strings.Cut(strings.TrimSpace(s), "\n")
	return s[:min(len(s), 500)]
}

func (c *Client) fromCache(key string) *Result {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.cache[key]
	if !ok || time.Since(e.at) > cacheTTL {
		return nil
	}
	return &Result{Rows: e.res.Rows, Cached: true}
}

func (c *Client) toCache(key string, res *Result) {
	if len(res.Rows) > cacheRows {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cache == nil {
		c.cache = map[string]cached{}
	}
	total := len(res.Rows)
	for k, e := range c.cache {
		if k == key || time.Since(e.at) > cacheTTL {
			delete(c.cache, k)
		} else {
			total += len(e.res.Rows)
		}
	}
	for len(c.cache) >= cacheEntries || total > cacheRows {
		oldest := ""
		for k, e := range c.cache {
			if oldest == "" || e.at.Before(c.cache[oldest].at) {
				oldest = k
			}
		}
		total -= len(c.cache[oldest].res.Rows)
		delete(c.cache, oldest)
	}
	c.cache[key] = cached{time.Now(), res}
}

// cancel stops a statement nobody waits for any more, so it does not keep the warehouse running.
func (c *Client) cancel(ctx context.Context, id string) {
	ctx, stop := context.WithTimeout(context.WithoutCancel(ctx), cancelTimeout)
	defer stop()
	_ = c.do(ctx, http.MethodPost, statements+url.PathEscape(id)+"/cancel", nil, nil)
}

func (c *Client) sleep(ctx context.Context, times int) error {
	pause := c.pause
	if pause == 0 {
		pause = time.Second
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(pause * time.Duration(times)):
		return nil
	}
}

// do sends one request. Throttled and temporarily failed requests are repeated: all of them are reads.
func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	if err := policy.ValidateStatementRequest(method, path); err != nil {
		return err
	}
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return err
		}
	}
	host, err := c.Conn.Host()
	if err != nil {
		return err
	}
	httpClient := &http.Client{Transport: c.Transport, Timeout: requestTimeout, CheckRedirect: noRedirect}
	for try := 1; ; try++ {
		req, err := http.NewRequestWithContext(ctx, method, host+path, bytes.NewReader(body))
		if err != nil {
			return err
		}
		if err := c.Conn.Sign(req); err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		status, raw, err := send(httpClient, req)
		if err != nil {
			return fmt.Errorf("Databricks request: %w", err)
		}
		if status == http.StatusOK {
			if out == nil {
				return nil
			}
			if err := json.Unmarshal(raw, out); err != nil {
				return fmt.Errorf("decode Databricks response: %w", err)
			}
			return nil
		}
		if (status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable) && try < attempts {
			if err := c.sleep(ctx, 1<<try); err != nil {
				return err
			}
			continue
		}
		var e struct {
			Code    string `json:"error_code"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(raw, &e)
		if e.Message == "" {
			e.Message = http.StatusText(status)
		}
		return fmt.Errorf("Databricks HTTP %d: %s %s", status, e.Code, firstLine(e.Message))
	}
}

func send(client *http.Client, req *http.Request) (int, []byte, error) {
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err == nil && len(raw) > maxResponseBytes {
		err = errors.New("the response is too large")
	}
	return resp.StatusCode, raw, err
}
