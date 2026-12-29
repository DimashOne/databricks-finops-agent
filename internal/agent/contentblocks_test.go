package agent

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
)

type respond func(*http.Request) (*http.Response, error)

func (f respond) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestReasoningBlocksDoNotReachTheAnswer(t *testing.T) {
	stream := `data: {"id":"1","choices":[{"index":0,"delta":{"role":"assistant","content":[{"type":"reasoning","summary":[{"type":"summary_text","text":"hidden","signature":"x"}]}]}}]}

data: {"id":"1","choices":[{"index":0,"delta":{"content":[{"type":"text","text":"Hel"},{"type":"text","text":"lo"}]}}]}

data: {"id":"1","choices":[{"index":0,"delta":{"content":" [{\"type\":\"reasoning\"}]","tool_calls":null}}]}

data: [DONE]
`
	for contentType, clean := range map[string]bool{"text/event-stream; charset=utf-8": true, "application/json": false} {
		client := plainContent{respond(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(iotest.OneByteReader(strings.NewReader(stream)))}, nil
		})}
		resp, err := client.RoundTrip(nil)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(resp.Body)
		got := string(raw)
		if err != nil || (got != stream) != clean {
			t.Fatalf("%s: %v\n%s", contentType, err, got)
		}
		if !clean {
			continue
		}
		if strings.Contains(got, "hidden") || !strings.Contains(got, `"content":"Hello"`) || !strings.Contains(got, `"role":"assistant"`) {
			t.Errorf("got %s", got)
		}
		if !strings.Contains(got, `"content":" [{\"type\":\"reasoning\"}]"`) || !strings.HasSuffix(got, "data: [DONE]\n") {
			t.Errorf("plain text and the end mark must stay: %s", got)
		}
	}
}
