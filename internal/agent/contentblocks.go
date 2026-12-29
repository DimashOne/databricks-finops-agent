package agent

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
)

// plainContent turns the content blocks that Databricks streams for reasoning models into plain text.
// The OpenAI format allows only a string there, so the client would show the blocks as JSON.
type plainContent struct{ next http.RoundTripper }

func (p plainContent) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := p.next.RoundTrip(r)
	if err == nil && strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		resp.Body = &plainStream{Closer: resp.Body, lines: bufio.NewReader(resp.Body)}
		resp.Header.Del("Content-Length")
		resp.ContentLength = -1
	}
	return resp, err
}

type plainStream struct {
	io.Closer
	lines *bufio.Reader
	line  []byte
	err   error
}

func (s *plainStream) Read(p []byte) (int, error) {
	for len(s.line) == 0 {
		if s.err != nil {
			return 0, s.err
		}
		s.line, s.err = s.lines.ReadBytes('\n')
		s.line = plainLine(s.line)
	}
	n := copy(p, s.line)
	s.line = s.line[n:]
	return n, nil
}

// plainLine keeps the text blocks of a delta and drops the others. Any other line stays as it is.
func plainLine(line []byte) []byte {
	data, ok := bytes.CutPrefix(line, []byte("data:"))
	if !ok || !bytes.Contains(data, []byte(`"content"`)) {
		return line
	}
	var event map[string]json.RawMessage
	var choices []map[string]json.RawMessage
	if json.Unmarshal(data, &event) != nil || json.Unmarshal(event["choices"], &choices) != nil {
		return line
	}
	changed := false
	for _, choice := range choices {
		var delta map[string]json.RawMessage
		var blocks []struct{ Type, Text string }
		if json.Unmarshal(choice["delta"], &delta) != nil || !bytes.HasPrefix(delta["content"], []byte("[")) ||
			json.Unmarshal(delta["content"], &blocks) != nil {
			continue
		}
		var text strings.Builder
		for _, b := range blocks {
			if b.Type == "text" {
				text.WriteString(b.Text)
			}
		}
		delta["content"], _ = json.Marshal(text.String())
		choice["delta"], _ = json.Marshal(delta)
		changed = true
	}
	if !changed {
		return line
	}
	event["choices"], _ = json.Marshal(choices)
	out, err := json.Marshal(event)
	if err != nil {
		return line
	}
	return append(append([]byte("data: "), out...), '\n')
}
