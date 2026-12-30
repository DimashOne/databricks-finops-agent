package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLiveDataNeedsLoopbackOrIAP(t *testing.T) {
	const audience = "/projects/1/locations/europe-west2/services/finops"
	ok := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	for _, tc := range []struct {
		addr, audience string
		open           bool
		private        bool
		starts         bool
		status         int // without an IAP assertion
	}{
		{"127.0.0.1:8080", "", false, true, true, 200},
		{"0.0.0.0:8080", "", false, false, false, 0},
		{"0.0.0.0:8080", "", true, false, true, 200},
		{"0.0.0.0:8080", "", true, true, false, 0},
		{"0.0.0.0:8080", "", false, true, false, 0},
		{"0.0.0.0:8080", "not-an-audience", false, true, false, 0},
		{"0.0.0.0:8080", audience, false, true, true, 401},
		{"0.0.0.0:8080", audience, true, false, true, 401},
	} {
		h, err := protect(tc.addr, tc.audience, tc.open, tc.private, ok)
		if (err == nil) != tc.starts {
			t.Errorf("%+v: err = %v", tc, err)
			continue
		}
		if err != nil {
			continue
		}
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != tc.status {
			t.Errorf("%+v: got %d", tc, rec.Code)
		}
	}
}
