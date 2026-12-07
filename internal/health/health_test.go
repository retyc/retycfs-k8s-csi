package health

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func get(t *testing.T, h http.Handler, path string) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))

	return rec.Code, strings.TrimSpace(rec.Body.String())
}

func TestHandler_HealthAndReadyServe(t *testing.T) {
	h := Handler(nil)
	for _, path := range []string{"/healthz", "/readyz"} {
		if code, body := get(t, h, path); code != http.StatusOK || body != "ok" {
			t.Fatalf("%s = %d %q, want 200 ok", path, code, body)
		}
	}
}

func TestHandler_MetricsOnlyWhenGiven(t *testing.T) {
	if code, _ := get(t, Handler(nil), "/metrics"); code != http.StatusNotFound {
		t.Fatalf("/metrics without a handler = %d, want 404", code)
	}
	metrics := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("up 1")) })
	if code, body := get(t, Handler(metrics), "/metrics"); code != http.StatusOK || body != "up 1" {
		t.Fatalf("/metrics = %d %q, want the metrics handler's answer", code, body)
	}
}
