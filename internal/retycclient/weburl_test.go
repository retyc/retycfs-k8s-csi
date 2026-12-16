package retycclient

import (
	"context"
	"testing"

	"github.com/retyc/retycfs-k8s-csi/internal/retycclient/retyctest"
)

func TestWebURL(t *testing.T) {
	srv := retyctest.New(t)
	c := newClient(t, srv)
	if u, err := c.WebURL(context.Background()); err != nil || u != retyctest.WebURL {
		t.Fatalf("WebURL = %q, %v", u, err)
	}

	for body, want := range map[string]string{
		`{"web_url":"https://app.example.com"}`:          "https://app.example.com/", // a slash added
		`{"web_url":"https://app.example.com/x/?q=1#f"}`: "https://app.example.com/x/",
		`{"web_url":"http://app.example.com/"}`:          "", // plain http
		`{"web_url":"javascript:alert(1)"}`:              "",
		`{"web_url":"https://u:p@app.example.com/"}`:     "",
		`{"web_url":""}`:                                 "",
		`not json`:                                       "",
	} {
		srv.FailOnce(retyctest.RoutePublicConfig, retyctest.Response{Status: 200, Body: body})
		u, err := c.WebURL(context.Background())
		if u != want || (want == "") != (err != nil) {
			t.Errorf("%s: WebURL = %q, %v; want %q", body, u, err, want)
		}
	}
	srv.FailOnce(retyctest.RoutePublicConfig, retyctest.Response{Status: 503, Detail: "down"})
	if _, err := c.WebURL(context.Background()); err == nil {
		t.Error("WebURL after a 503 = nil error")
	}

	// A development build talks plain http.
	insecure := newClient(t, srv, func(o *Options) { o.Insecure = true })
	srv.FailOnce(retyctest.RoutePublicConfig, retyctest.Response{Status: 200, Body: `{"web_url":"http://app.test/"}`})
	if u, err := insecure.WebURL(context.Background()); err != nil || u != "http://app.test/" {
		t.Errorf("insecure WebURL = %q, %v", u, err)
	}
}
