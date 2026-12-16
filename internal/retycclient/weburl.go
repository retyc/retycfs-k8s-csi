package retycclient

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// webURLBodyMax bounds the public login configuration, a few hundred bytes.
const webURLBodyMax = 1 << 20

// WebURL returns the web application of the Retyc instance, e.g. https://app.retyc.com/: the
// web_url of its public login configuration (GET /login/config/public, no identity needed), which
// the core library does not decode. It ends with a slash. Only an https URL is accepted, an http
// one too when c is Insecure (development builds).
func (c *Client) WebURL(ctx context.Context) (string, error) {
	if c.opts.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.opts.Timeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		strings.TrimRight(c.opts.BaseURL, "/")+"/login/config/public", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", "application/json")
	if c.opts.UserAgent != "" {
		req.Header.Set("User-Agent", c.opts.UserAgent)
	}
	resp, err := (&http.Client{Transport: c.base}).Do(req)
	if err != nil {
		return "", fmt.Errorf("retycclient: web URL: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("retycclient: web URL: the API answered %s", resp.Status)
	}
	var pub struct {
		WebURL string `json:"web_url"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, webURLBodyMax)).Decode(&pub); err != nil {
		return "", fmt.Errorf("retycclient: web URL: %w", err)
	}
	u, err := url.Parse(pub.WebURL)
	schemeOK := u != nil && (u.Scheme == "https" || (c.opts.Insecure && u.Scheme == "http"))
	if err != nil || !schemeOK || u.Host == "" || u.User != nil {
		return "", fmt.Errorf("retycclient: web URL: %q is not an https URL", pub.WebURL)
	}
	u.RawQuery, u.Fragment = "", ""
	if !strings.HasSuffix(u.Path, "/") {
		u.Path += "/"
	}

	return u.String(), nil
}
