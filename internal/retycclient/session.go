package retycclient

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/retyc/retyc-cli/core/api"
	"github.com/retyc/retyc-cli/core/auth"
	"github.com/retyc/retyc-cli/core/config"

	"github.com/retyc/retycfs-k8s-csi/internal/identity"
)

// coreModule is the module path of the Retyc library this package is built on.
const coreModule = "github.com/retyc/retyc-cli/core"

// CoreVersion is the version of the Retyc library linked, set at build time (-ldflags -X) from
// the requirement of go.mod. Empty, it is read from the build information; a library replaced by
// a local copy reports none there, hence the ldflags.
var CoreVersion = ""

// coreVersion is the version of the Retyc library, "unknown" when nothing tells it.
func coreVersion() string {
	// "unknown" is what a build without the version passes (Dockerfile's default): the build
	// information may still tell it.
	if v := CoreVersion; v != "" && v != "unknown" {
		return v
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path != coreModule {
				continue
			}
			// A replacement by another module version wins; by a local copy, it reports
			// "(devel)", which the API refuses (426): the requirement's version stands then.
			if r := dep.Replace; r != nil && r.Version != "" && r.Version != "(devel)" {
				return r.Version
			}
			if dep.Version != "" && dep.Version != "(devel)" {
				return dep.Version
			}
		}
	}

	return "unknown"
}

// UserAgent is the User-Agent of the API requests: the Retyc library's own, the API checks the
// minimum version it accepts on it (426), followed by the driver's. The version is written as
// retyc-cli's releases write theirs, without the "v" of the module version; a Go pseudo-version
// as its development builds do (see describeVersion).
func UserAgent(driverVersion string) string {
	return fmt.Sprintf("retyc-cli/%s (%s/%s) retycfs-k8s-csi/%s",
		describeVersion(coreVersion()), runtime.GOOS, runtime.GOARCH, driverVersion)
}

// pseudoVersion matches the Go pseudo-version of a commit after release vX.Y.Z:
// vX.Y.(Z+1)-0.<UTC timestamp>-<12-hex commit>.
var pseudoVersion = regexp.MustCompile(`^v(\d+)\.(\d+)\.(\d+)-0\.\d{14}-([0-9a-f]{12})$`)

// describeVersion writes a module version as retyc-cli writes its own: without the "v", and a
// pseudo-version (a library taken at a commit, between two releases) in the `git describe` form
// of retyc-cli's development builds, "X.Y.Z-0-g<commit>" after release X.Y.Z. The API refuses the
// pseudo-version form (426: version not determined).
func describeVersion(v string) string {
	if m := pseudoVersion.FindStringSubmatch(v); m != nil {
		if patch, err := strconv.Atoi(m[3]); err == nil && patch > 0 {
			return fmt.Sprintf("%s.%s.%d-0-g%s", m[1], m[2], patch-1, m[4])
		}
	}

	return strings.TrimPrefix(v, "v")
}

// sessionIdleTTL drops a session unused that long: the keys of an identity deleted in the cluster
// do not stay in memory.
const sessionIdleTTL = time.Hour

// tokenTimeout bounds a request to the identity provider, as retyc-cli does.
const tokenTimeout = 30 * time.Second

// session is everything one machine identity talks to the API with. It is never shared between
// identities: its token source caches the identity's access token, its config carries its keys.
type session struct {
	id      *config.MachineIdentity
	src     *auth.MachineTokenSource
	api     *api.Client
	cfg     *config.Config
	lastUse time.Time
}

// sessions caches the sessions by identity, the full SHA-256 of the identity's files, so that an
// access token is reused across calls. Bounded: the least recently used session goes first.
type sessions struct {
	mu    sync.Mutex
	byKey map[string]*session
	max   int
}

// credentialsKey is the full SHA-256 of the files of creds the session is built from.
func credentialsKey(creds *identity.Credentials) string {
	h := sha256.New()
	for _, name := range []string{identity.ClientKeyFile, identity.AgeKeyFile, identity.MachineFile} {
		v := creds.Files[name]
		h.Write([]byte(name + "\x00" + strconv.Itoa(len(v)) + "\x00"))
		h.Write(v)
	}

	return hex.EncodeToString(h.Sum(nil))
}

// get returns the session of creds, built on first use.
func (s *sessions) get(c *Client, creds *identity.Credentials) (*session, error) {
	key := credentialsKey(creds)
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for k, v := range s.byKey {
		if now.Sub(v.lastUse) > sessionIdleTTL {
			delete(s.byKey, k)
		}
	}
	if sess, ok := s.byKey[key]; ok {
		sess.lastUse = now

		return sess, nil
	}
	sess, err := c.newSession(creds)
	if err != nil {
		return nil, err
	}
	if s.byKey == nil {
		s.byKey = map[string]*session{}
	}
	if len(s.byKey) >= s.max {
		var oldest string
		for k, v := range s.byKey {
			if oldest == "" || v.lastUse.Before(s.byKey[oldest].lastUse) {
				oldest = k
			}
		}
		delete(s.byKey, oldest)
	}
	sess.lastUse = time.Now()
	s.byKey[key] = sess

	return sess, nil
}

// forget drops the session of creds: the next call builds it again, from a new token.
func (s *sessions) forget(creds *identity.Credentials) {
	key := credentialsKey(creds)
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.byKey, key)
}

// newSession parses creds, held in memory only, into a session.
func (c *Client) newSession(creds *identity.Credentials) (*session, error) {
	if err := creds.Complete(); err != nil {
		return nil, fmt.Errorf("%w: %w", config.ErrMachineConfig, err)
	}
	var info config.MachineInfo
	if err := json.Unmarshal(creds.Files[identity.MachineFile], &info); err != nil {
		return nil, fmt.Errorf("%w: %s: %w", config.ErrMachineConfig, identity.MachineFile, err)
	}
	// The version retyc-cli accepts (core/config: readMachineJSON).
	if info.Version != 1 {
		return nil, fmt.Errorf("%w: %s has version %d, want 1", config.ErrMachineConfig, identity.MachineFile, info.Version)
	}
	if info.ClientID == "" || info.TokenEndpoint == "" {
		return nil, fmt.Errorf("%w: %s has no client_id or token_endpoint", config.ErrMachineConfig, identity.MachineFile)
	}
	id, err := config.NewMachineIdentity(info.ClientID, info.TokenEndpoint,
		creds.Files[identity.ClientKeyFile], creds.Files[identity.AgeKeyFile])
	if err != nil {
		return nil, err
	}
	id.MachineID, id.OrganizationID = info.MachineID, info.OrganizationID
	src := auth.NewMachineTokenSource(id, &http.Client{
		Timeout: tokenTimeout, Transport: &api.UserAgentTransport{UserAgent: c.opts.UserAgent, Base: c.base},
	})
	cfg := &config.Config{Machine: id}
	cfg.API.BaseURL = c.opts.BaseURL
	cfg.API.Retry.MaxWait, cfg.API.Retry.MaxAttempts = c.opts.RetryMaxWait, c.opts.RetryMaxAttempts

	return &session{id: id, src: src, cfg: cfg, api: c.apiClient(src)}, nil
}

// apiClient returns an API client authenticated by src, or anonymous when src is nil. Every client
// shares c.base: the token is set above it, per client.
func (c *Client) apiClient(src *auth.MachineTokenSource) *api.Client {
	opts := []api.Option{
		api.WithRetry(c.opts.RetryMaxWait, c.opts.RetryMaxAttempts), api.WithBaseTransport(c.base),
	}
	if src == nil {
		return api.New(c.opts.BaseURL, c.opts.UserAgent, nil, c.opts.Insecure, opts...)
	}

	return api.New(c.opts.BaseURL, c.opts.UserAgent, src, c.opts.Insecure, opts...)
}

// baseTransport is the lowest layer of every request, to the API and to the identity provider,
// shared by the sessions (one pool of connections): the library's own, https only unless TLS
// checks are off. It carries no token nor any state of an identity.
func baseTransport(opts Options) http.RoundTripper {
	if opts.Transport != nil {
		return opts.Transport
	}
	t := api.BaseTransport(opts.Insecure)
	// The timeouts of the library's default transport, which WithBaseTransport replaces.
	t.TLSHandshakeTimeout = 15 * time.Second
	t.ResponseHeaderTimeout = 60 * time.Second
	t.IdleConnTimeout = 90 * time.Second
	if opts.Insecure {
		return t
	}

	return api.HTTPSOnly(t)
}
