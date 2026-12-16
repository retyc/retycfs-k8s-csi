// Package web serves the driver's administration interface (--mode=web): the static pages
// embedded from static/ and the JSON API they call under /api/. It shows the identities of the
// driver (the cluster-wide one and the tenants'), the storage spaces each one sees crossed with the
// PersistentVolumes of the driver, their members and their snapshots, and deletes a storage space
// or a snapshot that no Kubernetes object uses.
//
// It has no authentication of its own: whoever reaches it acts with every identity of the driver,
// so the cluster's administrator restricts it (Ingress, Gateway, NetworkPolicy). The mutating
// requests are guarded against cross-site requests (see guard), and no key nor token ever leaves
// the process: the identities' files are only handed to the Retyc client.
package web

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"

	"github.com/retyc/retycfs-k8s-csi/internal/driver"
	"github.com/retyc/retycfs-k8s-csi/internal/health"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient"
)

//go:embed static
var staticFiles embed.FS

// DefaultIdentityTimeout bounds the Retyc calls of one identity in a listing.
const DefaultIdentityTimeout = 20 * time.Second

// maxBodyBytes bounds the body of a request.
const maxBodyBytes = 64 << 10

// headerCSRF must be "1" on every mutating request: a cross-site form cannot set it, and a
// cross-site fetch that sets it needs a CORS preflight, which the server never grants.
const headerCSRF = "X-Retycfs-Web"

// contentSecurityPolicy allows the page's own scripts, styles and images only.
const contentSecurityPolicy = "default-src 'self'; img-src 'self' data:; style-src 'self'; script-src 'self'; " +
	"frame-ancestors 'none'; base-uri 'none'; form-action 'none'"

// Server is the web interface. Kube reads the identities' Secrets (in Namespace), the PVs and,
// through Dynamic, the RetycIdentities and the VolumeSnapshotContents.
type Server struct {
	Kube    kubernetes.Interface
	Dynamic dynamic.Interface
	// Retyc is the client of the Retyc API, without an identity: each request picks one.
	Retyc *retycclient.Client
	// Namespace is the driver's: that of the identities' Secrets and of the cluster-wide
	// RetycIdentity.
	Namespace string
	// IdentityDir is where the cluster-wide identity is read when the Secret retycfs-identity is
	// not found (a Secret mounted by hand).
	IdentityDir string
	// Snapshots enables the snapshot routes (--enable-snapshots).
	Snapshots bool
	// IdentityTimeout bounds the Retyc calls of one identity in a listing; zero means
	// DefaultIdentityTimeout.
	IdentityTimeout time.Duration
	// AllowedHosts are the host names the interface answers on (the Host header, without its
	// port): an exact name, or "*.example.com" for its subdomains. Any other is refused, which a
	// page that rebinds its own name to the interface's address (DNS rebinding) cannot pass. "*"
	// allows every host. The probes are exempt: kubelet calls them on the pod's IP.
	AllowedHosts []string

	// listings bounds the volume listings served at once: each one calls Retyc for every identity.
	listings chan struct{}

	// webURL caches the Retyc web application's URL once known (see machinesURL).
	webURLMu sync.Mutex
	webURL   string
}

// DefaultAllowedHosts are the hosts of a port-forward.
var DefaultAllowedHosts = []string{"localhost", "127.0.0.1", "::1"}

// maxConcurrentListings bounds the volume listings served at once.
const maxConcurrentListings = 2

// Handler returns the HTTP handler of the interface: /healthz, /readyz, the API and the pages.
func (s *Server) Handler() http.Handler {
	s.listings = make(chan struct{}, maxConcurrentListings)
	probes := health.Handler(nil)
	mux := http.NewServeMux()

	mux.HandleFunc("GET /api/info", s.info)
	mux.HandleFunc("GET /api/identities", s.listIdentities)
	mux.HandleFunc("GET /api/volumes", s.listVolumes)
	mux.HandleFunc("DELETE /api/identities/{id}/spaces/{spaceID}", guard(s.deleteSpace))
	mux.HandleFunc("GET /api/identities/{id}/spaces/{spaceID}/members", s.listMembers)
	mux.HandleFunc("POST /api/identities/{id}/spaces/{spaceID}/members", guard(s.addMember))
	mux.HandleFunc("DELETE /api/identities/{id}/spaces/{spaceID}/members/{userID}", guard(s.removeMember))
	mux.HandleFunc("GET /api/identities/{id}/spaces/{spaceID}/snapshots", s.listSnapshots)
	mux.HandleFunc("POST /api/identities/{id}/spaces/{spaceID}/snapshots", guard(s.createSnapshot))
	mux.HandleFunc("GET /api/snapshots", s.listAllSnapshots)
	mux.HandleFunc("DELETE /api/identities/{id}/snapshots/{snapshotID}", guard(s.deleteSnapshot))
	mux.HandleFunc("/api/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, "no such API route")
	})

	static, err := fs.Sub(staticFiles, "static")
	if err != nil {
		panic(err) // the embedded tree always holds static/
	}
	files := http.FileServerFS(static)
	// Not "GET /": it would conflict with "/api/".
	mux.Handle("/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

			return
		}
		w.Header().Set("Cache-Control", "no-cache")
		files.ServeHTTP(w, r)
	}))

	root := http.NewServeMux()
	root.Handle("GET /healthz", probes)
	root.Handle("GET /readyz", probes)
	root.Handle("/", s.hostGuard(mux))

	return securityHeaders(root)
}

// Run serves the interface on addr until ctx is done, then shuts down gracefully.
func (s *Server) Run(ctx context.Context, addr string) error {
	klog.Infof("web interface: namespace %s, snapshots %t, hosts %s", s.Namespace, s.Snapshots,
		strings.Join(s.AllowedHosts, ", "))
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listening on %s: %w", addr, err)
	}
	// A listing calls Retyc for every identity, a few at once, each bounded by the identity timeout.
	srv := &http.Server{
		Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second,
		WriteTimeout: 2 * time.Minute, IdleTimeout: 2 * time.Minute,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	klog.Infof("web interface listening on %s", listener.Addr())
	if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	return nil
}

// hostGuard refuses, with 403, a request on a host that is not allowed (see AllowedHosts), and an
// API request that the browser says another site sent (Sec-Fetch-Site), even a read: the API
// answers the identities and the volumes of the whole cluster.
func (s *Server) hostGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !hostAllowed(s.AllowedHosts, r.Host) {
			writeError(w, http.StatusForbidden, "host not allowed: add it to the allowed hosts of the web interface")

			return
		}
		if strings.HasPrefix(r.URL.Path, "/api/") {
			switch r.Header.Get("Sec-Fetch-Site") {
			case "", "same-origin", "none":
			default:
				writeError(w, http.StatusForbidden, "cross-site request refused")

				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// hostAllowed reports whether the Host header hostPort names one of allowed.
func hostAllowed(allowed []string, hostPort string) bool {
	host := hostPort
	if h, _, err := net.SplitHostPort(hostPort); err == nil {
		host = h
	}
	host = strings.ToLower(strings.TrimSuffix(strings.Trim(host, "[]"), "."))
	for _, a := range allowed {
		a = strings.ToLower(strings.Trim(a, "[]"))
		switch {
		case a == "*", a == host:
			return true
		case strings.HasPrefix(a, "*.") && strings.HasSuffix(host, a[1:]) && len(host) > len(a)-1:
			return true
		}
	}

	return false
}

// machinesPath is the page of the Retyc web application listing the machines of the organization.
const machinesPath = "dashboard/organization/machines"

// info is GET /api/info. machinesURL is the machines page of the Retyc web application, empty when
// the API does not tell where the application is.
func (s *Server) info(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"version": driver.DriverVersion, "driver": driver.DriverName, "snapshots": s.Snapshots,
		"machinesURL": s.machinesURL(r.Context()),
	})
}

// machinesURL is the machines page of the Retyc web application, the application's URL asked of
// the API once. A failure is logged and not cached: the next call asks again.
func (s *Server) machinesURL(ctx context.Context) string {
	s.webURLMu.Lock()
	defer s.webURLMu.Unlock()
	if s.webURL == "" {
		u, err := s.Retyc.WebURL(ctx)
		if err != nil {
			klog.V(2).InfoS("Retyc web application unknown", "err", err)

			return ""
		}
		s.webURL = u
	}

	return s.webURL + machinesPath
}

// securityHeaders sets the headers every response carries.
func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", contentSecurityPolicy)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("X-Frame-Options", "DENY")
		next.ServeHTTP(w, r)
	})
}

// guard refuses, with 403, a mutating request that a cross-site page could have sent: one without
// the X-Retycfs-Web header, a POST whose body is not JSON, or one whose Origin is another host.
func guard(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(headerCSRF) != "1" {
			writeError(w, http.StatusForbidden, "missing the "+headerCSRF+" header")

			return
		}
		if r.Method == http.MethodPost {
			ct := strings.TrimSpace(strings.Split(r.Header.Get("Content-Type"), ";")[0])
			if !strings.EqualFold(ct, "application/json") {
				writeError(w, http.StatusForbidden, "the request body must be application/json")

				return
			}
		}
		if origin := r.Header.Get("Origin"); origin != "" {
			u, err := url.Parse(origin)
			if err != nil || !strings.EqualFold(u.Host, r.Host) {
				writeError(w, http.StatusForbidden, "cross-origin request refused")

				return
			}
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
		next(w, r)
	}
}

// audit logs a mutating action and its outcome (err nil: done), with the client's addresses. It
// never logs a request body.
func audit(r *http.Request, action, identityID, resource string, err error) {
	client := r.RemoteAddr
	if host, _, splitErr := net.SplitHostPort(client); splitErr == nil {
		client = host
	}
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		client += " (X-Forwarded-For " + xff + ")"
	}
	if err != nil {
		klog.Warningf("web: %s identity=%s %s from %s failed: %v", action, identityID, resource, client, err)

		return
	}
	klog.Infof("web: %s identity=%s %s from %s", action, identityID, resource, client)
}

// apiError is an error answered with its HTTP status.
type apiError struct {
	status int
	msg    string
}

func (e *apiError) Error() string { return e.msg }

func errorf(status int, msg string) error { return &apiError{status: status, msg: msg} }

// retycStatus maps an error of the Retyc API to an HTTP status: 502 but for the refusals that say
// something of the request.
func retycStatus(err error) int {
	var e *retycclient.Error
	switch {
	case retycclient.IsNotFound(err):
		return http.StatusNotFound
	case retycclient.IsValidation(err):
		return http.StatusBadRequest
	case retycclient.IsForbidden(err):
		return http.StatusForbidden
	case retycclient.IsSnapshotRestoring(err), retycclient.IsSnapshotNameTaken(err), retycclient.IsSnapshotsLimit(err),
		retycclient.IsSnapshotsUnavailable(err), errors.As(err, &e) && e.Kind == retycclient.KindConflict:
		return http.StatusConflict
	}

	return http.StatusBadGateway
}

// fail answers err: an apiError with its status, an error of the Retyc API by retycStatus, any
// other with 500.
func fail(w http.ResponseWriter, err error) {
	var ae *apiError
	if errors.As(err, &ae) {
		writeError(w, ae.status, ae.msg)

		return
	}
	var re *retycclient.Error
	if errors.As(err, &re) {
		writeError(w, retycStatus(err), err.Error())

		return
	}
	writeError(w, http.StatusInternalServerError, err.Error())
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		klog.V(4).Infof("web: writing a response: %v", err)
	}
}

// rfc3339 formats t, "" for the zero time.
func rfc3339(t time.Time) string {
	if t.IsZero() {
		return ""
	}

	return t.UTC().Format(time.RFC3339)
}
