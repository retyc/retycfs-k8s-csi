// Package health serves the HTTP liveness/readiness endpoints of the driver, and its /metrics.
//
// /healthz and /readyz both answer 200 as soon as the process serves HTTP; neither runs a check.
// /healthz backs the kubelet livenessProbe, and a failure there restarts the container, so it
// must never trip on a transient condition. /readyz backs the readinessProbe; it depends on
// nothing mode-specific (the identities show on their RetycIdentity, so that `helm install
// --wait` never waits for an approval).
package health

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"k8s.io/klog/v2"
)

// Handler returns the HTTP mux serving /healthz, /readyz and, when metrics is not nil, /metrics.
func Handler(metrics http.Handler) http.Handler {
	mux := http.NewServeMux()
	if metrics != nil {
		mux.Handle("/metrics", metrics)
	}
	ok := func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, "ok")
	}
	mux.HandleFunc("/healthz", ok)
	mux.HandleFunc("/readyz", ok)

	return mux
}

// ListenAndServe serves handler on addr until ctx is done, then shuts down gracefully.
func ListenAndServe(ctx context.Context, addr string, handler http.Handler) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listening on %s: %w", addr, err)
	}
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	klog.Infof("HTTP endpoints listening on %s (/healthz, /readyz, /metrics)", listener.Addr())
	if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	return nil
}
