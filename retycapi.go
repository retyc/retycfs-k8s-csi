package main

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"

	"github.com/retyc/retyc-cli/core/diag"

	"github.com/retyc/retycfs-k8s-csi/internal/driver"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient"
)

// The variables of retyc-cli that the controller and the enroller honour, so that the extraEnv of
// the chart keeps its meaning.
const (
	envAPIBaseURL       = "RETYC_API_BASE_URL"
	envInsecure         = "RETYC_INSECURE"
	envRetryMaxWait     = "RETYC_API_RETRY_MAX_WAIT"
	envRetryMaxAttempts = "RETYC_API_RETRY_MAX_ATTEMPTS"
	defaultAPIBaseURL   = "https://api.retyc.com"
	// retycCallTimeout bounds every call to the API but the enrollments.
	retycCallTimeout = 60 * time.Second
	// The bounds retyc-cli accepts for api.retry.* (core/config). A RETYC_API_RETRY_MAX_WAIT past
	// retycCallTimeout only acts on the enrollments, which no timeout bounds: the other calls give
	// up at the timeout, waiting or not.
	maxRetryAttempts = 100
	maxRetryMaxWait  = 10 * time.Minute
)

// insecureFromEnv reports whether RETYC_INSECURE is true: the TLS checks of the Retyc API are skipped,
// as retyc-cli does.
func insecureFromEnv() bool {
	v, _ := strconv.ParseBool(os.Getenv(envInsecure))
	if v {
		klog.Warning(envInsecure + ": TLS certificates of the Retyc API are not checked")
	}

	return v
}

// newRetycClient returns the client of the Retyc API configured from the environment.
func newRetycClient() (*retycclient.Client, error) {
	opts := retycclient.Options{
		BaseURL:   defaultAPIBaseURL,
		UserAgent: retycclient.UserAgent(driver.DriverVersion),
		Insecure:  insecureFromEnv(),
		Timeout:   retycCallTimeout,
	}
	if v := os.Getenv(envAPIBaseURL); v != "" {
		opts.BaseURL = v
	}
	// Plain HTTP is only sent with RETYC_INSECURE: refused here rather than at each call
	// (ErrPlainHTTP).
	if u, err := url.Parse(opts.BaseURL); err == nil && u.Scheme == "http" && !opts.Insecure {
		return nil, fmt.Errorf("%s %q: plain http is only allowed with %s=true", envAPIBaseURL, opts.BaseURL, envInsecure)
	}
	if v := os.Getenv(envRetryMaxWait); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < time.Second || d > maxRetryMaxWait {
			return nil, fmt.Errorf("%s must be between 1s and %s, with a unit (e.g. 30s), got %q",
				envRetryMaxWait, maxRetryMaxWait, v)
		}
		opts.RetryMaxWait = d
	}
	if v := os.Getenv(envRetryMaxAttempts); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxRetryAttempts {
			return nil, fmt.Errorf("%s must be between 1 and %d, got %q", envRetryMaxAttempts, maxRetryAttempts, v)
		}
		opts.RetryMaxAttempts = n
	}
	klog.Infof("Retyc API %s, %s", opts.BaseURL, opts.UserAgent)
	// The library's warnings (a rekey that failed, a space without organization key) go to the
	// driver's log rather than to a bare stderr.
	diag.SetOutput(klogWriter{})

	return retycclient.New(opts)
}

// recoverUnary turns a panic of a CSI call into an Internal error: the Retyc library runs in the
// driver's process, which a panic would otherwise end, every volume's call with it.
func recoverUnary(
	ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler,
) (resp any, err error) {
	defer func() {
		if r := recover(); r != nil {
			klog.Errorf("%s panicked: %v\n%s", info.FullMethod, r, debug.Stack())
			// The detail stays in the log: the status ends up in the Events of the claims and pods,
			// which their namespace's users read.
			err = status.Errorf(codes.Internal, "%s: internal error, see the driver's log", info.FullMethod)
		}
	}()

	return handler(ctx, req)
}

// klogWriter writes each line it is given as a klog warning.
type klogWriter struct{}

func (klogWriter) Write(p []byte) (int, error) {
	for _, line := range strings.Split(strings.TrimRight(string(p), "\n"), "\n") {
		if line != "" {
			klog.Warning("retyc: " + line)
		}
	}

	return len(p), nil
}
