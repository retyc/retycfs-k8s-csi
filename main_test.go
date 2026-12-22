package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A startup error is one line and exit 1, not klog.Fatal's dump of every goroutine's stack.
func TestStartupErrorExits(t *testing.T) {
	if os.Getenv("RETYCFS_TEST_MAIN") == "1" {
		os.Args = []string{"retycfs-k8s-csi", "--mode=bogus", "--identity-dir=" + t.TempDir()}
		main()

		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestStartupErrorExits$") //nolint:gosec // G204: the test binary
	cmd.Env = append(os.Environ(), "RETYCFS_TEST_MAIN=1")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("exit: %v, want status 1\n%s", err, out)
	}
	if !strings.Contains(string(out), `--mode must be`) || strings.Contains(string(out), "goroutine ") {
		t.Fatalf("output:\n%s", out)
	}
}

// The three components serve retycfs_csi_build_info, the enroller included.
func TestRegistryBuildInfo(t *testing.T) {
	families, err := newRegistry("enroller").Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != "retycfs_csi_build_info" {
			continue
		}
		for _, l := range f.GetMetric()[0].GetLabel() {
			if l.GetName() == "mode" && l.GetValue() == "enroller" {
				return
			}
		}
	}
	t.Fatal("no retycfs_csi_build_info{mode=\"enroller\"}")
}

// The requests to the API server are bounded, but the watches, which the informers keep open.
func TestTimeoutTransport(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush() //nolint:forcetypeassert // httptest's
		time.Sleep(300 * time.Millisecond)
		_, _ = w.Write([]byte("done"))
	}))
	defer srv.Close()
	client := &http.Client{Transport: &timeoutTransport{base: http.DefaultTransport, timeout: 100 * time.Millisecond}}
	get := func(url string) (string, error) {
		resp, err := client.Get(url) //nolint:noctx // the transport bounds it
		if err != nil {
			return "", err
		}
		defer func() { _ = resp.Body.Close() }()
		b, err := io.ReadAll(resp.Body)

		return string(b), err
	}
	if _, err := get(srv.URL + "/api/v1/pods"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("slow request: %v, want a deadline exceeded", err)
	}
	if body, err := get(srv.URL + "/api/v1/pods?watch=true"); err != nil || body != "done" {
		t.Errorf("watch: %q, %v, want no timeout", body, err)
	}
}

// A panic of a CSI call is an Internal error whose message does not carry the panic's value.
func TestRecoverUnary(t *testing.T) {
	info := &grpc.UnaryServerInfo{FullMethod: "/csi.v1.Node/NodeStageVolume"}
	_, err := recoverUnary(context.Background(), nil, info, func(context.Context, any) (any, error) {
		panic("secret detail")
	})
	if st, ok := status.FromError(err); !ok || st.Code() != codes.Internal || strings.Contains(st.Message(), "secret") {
		t.Fatalf("recoverUnary = %v", err)
	}
}

func TestCheckEnrollerOptions(t *testing.T) {
	ok := options{maxEnrollments: 6}
	if err := checkEnrollerOptions(ok); err != nil {
		t.Fatalf("valid options: %v", err)
	}
	for _, n := range []int{0, -1} {
		o := ok
		o.maxEnrollments = n
		if err := checkEnrollerOptions(o); err == nil || !strings.Contains(err.Error(), "--max-enrollments") {
			t.Errorf("--max-enrollments=%d: %v, want a startup error", n, err)
		}
	}
	o := ok
	o.defaultOrg = "0190A7F4-0000-7000-8000-000000000001"
	if err := checkEnrollerOptions(o); err != nil {
		t.Errorf("UUID organization: %v", err)
	}
	o.defaultOrg = "acme"
	if err := checkEnrollerOptions(o); err == nil || !strings.Contains(err.Error(), "--default-organization-id") {
		t.Errorf("--default-organization-id=acme: %v, want a startup error", err)
	}
}

// A plain http API, without RETYC_INSECURE, is refused at startup rather than at each call.
func TestRetycClientRefusesPlainHTTP(t *testing.T) {
	t.Setenv(envAPIBaseURL, "http://api.retyc.example")
	t.Setenv(envInsecure, "")
	if _, err := newRetycClient(); err == nil || !strings.Contains(err.Error(), "plain http") {
		t.Fatalf("newRetycClient = %v, want a startup error", err)
	}
	t.Setenv(envInsecure, "true")
	if _, err := newRetycClient(); err != nil {
		t.Fatalf("http with RETYC_INSECURE: %v", err)
	}
	t.Setenv(envInsecure, "")
	t.Setenv(envAPIBaseURL, "https://api.retyc.example")
	if _, err := newRetycClient(); err != nil {
		t.Fatalf("https: %v", err)
	}
}
