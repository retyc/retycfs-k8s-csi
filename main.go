// Command retycfs-k8s-csi is the entrypoint for the CSI Controller plugin (--mode=controller), the
// CSI Node plugin (--mode=node), the enroller of the machine accounts (--mode=enroller) and the
// administration web interface (--mode=web) of the RetycFS CSI driver. See doc/architecture.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog/v2"

	"github.com/retyc/retyc-cli/core/service"

	"github.com/retyc/retycfs-k8s-csi/internal/driver"
	"github.com/retyc/retycfs-k8s-csi/internal/enroller"
	"github.com/retyc/retycfs-k8s-csi/internal/health"
	"github.com/retyc/retycfs-k8s-csi/internal/identity"
	"github.com/retyc/retycfs-k8s-csi/internal/mount"
	"github.com/retyc/retycfs-k8s-csi/internal/mountpod"
	"github.com/retyc/retycfs-k8s-csi/internal/web"
)

func main() {
	var (
		mode     = flag.String("mode", "", "plugin mode: controller | node | enroller | web")
		endpoint = flag.String("endpoint", "unix:///csi/csi.sock", "CSI gRPC endpoint")
		nodeID   = flag.String("node-id", "",
			"Kubernetes name of the node, reported by NodeGetInfo (node mode only, default: $NODE_ID, $NODE_NAME)")
		mountConfig = flag.String("mount-config", "/etc/retycfs-csi/mount.json",
			"JSON configuration of the mount pods: image, resources, drain timeout... (node mode only)")
		namespace = flag.String("namespace", "",
			"the driver's namespace, of the mount pods and of the identities' Secrets (node, enroller and web "+
				"modes, default: $POD_NAMESPACE)")
		httpEndpoint = flag.String("http-endpoint", ":9808",
			"address for the /healthz (liveness), /readyz (readiness) and /metrics HTTP endpoints; empty disables them")
		identityDir = flag.String("identity-dir", driver.DefaultIdentityDir,
			"directory of the driver's default identity (its machine account Secret, mounted), read at each use")
		defaultOrg = flag.String("default-organization-id", "",
			"Retyc organization of the RetycIdentities without spec.organizationID (enroller mode only)")
		clusterName = flag.String("cluster-name", enroller.DefaultClusterName,
			"prefix of the machines' default display name, \"<cluster name>/<namespace>\" (enroller mode only)")
		maxEnrollments = flag.Int("max-enrollments", enroller.DefaultMaxEnrollments,
			"enrollment requests awaiting approval that the enroller polls the Retyc API for at once, "+
				"each one until it is answered or expires; the others wait (enroller mode only, at least 1)")
		enableSnapshots = flag.Bool("enable-snapshots", false,
			"experimental: snapshots of volumes, and volumes restored from one (controller and web modes)")
		webListen = flag.String("web-listen", ":8080",
			"address of the web interface, with its /healthz and /readyz (web mode only)")
		webAllowedHosts = flag.String("web-allowed-hosts", strings.Join(web.DefaultAllowedHosts, ","),
			"comma-separated host names the web interface answers on, \"*.example.com\" for subdomains, \"*\" "+
				"for any; the others are refused, against DNS rebinding (web mode only)")
	)
	klog.InitFlags(nil)
	flag.Parse()

	opts := options{
		mode: *mode, endpoint: *endpoint, nodeID: *nodeID,
		mountConfig: *mountConfig, namespace: *namespace, httpEndpoint: *httpEndpoint,
		identityDir: *identityDir, defaultOrg: *defaultOrg, clusterName: *clusterName,
		maxEnrollments: *maxEnrollments, snapshots: *enableSnapshots, webListen: *webListen,
		webAllowedHosts: splitList(*webAllowedHosts),
	}
	if err := run(opts); err != nil {
		// Not klog.Fatal: it dumps the stacks of every goroutine, which buries a configuration error.
		klog.Error(err)
		klog.Flush()
		os.Exit(1)
	}
}

type options struct {
	mode, endpoint, nodeID, mountConfig, namespace, httpEndpoint, identityDir string
	defaultOrg, clusterName, webListen                                        string
	maxEnrollments                                                            int
	snapshots                                                                 bool
	webAllowedHosts                                                           []string
}

// splitList splits a comma-separated flag, without its blank items.
func splitList(v string) []string {
	var out []string
	for item := range strings.SplitSeq(v, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}

	return out
}

// defaultIdentity reads the default identity from dir and fails unless it is complete.
func defaultIdentity(dir string) (*identity.Credentials, error) {
	creds, err := identity.FromDir(dir)
	if err != nil {
		return nil, err
	}
	if err := creds.Complete(); err != nil {
		return nil, fmt.Errorf("default identity in %s: %w", dir, err)
	}

	return creds, nil
}

func run(o options) error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	switch o.mode {
	case "enroller":
		return runEnroller(ctx, o)
	case "web":
		return runWeb(ctx, o)
	}

	server := grpc.NewServer(grpc.ChainUnaryInterceptor(recoverUnary))
	// Node mode only: the reconciliation of the mount pods with the mounts.
	var (
		recoverPods func(context.Context)
		watchPods   func(context.Context, time.Duration)
	)
	registry := newRegistry(o.mode)
	// The cluster-wide default identity is the driver's Secret mounted in o.identityDir, read at
	// each use: it may be absent or awaiting approval at start. Tenants' identities arrive per
	// request through CSI secrets.
	if _, err := defaultIdentity(o.identityDir); err != nil {
		klog.Infof("%v: only StorageClasses with secret parameters work until it is complete", err)
	}

	switch o.mode {
	case "controller":
		retyc, err := newRetycClient()
		if err != nil {
			return err
		}
		kube, _, err := inClusterClients()
		if err != nil {
			return err
		}
		events, flushEvents := eventRecorder(kube, driver.DriverName+"-controller", "")
		controller := &driver.ControllerServer{
			Retyc: retyc, IdentityDir: o.identityDir, Kube: kube, Events: events, Snapshots: o.snapshots,
		}
		csi.RegisterControllerServer(server, controller)
		// After the gRPC server stops: the initial members being added, then their Events.
		defer flushEvents()
		defer controller.Wait()
	case "node":
		node, flushEvents, err := nodeServer(o)
		if err != nil {
			return err
		}
		// After the gRPC server stops: the Events of its last calls.
		defer flushEvents()
		registry.MustRegister(node.Metrics.Collectors()...)
		recoverPods, watchPods = node.Recover, node.Watch
		// /readyz depends on no mount pod: the node plugin serves even when a volume cannot mount.
		csi.RegisterNodeServer(server, node)
	default:
		return fmt.Errorf("--mode must be \"controller\", \"node\", \"enroller\" or \"web\", got %q", o.mode)
	}
	csi.RegisterIdentityServer(server, &driver.IdentityServer{})

	if o.httpEndpoint != "" {
		// The endpoint listens on the pod IP for kubelet's probes: bound concurrent scrapes.
		metrics := promhttp.HandlerFor(registry, promhttp.HandlerOpts{
			ErrorHandling:       promhttp.ContinueOnError,
			ErrorLog:            klogPrinter{},
			MaxRequestsInFlight: 2,
		})
		go func() {
			if err := health.ListenAndServe(ctx, o.httpEndpoint, health.Handler(metrics)); err != nil {
				klog.Errorf("HTTP endpoints: %v", err)
			}
		}()
	}

	// Before the CSI socket, so that kubelet's first calls find the mounts repaired; bounded, since
	// it only matters for volumes whose mount pod died while the node plugin was down.
	if recoverPods != nil {
		recoverCtx, cancelRecover := context.WithTimeout(ctx, time.Minute)
		recoverPods(recoverCtx)
		cancelRecover()
		go watchPods(ctx, driver.RecoverInterval)
	}

	listener, err := listen(o.endpoint)
	if err != nil {
		return err
	}

	go func() {
		<-ctx.Done()
		klog.Info("shutting down gRPC server")
		server.GracefulStop()
	}()

	klog.Infof("%s plugin listening on %s", o.mode, o.endpoint)

	return server.Serve(listener)
}

// nodeServer builds the node plugin: its mount pods manager from --mount-config, the node name and
// the driver namespace from the downward API. The function returned flushes its Events.
func nodeServer(o options) (*driver.NodeServer, func(), error) {
	nodeID := o.nodeID
	for _, v := range []string{"NODE_ID", "NODE_NAME"} { // the downward API's spec.nodeName
		if nodeID == "" {
			nodeID = os.Getenv(v)
		}
	}
	if nodeID == "" {
		hostname, err := os.Hostname()
		if err != nil {
			return nil, nil, fmt.Errorf("determining node ID: %w", err)
		}
		nodeID = hostname
	}
	namespace, err := driverNamespace(o)
	if err != nil {
		return nil, nil, err
	}
	cfg, cache, err := mountpod.LoadConfig(o.mountConfig)
	if err != nil {
		return nil, nil, err
	}
	cfg.Namespace = namespace
	// From a Secret, since a Redis URL usually holds a password.
	if url := os.Getenv("RETYC_CACHE_REDIS_URL"); url != "" {
		cache.RedisURL = url
	}
	kube, dyn, err := inClusterClients()
	if err != nil {
		return nil, nil, err
	}
	pods := mountpod.New(kube, cfg)
	events, flushEvents := eventRecorder(kube, driver.DriverName+"-node", nodeID)
	node := &driver.NodeServer{
		NodeID:      nodeID,
		Mounter:     mount.New(),
		Pods:        pods,
		Kube:        kube,
		Dynamic:     dyn,
		Events:      events,
		IdentityDir: o.identityDir,
		Cache:       cache,
		Metrics:     driver.NewNodeMetrics(),
	}
	pods.Prepare = node.Prepare
	pods.MountAnswers = node.MountAnswers
	pods.MachineAccepted = node.MachineAccepted
	klog.Infof("node %s: mount pods in namespace %s, image %s", nodeID, namespace, pods.Config().Image)

	return node, flushEvents, nil
}

// driverNamespace is --namespace, or the pod's from the downward API.
func driverNamespace(o options) (string, error) {
	namespace := o.namespace
	if namespace == "" {
		namespace = os.Getenv("POD_NAMESPACE")
	}
	if namespace == "" {
		return "", errors.New("the driver namespace is unknown: set --namespace or $POD_NAMESPACE")
	}

	return namespace, nil
}

// runEnroller runs the enroller of the RetycIdentities until ctx is done, with /healthz and
// /metrics. A single replica: it has no leader election.
func runEnroller(ctx context.Context, o options) error {
	if err := checkEnrollerOptions(o); err != nil {
		return err
	}
	namespace, err := driverNamespace(o)
	if err != nil {
		return err
	}
	kube, dyn, err := inClusterClients()
	if err != nil {
		return err
	}
	retyc, err := newRetycClient()
	if err != nil {
		return err
	}
	events, flushEvents := eventRecorder(kube, driver.DriverName+"-enroller", "")
	defer flushEvents()
	e := &enroller.Enroller{
		Kube: kube, Dynamic: dyn, Retyc: retyc,
		Auth: func(ctx context.Context, creds *identity.Credentials) error {
			return retyc.WithIdentity(creds).AuthStatusCheck(ctx)
		},
		Events:                events,
		Namespace:             namespace,
		DefaultOrganizationID: o.defaultOrg,
		ClusterName:           o.clusterName,
		MaxEnrollments:        o.maxEnrollments,
	}
	if o.httpEndpoint != "" {
		metrics := promhttp.HandlerFor(newRegistry(o.mode),
			promhttp.HandlerOpts{ErrorLog: klogPrinter{}, MaxRequestsInFlight: 2})
		go func() {
			if err := health.ListenAndServe(ctx, o.httpEndpoint, health.Handler(metrics)); err != nil {
				klog.Errorf("HTTP endpoints: %v", err)
			}
		}()
	}
	klog.Infof("enroller: namespace %s, default organization %q, cluster name %q", namespace, o.defaultOrg,
		o.clusterName)

	return e.Run(ctx)
}

// runWeb serves the web interface on --web-listen until ctx is done. Several replicas may run: it
// keeps no state.
func runWeb(ctx context.Context, o options) error {
	namespace, err := driverNamespace(o)
	if err != nil {
		return err
	}
	kube, dyn, err := inClusterClients()
	if err != nil {
		return err
	}
	retyc, err := newRetycClient()
	if err != nil {
		return err
	}
	s := &web.Server{
		Kube: kube, Dynamic: dyn, Retyc: retyc, Namespace: namespace, IdentityDir: o.identityDir, Snapshots: o.snapshots,
		AllowedHosts: o.webAllowedHosts,
	}
	if len(s.AllowedHosts) == 0 {
		return errors.New("--web-allowed-hosts is empty: give the interface's host names, or \"*\" for any")
	}

	return s.Run(ctx, o.webListen)
}

// newRegistry returns the metrics every component serves: the Go runtime's, the process's and
// retycfs_csi_build_info, labeled with the plugin mode.
func newRegistry(mode string) *prometheus.Registry {
	registry := prometheus.NewRegistry()
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name:        "retycfs_csi_build_info",
			Help:        "Constant 1, labeled with the driver version and the plugin mode.",
			ConstLabels: prometheus.Labels{"version": driver.DriverVersion, "mode": mode},
		}, func() float64 { return 1 }),
	)

	return registry
}

// checkEnrollerOptions refuses the enroller's flags that would otherwise be replaced in silence or
// fail every enrollment.
func checkEnrollerOptions(o options) error {
	if o.maxEnrollments < 1 {
		return fmt.Errorf("--max-enrollments must be at least 1, got %d", o.maxEnrollments)
	}
	// Otherwise every RetycIdentity without spec.organizationID would be Rejected, one by one.
	if o.defaultOrg != "" && !service.IsUUID(o.defaultOrg) {
		return fmt.Errorf("--default-organization-id must be an organization UUID, got %q", o.defaultOrg)
	}

	return nil
}

// eventRecorder records events as component (on host, "" for none) through the API server.
// The returned function stops the broadcaster once the Events already queued are handed over.
func eventRecorder(kube kubernetes.Interface, component, host string) (record.EventRecorder, func()) {
	broadcaster := record.NewBroadcaster()
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: kube.CoreV1().Events("")})

	return broadcaster.NewRecorder(scheme.Scheme, corev1.EventSource{Component: component, Host: host}),
		broadcaster.Shutdown
}

// kubeRequestTimeout bounds a request to the API server, but a watch.
const kubeRequestTimeout = 30 * time.Second

// inClusterClients builds the Kubernetes clients of a component from the pod's service account:
// the controller reads the claims and StorageClasses it provisions volumes for, the node plugin
// the claims it stages and the mount pods it manages, the enroller the RetycIdentities and their
// Secrets. Every request but a watch is bounded by kubeRequestTimeout (see timeoutTransport).
func inClusterClients() (kubernetes.Interface, dynamic.Interface, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, nil, fmt.Errorf("loading the in-cluster Kubernetes config: %w", err)
	}
	config.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return &timeoutTransport{base: rt, timeout: kubeRequestTimeout}
	})
	kube, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, nil, fmt.Errorf("creating the Kubernetes client: %w", err)
	}
	dyn, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, nil, fmt.Errorf("creating the dynamic Kubernetes client: %w", err)
	}

	return kube, dyn, nil
}

// timeoutTransport bounds each request but a watch by timeout, its body read included. Not
// rest.Config.Timeout: client-go makes it the http.Client's timeout, which cuts the informers'
// watches too, every timeout, each one then listed or watched again.
type timeoutTransport struct {
	base    http.RoundTripper
	timeout time.Duration
}

func (t *timeoutTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if w := req.URL.Query().Get("watch"); w == "true" || w == "1" {
		return t.base.RoundTrip(req)
	}
	ctx, cancel := context.WithTimeout(req.Context(), t.timeout)
	resp, err := t.base.RoundTrip(req.WithContext(ctx))
	if err != nil {
		cancel()

		return nil, err
	}
	resp.Body = &cancelOnClose{ReadCloser: resp.Body, cancel: cancel}

	return resp, nil
}

// cancelOnClose ends the context of a request once its response body is closed.
type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()

	return err
}

// klogPrinter logs the errors promhttp continues past (a family dropped as inconsistent) as warnings.
type klogPrinter struct{}

func (klogPrinter) Println(v ...any) { klog.Warning(v...) }

// listen parses a unix:// CSI endpoint and removes any stale socket file before binding.
func listen(endpoint string) (net.Listener, error) {
	addr, ok := strings.CutPrefix(endpoint, "unix://")
	if !ok {
		return nil, fmt.Errorf("unsupported endpoint scheme %q: only unix:// is supported", endpoint)
	}

	if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("removing stale socket %s: %w", addr, err)
	}

	listener, err := net.Listen("unix", addr)
	if err != nil {
		return nil, fmt.Errorf("listening on %s: %w", addr, err)
	}

	return listener, nil
}
