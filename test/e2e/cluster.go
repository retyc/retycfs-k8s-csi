//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

// Cluster is the test cluster of doc/testing.md: k3s in Incus VMs whose names are the node names.
// The test talks to the Kubernetes API from the host (the server's address, port 6443) with the
// kubeconfig of k3s, read from the server and never written to disk; it runs kubectl exec and the
// node-level commands (pkill, findmnt, ls) through `incus exec`, as root in the VMs.
type Cluster struct {
	Kube       kubernetes.Interface
	Server     string // VM and node name of the k3s server
	Agent      string // VM and node name of the agent; empty in single mode
	DriverNS   string // namespace of the chart
	KubeletDir string
	SpoolDir   string
}

// Settings, from the environment (all optional): E2E_SERVER, E2E_AGENT ("" for a single-node
// cluster), E2E_API_SERVER (https://192.168.57.10:6443), E2E_DRIVER_NAMESPACE.
func connect(ctx context.Context) (*Cluster, error) {
	c := &Cluster{
		Server:     env("E2E_SERVER", "retycfs-csi"),
		Agent:      env("E2E_AGENT", "retycfs-csi-agent"),
		DriverNS:   env("E2E_DRIVER_NAMESPACE", "retycfs-system"),
		KubeletDir: "/var/lib/kubelet",
		SpoolDir:   "/var/lib/retycfs-csi/spool",
	}
	raw, err := c.incus(ctx, c.Server, nil, "cat", "/etc/rancher/k3s/k3s.yaml")
	if err != nil {
		return nil, fmt.Errorf("reading the kubeconfig of k3s in %s: %w", c.Server, err)
	}
	cfg, err := clientcmd.RESTConfigFromKubeConfig([]byte(raw))
	if err != nil {
		return nil, err
	}
	cfg.Host = env("E2E_API_SERVER", "https://192.168.57.10:6443")
	cfg.QPS, cfg.Burst = 20, 40
	if c.Kube, err = kubernetes.NewForConfig(cfg); err != nil {
		return nil, err
	}

	return c, nil
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}

	return def
}

// Nodes are the nodes the scenarios spread their pods over: the server, then the agent if any.
func (c *Cluster) Nodes() []string {
	if c.Agent == "" {
		return []string{c.Server}
	}

	return []string{c.Server, c.Agent}
}

// OtherNode is the node a reader runs on to see a writer's files through another mount: the
// agent, or the server itself in single mode.
func (c *Cluster) OtherNode() string {
	if c.Agent == "" {
		return c.Server
	}

	return c.Agent
}

// incus runs a command as root in a VM and returns its stdout; the error carries stderr.
func (c *Cluster) incus(ctx context.Context, vm string, stdin io.Reader, args ...string) (string, error) {
	full := append([]string{"exec", vm, "--mode", "non-interactive", "--"}, args...)
	cmd := exec.CommandContext(ctx, "incus", full...) //nolint:gosec // the test's own commands
	var stdout, stderr bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("incus exec %s -- %s: %w: %s", vm, strings.Join(args, " "), err,
			strings.TrimSpace(stderr.String()))
	}

	return stdout.String(), nil
}

// NodeShell runs a shell script as root on a node.
func (c *Cluster) NodeShell(ctx context.Context, node, script string) (string, error) {
	return c.incus(ctx, node, nil, "sh", "-c", script)
}

// Kubectl runs kubectl in the server.
func (c *Cluster) Kubectl(ctx context.Context, stdin io.Reader, args ...string) (string, error) {
	full := append([]string{"env", "KUBECONFIG=/etc/rancher/k3s/k3s.yaml", "kubectl"}, args...)

	return c.incus(ctx, c.Server, stdin, full...)
}

// Exec runs a command in a pod's first container.
func (c *Cluster) Exec(ctx context.Context, ns, pod string, stdin io.Reader, cmd ...string) (string, error) {
	args := []string{"exec", "-n", ns, pod}
	if stdin != nil {
		args = append(args, "-i")
	}

	return c.Kubectl(ctx, stdin, append(append(args, "--"), cmd...)...)
}

// Sh runs a shell script in a pod.
func (c *Cluster) Sh(ctx context.Context, ns, pod, script string) (string, error) {
	return c.Exec(ctx, ns, pod, nil, "sh", "-c", script)
}

// MountPodName is the name of the mount pod of a volume on a node (internal/mountpod.Name).
func MountPodName(node, volumeHandle string) string {
	sum := sha256.Sum256([]byte(node + "\x00" + volumeHandle))

	return "retycfs-mount-" + hex.EncodeToString(sum[:])[:16]
}

// StagingDir is the directory kubelet stages a volume in, on a node: globalmount and vol_data.json.
func (c *Cluster) StagingDir(volumeHandle string) string {
	sum := sha256.Sum256([]byte(volumeHandle))

	return c.KubeletDir + "/plugins/kubernetes.io/csi/csi.retycfs.com/" + hex.EncodeToString(sum[:])
}

// RetycSpaceIDs lists the storage spaces the cluster-wide identity sees in Retyc. The controller
// holds no retyc binary any more (it links the library): an ephemeral pod runs the image of the
// mount pods (the chart's mount.image, read from the mount-config ConfigMap) on the identity's
// Secret, the one the controller mounts, and reaches the API as they do (their extraEnv and
// hostAliases). Root, so that the Secret's files (0400) are readable.
func (c *Cluster) RetycSpaceIDs(ctx context.Context) (map[string]bool, error) {
	secret, err := c.Kubectl(ctx, nil, "get", "deploy/retycfs-csi-controller", "-n", c.DriverNS, "-o",
		`jsonpath={.spec.template.spec.volumes[?(@.name=="identity")].secret.secretName}`)
	if err != nil {
		return nil, err
	}
	cfg, err := c.Kubectl(ctx, nil, "get", "configmap/retycfs-csi-mount-config", "-n", c.DriverNS, "-o",
		`jsonpath={.data.mount\.json}`)
	if err != nil {
		return nil, err
	}
	var mount struct {
		Image            string `json:"image"`
		ImagePullSecrets []any  `json:"imagePullSecrets"`
		ExtraEnv         []any  `json:"extraEnv"`
		HostAliases      []any  `json:"hostAliases"`
	}
	if err := json.Unmarshal([]byte(cfg), &mount); err != nil || mount.Image == "" {
		return nil, fmt.Errorf("no image in the mount-config ConfigMap (%v)", err)
	}

	const name = "e2e-retyc-space-ls"
	pod, err := json.Marshal(map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata":   map[string]any{"name": name, "namespace": c.DriverNS},
		"spec": map[string]any{
			"restartPolicy":    "Never",
			"imagePullSecrets": mount.ImagePullSecrets,
			"hostAliases":      mount.HostAliases,
			"securityContext":  map[string]any{"runAsUser": 0},
			"containers": []any{map[string]any{
				"name":  "retyc",
				"image": mount.Image,
				// The image's entrypoint is the retyc CLI.
				"args": []string{"--json", "space", "ls"},
				"env": append([]any{
					map[string]any{"name": "RETYC_MACHINE_DIR", "value": "/identity"},
					map[string]any{"name": "HOME", "value": "/tmp"},
				}, mount.ExtraEnv...),
				"volumeMounts": []any{
					map[string]any{"name": "identity", "mountPath": "/identity", "readOnly": true},
					map[string]any{"name": "tmp", "mountPath": "/tmp"},
				},
			}},
			"volumes": []any{
				map[string]any{"name": "identity", "secret": map[string]any{"secretName": secret, "defaultMode": 0o400}},
				map[string]any{"name": "tmp", "emptyDir": map[string]any{}},
			},
		},
	})
	if err != nil {
		return nil, err
	}
	// A previous run killed here leaves its pod behind.
	_, _ = c.Kubectl(ctx, nil, "delete", "pod/"+name, "-n", c.DriverNS, "--ignore-not-found", "--wait=true")
	if _, err := c.Kubectl(ctx, bytes.NewReader(pod), "create", "-f", "-"); err != nil {
		return nil, err
	}
	defer func() {
		_, _ = c.Kubectl(context.WithoutCancel(ctx), nil, "delete", "pod/"+name, "-n", c.DriverNS, "--wait=false")
	}()
	_, waitErr := c.Kubectl(ctx, nil, "wait", "pod/"+name, "-n", c.DriverNS,
		"--for=jsonpath={.status.phase}=Succeeded", "--timeout=120s")
	out, err := c.Kubectl(ctx, nil, "logs", "pod/"+name, "-n", c.DriverNS)
	if waitErr != nil {
		return nil, fmt.Errorf("retyc space ls in %s: %w (logs: %q, %v)", name, waitErr, out, err)
	}
	if err != nil {
		return nil, err
	}
	var list struct {
		Items []struct {
			ID string `json:"id"`
		} `json:"items"`
	}
	// The logs hold stderr too: the CLI's warnings come before the JSON object.
	start := strings.IndexByte(out, '{')
	if start < 0 {
		return nil, fmt.Errorf("decoding retyc space ls: no JSON in %q", out)
	}
	if err := json.NewDecoder(strings.NewReader(out[start:])).Decode(&list); err != nil {
		return nil, fmt.Errorf("decoding retyc space ls: %w", err)
	}
	ids := map[string]bool{}
	for _, it := range list.Items {
		ids[it.ID] = true
	}

	return ids, nil
}

// errTimeout is what poll returns when the condition never held; the last error is wrapped.
var errTimeout = errors.New("timed out")

// poll calls cond every interval until it returns true, an error that is not to be retried
// (wrapped in stop), or the timeout expires.
func poll(ctx context.Context, timeout, interval time.Duration, cond func(context.Context) (bool, error)) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var last error
	for {
		ok, err := cond(ctx)
		var s stopError
		if errors.As(err, &s) {
			return s.err
		}
		if ok {
			return nil
		}
		if err != nil {
			last = err
		}
		select {
		case <-ctx.Done():
			if last != nil {
				return fmt.Errorf("%w after %s: %w", errTimeout, timeout, last)
			}

			return fmt.Errorf("%w after %s", errTimeout, timeout)
		case <-time.After(interval):
		}
	}
}

type stopError struct{ err error }

func (s stopError) Error() string { return s.err.Error() }

// stop makes poll give up at once with err.
func stop(err error) error { return stopError{err} }
