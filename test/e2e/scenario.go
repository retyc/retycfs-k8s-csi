//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"io"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const (
	// StorageClass of the scenarios' claims: the cluster-wide identity, Delete reclaim policy.
	storageClass = "retycfs-rwx"
	busybox      = "busybox:1.36"
	// UID the claims give their files to, and the writer pods run as.
	ownerUID = 1000
	// Cache TTL of the scenarios' claims: the bound on how late a node sees another's writes.
	cacheTTL = 10 * time.Second
	// How long a reader waits for another node's writes: the TTL plus the upload's slack.
	crossNodeDelay = cacheTTL + 50*time.Second
	// The mount comes back ~10 s after its process dies (doc/architecture.md, Recovery), more
	// with the backoff of repeated failures.
	recoveryTimeout = 2 * time.Minute
)

// A Scenario is one test's namespace and what it created there. Begin creates it and registers
// the cleanup that, once the test is over, deletes the namespace and checks that nothing is left
// behind: neither the storage spaces in Retyc, nor the mount pods, nor the mounts, staging
// directories and spool files on the nodes. It also checks that the driver is still healthy.
type Scenario struct {
	*Cluster
	T      *testing.T
	Ctx    context.Context
	NS     string
	health health
	// Volume handles of the scenario's claims, checked for leftovers at cleanup.
	handles []string
	// Pods of the driver whose restarts the scenario causes on purpose: name prefixes.
	allowRestarts []string
}

// Begin creates the scenario's namespace and snapshots the driver's health.
func Begin(t *testing.T) *Scenario {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	suffix := strconv.FormatInt(time.Now().Unix()%100000, 10)
	ns := "e2e-" + strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-")) + "-" + suffix
	if len(ns) > 63 {
		ns = ns[len(ns)-63:]
	}
	s := &Scenario{Cluster: cluster, T: t, Ctx: ctx, NS: ns}
	s.health = s.snapshotHealth()
	_, err := s.Kube.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: ns, Labels: map[string]string{"app.kubernetes.io/part-of": "retycfs-e2e"},
	}}, metav1.CreateOptions{})
	if err != nil {
		cancel()
		t.Fatalf("creating namespace %s: %v", ns, err)
	}
	t.Logf("namespace %s", ns)
	t.Cleanup(func() {
		defer cancel()
		// A fresh context: the scenario's may have expired, the checks must still run.
		cctx, ccancel := context.WithTimeout(context.Background(), 20*time.Minute)
		defer ccancel()
		s.Ctx = cctx
		if t.Failed() && os.Getenv("E2E_KEEP") != "" {
			t.Logf("E2E_KEEP: namespace %s kept for inspection", ns)

			return
		}
		s.teardown()
	})

	return s
}

// AllowRestarts declares the driver pods (by name prefix) that the scenario restarts on purpose.
func (s *Scenario) AllowRestarts(prefixes ...string) {
	s.allowRestarts = append(s.allowRestarts, prefixes...)
}

// A Claim is a bound claim of the scenario.
type Claim struct {
	Name   string
	PV     string
	Handle string // the storage space's ID
}

// NewClaim creates an RWX claim of uid ownerUID, with the scenario's short cache TTL and any extra
// annotation, and waits for it to be bound.
func (s *Scenario) NewClaim(name string, annotations map[string]string) Claim {
	s.T.Helper()

	return s.newClaim(name, annotations, nil, 3*time.Minute)
}

// NewClaimFromSnapshot creates a claim as NewClaim does, restored from the VolumeSnapshot snapshot
// of the scenario, and waits up to bind for it to be bound: a restore stays Pending until the API
// has copied the files.
func (s *Scenario) NewClaimFromSnapshot(name, snapshot string, bind time.Duration) Claim {
	s.T.Helper()
	group := "snapshot.storage.k8s.io"

	return s.newClaim(name, nil, &corev1.TypedLocalObjectReference{
		APIGroup: &group, Kind: "VolumeSnapshot", Name: snapshot,
	}, bind)
}

func (s *Scenario) newClaim(
	name string, annotations map[string]string, source *corev1.TypedLocalObjectReference, bind time.Duration,
) Claim {
	s.T.Helper()
	ann := map[string]string{
		"csi.retycfs.com/uid":       strconv.Itoa(ownerUID),
		"csi.retycfs.com/cache-ttl": cacheTTL.String(),
	}
	for k, v := range annotations {
		ann[k] = v
	}
	sc := storageClass
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: ann},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
			StorageClassName: &sc,
			DataSource:       source,
			Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceStorage: resource.MustParse("1Gi"),
			}},
		},
	}
	if _, err := s.Kube.CoreV1().PersistentVolumeClaims(s.NS).Create(s.Ctx, pvc, metav1.CreateOptions{}); err != nil {
		s.T.Fatalf("creating claim %s: %v", name, err)
	}
	var c Claim
	err := poll(s.Ctx, bind, 2*time.Second, func(ctx context.Context) (bool, error) {
		got, err := s.Kube.CoreV1().PersistentVolumeClaims(s.NS).Get(ctx, name, metav1.GetOptions{})
		if err != nil || got.Status.Phase != corev1.ClaimBound {
			return false, err
		}
		pv, err := s.Kube.CoreV1().PersistentVolumes().Get(ctx, got.Spec.VolumeName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		c = Claim{Name: name, PV: pv.Name, Handle: pv.Spec.CSI.VolumeHandle}

		return true, nil
	})
	if err != nil {
		s.T.Fatalf("claim %s not bound: %v (events: %s)", name, err, s.events("PersistentVolumeClaim", name))
	}
	s.handles = append(s.handles, c.Handle)
	s.T.Logf("claim %s bound to %s, storage space %s", name, c.PV, c.Handle)
	// The leftover check looks for the space in this listing: it must see it while it exists, or
	// that check could never fail.
	err = poll(s.Ctx, time.Minute, 5*time.Second, func(ctx context.Context) (bool, error) {
		ids, err := s.RetycSpaceIDs(ctx)

		return err == nil && ids[c.Handle], err
	})
	if err != nil {
		s.T.Fatalf("storage space %s of claim %s not listed in Retyc: %v", c.Handle, name, err)
	}

	return c
}

// PodSpec describes a busybox pod of the scenario, its claim mounted at /data.
type PodSpec struct {
	Name   string
	Node   string
	Claim  string
	UID    int64
	Script string // sh -c; empty: sleep forever
}

// StartPod creates the pod, pinned to its node, and waits for it to run. The volume is mounted with
// HostToContainer propagation, as the driver's recovery requires (doc/architecture.md, Recovery).
func (s *Scenario) StartPod(p PodSpec) {
	s.T.Helper()
	script := p.Script
	if script == "" {
		script = "trap 'exit 0' TERM; while true; do sleep 1; done"
	}
	prop := corev1.MountPropagationHostToContainer
	grace := int64(2)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: p.Name},
		Spec: corev1.PodSpec{
			NodeName:                      p.Node,
			RestartPolicy:                 corev1.RestartPolicyNever,
			TerminationGracePeriodSeconds: &grace,
			SecurityContext:               &corev1.PodSecurityContext{RunAsUser: &p.UID, RunAsGroup: &p.UID},
			Containers: []corev1.Container{{
				Name: "main", Image: busybox, Command: []string{"sh", "-c", script},
				VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data", MountPropagation: &prop}},
			}},
			Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: p.Claim},
			}}},
		},
	}
	if _, err := s.Kube.CoreV1().Pods(s.NS).Create(s.Ctx, pod, metav1.CreateOptions{}); err != nil {
		s.T.Fatalf("creating pod %s: %v", p.Name, err)
	}
	err := poll(s.Ctx, 4*time.Minute, 2*time.Second, func(ctx context.Context) (bool, error) {
		got, err := s.Kube.CoreV1().Pods(s.NS).Get(ctx, p.Name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		switch got.Status.Phase {
		case corev1.PodRunning:
			return true, nil
		case corev1.PodFailed, corev1.PodSucceeded:
			return false, stop(fmt.Errorf("pod %s ended: %s", p.Name, got.Status.Phase))
		}

		return false, nil
	})
	if err != nil {
		s.T.Fatalf("pod %s not running: %v (events: %s)", p.Name, err, s.events("Pod", p.Name))
	}
}

// ContainerStarted is when the container of a running pod of the scenario started. The pods
// never restart (RestartPolicyNever): a container that died leaves its pod Failed, and the test
// fails here. Comparing two calls tells that the container ran all along.
func (s *Scenario) ContainerStarted(name string) time.Time {
	s.T.Helper()
	pod, err := s.Kube.CoreV1().Pods(s.NS).Get(s.Ctx, name, metav1.GetOptions{})
	if err != nil {
		s.T.Fatalf("reading pod %s: %v", name, err)
	}
	if pod.Status.Phase != corev1.PodRunning || len(pod.Status.ContainerStatuses) == 0 ||
		pod.Status.ContainerStatuses[0].State.Running == nil {
		s.T.Fatalf("pod %s is not running: %s", name, pod.Status.Phase)
	}

	return pod.Status.ContainerStatuses[0].State.Running.StartedAt.Time
}

// Logs is the log of a pod of the scenario.
func (s *Scenario) Logs(name string) string {
	s.T.Helper()
	out, err := s.logs(s.Ctx, name)
	if err != nil {
		s.T.Fatalf("reading the log of %s: %v", name, err)
	}

	return out
}

func (s *Scenario) logs(ctx context.Context, name string) (string, error) {
	raw, err := s.Kube.CoreV1().Pods(s.NS).GetLogs(name, &corev1.PodLogOptions{}).DoRaw(ctx)

	return string(raw), err
}

// WriteDataset unpacks the dataset on the volume through a pod (tar over kubectl exec). Use a pod
// of the server: from the agent, kubectl exec cuts a stdin of tens of MiB (websocket close 1006).
func (s *Scenario) WriteDataset(pod string, d *Dataset) {
	s.T.Helper()
	pr, pw := io.Pipe()
	go func() { pw.CloseWithError(d.WriteTar(pw)) }()
	start := time.Now()
	if _, err := s.Exec(s.Ctx, s.NS, pod, pr, "tar", "-x", "-C", "/data"); err != nil {
		s.T.Fatalf("writing the dataset through %s: %v", pod, err)
	}
	s.T.Logf("dataset %q: %d files, %d MiB written through %s in %s", d.Seed, len(d.Files),
		d.TotalSize()>>20, pod, time.Since(start).Round(time.Second))
}

// Digests reads path → SHA-256 of every file under dir (relative to the volume's root) through
// a pod.
func (s *Scenario) Digests(ctx context.Context, pod, dir string) (map[string]string, error) {
	out, err := s.Sh(ctx, s.NS, pod, "cd /data && find "+dir+" -type f -exec sha256sum {} +")
	if err != nil {
		return nil, err
	}

	return ParseSHA256Sums(out)
}

// VerifyDataset checks, through a pod, that the volume holds exactly the dataset, retrying for
// up to wait (another node sees the writes once its cache expires).
func (s *Scenario) VerifyDataset(pod string, d *Dataset, wait time.Duration) {
	s.T.Helper()
	want := d.Manifest()
	var diffs []string
	err := poll(s.Ctx, wait, 5*time.Second, func(ctx context.Context) (bool, error) {
		got, err := s.Digests(ctx, pod, d.Root)
		if err != nil {
			return false, err
		}
		diffs = DiffManifest(want, got, 10)

		return len(diffs) == 0, nil
	})
	if err != nil {
		s.T.Fatalf("dataset %q through %s: %v\n%s", d.Seed, pod, err, strings.Join(diffs, "\n"))
	}
	s.T.Logf("dataset %q verified through %s (%d files)", d.Seed, pod, len(want))
}

// MountPod reads the mount pod of a claim on a node.
func (s *Scenario) MountPod(ctx context.Context, c Claim, node string) (*corev1.Pod, error) {
	return s.Kube.CoreV1().Pods(s.DriverNS).Get(ctx, MountPodName(node, c.Handle), metav1.GetOptions{})
}

// WaitMountPodReplaced waits for the mount pod of a claim on a node to be a new pod (another UID
// than old) and ready.
func (s *Scenario) WaitMountPodReplaced(c Claim, node string, old types.UID) *corev1.Pod {
	s.T.Helper()
	var pod *corev1.Pod
	err := poll(s.Ctx, recoveryTimeout, time.Second, func(ctx context.Context) (bool, error) {
		p, err := s.MountPod(ctx, c, node)
		if err != nil || p.UID == old || p.DeletionTimestamp != nil {
			return false, err
		}
		pod = p

		return podReady(p), nil
	})
	if err != nil {
		s.T.Fatalf("mount pod of %s on %s not replaced: %v", c.Name, node, err)
	}

	return pod
}

func podReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}

	return false
}

func (s *Scenario) events(kind, name string) string {
	list, err := s.Kube.CoreV1().Events(s.NS).List(s.Ctx, metav1.ListOptions{
		FieldSelector: "involvedObject.kind=" + kind + ",involvedObject.name=" + name,
	})
	if err != nil {
		return err.Error()
	}
	var msgs []string
	for _, e := range list.Items {
		msgs = append(msgs, e.Reason+": "+e.Message)
	}

	return strings.Join(msgs, "; ")
}

// health is, for every pod of the driver but the mount pods, by name, its UID and the restart
// count of its containers.
type health map[string]podHealth

type podHealth struct {
	uid      string
	restarts int32
}

func (s *Scenario) snapshotHealth() health {
	s.T.Helper()
	pods, err := s.Kube.CoreV1().Pods(s.DriverNS).List(s.Ctx, metav1.ListOptions{
		LabelSelector: "app.kubernetes.io/name!=retycfs-mount",
	})
	if err != nil {
		s.T.Fatalf("listing the driver's pods: %v", err)
	}
	h := health{}
	for _, p := range pods.Items {
		var n int32
		for _, cs := range p.Status.ContainerStatuses {
			n += cs.RestartCount
		}
		h[p.Name] = podHealth{uid: string(p.UID), restarts: n}
	}

	return h
}

// checkHealth checks that every pod of the driver is ready, and that none restarted, was replaced
// or went away during the scenario, but those it restarted on purpose.
func (s *Scenario) checkHealth() {
	s.T.Helper()
	err := poll(s.Ctx, 3*time.Minute, 3*time.Second, func(ctx context.Context) (bool, error) {
		pods, err := s.Kube.CoreV1().Pods(s.DriverNS).List(ctx, metav1.ListOptions{
			LabelSelector: "app.kubernetes.io/name!=retycfs-mount",
		})
		if err != nil {
			return false, err
		}
		for _, p := range pods.Items {
			if !podReady(&p) {
				return false, fmt.Errorf("pod %s not ready", p.Name)
			}
		}

		return true, nil
	})
	if err != nil {
		s.T.Errorf("driver unhealthy after the scenario: %v", err)
	}
	var restarted []string
	now := s.snapshotHealth()
	for name, before := range s.health {
		if s.allowed(name) {
			continue
		}
		switch after, ok := now[name]; {
		case !ok:
			restarted = append(restarted, name+" (gone)")
		case after.uid != before.uid:
			restarted = append(restarted, name+" (replaced)")
		case after.restarts > before.restarts:
			restarted = append(restarted, fmt.Sprintf("%s (%d → %d restarts)", name, before.restarts, after.restarts))
		}
	}
	sort.Strings(restarted)
	if len(restarted) > 0 {
		s.T.Errorf("driver pods restarted during the scenario: %s", strings.Join(restarted, ", "))
	}
}

func (s *Scenario) allowed(name string) bool {
	for _, p := range s.allowRestarts {
		if strings.HasPrefix(name, p) {
			return true
		}
	}

	return false
}

// teardown deletes the namespace, then checks that the driver cleaned up after every claim.
func (s *Scenario) teardown() {
	s.T.Helper()
	ctx := s.Ctx
	// A claim that NewClaim gave up on may have been bound since: check its volume too.
	if pvs, err := s.Kube.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{}); err == nil {
		for _, pv := range pvs.Items {
			if pv.Spec.ClaimRef != nil && pv.Spec.ClaimRef.Namespace == s.NS && pv.Spec.CSI != nil &&
				!slices.Contains(s.handles, pv.Spec.CSI.VolumeHandle) {
				s.handles = append(s.handles, pv.Spec.CSI.VolumeHandle)
			}
		}
	}
	if err := s.Kube.CoreV1().Namespaces().Delete(ctx, s.NS, metav1.DeleteOptions{}); err != nil {
		s.T.Errorf("deleting namespace %s: %v", s.NS, err)

		return
	}
	err := poll(ctx, 5*time.Minute, 3*time.Second, func(ctx context.Context) (bool, error) {
		_, err := s.Kube.CoreV1().Namespaces().Get(ctx, s.NS, metav1.GetOptions{})

		return apierrors.IsNotFound(err), nil
	})
	if err != nil {
		s.T.Errorf("namespace %s not deleted: %v", s.NS, err)
	}
	for _, h := range s.handles {
		s.checkNoLeftovers(h)
	}
	s.checkHealth()
}

// checkNoLeftovers checks that a deleted claim's volume left nothing: its PV, its mount pods and
// their Secrets, its FUSE mounts, staging directory and spool files on every node, and its
// storage space in Retyc.
func (s *Scenario) checkNoLeftovers(handle string) {
	s.T.Helper()
	ctx := s.Ctx
	err := poll(ctx, 3*time.Minute, 3*time.Second, func(ctx context.Context) (bool, error) {
		pvs, err := s.Kube.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
		if err != nil {
			return false, err
		}
		for _, pv := range pvs.Items {
			if pv.Spec.CSI != nil && pv.Spec.CSI.VolumeHandle == handle {
				return false, fmt.Errorf("PV %s still %s", pv.Name, pv.Status.Phase)
			}
		}
		sel := "csi.retycfs.com/volume=" + handle
		pods, err := s.Kube.CoreV1().Pods(s.DriverNS).List(ctx, metav1.ListOptions{LabelSelector: sel})
		if err != nil {
			return false, err
		}
		if len(pods.Items) > 0 {
			return false, fmt.Errorf("mount pod %s still there", pods.Items[0].Name)
		}
		secrets, err := s.Kube.CoreV1().Secrets(s.DriverNS).List(ctx, metav1.ListOptions{LabelSelector: sel})
		if err != nil {
			return false, err
		}
		if len(secrets.Items) > 0 {
			return false, fmt.Errorf("mount Secret %s still there", secrets.Items[0].Name)
		}

		return true, nil
	})
	if err != nil {
		s.T.Errorf("volume %s: %v", handle, err)
	}
	// kubelet unstages on its own schedule (NodeUnstageVolume returns Aborted while the mount pod
	// drains): the node-side state may lag behind the API objects.
	for _, node := range s.Nodes() {
		script := fmt.Sprintf(`grep -c 'retyc://%[1]s' /proc/self/mountinfo || true
test -e %[2]s && echo staging || true
test -d %[3]s/%[1]s && find %[3]s/%[1]s -mindepth 1 | head -n 5 || true`, handle, s.StagingDir(handle), s.SpoolDir)
		err := poll(ctx, 2*time.Minute, 5*time.Second, func(ctx context.Context) (bool, error) {
			out, err := s.NodeShell(ctx, node, script)
			if err != nil {
				return false, err
			}
			lines := strings.Split(strings.TrimSpace(out), "\n")
			if lines[0] != "0" {
				return false, fmt.Errorf("still mounted (%s mounts)", lines[0])
			}
			if len(lines) > 1 {
				return false, fmt.Errorf("left: %s", strings.Join(lines[1:], ", "))
			}

			return true, nil
		})
		if err != nil {
			s.T.Errorf("volume %s on %s: %v", handle, node, err)
		}
	}
	// The API lists a storage space for a few seconds after its deletion.
	err = poll(ctx, 90*time.Second, 5*time.Second, func(ctx context.Context) (bool, error) {
		ids, err := s.RetycSpaceIDs(ctx)
		if err != nil {
			return false, err
		}
		if ids[handle] {
			return false, fmt.Errorf("storage space %s still listed", handle)
		}

		return true, nil
	})
	if err != nil {
		s.T.Errorf("storage space %s in Retyc after its claim was deleted: %v", handle, err)
	}
}
