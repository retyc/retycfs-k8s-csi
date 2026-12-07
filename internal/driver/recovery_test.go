package driver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
	mountutils "k8s.io/mount-utils"

	"github.com/retyc/retycfs-k8s-csi/internal/identity"
	"github.com/retyc/retycfs-k8s-csi/internal/mountpod"
)

// The memory of the node plugin does not grow with the pods it replaced: the exits reported before
// the release and the busy marks of stages kubelet gave up on go at the next rounds.
func TestRecoverPrunesMemory(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	e.stageReady()
	old := e.pod().UID
	e.exit(1, "Error: boom")
	e.s.Recover(context.Background()) // reports the exit early
	if _, ok := e.s.exitReported.Load(old); !ok {
		t.Fatal("the exit was not recorded as reported")
	}
	e.advance(time.Minute)
	e.s.Recover(context.Background()) // released and replaced by Ensure
	if e.pod().UID == old {
		t.Fatal("not replaced")
	}
	e.s.markBusy("gone")
	e.s.busy.Store("given-up", time.Now().Add(-busyFor))
	e.s.Recover(context.Background())
	if _, ok := e.s.exitReported.Load(old); ok {
		t.Error("the report of a pod gone is kept")
	}
	if _, ok := e.s.busy.Load("given-up"); ok {
		t.Error("an expired busy mark is kept")
	}
	if !e.s.isBusy("gone") {
		t.Error("a current busy mark was dropped")
	}
}

// A volume mounted without a mount pod is warned of once in a while, not at every round.
func TestWarnPodlessSpaced(t *testing.T) {
	e := newNodeEnv(t)
	e.mnt.fuse(e.staging, "ghost")
	e.s.Recover(context.Background())
	first, ok := e.s.podlessWarned.Load("ghost")
	if !ok {
		t.Fatal("not warned")
	}
	time.Sleep(time.Millisecond)
	e.s.Recover(context.Background())
	if again, _ := e.s.podlessWarned.Load("ghost"); again != first {
		t.Fatal("warned again at the next round")
	}
	_ = e.mnt.Unmount(e.staging)
	e.s.Recover(context.Background())
	if _, ok := e.s.podlessWarned.Load("ghost"); ok {
		t.Fatal("the warning of a volume gone is kept")
	}
}

func TestRecoverRecreatesDeadMountPod(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000", AnnotationCacheTTL: "1m"})
	dev := e.stageReady()
	e.publish(e.target)
	old := e.pod()
	// A file the dead pod had not sent: the spool is emptied for the new one.
	spool := e.s.Pods.SpoolHostPath(testVolume)
	if err := os.WriteFile(spool+"/pending", []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	// OOM kill: the mount process is gone, the staging path and every bind answer ENOTCONN.
	e.exit(137, "")
	e.mnt.kill(dev)
	e.s.Recover(context.Background()) // counts the exit, waits for the backoff
	if e.pod().UID != old.UID {
		t.Fatal("pod recreated before its backoff")
	}
	e.advance(time.Minute)
	e.s.Recover(context.Background())
	pod := e.pod()
	if pod.UID == old.UID {
		t.Fatal("dead mount pod not recreated")
	}
	if pod.Annotations[mountpod.AnnotationConfigHash] != old.Annotations[mountpod.AnnotationConfigHash] ||
		pod.Annotations[mountpod.AnnotationStagingPath] != e.staging {
		t.Fatal("recreated pod runs another config")
	}
	if _, err := os.Stat(spool + "/pending"); !os.IsNotExist(err) {
		t.Fatalf("spool not emptied: %v", err)
	}
	if mounted, _, _ := e.mnt.State(e.staging); mounted {
		t.Fatal("the dead mount was not unmounted from the staging path before the new pod")
	}

	// Once the new pod mounted the volume on the staging path: the target is bound again.
	newDev := e.running()
	e.s.Recover(context.Background())
	if top, _ := e.mnt.top(e.target); device(top) != newDev {
		t.Fatalf("target on %s, want %s", device(top), newDev)
	}
	if v := testutil.ToFloat64(e.s.Metrics.pods.WithLabelValues(stateReady)); v != 1 {
		t.Fatalf("retycfs_csi_mount_pods{state=ready} = %v", v)
	}
	if v := testutil.ToFloat64(e.s.Metrics.outdated.WithLabelValues("cli_version")); v != 0 {
		t.Fatalf("retycfs_csi_mount_pod_outdated = %v", v)
	}
	// Nothing else to do.
	before, _ := e.mnt.list()
	e.s.Recover(context.Background())
	if after, _ := e.mnt.list(); len(after) != len(before) {
		t.Fatalf("a healthy volume was rebound: %d mounts, then %d", len(before), len(after))
	}
}

// A mount pod deleted by hand while its volume is staged and published: recreated once it exited.
// A 137 nobody asked for, while the pod served, is reported as a likely OOM kill even when containerd
// says Error rather than OOMKilled (a race it has), once.
func TestRecoverReportsUnaskedKill(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	dev := e.stageReady()
	e.exitWith(137, "Error", "")
	e.mnt.kill(dev)
	e.s.Recover(context.Background())
	e.advance(time.Minute)
	e.s.Recover(context.Background())
	evs := strings.Join(e.eventList(), "\n")
	if strings.Count(evs, reasonMountOOM) != 1 || !strings.Contains(evs, "most likely at its memory limit (384Mi)") {
		t.Fatalf("events = %q, want one MountOOMKilled", evs)
	}
}

func TestRecoverRecreatesDeletedMountPod(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	dev := e.stageReady()
	e.publish(e.target)
	old := e.pod()
	if err := e.kube.CoreV1().Pods(testNS).Delete(context.Background(), old.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	// Still draining: left alone.
	e.s.Recover(context.Background())
	if p := e.pod(); p.UID != old.UID {
		t.Fatal("a draining pod was replaced")
	}
	// Killed at the end of its grace period (the bind kept it from unmounting): a dead mount.
	e.exit(137, "")
	e.mnt.kill(dev)
	e.s.Recover(context.Background())
	if p := e.pod(); p.UID != old.UID {
		t.Fatal("the deleted pod was released before its restart time: nothing left to rebuild it from")
	}
	e.advance(time.Minute)
	e.s.Recover(context.Background())
	if p := e.pod(); p.UID == old.UID || p.DeletionTimestamp != nil {
		t.Fatal("the deleted mount pod of a staged volume was not recreated")
	}
	newDev := e.running()
	e.s.Recover(context.Background())
	if top, _ := e.mnt.top(e.target); device(top) != newDev {
		t.Fatalf("target on %s, want %s", device(top), newDev)
	}
}

func TestRecoverDeletesOrphans(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	e.stageReady()
	e.publish(e.target)
	// kubelet forgot the volume (vol_data.json gone), but a pod still binds it: never deleted.
	e.setVolData(e.staging, false)
	if err := e.mnt.Unpublish(e.staging); err != nil {
		t.Fatal(err)
	}
	e.s.Recover(context.Background())
	if e.pod().DeletionTimestamp != nil {
		t.Fatal("a mount pod with binds was deleted")
	}

	// A copy of the mount outside the pod target paths (a private mount of the node plugin) is no bind.
	e.mnt.fuse("/csi/mnt/"+testVolume, testVolume)
	if err := e.mnt.Unpublish(e.target); err != nil {
		t.Fatal(err)
	}
	e.s.Recover(context.Background())
	if e.pod().DeletionTimestamp == nil {
		t.Fatal("orphan mount pod not deleted")
	}
	e.exit(75, "drain over after 5m0s: 3 files not sent")
	e.s.Recover(context.Background())
	if !e.podGone() {
		t.Fatal("orphan mount pod not released")
	}
	if !e.hasEvent(reasonWritesLost, "3 files not sent") {
		t.Fatal("no WritesLost event")
	}
}

// kubelet's directory of the driver out of the node plugin's sight (hostPath missing, kubeletDir
// wrong): no volume looks staged, and none is swept.
func TestRecoverDriverDirUnreadable(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	e.stageReady()
	e.setVolData(e.staging, false)
	if err := e.mnt.Unpublish(e.staging); err != nil {
		t.Fatal(err)
	}
	driverDir := path.Dir(path.Dir(e.staging))
	if err := os.Rename(driverDir, driverDir+".away"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		e.s.Recover(context.Background())
		if e.pod().DeletionTimestamp != nil {
			t.Fatal("a mount pod was deleted although kubelet's directory cannot be read")
		}
	}
	if !e.s.driverDirUnreadable.Load() {
		t.Fatal("the unreadable driver directory was not reported")
	}

	if err := os.Rename(driverDir+".away", driverDir); err != nil {
		t.Fatal(err)
	}
	e.s.Recover(context.Background())
	if e.pod().DeletionTimestamp == nil || e.s.driverDirUnreadable.Load() {
		t.Fatal("the orphan was kept once the driver directory is readable again")
	}
}

// kubelet's vol_data.json tells a staged volume: its pod is kept whatever its age, even unmounted
// and bound nowhere (a stage under way whose busy mark a node plugin restart lost); without it, the
// pod is an orphan whatever its phase, and goes at once.
func TestRecoverVolDataDecides(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	if c := e.stage(e.stageRequest(nil)); c != codes.Aborted {
		t.Fatalf("stage = %v", c)
	}
	e.s.busy.Delete(testVolume) // the node plugin restarted
	e.started()
	e.advance(orphanGrace + time.Hour)
	e.s.Recover(context.Background())
	if e.pod().DeletionTimestamp != nil {
		t.Fatal("the running pod of a volume kubelet is staging was deleted")
	}
	e.setVolData(e.staging, false)
	e.s.Recover(context.Background())
	if e.pod().DeletionTimestamp == nil {
		t.Fatal("a running pod of a volume kubelet does not hold staged was kept")
	}

	// A young pending pod is no exception.
	e2 := newNodeEnv(t)
	e2.claim(map[string]string{AnnotationUID: "1000"})
	e2.stage(e2.stageRequest(nil))
	e2.s.busy.Delete(testVolume)
	e2.setVolData(e2.staging, false)
	e2.s.Recover(context.Background())
	if e2.pod().DeletionTimestamp == nil {
		t.Fatal("a pending pod of a volume kubelet does not hold staged was kept")
	}
}

// An evicted mount pod drained and unmounted the volume: nothing is mounted nor bound any more.
// With vol_data.json, kubelet still holds the volume staged and the pod is recreated; without it,
// the pod is an orphan.
func TestRecoverEvictedMountPod(t *testing.T) {
	for _, staged := range []bool{true, false} {
		t.Run(fmt.Sprintf("staged=%t", staged), func(t *testing.T) {
			e := newNodeEnv(t)
			e.claim(map[string]string{AnnotationUID: "1000"})
			e.stageReady()
			old := e.pod()
			if err := e.mnt.Unpublish(e.staging); err != nil { // the drained process unmounted it
				t.Fatal(err)
			}
			e.setContainer(corev1.ContainerState{}, corev1.PodFailed)
			pod := e.pod()
			pod.Status.Reason, pod.Status.Message = "Evicted", "The node was low on resource: memory."
			if _, err := e.kube.CoreV1().Pods(testNS).UpdateStatus(context.Background(), pod,
				metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			e.setVolData(e.staging, staged)

			e.s.Recover(context.Background())
			if !staged {
				if !e.podGone() {
					t.Fatal("the evicted pod of an unstaged volume was kept")
				}

				return
			}
			e.advance(time.Minute)
			e.s.Recover(context.Background())
			if p := e.pod(); p.UID == old.UID || p.Annotations[mountpod.AnnotationStagingPath] != e.staging {
				t.Fatal("the evicted pod of a staged volume was not recreated on its staging path")
			}
		})
	}
}

func TestRecoverSkipsStageInProgress(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	e.stage(e.stageRequest(nil)) // Aborted: the pod starts, nothing mounted yet
	e.started()
	e.advance(orphanGrace + time.Minute)
	e.s.Recover(context.Background())
	if e.pod().DeletionTimestamp != nil {
		t.Fatal("the mount pod of a stage under way was taken for an orphan")
	}
}

// The Kubernetes API down: the recovery deletes and creates nothing.
func TestRecoverWithoutAPI(t *testing.T) {
	for _, verb := range []string{"list", "get"} {
		t.Run(verb, func(t *testing.T) {
			e := newNodeEnv(t)
			e.claim(map[string]string{AnnotationUID: "1000"})
			dev := e.stageReady()
			e.publish(e.target)
			e.exit(137, "")
			e.mnt.kill(dev)
			e.advance(orphanGrace + time.Minute)
			e.kube.PrependReactor(verb, "*", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("connection refused")
			})
			e.kube.ClearActions()
			e.s.Recover(context.Background())
			for _, a := range e.kube.Actions() {
				if v := a.GetVerb(); v != "list" && v != "get" {
					t.Errorf("%s %s with the API down", v, a.GetResource().Resource)
				}
			}
		})
	}
}

// restart replaces the node plugin by a new one on the same API and mounts: its memory (backoffs,
// reports) is lost.
func (e *nodeEnv) restart() {
	old := e.s
	pods := mountpod.New(e.kube, old.Pods.Config())
	pods.Now, pods.HTTP = old.Pods.Now, old.Pods.HTTP
	e.s = &NodeServer{
		NodeID: old.NodeID, Mounter: old.Mounter, Pods: pods, Kube: old.Kube, Events: old.Events,
		IdentityDir: old.IdentityDir, MountInfo: old.MountInfo, Metrics: NewNodeMetrics(),
	}
	pods.Prepare = e.s.Prepare
	pods.MountAnswers = e.s.MountAnswers
	pods.MachineAccepted = e.s.MachineAccepted
}

// A dead mount pod released by the recovery to be replaced, whose successor could not be created
// (its Secret or the pod refused, the node plugin stopped midway): the next round, of the same node
// plugin or of a restarted one, recreates it with the same spec and rebinds the targets.
func TestRecoverReplaceFailsAfterRelease(t *testing.T) {
	for _, tc := range []struct{ name, resource string }{
		{"secret refused", "secrets"}, {"pod refused", "pods"}, {"ctx cancelled", ""},
	} {
		for _, restarted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/restarted=%t", tc.name, restarted), func(t *testing.T) {
				e := newNodeEnv(t)
				e.claim(map[string]string{AnnotationUID: "1000", AnnotationCacheTTL: "1m"})
				dev := e.stageReady()
				e.publish(e.target)
				old := e.pod()
				e.exit(137, "")
				e.mnt.kill(dev)
				e.s.Recover(context.Background()) // counts the exit
				e.advance(time.Minute)

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				failed := false
				e.kube.PrependReactor("create", "*", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if failed {
						return false, nil, nil
					}
					if tc.resource == "" {
						cancel() // SIGTERM, mid-replacement

						return true, nil, ctx.Err()
					}
					if a.GetResource().Resource != tc.resource {
						return false, nil, nil
					}
					failed = true

					return true, nil, errors.New("exceeded quota")
				})
				e.s.Recover(ctx)
				failed = true
				// A Secret refused, or ctx cancelled before it, releases nothing.
				if tc.resource == "pods" && !e.podGone() {
					t.Fatal("the dead pod was not released")
				}
				// The garbage collector deletes what the released pod still owns.
				secrets, _ := e.kube.CoreV1().Secrets(testNS).List(context.Background(), metav1.ListOptions{})
				for _, s := range secrets.Items {
					for _, r := range s.OwnerReferences {
						if r.UID == old.UID {
							_ = e.kube.CoreV1().Secrets(testNS).Delete(context.Background(), s.Name, metav1.DeleteOptions{})
						}
					}
				}
				if restarted {
					e.restart()
				}
				e.advance(time.Minute)
				e.s.Recover(context.Background())
				if e.podGone() {
					t.Fatal("the mount pod was not recreated")
				}
				pod := e.pod()
				if pod.Annotations[mountpod.AnnotationConfigHash] != old.Annotations[mountpod.AnnotationConfigHash] ||
					pod.Annotations[mountpod.AnnotationSpec] != old.Annotations[mountpod.AnnotationSpec] ||
					pod.Annotations[mountpod.AnnotationStagingPath] != e.staging {
					t.Fatal("recreated pod runs another config")
				}
				newDev := e.running()
				e.s.Recover(context.Background())
				if top, _ := e.mnt.top(e.target); device(top) != newDev {
					t.Fatalf("target on %s, want %s", device(top), newDev)
				}
			})
		}
	}
}

// A volume given up on with refused credentials, staged again with new ones whose pod cannot be
// created: the recovery takes the replacement up again with the new credentials, never with the
// refused ones (which a fresh backoff of their config hash would try again).
func TestRecoverReplacementKeepsRequestedSpec(t *testing.T) {
	for _, restarted := range []bool{false, true} {
		t.Run(fmt.Sprintf("restarted=%t", restarted), func(t *testing.T) {
			e := newNodeEnv(t)
			e.claim(map[string]string{AnnotationUID: "1000"})
			e.giveUp()
			old := e.pod()
			e.s.IdentityDir = identityDir(t, machineSecrets("new-key"))
			refused := false
			e.kube.PrependReactor("create", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
				if refused {
					return false, nil, nil
				}
				refused = true

				return true, nil, errors.New("exceeded quota")
			})
			if c := e.stage(e.stageRequest(nil)); c != codes.Unavailable {
				t.Fatalf("stage with new credentials, pod refused = %v, want Unavailable", c)
			}
			if !e.podGone() {
				t.Fatal("the given-up pod was not released")
			}
			if restarted {
				e.restart()
			}
			e.s.Recover(context.Background())
			if e.podGone() {
				t.Fatal("the mount pod was not recreated")
			}
			pod := e.pod()
			if pod.Annotations[mountpod.AnnotationConfigHash] == old.Annotations[mountpod.AnnotationConfigHash] {
				t.Fatal("the recovery recreated the pod with the refused credentials")
			}
			secret, err := e.kube.CoreV1().Secrets(testNS).Get(context.Background(),
				pod.Annotations[mountpod.AnnotationSecret], metav1.GetOptions{})
			if err != nil || string(secret.Data[identity.ClientKeyFile]) != "new-key" {
				t.Fatalf("secret of the new pod: %v", err)
			}
		})
	}
}

// A mount pod recreated by the recovery whose Secret did not get it as owner: the next round sets it
// and deletes the volume's other Secrets, though the pod runs and no Ensure is called on it.
func TestRecoverSettlesRunningPod(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	dev := e.stageReady()
	e.publish(e.target)
	e.exit(137, "")
	e.mnt.kill(dev)
	e.s.Recover(context.Background()) // counts the exit
	e.advance(time.Minute)
	failed := false
	e.kube.PrependReactor("patch", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		if failed {
			return false, nil, nil
		}
		failed = true

		return true, nil, errors.New("etcd timeout")
	})
	e.s.Recover(context.Background())
	if e.podGone() || !failed {
		t.Fatal("the mount pod was not recreated, or its secret got its owner")
	}
	e.running()
	e.s.Recover(context.Background())
	pod := e.pod()
	secrets, _ := e.kube.CoreV1().Secrets(testNS).List(context.Background(), metav1.ListOptions{})
	if len(secrets.Items) != 1 || secrets.Items[0].Name != pod.Annotations[mountpod.AnnotationSecret] {
		t.Fatalf("%d secrets left, want the pod's only", len(secrets.Items))
	}
	if owners := secrets.Items[0].OwnerReferences; len(owners) != 1 || owners[0].UID != pod.UID {
		t.Fatalf("owners of the pod's secret = %+v", owners)
	}
}

func TestRecoverGaveUpReportedOnce(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	dev := e.stageReady()
	e.publish(e.target)
	e.mnt.kill(dev)
	for range 3 {
		e.exit(77, "machine refused")
		e.s.Recover(context.Background())
		e.advance(4 * time.Minute) // under mountpod.GiveUpRetryAfter in all
		e.s.Recover(context.Background())
	}
	if n := strings.Count(strings.Join(e.eventList(), "\n"), reasonMountGaveUp); n != 1 {
		t.Fatalf("%d MountGaveUp events after the give-up, want 1", n)
	}
	for range 3 {
		e.s.Recover(context.Background())
	}
	if evs := e.eventList(); len(evs) != 0 {
		t.Fatalf("events at later rounds = %v, want none", evs)
	}
}

// NodePublishVolume repairs a dead staging mount, the mount pod having exited.
func TestPublishRepairsStaging(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	dev := e.stageReady()
	e.exit(137, "")
	e.mnt.kill(dev)
	publish := func() error {
		_, err := e.s.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
			VolumeId: testVolume, StagingTargetPath: e.staging, TargetPath: e.target,
			VolumeCapability: mountCapability(),
		})

		return err
	}
	if err := publish(); status.Code(err) != codes.Unavailable {
		t.Fatalf("publish within the backoff = %v, want Unavailable", err)
	}
	e.advance(time.Minute)
	if err := publish(); status.Code(err) != codes.Unavailable || strings.Contains(err.Error(), "<nil>") {
		t.Fatalf("publish while the new pod starts = %v, want Unavailable", err)
	}
	newDev := e.running()
	if err := publish(); err != nil {
		t.Fatalf("publish once remounted: %v", err)
	}
	if top, ok := e.mnt.top(e.target); !ok || device(top) != newDev {
		t.Fatalf("target = %+v, %v; want a bind of %s", top, ok, newDev)
	}
}

// An unstage of a volume whose mount pod was released to be replaced, its successor not created yet,
// that fails to delete the Secret made for that successor: kubelet is told to retry, and until it
// succeeds, the recovery does not recreate the pod from that Secret.
func TestUnstageKeepsPendingFromRecovery(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	dev := e.stageReady()
	e.exit(137, "")
	e.mnt.kill(dev)
	e.s.Recover(context.Background()) // counts the exit
	e.advance(time.Minute)
	refused := false
	e.kube.PrependReactor("create", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		if refused {
			return false, nil, nil
		}
		refused = true

		return true, nil, errors.New("exceeded quota")
	})
	e.s.Recover(context.Background())
	if !e.podGone() {
		t.Fatal("the mount pod was not released")
	}
	failing := true
	e.kube.PrependReactor("delete", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		if !failing {
			return false, nil, nil
		}

		return true, nil, errors.New("etcd timeout")
	})
	if c, err := e.unstage(); c == codes.OK {
		t.Fatalf("unstage = %v (%v) with the secret not deleted, want an error kubelet retries", c, err)
	}
	e.advance(time.Hour)
	e.s.Recover(context.Background())
	if !e.podGone() {
		t.Fatal("the recovery recreated the mount pod of a volume being unstaged")
	}
	failing = false
	if c, err := e.unstage(); c != codes.OK {
		t.Fatalf("unstage = %v (%v)", c, err)
	}
	e.s.Recover(context.Background())
	if !e.podGone() {
		t.Fatal("a mount pod was recreated after the unstage")
	}
	if l, _ := e.kube.CoreV1().Secrets(testNS).List(context.Background(), metav1.ListOptions{}); len(l.Items) != 0 {
		t.Fatalf("%d secrets left after the unstage", len(l.Items))
	}
}

// A publish on a volume whose mount pod was released to be replaced, its successor not created yet:
// the mount pod is recreated, and the publish retried, not refused as podless.
func TestPublishRepairsPendingStaging(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	dev := e.stageReady()
	e.exit(137, "")
	e.mnt.kill(dev)
	e.s.Recover(context.Background()) // counts the exit
	e.advance(time.Minute)
	refused := false
	e.kube.PrependReactor("create", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		if refused {
			return false, nil, nil
		}
		refused = true

		return true, nil, errors.New("exceeded quota")
	})
	e.s.Recover(context.Background())
	if !e.podGone() {
		t.Fatal("the mount pod was not released")
	}
	_, err := e.s.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		VolumeId: testVolume, StagingTargetPath: e.staging, TargetPath: e.target, VolumeCapability: mountCapability(),
	})
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "is being restarted") {
		t.Fatalf("publish = %v, want Unavailable while the mount pod is restarted", err)
	}
	if e.podGone() {
		t.Fatal("the publish did not recreate the mount pod")
	}
}

// The mount process ends between the repair of the staging mount and the bind: the target is not
// left bound to the bare staging directory, nor to a dead mount, and the publish is retried.
func TestPublishStagingGoneDuringBind(t *testing.T) {
	for _, how := range []string{"unmounted", "killed"} {
		t.Run(how, func(t *testing.T) {
			e := newNodeEnv(t)
			e.claim(map[string]string{AnnotationUID: "1000"})
			dev := e.stageReady()
			e.mnt.beforeBind = func() {
				if how == "killed" {
					e.mnt.kill(dev)
				} else {
					_ = e.mnt.Unmount(e.staging)
				}
			}
			_, err := e.s.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
				VolumeId: testVolume, StagingTargetPath: e.staging, TargetPath: e.target,
				VolumeCapability: mountCapability(),
			})
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("publish = %v, want Unavailable", err)
			}
			if top, ok := e.mnt.top(e.target); ok && top.Source != mountSource(testVolume) {
				t.Fatalf("target left bound to %+v", top)
			}
		})
	}
}

func TestDeadTargets(t *testing.T) {
	const staging = "/var/lib/kubelet/plugins/kubernetes.io/csi/csi.retycfs.com/abc/globalmount"
	src := mountSource("dr-1")
	podA := "/var/lib/kubelet/pods/a/volumes/kubernetes.io~csi/pvc-1/mount"
	podB := "/var/lib/kubelet/pods/b/volumes/kubernetes.io~csi/pvc-1/mount"
	podC := "/var/lib/kubelet/pods/c/volumes/kubernetes.io~csi/pvc-2/mount"
	infos := []mountutils.MountInfo{
		{MountPoint: "/", Major: 8, Minor: 1, Root: "/", Source: "/dev/sda1"},
		{MountPoint: staging, Major: 0, Minor: 60, Root: "/", Source: src},
		// A copy left in a private mount of the node plugin, on a former device.
		{MountPoint: "/csi/mnt/dr-1", Major: 0, Minor: 50, Root: "/", Source: src},
		{MountPoint: podA, Major: 0, Minor: 50, Root: "/", Source: src, MountOptions: []string{"rw"}},
		// Recovered once already: an older dead layer, then the current one on top.
		{MountPoint: podB, Major: 0, Minor: 40, Root: "/", Source: src},
		{MountPoint: podB, Major: 0, Minor: 60, Root: "/", Source: src, MountOptions: []string{"ro"}},
		// Another volume, on a device number pvc-1 used before.
		{MountPoint: podC, Major: 0, Minor: 50, Root: "/", Source: mountSource("dr-2")},
		// A subdirectory of the same filesystem is not a NodePublishVolume bind mount.
		{MountPoint: "/var/lib/kubelet/pods/d/sub", Major: 0, Minor: 50, Root: "/sub", Source: src},
	}
	isTarget := func(mp string) bool { return strings.HasPrefix(mp, "/var/lib/kubelet/pods/") }

	if top, ok := topMount(infos, podB); !ok || device(top) != "0:60" {
		t.Fatalf("topMount(podB) = %v, %v", top, ok)
	}
	if _, ok := topMount(infos, "/not/mounted"); ok {
		t.Fatal("topMount() reports an unmounted path as mounted")
	}
	targets := deadTargets(infos, "dr-1", "0:60", isTarget)
	if len(targets) != 1 || targets[0].MountPoint != podA {
		t.Fatalf("deadTargets = %v; want %s only", targets, podA)
	}
	// podB's top layer is the dead one now; podC is another volume.
	if targets := deadTargets(infos, "dr-1", "0:50", isTarget); len(targets) != 1 || targets[0].MountPoint != podB {
		t.Fatalf("deadTargets(alive 0:50) = %v; want %s only", targets, podB)
	}
}

func TestPrepare(t *testing.T) {
	e := newNodeEnv(t)
	dev := e.mnt.fuse(e.staging, testVolume)
	e.mnt.kill(dev)
	e.mnt.kill(e.mnt.fuse(e.staging, testVolume)) // two dead layers
	spec := &mountpod.Spec{VolumeID: testVolume, NodeName: testNode, StagingPath: e.staging}
	if err := e.s.Prepare(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	if mounted, _, _ := e.mnt.State(e.staging); mounted {
		t.Fatal("dead mount left in place")
	}
	info, err := os.Stat(e.s.Pods.SpoolHostPath(testVolume))
	if err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("spool = %v, %v; want a 0700 directory", info, err)
	}
	if _, err := os.Stat(e.staging); err != nil {
		t.Fatalf("staging path: %v", err)
	}

	// A mount that does not go: an error, not a pod started on top of it.
	for range maxMountLayers + 1 {
		e.mnt.kill(e.mnt.fuse(e.staging, testVolume))
	}
	err = e.s.Prepare(context.Background(), spec)
	if err == nil || !strings.Contains(err.Error(), "still mounted") || strings.Contains(err.Error(), "<nil>") {
		t.Fatalf("Prepare with %d layers = %v, want an error", maxMountLayers+1, err)
	}
}

// A mount that still answers on the staging path belongs to a process still running (its pod
// stuck terminating, taken as finished): Prepare neither unmounts it nor empties its spool.
func TestPrepareLeavesLiveMount(t *testing.T) {
	e := newNodeEnv(t)
	spec := &mountpod.Spec{VolumeID: testVolume, NodeName: testNode, StagingPath: e.staging}
	if err := e.s.Prepare(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	pending := e.s.Pods.SpoolHostPath(testVolume) + "/pending"
	if err := os.WriteFile(pending, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	dev := e.mnt.fuse(e.staging, testVolume)
	if err := e.s.Prepare(context.Background(), spec); err == nil {
		t.Fatal("Prepare replaced a live mount")
	}
	if top, _ := e.mnt.top(e.staging); device(top) != dev {
		t.Fatal("the live mount was unmounted")
	}
	if _, err := os.Stat(pending); err != nil {
		t.Fatalf("the spool of a running process was emptied: %v", err)
	}
	// Once the process ended, its dead mount is replaced.
	e.mnt.kill(dev)
	if err := e.s.Prepare(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
}

// A mount pod stuck terminating (its kubelet gone) is taken as finished past stuckAfter, but while
// its mount still answers, neither the recovery nor an unstage releases it nor touches its mount:
// the process may still be draining.
func TestRecoverStuckTerminatingLiveMount(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	dev := e.stageReady()
	e.publish(e.target)
	spool := e.s.Pods.SpoolHostPath(testVolume)
	if err := os.WriteFile(spool+"/pending", []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := e.kube.CoreV1().Pods(testNS).Delete(context.Background(), e.pod().Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	e.advance(time.Hour) // way past the grace period and stuckAfter, no status from kubelet
	for range 3 {
		e.s.Recover(context.Background())
		e.advance(10 * time.Minute)
	}
	if top, _ := e.mnt.top(e.staging); device(top) != dev {
		t.Fatal("the live mount of a pod stuck terminating was unmounted")
	}
	if _, err := os.Stat(spool + "/pending"); err != nil {
		t.Fatalf("the spool of a running process was emptied: %v", err)
	}
	if e.podGone() {
		t.Fatal("the pod of a mount that still answers was released")
	}
	if c, err := e.unstage(); c != codes.Aborted || e.podGone() {
		t.Fatalf("unstage = %v (%v), want Aborted with the pod kept", c, err)
	}
	if top, _ := e.mnt.top(e.staging); device(top) != dev {
		t.Fatal("the unstage unmounted the live mount of a pod stuck terminating")
	}
	// The process ended: the volume is mounted again.
	e.mnt.kill(dev)
	e.s.Recover(context.Background())
	if e.podGone() {
		t.Fatal("no new mount pod once the former process ended")
	}
}

// A staging mount whose process hangs (neither answers nor dies) fails the repair of its volume at
// the end of stateTimeout, without holding the volume's lock nor the rounds of Recover, and its stat
// is not started again at every round while the first one is still blocked.
func TestRecoverHungMount(t *testing.T) {
	e := newNodeEnv(t)
	e.s.stateTimeout = 20 * time.Millisecond
	e.claim(map[string]string{AnnotationUID: "1000"})
	e.stageReady()
	e.exit(137, "") // the mount is dead to the API, but its process hangs on the host
	release := e.mnt.hang(e.staging)
	defer release()
	e.s.Recover(context.Background()) // counts the exit
	e.advance(time.Minute)
	before := e.mnt.statCount(e.staging)
	for range 3 {
		done := make(chan struct{})
		go func() {
			e.s.Recover(context.Background())
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("a round of Recover blocked on a mount that hangs")
		}
	}
	if n := e.mnt.statCount(e.staging) - before; n > 1 {
		t.Fatalf("%d stats of the hung mount started, want 1 at most", n)
	}
	if !e.podGone() {
		t.Fatal("the mount pod was replaced while its mount hangs")
	}
	if _, ok := e.mnt.top(e.staging); !ok {
		t.Fatal("the hung mount was unmounted")
	}
	// The process ends: the volume is mounted again.
	release()
	e.s.Recover(context.Background())
	if e.podGone() {
		t.Fatal("no new mount pod once the hung mount is dead")
	}
}

// Each replacement of the mount pod stacks a bind on the dead layers of a target path, so that
// containers mounting it with HostToContainer see it come back; past maxTargetLayers, the dead
// layers on top are unmounted first, down to the bottom one.
func TestRecoverRestacksTargets(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	dev := e.stageReady()
	e.publish(e.target)
	count := func() (n int, top string) {
		infos, _ := e.mnt.list()
		t, _ := topMount(infos, e.target)

		return layers(infos, e.target), device(t)
	}
	for i := 1; ; i++ {
		uid := e.pod().UID
		e.exit(137, "")
		e.mnt.kill(dev)
		e.s.Recover(context.Background()) // counts the exit
		e.advance(10 * time.Minute)
		e.s.Recover(context.Background()) // recreates the pod
		if e.pod().UID == uid {
			t.Fatalf("replacement %d: the pod was not recreated", i)
		}
		dev = e.running()
		before, _ := count()
		e.s.Recover(context.Background()) // rebinds
		n, top := count()
		if top != dev {
			t.Fatalf("replacement %d: target on %s, want %s", i, top, dev)
		}
		if before < maxTargetLayers {
			if n != before+1 {
				t.Fatalf("replacement %d: %d layers, then %d; want one more", i, before, n)
			}

			continue
		}
		if n != 2 {
			t.Fatalf("replacement %d with %d layers: %d left, want the bottom one and the new one", i, before, n)
		}

		break
	}
	// Unpublish takes every layer.
	if _, err := e.s.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{
		VolumeId: testVolume, TargetPath: e.target,
	}); err != nil {
		t.Fatal(err)
	}
	if n, _ := count(); n != 0 {
		t.Fatalf("%d layers left after Unpublish", n)
	}
}

// A mount pod of a published volume that exits 75 is replaced by the recovery, which reports the
// lost writes on the claim once, through the rounds that wait for its restart.
func TestRecoverReportsLostWrites(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	dev := e.stageReady()
	e.publish(e.target)
	e.exit(75, "Error: 1 file being written was not sent before the filesystem was unmounted: its changes are lost")
	e.mnt.kill(dev)
	e.s.Recover(context.Background())
	e.s.Recover(context.Background())
	e.advance(time.Minute)
	e.s.Recover(context.Background())
	if n := strings.Count(strings.Join(e.eventList(), "\n"), reasonWritesLost); n != 1 {
		t.Fatalf("%d WritesLost events, want 1", n)
	}
}

// The same, the mount pod deleted by hand (kubectl delete): its finalizer keeps it Terminating with
// the exit code of its container, and the recovery reports the lost writes before replacing it.
func TestRecoverReportsLostWritesOfDeletedPod(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	dev := e.stageReady()
	e.publish(e.target)
	pod := e.pod()
	if err := e.kube.CoreV1().Pods(testNS).Delete(context.Background(), pod.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	e.exit(75, "Error: 1 file being written was not sent before the filesystem was unmounted: its changes are lost")
	if p := e.pod(); p.DeletionTimestamp == nil {
		t.Fatal("the pod is not Terminating")
	}
	e.mnt.kill(dev)
	for range 3 {
		e.s.Recover(context.Background())
		e.advance(time.Minute)
	}
	if n := strings.Count(strings.Join(e.eventList(), "\n"), reasonWritesLost); n != 1 {
		t.Fatalf("%d WritesLost events, want 1", n)
	}
}
