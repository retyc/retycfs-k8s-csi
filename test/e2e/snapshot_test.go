//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// snapshotClass is the chart's VolumeSnapshotClass of the cluster-wide identity.
const snapshotClass = "retycfs-snapshot"

// TestSnapshot (experimental, chart value snapshots.enabled): a VolumeSnapshot of a claim, then a
// claim restored from it on the other node. The restored volume holds the dataset as it was when
// the snapshot was taken, not what was written after, and can be written. The source volume is not
// deleted while its snapshot exists: its PV stays Released and its storage space listed, until the
// snapshot is deleted.
func TestSnapshot(t *testing.T) {
	s := Begin(t)
	s.requireSnapshots()
	c := s.NewClaim("data", nil)
	s.StartPod(PodSpec{Name: "writer", Node: s.Server, Claim: c.Name, UID: ownerUID})
	d := NewDataset(SmallDataset("snapshot"))
	s.WriteDataset("writer", d)
	s.VerifyDataset("writer", d, crossNodeDelay)

	s.TakeSnapshot("snap", c.Name)
	// Written after the snapshot: neither in the restored volume.
	script := fmt.Sprintf("cd /data/%s && echo after > after && rm %s", d.Root, d.Files[0].Path)
	if out, err := s.Sh(s.Ctx, s.NS, "writer", script); err != nil {
		t.Fatalf("writing after the snapshot: %v: %s", err, out)
	}

	start := time.Now()
	r := s.NewClaimFromSnapshot("restored", "snap", 10*time.Minute)
	t.Logf("restored claim bound in %s", time.Since(start).Round(time.Second))
	if r.Handle == c.Handle {
		t.Fatalf("the restored claim reuses the source's storage space %s", c.Handle)
	}
	s.StartPod(PodSpec{Name: "reader", Node: s.OtherNode(), Claim: r.Name, UID: ownerUID})
	s.VerifyDataset("reader", d, crossNodeDelay)
	if out, err := s.Sh(s.Ctx, s.NS, "reader", "echo restored > /data/written && cat /data/written"); err != nil ||
		strings.TrimSpace(out) != "restored" {
		t.Fatalf("writing to the restored volume: %v: %q", err, out)
	}

	// The source claim goes: its volume stays while the snapshot exists.
	s.deletePod("writer")
	if err := s.Kube.CoreV1().PersistentVolumeClaims(s.NS).Delete(s.Ctx, c.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("deleting claim %s: %v", c.Name, err)
	}
	err := poll(s.Ctx, time.Minute, 3*time.Second, func(ctx context.Context) (bool, error) {
		pv, err := s.Kube.CoreV1().PersistentVolumes().Get(ctx, c.PV, metav1.GetOptions{})
		if err != nil {
			return false, err
		}

		return pv.Status.Phase == corev1.VolumeReleased, nil
	})
	if err != nil {
		t.Fatalf("PV %s of the deleted claim not Released: %v", c.PV, err)
	}
	// Several DeleteVolume retries of the provisioner, all refused.
	time.Sleep(30 * time.Second)
	if _, err := s.Kube.CoreV1().PersistentVolumes().Get(s.Ctx, c.PV, metav1.GetOptions{}); err != nil {
		t.Fatalf("PV %s deleted while its snapshot exists: %v", c.PV, err)
	}
	if ids, err := s.RetycSpaceIDs(s.Ctx); err != nil || !ids[c.Handle] {
		t.Fatalf("storage space %s deleted while its snapshot exists (err %v)", c.Handle, err)
	}

	// Once the snapshot is gone, the provisioner deletes the volume (checked at teardown).
	if out, err := s.Kubectl(s.Ctx, nil, "delete", "volumesnapshot", "-n", s.NS, "snap", "--wait",
		"--timeout=2m"); err != nil {
		t.Fatalf("deleting the snapshot: %v: %s", err, out)
	}
}

// requireSnapshots skips the scenario unless the chart renders the VolumeSnapshotClass (snapshots
// enabled, the snapshot CRDs installed).
func (s *Scenario) requireSnapshots() {
	s.T.Helper()
	if out, err := s.Kubectl(s.Ctx, nil, "get", "volumesnapshotclass", snapshotClass); err != nil {
		s.T.Skipf("no VolumeSnapshotClass %s (chart value snapshots.enabled, snapshot CRDs): %v: %s",
			snapshotClass, err, out)
	}
}

// TakeSnapshot creates the VolumeSnapshot name of a claim of the scenario and waits until it is
// ready to use.
func (s *Scenario) TakeSnapshot(name, claim string) {
	s.T.Helper()
	manifest := fmt.Sprintf(`apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata:
  name: %s
  namespace: %s
spec:
  volumeSnapshotClassName: %s
  source:
    persistentVolumeClaimName: %s
`, name, s.NS, snapshotClass, claim)
	if out, err := s.Kubectl(s.Ctx, strings.NewReader(manifest), "apply", "-f", "-"); err != nil {
		s.T.Fatalf("creating VolumeSnapshot %s: %v: %s", name, err, out)
	}
	var last string
	err := poll(s.Ctx, 2*time.Minute, 2*time.Second, func(ctx context.Context) (bool, error) {
		out, err := s.Kubectl(ctx, nil, "get", "volumesnapshot", "-n", s.NS, name, "-o",
			"jsonpath={.status.readyToUse} {.status.error.message}")
		last = out

		return err == nil && strings.HasPrefix(out, "true"), nil
	})
	if err != nil {
		s.T.Fatalf("VolumeSnapshot %s not ready: %v (status: %q; events: %s)", name, err, last,
			s.events("VolumeSnapshot", name))
	}
	s.T.Logf("VolumeSnapshot %s of claim %s ready", name, claim)
}

// deletePod deletes a pod of the scenario and waits until it is gone.
func (s *Scenario) deletePod(name string) {
	s.T.Helper()
	if err := s.Kube.CoreV1().Pods(s.NS).Delete(s.Ctx, name, metav1.DeleteOptions{}); err != nil {
		s.T.Fatalf("deleting pod %s: %v", name, err)
	}
	err := poll(s.Ctx, 2*time.Minute, 2*time.Second, func(ctx context.Context) (bool, error) {
		_, err := s.Kube.CoreV1().Pods(s.NS).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}

		return false, err
	})
	if err != nil {
		s.T.Fatalf("pod %s not deleted: %v", name, err)
	}
}
