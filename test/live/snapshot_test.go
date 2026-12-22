//go:build live

package live

import (
	"context"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/retyc/retycfs-k8s-csi/internal/driver"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient"
)

// TestLiveSnapshots runs the controller's snapshot paths against the real API, as the machine of
// RETYC_LIVE_DIR (the driver's default identity): a volume, a snapshot of it (taken again under
// the same name: found by it), a volume restored from it until its copy is over, the deletion of
// the source refused while the snapshot exists, then everything deleted. Kubernetes is faked.
func TestLiveSnapshots(t *testing.T) {
	c, _, _ := liveClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()

	stamp := time.Now().Format("20060102-150405")
	claim := func(name string) *corev1.PersistentVolumeClaim {
		return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "live", Annotations: map[string]string{driver.AnnotationUID: "1000"},
		}}
	}
	s := &driver.ControllerServer{
		Retyc: c.WithIdentity(nil), IdentityDir: liveDir(), Snapshots: true,
		Kube: fake.NewClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "live"}},
			claim("source"), claim("restored")),
	}
	volume := func(name, pvc string, source *csi.VolumeContentSource) *csi.CreateVolumeRequest {
		return &csi.CreateVolumeRequest{
			Name:          name,
			CapacityRange: &csi.CapacityRange{RequiredBytes: 20 << 30},
			VolumeCapabilities: []*csi.VolumeCapability{{
				AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
				AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER},
			}},
			Parameters: map[string]string{
				"csi.storage.k8s.io/pvc/name": pvc, "csi.storage.k8s.io/pvc/namespace": "live",
			},
			VolumeContentSource: source,
		}
	}
	cleanup := func(what string, err error) {
		if err != nil {
			t.Errorf("cleanup %s: %v", what, err)
		}
	}

	// The source volume.
	src, err := s.CreateVolume(ctx, volume("csi-live-snap-src-"+stamp, "source", nil))
	if err != nil {
		t.Fatalf("create source: %v", err)
	}
	srcID := src.GetVolume().GetVolumeId()
	t.Logf("source volume %s", srcID)
	defer func() {
		_, err := s.DeleteVolume(context.WithoutCancel(ctx), &csi.DeleteVolumeRequest{VolumeId: srcID})
		cleanup("source volume", err)
	}()
	// Its PV, as csi-provisioner creates it: CreateSnapshot reads the volume's identity there (no
	// Secret named: the driver's own).
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-" + srcID},
		Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{
			CSI: &corev1.CSIPersistentVolumeSource{Driver: driver.DriverName, VolumeHandle: srcID},
		}},
	}
	if _, err := s.Kube.CoreV1().PersistentVolumes().Create(ctx, pv, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create the source's PV: %v", err)
	}

	// A snapshot, then the same CreateSnapshot again (a lost answer): the API refuses the name, the
	// driver finds the snapshot by it.
	snapReq := &csi.CreateSnapshotRequest{Name: "snapshot-live-" + stamp, SourceVolumeId: srcID}
	snap, err := s.CreateSnapshot(ctx, snapReq)
	if err != nil {
		t.Fatalf("create snapshot: %v", err)
	}
	snapID := snap.GetSnapshot().GetSnapshotId()
	t.Logf("snapshot %s: %d bytes, ready %t, at %s", snapID, snap.GetSnapshot().GetSizeBytes(),
		snap.GetSnapshot().GetReadyToUse(), snap.GetSnapshot().GetCreationTime().AsTime())
	defer func() {
		_, err := s.DeleteSnapshot(context.WithoutCancel(ctx), &csi.DeleteSnapshotRequest{SnapshotId: snapID})
		cleanup("snapshot", err)
	}()
	if !snap.GetSnapshot().GetReadyToUse() {
		t.Fatal("snapshot not ready to use")
	}
	again, err := s.CreateSnapshot(ctx, snapReq)
	if err != nil || again.GetSnapshot().GetSnapshotId() != snapID {
		t.Fatalf("create snapshot again: %v, %+v, want %s", err, again.GetSnapshot(), snapID)
	}

	// The source cannot be deleted while it holds the snapshot.
	_, err = s.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: srcID})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("delete source with a snapshot: want FailedPrecondition, got %v", err)
	}

	// A volume restored from it: Unavailable while the API copies, then provisioned.
	restoreReq := volume("csi-live-snap-restored-"+stamp, "restored", &csi.VolumeContentSource{
		Type: &csi.VolumeContentSource_Snapshot{Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapID}},
	})
	var restored *csi.CreateVolumeResponse
	start := time.Now()
	for restored == nil {
		restored, err = s.CreateVolume(ctx, restoreReq)
		switch {
		case err == nil:
		case status.Code(err) == codes.Unavailable:
			t.Logf("restore: %v", err)
			select {
			case <-ctx.Done():
				t.Fatalf("restore not over: %v", ctx.Err())
			case <-time.After(5 * time.Second):
			}
		default:
			t.Fatalf("restore: %v", err)
		}
	}
	resID := restored.GetVolume().GetVolumeId()
	t.Logf("restored volume %s in %s", resID, time.Since(start).Round(time.Second))
	defer func() {
		_, err := s.DeleteVolume(context.WithoutCancel(ctx), &csi.DeleteVolumeRequest{VolumeId: resID})
		cleanup("restored volume", err)
	}()
	if resID == srcID || restored.GetVolume().GetContentSource().GetSnapshot().GetSnapshotId() != snapID {
		t.Fatalf("restored volume: %+v", restored.GetVolume())
	}
	detail, err := c.GetSpace(ctx, resID)
	if err != nil || detail.RestoreStatus != "" || detail.SourceSnapshotID == nil || *detail.SourceSnapshotID != snapID {
		t.Fatalf("restored space: %+v, %v", detail, err)
	}

	// Deleted in order: the restored volume, the snapshot (twice: idempotent), then the source.
	if _, err := s.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: resID}); err != nil {
		t.Fatalf("delete restored: %v", err)
	}
	for range 2 {
		if _, err := s.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapID}); err != nil {
			t.Fatalf("delete snapshot: %v", err)
		}
	}
	if _, err := c.GetSnapshot(ctx, snapID); !retycclient.IsSnapshotGone(err) {
		t.Fatalf("snapshot after delete: want SNAPSHOT_NOT_FOUND, got %v", err)
	}
	// The API may count the snapshot a few seconds after its deletion.
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(2 * time.Second) {
		_, err := s.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: srcID})
		if err == nil {
			break
		}
		if status.Code(err) != codes.FailedPrecondition || time.Now().After(deadline) {
			t.Fatalf("delete source: %v", err)
		}
	}
	if _, err := c.GetSpace(ctx, srcID); !retycclient.IsNotFound(err) {
		t.Fatalf("source after delete: %v", err)
	}
}
