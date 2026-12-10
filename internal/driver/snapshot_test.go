package driver

import (
	"context"
	"net/http"
	"slices"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/retyc/retyc-cli/core/api"

	"github.com/retyc/retycfs-k8s-csi/internal/retycclient/retyctest"
)

// snapshotController is f.controller with snapshots enabled, and the PVs of volumes dr-1 and
// dr-404, which name no secret (the driver's own identity).
func (f *fakeRetyc) snapshotController(annotations map[string]string) *ControllerServer {
	s := f.controller(claim(annotations))
	s.Snapshots = true
	addPV(f.t, s, "dr-1", nil)
	addPV(f.t, s, "dr-404", nil)

	return s
}

// addPV adds the PV of volume id to the fake Kubernetes API, naming Secret ref (nil: none) as
// csi-provisioner does for a tenant class.
func addPV(t *testing.T, s *ControllerServer, id string, ref *corev1.SecretReference) {
	t.Helper()
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-" + id},
		Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{
			CSI: &corev1.CSIPersistentVolumeSource{
				Driver: DriverName, VolumeHandle: id, ControllerExpandSecretRef: ref, NodeStageSecretRef: ref,
			},
		}},
	}
	if _, err := s.Kube.CoreV1().PersistentVolumes().Create(context.Background(), pv, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

// addSecret adds Secret ref holding secrets to the fake Kubernetes API.
func addSecret(t *testing.T, s *ControllerServer, ref *corev1.SecretReference, secrets map[string]string) {
	t.Helper()
	data := map[string][]byte{}
	for k, v := range secrets {
		data[k] = []byte(v)
	}
	sec := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ref.Namespace, Name: ref.Name}, Data: data}
	if _, err := s.Kube.CoreV1().Secrets(ref.Namespace).Create(context.Background(), sec,
		metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

// The snapshot of a tenant's volume is taken by the identity of the Secret its PV names, carried
// in the snapshot ID for its deletion; a claim restored from it runs as its own identity.
func TestSnapshot_TenantIdentityFromThePV(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("tenant", api.Dataroom{ID: "dr-t", Title: "pvc-t"})
	s := f.snapshotController(nil)
	ref := &corev1.SecretReference{Namespace: "retycfs-system", Name: "retycfs-identity-team-a"}
	addPV(t, s, "dr-t", ref)

	// The Secret not there (its RetycIdentity deleted): retried.
	req := &csi.CreateSnapshotRequest{Name: "snapshot-t", SourceVolumeId: "dr-t"}
	_, err := s.CreateSnapshot(context.Background(), req)
	wantCode(t, err, codes.FailedPrecondition)

	addSecret(t, s, ref, f.tenantSecrets("tenant", "uid-team-a"))
	f.srv.ResetLog()
	resp, err := s.CreateSnapshot(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	snaps := f.srv.Snapshots()
	if len(snaps) != 1 {
		t.Fatalf("snapshots = %+v", snaps)
	}
	var snapID string
	for k := range snaps {
		snapID = k
	}
	id := resp.GetSnapshot().GetSnapshotId()
	if want := "retycfs-system/retycfs-identity-team-a/" + snapID; id != want {
		t.Fatalf("snapshot ID = %q, want %q", id, want)
	}
	if got, want := f.calls(), []string{"tenant " + retyctest.RouteCreateSnapshot}; !slices.Equal(got, want) {
		t.Fatalf("calls = %q, want %q", got, want)
	}

	// A claim restored from it gets the Retyc snapshot's ID (it is restored as the claim's identity).
	if got, err := s.snapshotSource(restoreRequest(id)); err != nil || got != snapID {
		t.Fatalf("restore source = %q, %v, want %q", got, err, snapID)
	}

	// No PV for the volume, a malformed ID.
	_, err = s.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{Name: "s", SourceVolumeId: "dr-x"})
	wantCode(t, err, codes.NotFound)
	_, err = s.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{SnapshotId: "a/b"})
	wantCode(t, err, codes.InvalidArgument)

	f.srv.ResetLog()
	if _, err := s.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{SnapshotId: id}); err != nil {
		t.Fatal(err)
	}
	if got, want := f.calls(), []string{"tenant " + retyctest.RouteDeleteSnapshot}; !slices.Equal(got, want) {
		t.Fatalf("calls = %q, want %q", got, want)
	}
	if n := len(f.srv.Snapshots()); n != 0 {
		t.Fatalf("%d snapshots left", n)
	}
}

func TestCreateSnapshot_TakesAndFindsItAgain(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
	f.srv.SetSnapshotSize(1234)
	s := f.snapshotController(nil)
	req := &csi.CreateSnapshotRequest{Name: "snapshot-1", SourceVolumeId: "dr-1"}

	resp, err := s.CreateSnapshot(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	snap := resp.GetSnapshot()
	if snap.GetSnapshotId() == "" || snap.GetSourceVolumeId() != "dr-1" || snap.GetSizeBytes() != 1234 ||
		!snap.GetReadyToUse() || snap.GetCreationTime() == nil {
		t.Fatalf("snapshot = %+v", snap)
	}

	// A retry whose answer was lost: the API refuses the name, the snapshot is found by it.
	f.srv.ResetLog()
	again, err := s.CreateSnapshot(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if again.GetSnapshot().GetSnapshotId() != snap.GetSnapshotId() {
		t.Fatalf("retry = %+v, want %s", again.GetSnapshot(), snap.GetSnapshotId())
	}
	want := []string{"default " + retyctest.RouteCreateSnapshot, "default " + retyctest.RouteListSnapshots}
	if got := f.calls(); !slices.Equal(got, want) {
		t.Fatalf("calls = %q, want %q", got, want)
	}
	if n := len(f.srv.Snapshots()); n != 1 {
		t.Fatalf("%d snapshots, want 1", n)
	}
}

func TestCreateSnapshot_Refusals(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})

	_, err := f.controller().CreateSnapshot(context.Background(),
		&csi.CreateSnapshotRequest{Name: "snapshot-1", SourceVolumeId: "dr-1"})
	wantCode(t, err, codes.Unimplemented)

	s := f.snapshotController(nil)
	for _, tc := range []struct {
		name string
		req  *csi.CreateSnapshotRequest
		fail *retyctest.Response
		want codes.Code
	}{
		{"no name", &csi.CreateSnapshotRequest{SourceVolumeId: "dr-1"}, nil, codes.InvalidArgument},
		{"no source", &csi.CreateSnapshotRequest{Name: "s"}, nil, codes.InvalidArgument},
		{"unknown space", &csi.CreateSnapshotRequest{Name: "s", SourceVolumeId: "dr-404"}, nil, codes.NotFound},
		{"not in plan", &csi.CreateSnapshotRequest{Name: "s", SourceVolumeId: "dr-1"},
			&retyctest.Response{Status: http.StatusForbidden, Code: api.CodeSnapshotsNotInPlan}, codes.FailedPrecondition},
		{"limit", &csi.CreateSnapshotRequest{Name: "s", SourceVolumeId: "dr-1"},
			&retyctest.Response{Status: http.StatusBadRequest, Code: api.CodeSnapshotsLimit}, codes.FailedPrecondition},
		// Final for csi-snapshotter, which would keep a ResourceExhausted content undeletable.
		{"no storage", &csi.CreateSnapshotRequest{Name: "s", SourceVolumeId: "dr-1"},
			&retyctest.Response{Status: http.StatusForbidden, Code: api.CodeStorageExceeded}, codes.FailedPrecondition},
		{"not owner", &csi.CreateSnapshotRequest{Name: "s", SourceVolumeId: "dr-1"},
			&retyctest.Response{Status: http.StatusForbidden, Code: api.CodeRoleForbidden}, codes.PermissionDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.fail != nil {
				f.srv.FailOnce(retyctest.RouteCreateSnapshot, *tc.fail)
			}
			_, err := s.CreateSnapshot(context.Background(), tc.req)
			wantCode(t, err, tc.want)
		})
	}
}

func TestDeleteSnapshot(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
	snap := f.srv.AddSnapshot(t, "dr-1", "snapshot-1", 0)
	s := f.snapshotController(nil)

	for range 2 { // the second one finds it gone: success
		if _, err := s.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{SnapshotId: snap.ID}); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(f.srv.Snapshots()); n != 0 {
		t.Fatalf("%d snapshots left", n)
	}

	_, err := s.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{})
	wantCode(t, err, codes.InvalidArgument)
	f.srv.FailOnce(retyctest.RouteDeleteSnapshot, retyctest.Response{
		Status: http.StatusConflict, Code: api.CodeSnapshotRestoring,
	})
	_, err = s.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{SnapshotId: "snap-9"})
	wantCode(t, err, codes.FailedPrecondition)
	// Its storage space being deleted: the snapshot goes with it.
	f.srv.FailOnce(retyctest.RouteDeleteSnapshot, retyctest.Response{
		Status: http.StatusNotFound, Code: api.CodeDataroomNotFound,
	})
	if _, err := s.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{SnapshotId: "snap-9"}); err != nil {
		t.Fatal(err)
	}
	// A 404 without the API's code says nothing of the snapshot.
	f.srv.FailOnce(retyctest.RouteDeleteSnapshot, retyctest.Response{Status: http.StatusNotFound})
	_, err = s.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{SnapshotId: "snap-9"})
	if err == nil {
		t.Fatal("a 404 without code taken for a deleted snapshot")
	}
}

// restoreRequest is createRequest restoring snapshot id.
func restoreRequest(id string) *csi.CreateVolumeRequest {
	req := createRequest()
	req.VolumeContentSource = &csi.VolumeContentSource{
		Type: &csi.VolumeContentSource_Snapshot{Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: id}},
	}

	return req
}

func TestCreateVolume_RestoresFromSnapshot(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-0"})
	snap := f.srv.AddSnapshot(t, "dr-1", "snapshot-1", 1<<30)
	s := f.snapshotController(map[string]string{
		AnnotationUID: "1000", AnnotationInitialMembers: "alice@acme.fr:admin",
	})
	ctx := context.Background()

	// The restore starts; the claim stays Pending while the API copies the files.
	_, err := s.CreateVolume(ctx, restoreRequest(snap.ID))
	wantCode(t, err, codes.Unavailable)
	body := f.created()
	if body["title"] != "pvc-1" || body["source_snapshot_id"] != snap.ID || body["storage_capacity"] != float64(25<<30) {
		t.Fatalf("restore = %v", body)
	}
	const restored = "dr-new-1"

	// A retry during the copy restores nothing again.
	_, err = s.CreateVolume(ctx, restoreRequest(snap.ID))
	wantCode(t, err, codes.Unavailable)
	if bodies, _ := f.bodies(retyctest.RouteCreateSpace); len(bodies) != 1 {
		t.Fatalf("%d restores, want 1", len(bodies))
	}
	if _, members, _, _ := f.srv.Space(restored); len(members) != 0 {
		t.Fatalf("members added during the copy: %v", members)
	}

	// The copy is over: the volume is provisioned, its initial members added.
	f.srv.SetSpaceRestoreStatus(t, restored, "")
	resp, err := s.CreateVolume(ctx, restoreRequest(snap.ID))
	if err != nil {
		t.Fatal(err)
	}
	if v := resp.GetVolume(); v.GetVolumeId() != restored || v.GetCapacityBytes() != 25<<30 ||
		v.GetContentSource().GetSnapshot().GetSnapshotId() != snap.ID {
		t.Fatalf("volume = %+v", v)
	}
	s.Wait()
	if _, members, _, _ := f.srv.Space(restored); len(members) != 1 || members[0].Email != "alice@acme.fr" {
		t.Fatalf("members = %v", members)
	}
}

func TestCreateVolume_RestoreOfDeletedClaimIsDropped(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-0"})
	snap := f.srv.AddSnapshot(t, "dr-1", "snapshot-1", 0)
	s := f.snapshotController(map[string]string{AnnotationUID: "1000"})
	ctx := context.Background()

	_, err := s.CreateVolume(ctx, restoreRequest(snap.ID))
	wantCode(t, err, codes.Unavailable)
	if _, _, _, ok := f.srv.Space("dr-new-1"); !ok {
		t.Fatal("no restore started")
	}

	// The claim is deleted during the copy: the provisioner retries until a final answer.
	if err := s.Kube.CoreV1().PersistentVolumeClaims("team-a").Delete(ctx, "data", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	_, err = s.CreateVolume(ctx, restoreRequest(snap.ID))
	wantCode(t, err, codes.NotFound)
	if _, _, _, ok := f.srv.Space("dr-new-1"); ok {
		t.Fatal("the restored storage space of the deleted claim is left behind")
	}
	if _, _, _, ok := f.srv.Space("dr-1"); !ok {
		t.Fatal("the snapshot's storage space was deleted")
	}
}

func TestCreateVolume_RestoreOverAtOnce(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-0"})
	snap := f.srv.AddSnapshot(t, "dr-1", "snapshot-1", 0)
	f.srv.SetRestoreStatus("")
	s := f.snapshotController(map[string]string{AnnotationUID: "1000"})
	req := restoreRequest(snap.ID)
	req.MutableParameters = map[string]string{versioningParameter: "false"}

	resp, err := s.CreateVolume(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	// The VolumeAttributesClass applies to a restore as to a creation.
	if body := f.created(); body["versioning_enabled"] != false {
		t.Fatalf("restore = %v", body)
	}
	v := resp.GetVolume()
	if v.GetVolumeId() != "dr-new-1" || v.GetContentSource().GetSnapshot().GetSnapshotId() != snap.ID {
		t.Fatalf("volume = %+v", v)
	}
}

func TestCreateVolume_RestoreFailedIsRestartedOnRetry(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-0"})
	snap := f.srv.AddSnapshot(t, "dr-1", "snapshot-1", 0)
	f.srv.SetRestoreStatus(api.RestoreStatusFailed)
	s := f.snapshotController(map[string]string{AnnotationUID: "1000"})
	ctx := context.Background()

	_, err := s.CreateVolume(ctx, restoreRequest(snap.ID))
	wantCode(t, err, codes.Unavailable)
	if _, _, _, ok := f.srv.Space("dr-new-1"); ok {
		t.Fatal("the space whose restore failed is not deleted")
	}

	f.srv.SetRestoreStatus("")
	resp, err := s.CreateVolume(ctx, restoreRequest(snap.ID))
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetVolume().GetVolumeId() != "dr-new-2" {
		t.Fatalf("volume = %+v", resp.GetVolume())
	}
}

func TestCreateVolume_RestoreRefusals(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-0"})
	big := f.srv.AddSnapshot(t, "dr-1", "big", 30<<30)
	ctx := context.Background()
	annotations := map[string]string{AnnotationUID: "1000"}

	_, err := f.controller(claim(annotations)).CreateVolume(ctx, restoreRequest(big.ID))
	wantCode(t, err, codes.InvalidArgument) // snapshots disabled

	s := f.snapshotController(annotations)
	clone := createRequest()
	clone.VolumeContentSource = &csi.VolumeContentSource{
		Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "dr-1"}},
	}
	_, err = s.CreateVolume(ctx, clone)
	wantCode(t, err, codes.InvalidArgument)

	_, err = s.CreateVolume(ctx, restoreRequest(big.ID)) // 25 GiB requested
	wantCode(t, err, codes.OutOfRange)

	_, err = s.CreateVolume(ctx, restoreRequest("snap-404"))
	wantCode(t, err, codes.NotFound)

	// A snapshot of a storage space the claim's identity does not own: 403, never taken for gone.
	f.space("other", api.Dataroom{ID: "dr-o", Title: "other"})
	foreign := f.srv.AddSnapshot(t, "dr-o", "foreign", 0)
	_, err = s.CreateVolume(ctx, restoreRequest(foreign.ID))
	wantCode(t, err, codes.PermissionDenied)
	_, err = s.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: foreign.ID})
	wantCode(t, err, codes.PermissionDenied)
	if _, ok := f.srv.Snapshots()[foreign.ID]; !ok {
		t.Fatal("a snapshot of another identity was deleted")
	}

	if bodies, _ := f.bodies(retyctest.RouteCreateSpace); len(bodies) != 0 {
		t.Fatalf("restores = %v", bodies)
	}

	// A space of the volume's name that does not come from the snapshot.
	f.space("default", api.Dataroom{ID: "dr-2", Title: "pvc-1"})
	small := f.srv.AddSnapshot(t, "dr-1", "small", 0)
	_, err = s.CreateVolume(ctx, restoreRequest(small.ID))
	wantCode(t, err, codes.AlreadyExists)
}

func TestDeleteVolume_RefusedWhileSnapshotsRemain(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
	snap := f.srv.AddSnapshot(t, "dr-1", "snapshot-1", 0)
	s := f.snapshotController(nil)
	ctx := context.Background()

	_, err := s.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: "dr-1"})
	wantCode(t, err, codes.FailedPrecondition)
	if _, _, _, ok := f.srv.Space("dr-1"); !ok {
		t.Fatal("storage space deleted with its snapshot")
	}

	if _, err := s.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snap.ID}); err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second one finds it gone: success
		if _, err := s.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: "dr-1"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, _, ok := f.srv.Space("dr-1"); ok {
		t.Fatal("storage space not deleted")
	}
}

func TestDeleteVolume_SnapshotsDisabledDeletesAsBefore(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
	f.srv.AddSnapshot(t, "dr-1", "snapshot-1", 0)

	_, err := f.controller().DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: "dr-1"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"default " + retyctest.RouteDeleteSpace}
	if got := f.calls(); !slices.Equal(got, want) {
		t.Fatalf("calls = %q, want %q", got, want)
	}
}

func TestControllerGetCapabilities_Snapshots(t *testing.T) {
	has := func(s *ControllerServer) bool {
		resp, err := s.ControllerGetCapabilities(context.Background(), nil)
		if err != nil {
			t.Fatal(err)
		}

		return slices.ContainsFunc(resp.GetCapabilities(), func(c *csi.ControllerServiceCapability) bool {
			return c.GetRpc().GetType() == csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT
		})
	}
	if has(&ControllerServer{}) || !has(&ControllerServer{Snapshots: true}) {
		t.Fatal("CREATE_DELETE_SNAPSHOT must follow Snapshots")
	}
}
