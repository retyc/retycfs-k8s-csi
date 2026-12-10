package driver

// Snapshots of volumes, experimental (ControllerServer.Snapshots, the chart's snapshots.enabled):
// a VolumeSnapshot is a snapshot of the volume's storage space, which the API takes at once and
// atomically, and a claim restored from it is a new storage space, the API copying the files in
// the background. See doc/architecture.md, "Snapshots".
//
// A snapshot is taken by the identity that owns its volume's storage space: the one of the Secret
// its PV names (a tenant's, see snapshotIdentity), the driver's own otherwise. The VolumeSnapshotClass
// names none. csi-snapshotter deletes a snapshot with its ID alone: the ID of a tenant's snapshot
// carries its Secret (see snapshotRef).

import (
	"context"
	"fmt"
	"strings"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/retyc/retycfs-k8s-csi/internal/retycclient"
)

// errSnapshotsDisabled answers the snapshot calls while snapshots are not enabled.
var errSnapshotsDisabled = status.Error(codes.Unimplemented,
	"snapshots are not enabled (chart value snapshots.enabled)")

// Event reasons of a restore, on the claim of the volume.
const reasonRestoreFailed = "RestoreFailed"

// CreateSnapshot takes a snapshot of the volume's storage space, named after the CSI snapshot name
// (the VolumeSnapshotContent's, unique). The API refuses a name already taken in the space: the
// retry of a call whose answer was lost finds the snapshot by its name. A snapshot holds what the
// API has at that instant: the files a mount has not uploaded yet (still open, not flushed) are not
// in it.
func (s *ControllerServer) CreateSnapshot(
	ctx context.Context, req *csi.CreateSnapshotRequest,
) (*csi.CreateSnapshotResponse, error) {
	if !s.Snapshots {
		return nil, errSnapshotsDisabled
	}
	name, source := req.GetName(), req.GetSourceVolumeId()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot name is required")
	}
	if source == "" {
		return nil, status.Error(codes.InvalidArgument, "source volume ID is required")
	}

	secrets, ref, err := s.snapshotIdentity(ctx, req.GetSecrets(), source)
	if err != nil {
		return nil, err
	}
	retyc, err := s.client(ctx, secrets, "")
	if err != nil {
		return nil, err
	}
	// The snapshotter retries a call still running when its timeout fires: the second one would
	// find the name taken but not yet listed. Aborted, as for CreateVolume.
	end, err := s.beginCreate("snapshot/" + name)
	if err != nil {
		return nil, err
	}
	defer end()

	snap, err := retyc.CreateSnapshot(ctx, source, name)
	if retycclient.IsSnapshotNameTaken(err) {
		snap, err = snapshotNamed(ctx, retyc, source, name)
		if err != nil {
			return nil, err
		}
		klog.Infof("CreateSnapshot: reusing snapshot %q of storage space %q for %q", snap.ID, source, name)
	} else if err != nil {
		if retycclient.IsSpaceGone(err) {
			return nil, status.Errorf(codes.NotFound, "storage space %q of the source volume not found: %v", source, err)
		}

		return nil, finalSnapshotError(snapshotError(err, "taking snapshot %q of storage space %q", name, source))
	} else {
		klog.Infof("CreateSnapshot: took snapshot %q of storage space %q for %q (%d bytes)", snap.ID, source, name,
			snap.Size)
	}

	return &csi.CreateSnapshotResponse{Snapshot: &csi.Snapshot{
		SnapshotId:     snapshotRef{secret: ref, id: snap.ID}.String(),
		SourceVolumeId: source,
		// The least capacity a claim restored from it may request (the provisioner checks it); the
		// restore still rounds a smaller request up to the API's floor (reservedBytes).
		SizeBytes:    snap.Size,
		CreationTime: timestamppb.New(snap.CreatedAt),
		ReadyToUse:   true,
	}}, nil
}

// snapshotNamed returns the snapshot named name of storage space spaceID, which the API said exists.
func snapshotNamed(
	ctx context.Context, retyc *retycclient.Client, spaceID, name string,
) (*retycclient.Snapshot, error) {
	snaps, err := retyc.ListSnapshots(ctx, spaceID)
	if err != nil {
		return nil, snapshotError(err, "listing the snapshots of storage space %q", spaceID)
	}
	for i := range snaps {
		if snaps[i].Name == name {
			return &snaps[i], nil
		}
	}
	// Deleted between the refusal and the listing: the retry takes it again.
	return nil, status.Errorf(codes.Aborted, "snapshot %q of storage space %q: name taken but not listed, retry", name,
		spaceID)
}

// DeleteSnapshot deletes a snapshot; one already gone is success (idempotent). The API refuses
// while a claim is still being restored from it: FailedPrecondition, the snapshotter retries.
func (s *ControllerServer) DeleteSnapshot(
	ctx context.Context, req *csi.DeleteSnapshotRequest,
) (*csi.DeleteSnapshotResponse, error) {
	if !s.Snapshots {
		return nil, errSnapshotsDisabled
	}
	ref, err := parseSnapshotID(req.GetSnapshotId())
	if err != nil {
		return nil, err
	}
	id, secrets := ref.id, req.GetSecrets()
	if ref.secret != nil {
		if secrets, err = s.secretData(ctx, ref.secret); err != nil {
			return nil, err
		}
	}
	retyc, err := s.client(ctx, secrets, "")
	if err != nil {
		return nil, err
	}
	err = retyc.DeleteSnapshot(ctx, id)
	switch {
	case err == nil:
		klog.Infof("DeleteSnapshot: deleted snapshot %q", id)
	case retycclient.IsSnapshotGone(err):
		klog.Infof("DeleteSnapshot: snapshot %q already gone, treating as success", id)
	case retycclient.IsSpaceGone(err):
		// The API is deleting its storage space, and its snapshots with it.
		klog.Infof("DeleteSnapshot: the storage space of snapshot %q is being deleted, treating as success", id)
	default:
		return nil, snapshotError(err, "deleting snapshot %q", id)
	}

	return &csi.DeleteSnapshotResponse{}, nil
}

// snapshotRef is a CSI snapshot ID: the Retyc snapshot's ID, taken by the driver's identity or by
// the VolumeSnapshotClass's secrets (secret nil), or "<namespace>/<name>/<Retyc ID>" for one taken
// by the identity of that Secret, its volume's tenant identity.
type snapshotRef struct {
	secret *corev1.SecretReference
	id     string
}

func (r snapshotRef) String() string {
	if r.secret == nil {
		return r.id
	}

	return r.secret.Namespace + "/" + r.secret.Name + "/" + r.id
}

// parseSnapshotID reads a CSI snapshot ID (see snapshotRef): InvalidArgument when malformed.
func parseSnapshotID(handle string) (snapshotRef, error) {
	if handle == "" {
		return snapshotRef{}, status.Error(codes.InvalidArgument, "snapshot ID is required")
	}
	parts := strings.Split(handle, "/")
	switch {
	case len(parts) == 1:
		return snapshotRef{id: handle}, nil
	case len(parts) == 3 && parts[0] != "" && parts[1] != "" && parts[2] != "":
		return snapshotRef{secret: &corev1.SecretReference{Namespace: parts[0], Name: parts[1]}, id: parts[2]}, nil
	}

	return snapshotRef{}, status.Errorf(codes.InvalidArgument, "malformed snapshot ID %q: the Retyc snapshot ID, or "+
		"<Secret namespace>/<Secret name>/<Retyc snapshot ID>", handle)
}

// snapshotIdentity returns the identity that snapshots volume volumeID: the request's secrets when the
// VolumeSnapshotClass names some, else the Secret the volume's PV names (its controller-expand or
// node-stage secret: a tenant's identity, which owns the storage space), returned with it; nil
// secrets, the driver's own identity, for a PV that names none.
func (s *ControllerServer) snapshotIdentity(
	ctx context.Context, secrets map[string]string, volumeID string,
) (map[string]string, *corev1.SecretReference, error) {
	if len(secrets) > 0 {
		return secrets, nil, nil
	}
	if s.Kube == nil {
		return nil, nil, status.Error(codes.FailedPrecondition, "no Kubernetes client: cannot read the volume's PV")
	}
	pvs, err := findPVs(ctx, s.Kube, volumeID, nil)
	if err != nil {
		return nil, nil, status.Errorf(codes.Unavailable, "volume %s: listing PVs: %v", volumeID, err)
	}
	if len(pvs) == 0 {
		return nil, nil, status.Errorf(codes.NotFound, "volume %s: no PV of the driver has this volume handle", volumeID)
	}
	csiSource := pvs[0].Spec.CSI
	ref := csiSource.ControllerExpandSecretRef
	if ref == nil {
		ref = csiSource.NodeStageSecretRef
	}
	if ref == nil {
		return nil, nil, nil
	}
	ref = &corev1.SecretReference{Namespace: ref.Namespace, Name: ref.Name}
	if secrets, err = s.secretData(ctx, ref); err != nil {
		return nil, nil, err
	}

	return secrets, ref, nil
}

// secretData reads the identity Secret ref, as CSI secrets. A Secret gone (its RetycIdentity
// deleted) is FailedPrecondition: the snapshotter retries, and the Secret may come back.
func (s *ControllerServer) secretData(ctx context.Context, ref *corev1.SecretReference) (map[string]string, error) {
	if s.Kube == nil {
		return nil, status.Error(codes.FailedPrecondition, "no Kubernetes client: cannot read the identity Secret")
	}
	sec, err := s.Kube.CoreV1().Secrets(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, status.Errorf(codes.FailedPrecondition, "identity Secret %s/%s not found (its RetycIdentity "+
			"deleted?)", ref.Namespace, ref.Name)
	}
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "reading identity Secret %s/%s: %v", ref.Namespace, ref.Name, err)
	}
	out := make(map[string]string, len(sec.Data))
	for k, v := range sec.Data {
		out[k] = string(v)
	}

	return out, nil
}

// snapshotError maps a refusal about snapshots to a CSI status, falling back to apiError.
func snapshotError(err error, format string, args ...any) error {
	what := fmt.Sprintf(format, args...)
	switch {
	case retycclient.IsSnapshotsUnavailable(err):
		return status.Errorf(codes.FailedPrecondition, "%s: %v (the plan of the storage space's owner does not "+
			"include snapshots, or the storage space predates them)", what, err)
	case retycclient.IsSnapshotsLimit(err):
		return status.Errorf(codes.FailedPrecondition, "%s: %v (the most snapshots the plan allows: delete one)",
			what, err)
	case retycclient.IsSnapshotRestoring(err):
		return status.Errorf(codes.FailedPrecondition, "%s: %v (a claim is still being restored from it)", what, err)
	case retycclient.IsSnapshotGone(err):
		return status.Errorf(codes.NotFound, "%s: %v", what, err)
	}

	return apiError(err, "%s", what)
}

// finalSnapshotError turns a refusal of CreateSnapshot that csi-snapshotter would take for an
// operation still in progress (ResourceExhausted: no storage left) into a final one. The API takes a
// snapshot at once or refuses it: while the snapshotter believes it in progress, it keeps the
// VolumeSnapshotContent's being-created annotation and refuses to delete it.
func finalSnapshotError(err error) error {
	if st, ok := status.FromError(err); ok && st.Code() == codes.ResourceExhausted {
		return status.Error(codes.FailedPrecondition, st.Message())
	}

	return err
}

// snapshotSource returns the snapshot a CreateVolume restores, "" for an empty volume. Only
// snapshots are supported as a source, and only with snapshots enabled.
func (s *ControllerServer) snapshotSource(req *csi.CreateVolumeRequest) (string, error) {
	src := req.GetVolumeContentSource()
	if src == nil {
		return "", nil
	}
	if src.GetSnapshot() == nil {
		return "", status.Error(codes.InvalidArgument, "only a VolumeSnapshot can be the data source of a volume")
	}
	if !s.Snapshots {
		return "", status.Error(codes.InvalidArgument,
			"snapshots are not enabled (chart value snapshots.enabled): a volume cannot be restored from one")
	}
	// The restore runs as the claim's identity, whatever identity took the snapshot.
	ref, err := parseSnapshotID(src.GetSnapshot().GetSnapshotId())
	if err != nil {
		return "", err
	}

	return ref.id, nil
}

// restoreVolume starts the restore of snapshot snapshotID into a new storage space titled name and
// returns its ID once the restore is over. The claim stays Pending while the API copies the files:
// CreateVolume answers Unavailable, and the provisioner's retries follow the copy (existingRestore)
// until the space is complete.
func (s *ControllerServer) restoreVolume(
	ctx context.Context, retyc *retycclient.Client, pvc *corev1.PersistentVolumeClaim, snapshotID, name string,
	capacity int64, versioning *bool,
) (string, error) {
	snap, err := retyc.GetSnapshot(ctx, snapshotID)
	if err != nil {
		if retycclient.IsSnapshotGone(err) {
			return "", status.Errorf(codes.NotFound, "snapshot %q not found (deleted, or deleted with its volume): %v",
				snapshotID, err)
		}
		if retycclient.IsForbidden(err) {
			return "", restoreForbidden(err, snapshotID, name)
		}

		return "", snapshotError(err, "reading snapshot %q", snapshotID)
	}
	var reservation *int64
	if capacity > 0 {
		if capacity < snap.Size {
			return "", status.Errorf(codes.OutOfRange, "requested capacity %d is below the size of snapshot %q, %d bytes",
				capacity, snapshotID, snap.Size)
		}
		reservation = &capacity
	}
	res, err := retyc.RestoreSpace(ctx, snapshotID, name, reservation, versioning)
	if err != nil {
		if retycclient.IsSnapshotGone(err) {
			return "", status.Errorf(codes.NotFound, "snapshot %q not found: %v", snapshotID, err)
		}

		if retycclient.IsForbidden(err) {
			return "", restoreForbidden(err, snapshotID, name)
		}

		return "", snapshotError(err, "restoring snapshot %q for volume %q", snapshotID, name)
	}
	klog.Infof("CreateVolume: restoring snapshot %q into storage space %q for volume %q (status %q)", snapshotID,
		res.ID, name, res.RestoreStatus)
	if res.SnapshotID != snapshotID {
		return "", status.Errorf(codes.AlreadyExists, "storage space %q for volume %q was restored from snapshot %q, not %q",
			res.ID, name, res.SnapshotID, snapshotID)
	}

	return res.ID, s.checkRestore(ctx, retyc, pvc, res.ID, res.RestoreStatus, name, snapshotID)
}

// restoreForbidden is the API refusing a restore to the claim's identity (403): it must be owner or
// admin of the snapshot's storage space.
func restoreForbidden(err error, snapshotID, name string) error {
	return status.Errorf(codes.PermissionDenied, "restoring snapshot %q for volume %q: %v (the claim's identity must "+
		"be owner or admin of the snapshot's storage space: use the StorageClass of the snapshot's volume)",
		snapshotID, name, err)
}

// checkRestore tells where the restore of storage space id stands, from its restore status: nil once
// over. A copy still running is Unavailable, which the provisioner retries with its backoff. A copy
// the API gave up on is never resumed: the space is deleted, so that the next retry restores again.
func (s *ControllerServer) checkRestore(
	ctx context.Context, retyc *retycclient.Client, pvc *corev1.PersistentVolumeClaim, id, restoreStatus, name,
	snapshotID string,
) error {
	switch restoreStatus {
	case "":
		return nil
	case retycclient.RestoreFailed:
		klog.Warningf("CreateVolume: the restore of snapshot %q into storage space %q failed: deleting it", snapshotID,
			id)
		if _, err := retyc.DeleteSpace(ctx, id); err != nil && !retycclient.IsSpaceGone(err) {
			return apiError(err, "deleting storage space %q, whose restore failed", id)
		}
		s.event(pvc, corev1.EventTypeWarning, reasonRestoreFailed, "The restore of snapshot %s into storage space %s "+
			"failed: the storage space is deleted and the snapshot restored again", snapshotID, id)

		return status.Errorf(codes.Unavailable, "the restore of snapshot %q into storage space %q failed: storage space "+
			"deleted, restoring again", snapshotID, id)
	default:
		return status.Errorf(codes.Unavailable, "storage space %q of volume %q is being restored from snapshot %q "+
			"(%s): the volume is provisioned once the copy is over", id, name, snapshotID, restoreStatus)
	}
}

// existingRestore checks a storage space found under the volume's name for a CreateVolume restoring
// snapshotID: it must come from that snapshot, and be completely restored (see checkRestore). The
// listing may not report the restore: the space's own route is read.
func (s *ControllerServer) existingRestore(
	ctx context.Context, retyc *retycclient.Client, pvc *corev1.PersistentVolumeClaim, dr retycclient.Space,
	snapshotID, name string,
) error {
	detail, err := retyc.GetSpace(ctx, dr.ID)
	if err != nil {
		return apiError(err, "reading storage space %q", dr.ID)
	}
	if detail.SourceSnapshotID == nil || *detail.SourceSnapshotID != snapshotID {
		from := "no snapshot"
		if detail.SourceSnapshotID != nil {
			from = "snapshot " + *detail.SourceSnapshotID
		}

		return status.Errorf(codes.AlreadyExists, "storage space %q for volume %q comes from %s, not snapshot %q",
			dr.ID, name, from, snapshotID)
	}

	return s.checkRestore(ctx, retyc, pvc, dr.ID, detail.RestoreStatus, name, snapshotID)
}

// dropRestoreOfDeletedClaim deletes the storage space restored for a claim deleted meanwhile. The
// provisioner retries CreateVolume until a final answer even once the claim is gone, and NotFound is
// final: without this, a claim deleted while the API copies the files would leave its storage space,
// and its reservation, behind. Only a space of the volume's name, restored from this snapshot and
// owned by the identity, is deleted; a failure is logged, the answer stays NotFound.
func (s *ControllerServer) dropRestoreOfDeletedClaim(ctx context.Context, secrets map[string]string, name,
	snapshotID string,
) {
	// No namespace check: it may be gone with the claim, and the identity comes from the class's
	// secrets, resolved by the provisioner.
	retyc, err := s.client(ctx, secrets, "")
	if err != nil {
		klog.Warningf("CreateVolume: claim of volume %q gone, its restore not looked up: %v", name, err)

		return
	}
	list, err := retyc.ListSpaces(ctx)
	if err != nil {
		klog.Warningf("CreateVolume: claim of volume %q gone, its restore not looked up: %v", name, err)

		return
	}
	for _, dr := range list.Items {
		if dr.Title != name || dr.Role != retycclient.RoleOwner {
			continue
		}
		detail, err := retyc.GetSpace(ctx, dr.ID)
		if err != nil || detail.SourceSnapshotID == nil || *detail.SourceSnapshotID != snapshotID {
			continue
		}
		if _, err := retyc.DeleteSpace(ctx, dr.ID); err != nil && !retycclient.IsSpaceGone(err) {
			klog.Warningf("CreateVolume: claim of volume %q gone, deleting its restored storage space %q: %v", name,
				dr.ID, err)

			continue
		}
		klog.Infof("CreateVolume: claim of volume %q gone, deleted its restored storage space %q", name, dr.ID)
	}
}

// checkNoSnapshots refuses, with FailedPrecondition, to delete a storage space that holds snapshots:
// the API would delete them with it, and their VolumeSnapshots would stay ready to use but not
// restorable. The provisioner retries, and the PV stays Released, until they are deleted. A space
// already gone has nothing to protect.
func checkNoSnapshots(ctx context.Context, retyc *retycclient.Client, id string) error {
	sp, err := retyc.GetSpace(ctx, id)
	if err != nil {
		if retycclient.IsSpaceGone(err) {
			return nil
		}

		return apiError(err, "reading storage space %q", id)
	}
	if sp.SnapshotsCount != nil && *sp.SnapshotsCount > 0 {
		return status.Errorf(codes.FailedPrecondition, "storage space %q holds %d snapshot(s), which deleting it would "+
			"delete: delete its VolumeSnapshots (or `retyc space snapshot rm`) first", id, *sp.SnapshotsCount)
	}

	return nil
}
