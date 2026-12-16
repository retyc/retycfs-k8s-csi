package driver

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog/v2"

	"github.com/retyc/retycfs-k8s-csi/internal/identity"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient"
)

// ControllerServer implements csi.ControllerServer on the Retyc API (retycclient). 1 CSI volume = 1
// Retyc storage space, titled after the CSI-generated volume name (req.GetName(), always unique),
// and identified by the space ID (the volume handle).
type ControllerServer struct {
	csi.UnimplementedControllerServer
	// Retyc is the API client without an identity: each request gets a copy that calls as its
	// identity (see client).
	Retyc *retycclient.Client
	// IdentityDir holds the driver's default identity (its Secret, mounted), read at each request
	// that carries no CSI secrets.
	IdentityDir string
	// Kube reads the claim behind a CreateVolume request (its annotations) and the namespace of a
	// tenant identity. In-cluster client in production, k8s.io/client-go/kubernetes/fake in tests.
	Kube kubernetes.Interface
	// Events records on the claims what their owners must know (initial members); nil records
	// nothing.
	Events record.EventRecorder
	// Snapshots enables the snapshots of volumes and the restore of a volume from one, experimental
	// (see snapshot.go).
	Snapshots bool

	// members tracks the detached additions of initial members (see addInitialMembers), so that
	// tests can wait for them.
	members sync.WaitGroup

	// mu guards creating and memberSpaces.
	mu sync.Mutex
	// creating holds the volume names a CreateVolume of this process is working on (see
	// beginCreate).
	creating map[string]struct{}
	// memberSpaces holds the storage spaces whose initial members this process adds or added, with
	// when it finished (zero while running), so that a retry reusing the space tells the claim the
	// truth about them (see reusedSpaceMembers).
	memberSpaces map[string]time.Time
}

// beginCreate marks volume name as being created by this process and returns the function that
// unmarks it; a name already marked is Aborted, as CSI prescribes for an operation pending on the
// same volume. It does not wait like keyLock: the waiting call would answer a provisioner that has
// already given up on it, while Aborted makes it retry with its backoff.
func (s *ControllerServer) beginCreate(name string) (end func(), err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, pending := s.creating[name]; pending {
		return nil, status.Errorf(codes.Aborted, "an operation is pending for volume %q", name)
	}
	if s.creating == nil {
		s.creating = map[string]struct{}{}
	}
	s.creating[name] = struct{}{}

	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.creating, name)
	}, nil
}

// client returns the retyc client of a request, running as the tenant's identity when the request
// carries secrets, the driver's default one otherwise (see resolveIdentity). namespace is the
// claim's namespace, which a tenant identity must have been enrolled for; "" skips that check, for
// the requests that do not name the claim (delete, expand, modify: the volume was created by then).
func (s *ControllerServer) client(
	ctx context.Context, secrets map[string]string, namespace string,
) (*retycclient.Client, error) {
	creds, err := resolveIdentity(secrets, s.IdentityDir, nil)
	if err != nil {
		return nil, err
	}
	if namespace != "" {
		if err := checkIdentityNamespace(ctx, s.Kube, creds, namespace); err != nil {
			return nil, err
		}
	}

	return s.Retyc.WithIdentity(creds), nil
}

func (s *ControllerServer) ControllerGetCapabilities(
	context.Context, *csi.ControllerGetCapabilitiesRequest,
) (*csi.ControllerGetCapabilitiesResponse, error) {
	capability := func(t csi.ControllerServiceCapability_RPC_Type) *csi.ControllerServiceCapability {
		return &csi.ControllerServiceCapability{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{Type: t},
			},
		}
	}

	caps := []*csi.ControllerServiceCapability{
		capability(csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME),
		capability(csi.ControllerServiceCapability_RPC_EXPAND_VOLUME),
		capability(csi.ControllerServiceCapability_RPC_MODIFY_VOLUME),
	}
	if s.Snapshots {
		caps = append(caps, capability(csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT))
	}

	return &csi.ControllerGetCapabilitiesResponse{Capabilities: caps}, nil
}

// isSupportedCapability accepts any filesystem-mount access mode (single- or multi-node); block
// volumes are rejected — a FUSE mount is a filesystem, not a raw device.
func isSupportedCapability(cap *csi.VolumeCapability) bool {
	if cap.GetBlock() != nil {
		return false
	}
	switch cap.GetAccessMode().GetMode() {
	case csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
		csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
		csi.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER,
		csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER:
		return true
	default:
		return false
	}
}

// Parameters. The csi.storage.k8s.io/ prefix is reserved for the sidecars: secret references
// (stripped before the call) and the claim metadata added by csi-provisioner
// --extra-create-metadata (or csi-resizer --extra-modify-metadata).
const (
	kubernetesParameterPrefix = "csi.storage.k8s.io/"
	pvcNameParameter          = kubernetesParameterPrefix + "pvc/name"
	pvcNamespaceParameter     = kubernetesParameterPrefix + "pvc/namespace"
	// versioningParameter is the VolumeAttributesClass parameter applied by ControllerModifyVolume
	// (and at creation, from CreateVolumeRequest.mutable_parameters).
	versioningParameter = "versioning"
)

// Volume context keys, persisted on the PV (spec.csi.volumeAttributes) and handed to
// NodeStageVolume, which reads the claim's annotations from them.
const (
	volumeContextPVCName   = "pvcName"
	volumeContextNamespace = "pvcNamespace"
)

// checkParameters rejects StorageClass parameters the driver does not know. The driver has none
// of its own: only the sidecars' csi.storage.k8s.io/* keys are accepted.
func checkParameters(params map[string]string) error {
	for key := range params {
		if !strings.HasPrefix(key, kubernetesParameterPrefix) {
			return status.Errorf(codes.InvalidArgument, "unknown parameter %q", key)
		}
	}

	return nil
}

// parseMutableParameters reads the VolumeAttributesClass parameters. versioning is nil when the
// class does not set it. Unknown keys are refused, except the sidecars' csi.storage.k8s.io/* ones.
func parseMutableParameters(params map[string]string) (versioning *bool, err error) {
	for key, value := range params {
		switch {
		case key == versioningParameter:
			v, err := strconv.ParseBool(value)
			if err != nil {
				return nil, status.Errorf(codes.InvalidArgument,
					"mutable parameter %s = %q: want true or false", key, value)
			}
			versioning = &v
		case strings.HasPrefix(key, kubernetesParameterPrefix):
		default:
			return nil, status.Errorf(codes.InvalidArgument, "unknown mutable parameter %q", key)
		}
	}

	return versioning, nil
}

// MinSpaceCapacity is the smallest storage reservation the Retyc API accepts for a storage space
// (20 GiB: below it, 422 "must be at least 21474836480 bytes"). A smaller request is rounded up to
// it, as a block storage rounds up to its allocation unit, and the volume reports the real size.
const MinSpaceCapacity int64 = 20 << 30

// reservedBytes validates a capacity range and returns the reservation to make: its required bytes
// rounded up to MinSpaceCapacity, or 0 (no reservation, the owner's plan bounds the space)
// when the range is unset. A limit below the floor cannot be met: OutOfRange.
func reservedBytes(r *csi.CapacityRange) (int64, error) {
	required, limit := r.GetRequiredBytes(), r.GetLimitBytes()
	if required < 0 || limit < 0 {
		return 0, status.Error(codes.InvalidArgument, "capacity range must not be negative")
	}
	if limit > 0 && required > limit {
		return 0, status.Errorf(codes.OutOfRange,
			"required_bytes %d is above limit_bytes %d", required, limit)
	}
	if required == 0 && limit == 0 {
		return 0, nil
	}
	if limit > 0 && limit < MinSpaceCapacity {
		return 0, status.Errorf(codes.OutOfRange,
			"limit_bytes %d is below the smallest storage space reservation, %d bytes (20 GiB)", limit, MinSpaceCapacity)
	}

	return max(required, MinSpaceCapacity), nil
}

func (s *ControllerServer) CreateVolume(
	ctx context.Context, req *csi.CreateVolumeRequest,
) (*csi.CreateVolumeResponse, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "volume name is required")
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume capabilities are required")
	}
	for _, cap := range req.GetVolumeCapabilities() {
		if !isSupportedCapability(cap) {
			return nil, status.Error(codes.InvalidArgument, "only filesystem-mount volume capabilities are supported")
		}
	}
	if err := checkParameters(req.GetParameters()); err != nil {
		return nil, err
	}
	versioning, err := parseMutableParameters(req.GetMutableParameters())
	if err != nil {
		return nil, err
	}
	capacity, err := reservedBytes(req.GetCapacityRange())
	if err != nil {
		return nil, err
	}
	snapshotID, err := s.snapshotSource(req)
	if err != nil {
		return nil, err
	}

	// Everything that can be refused is checked before anything is created on the Retyc side:
	// the claim and its owner annotation first.
	pvcName, pvcNamespace := req.GetParameters()[pvcNameParameter], req.GetParameters()[pvcNamespaceParameter]
	pvc, members, err := s.checkClaim(ctx, pvcNamespace, pvcName)
	if status.Code(err) == codes.NotFound && snapshotID != "" {
		s.dropRestoreOfDeletedClaim(ctx, req.GetSecrets(), name, snapshotID)
	}
	if err != nil {
		return nil, err
	}

	if err := s.checkTenantSecrets(ctx, pvc, req.GetSecrets()); err != nil {
		return nil, err
	}
	retyc, err := s.client(ctx, req.GetSecrets(), pvcNamespace)
	if err != nil {
		return nil, err
	}

	// A retry of the provisioner while this call still waits on Retyc would not find the space yet
	// and create a second one, an orphan holding its reservation: it is refused with Aborted, as CSI
	// prescribes for an operation pending on the same volume, and the provisioner retries later.
	end, err := s.beginCreate(name)
	if err != nil {
		return nil, err
	}
	defer end()

	// Idempotency (CSI requires CreateVolume to be safely retriable): if a storage space titled `name`
	// already exists, reuse it instead of creating a duplicate. This runs before the quota check
	// so that a retry after a lost response still succeeds when that space used the last slot.
	// There is no unique constraint on the backend: beginCreate rules out overlapping calls within
	// this process only. Two controller processes running at once (a rolling update keeping the old
	// pod beside the new one) can still both create a space for the same name.
	existing, err := liveSpaces(ctx, retyc)
	if err != nil {
		return nil, apiError(err, "listing storage spaces")
	}
	for _, dr := range existing {
		if dr.Title == name {
			// A restore: provisioned once the space comes from the snapshot and its copy is over.
			if snapshotID != "" {
				if err := s.existingRestore(ctx, retyc, pvc, dr, snapshotID, name); err != nil {
					return nil, err
				}
			}
			// CSI: the same name with an incompatible capacity is AlreadyExists. A space
			// without reservation (nil) is bounded by the owner's plan: nothing to compare, the
			// requested size is reported as is.
			reserved := capacity
			if dr.StorageCapacity != nil {
				reserved = *dr.StorageCapacity
				limit := req.GetCapacityRange().GetLimitBytes()
				if reserved < capacity || (limit > 0 && reserved > limit) {
					return nil, status.Errorf(codes.AlreadyExists,
						"storage space %q for volume %q reserves %d bytes, incompatible with the requested range (required %d, limit %d)",
						dr.ID, name, reserved, capacity, limit)
				}
			}
			klog.Infof("CreateVolume: reusing existing storage space %q for volume %q", dr.ID, name)
			if len(members) > 0 {
				s.reusedSpaceMembers(ctx, retyc, pvc, dr, name, members)
			}

			return createVolumeResponse(dr.ID, reserved, pvcName, pvcNamespace, req.GetVolumeContentSource()), nil
		}
	}

	quota, err := retyc.Quota(ctx)
	if err != nil {
		return nil, apiError(err, "checking quota")
	}
	if quota.IsUploadReadOnly {
		return nil, status.Error(codes.ResourceExhausted, "retyc account storage quota exceeded (read-only)")
	}
	if !quota.HasSpaceQuota() {
		return nil, status.Errorf(codes.ResourceExhausted, "retyc account storage space limit reached (%d/%d)",
			quota.CountDataroom, *quota.MaxCountDataroom)
	}

	var id string
	if snapshotID != "" {
		// The members are added once the copy is over: the space refuses changes until then.
		if id, err = s.restoreVolume(ctx, retyc, pvc, snapshotID, name, capacity, versioning); err != nil {
			return nil, err
		}
	} else {
		// The claim's request, rounded up to the API's floor; no request, no reservation.
		var reservation *int64
		if capacity > 0 {
			reservation = &capacity
		}
		result, err := retyc.CreateSpace(ctx, name, reservation, versioning)
		if err != nil {
			return nil, apiError(err, "creating storage space for volume %q", name)
		}
		id = result.ID
		klog.Infof("CreateVolume: created storage space %q for volume %q (%d bytes)", id, name, capacity)
	}
	s.startInitialMembers(ctx, id, func(ctx context.Context) bool {
		s.addInitialMembers(ctx, retyc, pvc, id, members, 0)

		return true
	})

	return createVolumeResponse(id, capacity, pvcName, pvcNamespace, req.GetVolumeContentSource()), nil
}

// providerSecretParam is the StorageClass parameter that gives its volumes provisioner secrets: the
// chart sets it on the tenant classes, whose volumes must never be created with the driver's own
// identity.
const providerSecretParam = kubernetesParameterPrefix + //nolint:gosec // G101: a parameter name
	"provisioner-secret-name"

// checkTenantSecrets refuses, with FailedPrecondition, a request of a tenant class (one with
// providerSecretParam) that carries no credentials: an empty or missing Secret must never fall back
// to the driver's identity. Incomplete credentials are refused by client. A class not found does not
// refuse (nothing to check); an API error is Unavailable.
func (s *ControllerServer) checkTenantSecrets(
	ctx context.Context, pvc *corev1.PersistentVolumeClaim, secrets map[string]string,
) error {
	class := pvc.Spec.StorageClassName
	if class == nil || *class == "" {
		return nil
	}
	creds, err := identity.FromSecrets(secrets)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "CSI secrets: %v", err)
	}
	if creds != nil {
		return nil
	}
	sc, err := s.Kube.StorageV1().StorageClasses().Get(ctx, *class, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		klog.Warningf("CreateVolume: StorageClass %s of claim %s/%s not found, not checked", *class, pvc.Namespace,
			pvc.Name)

		return nil
	}
	if err != nil {
		return status.Errorf(codes.Unavailable, "reading StorageClass %s: %v", *class, err)
	}
	if _, tenant := sc.Parameters[providerSecretParam]; tenant {
		return status.Errorf(codes.FailedPrecondition, "StorageClass %s is a tenant class (%s) but the request "+
			"carries no credentials (empty or missing Secret): the driver's own identity is not used for it",
			*class, providerSecretParam)
	}

	return nil
}

// checkClaim reads the claim a volume is provisioned for, validates its owner annotations and
// returns it with its initial members.
func (s *ControllerServer) checkClaim(
	ctx context.Context, namespace, name string,
) (*corev1.PersistentVolumeClaim, []member, error) {
	if namespace == "" || name == "" {
		return nil, nil, status.Errorf(codes.InvalidArgument,
			"parameters %s and %s are required (csi-provisioner --extra-create-metadata)",
			pvcNameParameter, pvcNamespaceParameter)
	}
	if s.Kube == nil {
		return nil, nil, status.Error(codes.FailedPrecondition, "no Kubernetes client: cannot read the claim")
	}
	pvc, err := s.Kube.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil, status.Errorf(codes.NotFound, "claim %s/%s not found", namespace, name)
	}
	if err != nil {
		return nil, nil, status.Errorf(codes.Unavailable, "reading claim %s/%s: %v", namespace, name, err)
	}
	if _, _, err := claimOwner(pvc.GetAnnotations()); err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "claim %s/%s: %v", namespace, name, err)
	}
	members, err := parseInitialMembers(pvc.GetAnnotations())
	if err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "claim %s/%s: %v", namespace, name, err)
	}
	// The mount pod resources are read at stage, which lowers a request above its limit to the
	// limit: refused now, while the claim can still be fixed before its volume exists.
	if err := checkMountRequests(pvc.GetAnnotations()); err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "claim %s/%s: %v", namespace, name, err)
	}

	return pvc, members, nil
}

// Event reasons, on the claim of the volume.
const (
	reasonInitialMembers = "InitialMembers"
	reasonNoAdmin        = "NoHumanAdmin"
)

// initialMembersTimeout bounds the additions of the initial members, each an API call followed by a
// rekey of the storage space.
// The controller pod's terminationGracePeriodSeconds covers it (see Wait).
const initialMembersTimeout = 5 * time.Minute

// Wait returns once the additions of initial members still running are done: the process calls it
// before exiting, so that a rollout right after a CreateVolume does not drop them. Each is bounded
// by initialMembersTimeout.
func (s *ControllerServer) Wait() {
	s.members.Wait()
}

// startInitialMembers runs the work on the initial members of storage space id in the background,
// so that CreateVolume answers right away instead of holding the provisioner (whose timeout would
// make it retry). run is bounded by initialMembersTimeout; it returns false when it could not do its
// work (the members could not be listed): the space is then forgotten, so that a later retry tries
// again rather than tell the claim that its members were added.
func (s *ControllerServer) startInitialMembers(ctx context.Context, id string, run func(ctx context.Context) bool) {
	// Detached from the request, which ends with the response.
	ctx = context.WithoutCancel(ctx)
	s.mu.Lock()
	if s.memberSpaces == nil {
		s.memberSpaces = map[string]time.Time{}
	}
	// Forget the spaces finished long ago: a retry of their CreateVolume comes within minutes.
	for space, done := range s.memberSpaces {
		if !done.IsZero() && time.Since(done) > memberSpacesRetention {
			delete(s.memberSpaces, space)
		}
	}
	s.memberSpaces[id] = time.Time{}
	s.mu.Unlock()
	s.members.Go(func() {
		ctx, cancel := context.WithTimeout(ctx, initialMembersTimeout)
		defer cancel()
		ok := run(ctx)
		s.mu.Lock()
		defer s.mu.Unlock()
		if ok {
			s.memberSpaces[id] = time.Now()
		} else {
			delete(s.memberSpaces, id)
		}
	})
}

// memberSpacesRetention is how long the controller remembers having added the initial members of a
// storage space (see reusedSpaceMembers).
const memberSpacesRetention = time.Hour

// reusedSpaceMembers handles the initial members of a claim when CreateVolume reuses an existing
// storage space instead of creating it. A call of this process that is adding them, or added them
// lately, has them: nothing is done again, and the claim is told so. Otherwise the call that
// created the space may not have added them all: its creation may have succeeded on the Retyc side
// while it got an error (a timeout), or the controller may have stopped while adding them. The
// missing ones are then added, in the background as at creation (see reconcileInitialMembers).
//
// The space was found by its title, the CSI volume name, which the provisioner derives from the
// claim's UID: it is this claim's own space, created by an earlier attempt, not one adopted (a
// static PV does not go through CreateVolume). Nothing in the API tells who created it, though: a
// space titled so and shared with the identity by someone else would be found too. Only a space the
// identity owns, as the spaces it creates, gets members; for any other, the claim is warned.
func (s *ControllerServer) reusedSpaceMembers(
	ctx context.Context, retyc *retycclient.Client, pvc *corev1.PersistentVolumeClaim, dr retycclient.Space,
	name string, members []member,
) {
	// beginCreate keeps another CreateVolume of this volume from running meanwhile: the space is
	// not claimed by another call between this check and startInitialMembers.
	s.mu.Lock()
	done, known := s.memberSpaces[dr.ID]
	s.mu.Unlock()
	switch {
	case known && done.IsZero():
		s.event(pvc, corev1.EventTypeNormal, reasonInitialMembers, "Storage space %s of volume %s already exists: "+
			"its initial members (%s) are being added by an earlier attempt", dr.ID, name, AnnotationInitialMembers)
	case known:
		s.event(pvc, corev1.EventTypeNormal, reasonInitialMembers, "Storage space %s of volume %s already exists: "+
			"its initial members (%s) were added by an earlier attempt, whose events report any failure",
			dr.ID, name, AnnotationInitialMembers)
	case dr.Role != retycclient.RoleOwner:
		s.event(pvc, corev1.EventTypeWarning, reasonInitialMembers, "Storage space %s of volume %s already exists, "+
			"but its machine account is not its owner (role %q): the driver does not add its initial members (%s). "+
			"Check the members of the storage space in Retyc and add the missing ones with `retyc space user add`",
			dr.ID, name, dr.Role, AnnotationInitialMembers)
	default:
		s.startInitialMembers(ctx, dr.ID, func(ctx context.Context) bool {
			return s.reconcileInitialMembers(ctx, retyc, pvc, dr.ID, name, members)
		})
	}
}

// reconcileInitialMembers adds to an existing storage space those of the claim's initial members it
// does not have, e-mail addresses compared without case. A member already there keeps its role,
// even when the claim asks another. When the members cannot be listed, none is added blindly (an
// addition is not idempotent: the API would add a member twice): the claim is warned to check them,
// and false returned.
func (s *ControllerServer) reconcileInitialMembers(
	ctx context.Context, retyc *retycclient.Client, pvc *corev1.PersistentVolumeClaim, id, name string,
	members []member,
) bool {
	present, err := retyc.ListMembers(ctx, id)
	if err != nil {
		klog.Warningf("CreateVolume: space %q: listing its members: %v", id, err)
		s.event(pvc, corev1.EventTypeWarning, reasonInitialMembers, "Storage space %s of volume %s already exists, "+
			"but this controller did not add its initial members (%s) and could not list its members (%v): the "+
			"attempt that created it got an error from Retyc, or the controller stopped before adding them. Check "+
			"the members of the storage space in Retyc and add the missing ones with `retyc space user add`; "+
			"without an admin among them, it can only be transferred while its machine account is active",
			id, name, AnnotationInitialMembers, err)

		return false
	}
	roles := make(map[string]string, len(present))
	for _, m := range present {
		roles[strings.ToLower(m.Email)] = m.Role
	}
	var missing []member
	var found, otherRole []string
	admins := 0
	for _, m := range members {
		role, ok := roles[strings.ToLower(m.Email)]
		if !ok {
			missing = append(missing, m)

			continue
		}
		found = append(found, m.Email)
		if role == roleAdmin || role == retycclient.RoleOwner {
			admins++
		}
		if role != m.Role {
			otherRole = append(otherRole, fmt.Sprintf("%s is %s, not %s", m.Email, role, m.Role))
		}
	}
	msg := fmt.Sprintf("Storage space %s of volume %s already exists: of its initial members (%s), ", id, name,
		AnnotationInitialMembers)
	if len(found) > 0 {
		msg += "already there: " + strings.Join(found, ", ")
		if len(otherRole) > 0 {
			msg += " (role kept: " + strings.Join(otherRole, "; ") + ")"
		}
		msg += "; "
	}
	if len(missing) > 0 {
		emails := make([]string, len(missing))
		for i, m := range missing {
			emails[i] = m.Email
		}
		msg += "adding the missing ones: " + strings.Join(emails, ", ")
	} else {
		msg += "none missing"
	}
	klog.Infof("CreateVolume: %s", msg)
	s.event(pvc, corev1.EventTypeNormal, reasonInitialMembers, "%s", msg)
	s.addInitialMembers(ctx, retyc, pvc, id, missing, admins)

	return true
}

// addInitialMembers adds the claim's initial members to a storage space, once: a failure does not
// fail the volume, whose space exists, and is not retried, but reported on the claim (whoever owns
// the claim adds the members by hand). It runs in the background (see startInitialMembers),
// detached from the request, so that the provisioner giving up on a slow call does not cut it short.
// admins counts the admins the space already has among the initial members (see
// reconcileInitialMembers): with none, and no admin added, the machine alone can transfer the
// space, which is reported too.
func (s *ControllerServer) addInitialMembers(
	ctx context.Context, retyc *retycclient.Client, pvc *corev1.PersistentVolumeClaim, id string, members []member,
	admins int,
) {
	var failed []string
	for _, m := range members {
		if err := retyc.AddMember(ctx, id, m.Email, m.Role); err != nil {
			klog.Warningf("CreateVolume: space %q: adding %s as %s: %v", id, m.Email, m.Role, err)
			failed = append(failed, fmt.Sprintf("%s as %s (%v)", m.Email, m.Role, err))

			continue
		}
		klog.Infof("CreateVolume: space %q: added %s as %s", id, m.Email, m.Role)
		if m.Role == roleAdmin {
			admins++
		}
	}
	if len(failed) > 0 {
		s.event(pvc, corev1.EventTypeWarning, reasonInitialMembers, "Storage space %s: could not add %s; the driver "+
			"does not retry: add them with `retyc space user add`", id, strings.Join(failed, ", "))
	}
	if admins == 0 {
		s.event(pvc, corev1.EventTypeWarning, reasonNoAdmin, "Storage space %s has no human admin (annotation %s): it can "+
			"only be transferred while its machine account is active", id, AnnotationInitialMembers)
	}
}

// event records an event on a claim; a no-op without a recorder or a claim.
func (s *ControllerServer) event(pvc *corev1.PersistentVolumeClaim, eventType, reason, format string, args ...any) {
	if s.Events == nil || pvc == nil {
		return
	}
	s.Events.Eventf(pvc, eventType, reason, format, args...)
}

// createVolumeResponse builds the CSI response for a storage space. The requested capacity is the
// space's reservation. VolumeContext names the claim, whose annotations NodeStageVolume reads.
// source is the request's content source, echoed as CSI requires: csi-provisioner deletes a volume
// whose claim has a data source and whose response has none.
func createVolumeResponse(
	id string, capacity int64, pvcName, pvcNamespace string, source *csi.VolumeContentSource,
) *csi.CreateVolumeResponse {
	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      id,
			CapacityBytes: capacity,
			ContentSource: source,
			VolumeContext: map[string]string{
				volumeContextPVCName:   pvcName,
				volumeContextNamespace: pvcNamespace,
			},
		},
	}
}

func (s *ControllerServer) DeleteVolume(
	ctx context.Context, req *csi.DeleteVolumeRequest,
) (*csi.DeleteVolumeResponse, error) {
	id := req.GetVolumeId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}

	retyc, err := s.client(ctx, req.GetSecrets(), "")
	if err != nil {
		return nil, err
	}
	if s.Snapshots {
		if err := checkNoSnapshots(ctx, retyc, id); err != nil {
			return nil, err
		}
	}

	_, err = retyc.DeleteSpace(ctx, id)
	if err != nil {
		// DeleteVolume must be idempotent: a storage space already gone (e.g. a retried call after a
		// prior successful delete) is success, not an error. Only on the API's own word, though: any
		// other 404 (a wrong base URL, a proxy) would have the PV deleted and the space left behind.
		if retycclient.IsSpaceGone(err) {
			klog.Infof("DeleteVolume: storage space %q already gone, treating as success", id)

			return &csi.DeleteVolumeResponse{}, nil
		}
		if retycclient.IsSnapshotRestoring(err) {
			return nil, status.Errorf(codes.FailedPrecondition, "deleting storage space %q: %v (a volume is still being "+
				"restored from one of its snapshots)", id, err)
		}

		return nil, apiError(err, "deleting storage space %q", id)
	}
	klog.Infof("DeleteVolume: deleted storage space %q", id)

	return &csi.DeleteVolumeResponse{}, nil
}

// ControllerExpandVolume enlarges the storage space's reservation on the owner's plan. Nothing to do
// on the node (NodeExpansionRequired is false): the reservation is enforced by the API at once, and
// a running mount reports it (df, statfs) once its cached space stats expire (the cache TTL,
// 1 min by default).
func (s *ControllerServer) ControllerExpandVolume(
	ctx context.Context, req *csi.ControllerExpandVolumeRequest,
) (*csi.ControllerExpandVolumeResponse, error) {
	id := req.GetVolumeId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if req.GetCapacityRange().GetRequiredBytes() == 0 {
		return nil, status.Error(codes.InvalidArgument, "capacity_range.required_bytes is required")
	}
	capacity, err := reservedBytes(req.GetCapacityRange())
	if err != nil {
		return nil, err
	}

	retyc, err := s.client(ctx, req.GetSecrets(), "")
	if err != nil {
		return nil, err
	}
	// `set` with the current reservation is accepted without effect (a retry after a lost response
	// succeeds), but a smaller one is a shrink the API refuses, and CSI wants a volume already at
	// or above the request to succeed with its real size. So the current reservation is read first,
	// and `set` skipped when it already covers the request: a reservation made larger elsewhere (the
	// web app, the CLI, a reused space) is reported as is rather than refused. A space missing
	// from the listing falls through to `set`, which reports NotFound.
	list, err := liveSpaces(ctx, retyc)
	if err != nil {
		return nil, apiError(err, "listing storage spaces")
	}
	for _, dr := range list {
		if dr.ID == id && dr.StorageCapacity != nil && *dr.StorageCapacity >= capacity {
			klog.Infof("ControllerExpandVolume: storage space %q already reserves %d bytes", id, *dr.StorageCapacity)

			return &csi.ControllerExpandVolumeResponse{
				CapacityBytes: *dr.StorageCapacity, NodeExpansionRequired: false,
			}, nil
		}
	}
	if err := retyc.UpdateSpace(ctx, id, &capacity, nil); err != nil {
		return nil, updateError(id, err)
	}
	klog.Infof("ControllerExpandVolume: storage space %q now reserves %d bytes", id, capacity)

	return &csi.ControllerExpandVolumeResponse{CapacityBytes: capacity, NodeExpansionRequired: false}, nil
}

// ControllerModifyVolume applies a VolumeAttributesClass: the `versioning` parameter. Disabling
// versioning is applied at once, without the confirmation `retyc space set` asks for: the next
// completed upload of a file then deletes its older versions.
func (s *ControllerServer) ControllerModifyVolume(
	ctx context.Context, req *csi.ControllerModifyVolumeRequest,
) (*csi.ControllerModifyVolumeResponse, error) {
	id := req.GetVolumeId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	versioning, err := parseMutableParameters(req.GetMutableParameters())
	if err != nil {
		return nil, err
	}
	if versioning == nil {
		// Only `versioning` is mutable: a class without it (or with only sidecar metadata) asks
		// for nothing the driver manages, and answering OK lets the resizer mark the claim as
		// modified rather than stuck retrying. Unknown keys were already refused above.
		return &csi.ControllerModifyVolumeResponse{}, nil
	}

	retyc, err := s.client(ctx, req.GetSecrets(), "")
	if err != nil {
		return nil, err
	}
	if err := retyc.UpdateSpace(ctx, id, nil, versioning); err != nil {
		return nil, updateError(id, err)
	}
	klog.Infof("ControllerModifyVolume: storage space %q versioning=%t", id, *versioning)

	return &csi.ControllerModifyVolumeResponse{}, nil
}

// updateError maps an UpdateSpace failure to a CSI status.
func updateError(id string, err error) error {
	if retycclient.IsNotFound(err) {
		return status.Errorf(codes.NotFound, "storage space %q not found: %v", id, err)
	}

	return apiError(err, "updating storage space %q", id)
}

// liveSpaces lists the storage spaces visible to the identity, without the deleted ones: the API
// deletes asynchronously, and keeps listing a deleted space, with status deleted, until it is purged.
// Taken for alive, such a space would be reused by a CreateVolume retry of the same name.
func liveSpaces(ctx context.Context, retyc *retycclient.Client) ([]retycclient.Space, error) {
	list, err := retyc.ListSpaces(ctx)
	if err != nil {
		return nil, err
	}

	return slices.DeleteFunc(list.Items, func(sp retycclient.Space) bool { return sp.Deleted() }), nil
}

// apiError maps a failure of the Retyc API to a CSI status, prefixed with what was being done, from the
// error's kind (see retycclient):
//   - no storage left (plan_exceeded, storage_exceeded): ResourceExhausted;
//   - a reservation that cannot be shrunk or is below the minimum: OutOfRange;
//   - any other validation error (invalid): InvalidArgument;
//   - the machine account refused (disabled or deleted), its configuration refused, the driver's
//     Retyc library refused as too old (cli_too_old): FailedPrecondition, with what to fix. Not
//     Unauthenticated: in gRPC it says the RPC's caller is not authenticated, and here the
//     sidecar's call is fine, it is the identity in the CSI secrets (or the driver's own) that
//     Retyc refuses;
//   - the API's 403 (forbidden): PermissionDenied;
//   - the API's rate limit (rate_limited): Unavailable, which the sidecars retry with a backoff;
//   - the rest: Internal.
func apiError(err error, format string, args ...any) error {
	code, hint := codes.Internal, ""
	switch {
	case retycclient.IsStorageExhausted(err):
		code = codes.ResourceExhausted
	case retycclient.IsNotEnlarged(err), retycclient.IsCapacityRefused(err):
		code = codes.OutOfRange
	case retycclient.IsValidation(err):
		code = codes.InvalidArgument
	case retycclient.IsMachineRefused(err):
		code, hint = codes.FailedPrecondition,
			" (the machine account is disabled or deleted on the Retyc side: enable it again in Organization > "+
				"Machines, or recreate the RetycIdentity)"
	case retycclient.IsConfig(err):
		code, hint = codes.FailedPrecondition,
			" (the machine account's configuration is refused: a file of its Secret is missing or invalid, or "+
				"its AGE key is not the account's active key)"
	case retycclient.IsCLITooOld(err):
		code, hint = codes.FailedPrecondition,
			" (the Retyc API refuses the Retyc library of the driver as too old: upgrade the driver)"
	case retycclient.IsForbidden(err):
		code = codes.PermissionDenied
	case retycclient.IsRateLimited(err):
		code = codes.Unavailable
	}

	return status.Errorf(code, "%s: %v%s", fmt.Sprintf(format, args...), err, hint)
}

// ValidateVolumeCapabilities confirms the capabilities a volume supports. As CSI requires, a volume
// whose storage space does not exist is NotFound: it is looked up in the storage spaces of the
// request's identity (read-only), as ControllerExpandVolume does.
func (s *ControllerServer) ValidateVolumeCapabilities(
	ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest,
) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	id := req.GetVolumeId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume capabilities are required")
	}

	retyc, err := s.client(ctx, req.GetSecrets(), "")
	if err != nil {
		return nil, err
	}
	list, err := liveSpaces(ctx, retyc)
	if err != nil {
		return nil, apiError(err, "listing storage spaces")
	}
	if !slices.ContainsFunc(list, func(dr retycclient.Space) bool { return dr.ID == id }) {
		return nil, status.Errorf(codes.NotFound, "storage space %q not found", id)
	}

	for _, cap := range req.GetVolumeCapabilities() {
		if !isSupportedCapability(cap) {
			return &csi.ValidateVolumeCapabilitiesResponse{
				Message: "only filesystem-mount volume capabilities are supported",
			}, nil
		}
	}

	return &csi.ValidateVolumeCapabilitiesResponse{
		Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
			VolumeContext:      req.GetVolumeContext(),
			VolumeCapabilities: req.GetVolumeCapabilities(),
			Parameters:         req.GetParameters(),
		},
	}, nil
}
