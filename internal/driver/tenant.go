package driver

import (
	"context"
	"errors"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"

	"github.com/retyc/retycfs-k8s-csi/internal/identity"
	"github.com/retyc/retycfs-k8s-csi/internal/mountpod"
)

// DefaultIdentityDir is where the driver's own Secret is mounted (an optional volume): the default
// identity, read at each use, so that it can be filled (the enrollment approved) or replaced
// without a restart.
const DefaultIdentityDir = "/var/run/retycfs-csi/identity"

// resolveIdentity returns the identity of a request: the tenant's from its CSI secrets, otherwise
// the driver's default one, read from dir, after beforeDefault (nil: none) agrees to its use. The
// identity must be complete: one awaiting approval is Unavailable (the sidecars and kubelet retry,
// and the approval may come any time), a missing or incomplete one FailedPrecondition.
func resolveIdentity(secrets map[string]string, dir string, beforeDefault func() error) (*identity.Credentials, error) {
	creds, err := identity.FromSecrets(secrets)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "CSI secrets: %v", err)
	}
	source := "the CSI secrets"
	if creds == nil {
		if beforeDefault != nil {
			if err := beforeDefault(); err != nil {
				return nil, err
			}
		}
		if creds, err = identity.FromDir(dir); err != nil {
			return nil, status.Errorf(codes.Unavailable, "reading the driver's identity in %s: %v", dir, err)
		}
		if creds == nil {
			return nil, status.Errorf(codes.FailedPrecondition, "no credentials: the request carried no secrets and "+
				"the driver has no default identity in %s", dir)
		}
		source = "the driver's identity in " + dir
	}
	if err := creds.Complete(); err != nil {
		code := codes.FailedPrecondition
		if errors.Is(err, identity.ErrPending) {
			code = codes.Unavailable
		}

		return nil, status.Errorf(code, "%s: %v", source, err)
	}

	return creds, nil
}

// checkIdentityNamespace refuses, with FailedPrecondition, a tenant identity (k8s.json) used for a
// volume of another namespace than the one it was enrolled for, told by the namespace's UID: a
// tenant's Secret copied to another namespace, or kept across the deletion of its own. namespace is
// the volume's claim namespace, "" when unknown, which a tenant identity cannot be checked against.
func checkIdentityNamespace(
	ctx context.Context, kube kubernetes.Interface, creds *identity.Credentials, namespace string,
) error {
	info, err := creds.K8s()
	if err != nil {
		return status.Errorf(codes.FailedPrecondition, "identity: %v", err)
	}
	if info == nil || info.Mode != identity.ModeTenant {
		return nil
	}
	if namespace == "" {
		return status.Errorf(codes.FailedPrecondition, "identity enrolled for namespace %q, but the volume names no "+
			"claim namespace to check it against", info.Namespace)
	}
	if kube == nil {
		return status.Error(codes.FailedPrecondition, "no Kubernetes client: cannot check the identity's namespace")
	}
	ns, err := kube.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return status.Errorf(codes.FailedPrecondition, "namespace %s not found", namespace)
	}
	if err != nil {
		return status.Errorf(codes.Unavailable, "reading namespace %s: %v", namespace, err)
	}
	if err := creds.CheckNamespace(namespace, string(ns.UID)); err != nil {
		return status.Errorf(codes.FailedPrecondition, "%v", err)
	}

	return nil
}

// checkClaimBound refuses, with FailedPrecondition, a claim that the volume context names without
// being the one the volume's PV is bound to. The volume context of a static PV is free text
// (volumeAttributes), and NodeStageVolume carries neither the PV nor the claim that uses it: without
// this check, a PV written for a claim of one namespace and bound by a claim of another (a PV
// without spec.claimRef goes to the first claim that matches it) would be mounted with the settings
// of the former, and with its namespace's identity, for the pods of the latter.
//
// The PV is the claim's own (spec.volumeName, which the PV controller sets when it binds them): it
// must be a PV of the driver for the volume handle, and its claimRef must name the claim, UID
// included. An API error is Unavailable: kubelet retries.
func (s *NodeServer) checkClaimBound(ctx context.Context, volumeID string, claim *corev1.PersistentVolumeClaim) error {
	_, err := s.boundPV(ctx, volumeID, claim)

	return err
}

// boundPV returns the PV a claim is bound to, checked as checkClaimBound says.
func (s *NodeServer) boundPV(
	ctx context.Context, volumeID string, claim *corev1.PersistentVolumeClaim,
) (*corev1.PersistentVolume, error) {
	ref := claim.Namespace + "/" + claim.Name
	if claim.Spec.VolumeName == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "volume %s names claim %s, which is bound to no PV: the "+
			"volume is used through another claim than the one its PV was written for (set spec.claimRef on a "+
			"static PV)", volumeID, ref)
	}
	pv, err := s.Kube.CoreV1().PersistentVolumes().Get(ctx, claim.Spec.VolumeName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, status.Errorf(codes.FailedPrecondition, "volume %s names claim %s, whose PV %s is not found",
			volumeID, ref, claim.Spec.VolumeName)
	}
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "volume %s: reading PV %s of claim %s: %v", volumeID,
			claim.Spec.VolumeName, ref, err)
	}
	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != DriverName || pv.Spec.CSI.VolumeHandle != volumeID {
		return nil, status.Errorf(codes.FailedPrecondition, "volume %s names claim %s, which is bound to PV %s, a PV "+
			"of another volume: the volume is used through another claim than the one its PV was written for",
			volumeID, ref, pv.Name)
	}
	if cr := pv.Spec.ClaimRef; cr == nil || cr.Namespace != claim.Namespace || cr.Name != claim.Name ||
		cr.UID != claim.UID {
		return nil, status.Errorf(codes.FailedPrecondition, "volume %s names claim %s, but its PV %s is not bound to "+
			"that claim: the volume is used through another claim than the one its PV was written for", volumeID, ref,
			pv.Name)
	}

	return pv, nil
}

// checkSharedMount refuses, with FailedPrecondition, to publish a volume for a claim whose PV would
// mount it as another Retyc machine than the one its mount pod on this node runs as.
//
// kubelet stages a volume once per node, by volume handle: when two PVs share a handle (one storage
// space given to two namespaces), the pods of the second PV get the mount staged for the first,
// without a NodeStageVolume the driver could check. With different identities (a tenant PV per
// namespace, or a global PV and a tenant one), they would read and write as the first one's
// machine, with its role in the storage space. The same machine on both sides is let through, as
// before: one mount serves both, with the settings of the first.
//
// Only a publish that names another claim than the mount pod's is checked: the machine of that
// claim's PV is read from its node-stage Secret, or is the driver's own without one. A mount pod
// that records no machine (it has no machine.json) is not checked.
func (s *NodeServer) checkSharedMount(ctx context.Context, req *csi.NodePublishVolumeRequest) error {
	vc := req.GetVolumeContext()
	name, namespace := vc[volumeContextPVCName], claimNamespace(vc)
	if s.Kube == nil || name == "" || namespace == "" {
		return nil
	}
	volumeID := req.GetVolumeId()
	st, err := s.Pods.Get(ctx, s.NodeID, volumeID)
	if err != nil {
		return status.Errorf(codes.Unavailable, "volume %s: %v", volumeID, err)
	}
	if st.Pod == nil || (st.PVCName == name && st.PVCNamespace == namespace) {
		return nil
	}
	mounted := st.Pod.Annotations[mountpod.AnnotationMachineID]
	if mounted == "" {
		return nil
	}
	wanted, err := s.claimMachine(ctx, volumeID, namespace, name)
	if err != nil {
		return err
	}
	if wanted != mounted {
		return status.Errorf(codes.FailedPrecondition, "volume %s is already mounted on node %s for claim %s/%s, as "+
			"another Retyc machine than the one of claim %s/%s: one mount per node serves every PV of a storage "+
			"space, so it is not published for a claim of another identity. Run the pods of the two claims on "+
			"different nodes, or give both PVs the same identity", volumeID, s.NodeID, st.PVCNamespace, st.PVCName,
			namespace, name)
	}

	return nil
}

// claimMachine returns the Retyc machine a claim's PV mounts the volume as: the machine_id of its
// node-stage Secret, or of the driver's own identity for a PV without one.
func (s *NodeServer) claimMachine(ctx context.Context, volumeID, namespace, name string) (string, error) {
	claim, err := s.Kube.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", status.Errorf(codes.FailedPrecondition, "volume %s: claim %s/%s not found", volumeID, namespace, name)
	}
	if err != nil {
		return "", status.Errorf(codes.Unavailable, "volume %s: reading claim %s/%s: %v", volumeID, namespace, name, err)
	}
	pv, err := s.boundPV(ctx, volumeID, claim)
	if err != nil {
		return "", err
	}
	ref := pv.Spec.CSI.NodeStageSecretRef
	if ref == nil {
		creds, err := identity.FromDir(s.IdentityDir)
		if err != nil {
			return "", status.Errorf(codes.Unavailable, "reading the driver's identity in %s: %v", s.IdentityDir, err)
		}

		return creds.MachineID(), nil
	}
	secret, err := s.Kube.CoreV1().Secrets(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
		return "", status.Errorf(codes.FailedPrecondition, "volume %s: node-stage Secret %s/%s of PV %s: %v", volumeID,
			ref.Namespace, ref.Name, pv.Name, err)
	}
	if err != nil {
		return "", status.Errorf(codes.Unavailable, "volume %s: reading node-stage Secret %s/%s of PV %s: %v", volumeID,
			ref.Namespace, ref.Name, pv.Name, err)
	}

	return identity.FromData(secret.Data).MachineID(), nil
}

// nodeStageSecretParam is the StorageClass parameter that gives its volumes node-stage secrets:
// the chart sets it on the tenant classes, whose volumes must never be mounted with the driver's
// own identity.
const nodeStageSecretParam = "csi.storage.k8s.io/node-stage-secret-name" //nolint:gosec // G101: a parameter name

// checkDefaultIdentity refuses, with FailedPrecondition, to mount with the driver's own identity a
// volume whose PV or StorageClass expects node-stage secrets: a static PV of a tenant class written
// without nodeStageSecretRef, which kubelet stages without secrets. A dynamically provisioned PV of
// such a class always has the reference.
//
// NodeStageVolume carries neither the PV name nor its class, and knowing the claim's PV
// (spec.volumeName) is not enough: every PV of the volume handle is checked, so that a global PV
// written on the same space cannot let a tenant one through. The PVs are therefore always listed,
// whole, and those of the driver for the handle kept (see findPVs): the API has no selector on the
// handle. No PV at all refuses: kubelet only stages a volume that has one. A class not found does
// not refuse: a class deleted since gives nothing to check. An API error is Unavailable: kubelet
// retries.
func (s *NodeServer) checkDefaultIdentity(
	ctx context.Context, volumeID string, claim *corev1.PersistentVolumeClaim,
) error {
	if s.Kube == nil {
		return status.Error(codes.FailedPrecondition,
			"no Kubernetes client: cannot check that the volume's StorageClass takes the driver's identity")
	}
	pvs, err := findPVs(ctx, s.Kube, volumeID, claim)
	if err != nil {
		return status.Errorf(codes.Unavailable, "volume %s: finding its PV: %v", volumeID, err)
	}
	if len(pvs) == 0 {
		return status.Errorf(codes.FailedPrecondition, "volume %s: no PV of driver %s has this handle: "+
			"cannot check that its StorageClass takes the driver's identity", volumeID, DriverName)
	}
	for _, pv := range pvs {
		if err := s.checkPVIdentity(ctx, volumeID, pv); err != nil {
			return err
		}
	}

	return nil
}

// checkPVIdentity refuses pv when it, or its StorageClass, expects node-stage secrets.
func (s *NodeServer) checkPVIdentity(ctx context.Context, volumeID string, pv *corev1.PersistentVolume) error {
	if pv.Spec.CSI.NodeStageSecretRef != nil {
		return status.Errorf(codes.FailedPrecondition, "volume %s: PV %s names node-stage secret %s/%s, but kubelet "+
			"sent no credentials: the driver's own identity is not used in its place", volumeID, pv.Name,
			pv.Spec.CSI.NodeStageSecretRef.Namespace, pv.Spec.CSI.NodeStageSecretRef.Name)
	}
	class := pv.Spec.StorageClassName
	if class == "" {
		return nil
	}
	sc, err := s.Kube.StorageV1().StorageClasses().Get(ctx, class, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		klog.Warningf("NodeStageVolume: volume %s: StorageClass %s of PV %s not found, not checked", volumeID, class,
			pv.Name)

		return nil
	}
	if err != nil {
		return status.Errorf(codes.Unavailable, "volume %s: reading StorageClass %s: %v", volumeID, class, err)
	}
	if _, tenant := sc.Parameters[nodeStageSecretParam]; tenant {
		return status.Errorf(codes.FailedPrecondition, "volume %s: PV %s has no nodeStageSecretRef, but its "+
			"StorageClass %s is a tenant class (%s): the driver's own identity is not used for it. Add "+
			"spec.csi.nodeStageSecretRef to the PV, naming the tenant's identity Secret "+
			"(retycfs-identity-<claim namespace>) in the driver's namespace", volumeID, pv.Name, class,
			nodeStageSecretParam)
	}

	return nil
}

// pvListPageSize bounds each page of the PV listing of findPVs, so that a cluster with many PVs is
// not read in one response, held whole in the API server's and the node plugin's memory.
const pvListPageSize = 500

// findPVs returns the PVs of the driver with the volume handle: the claim's own PV first (claim
// nil: none), then every other one. More than one is a misconfiguration. Every PV of the cluster
// is listed, page by page.
func findPVs(
	ctx context.Context, kube kubernetes.Interface, volumeID string, claim *corev1.PersistentVolumeClaim,
) ([]*corev1.PersistentVolume, error) {
	ours := func(pv *corev1.PersistentVolume) bool {
		return pv.Spec.CSI != nil && pv.Spec.CSI.Driver == DriverName && pv.Spec.CSI.VolumeHandle == volumeID
	}
	var found []*corev1.PersistentVolume
	opts := metav1.ListOptions{Limit: pvListPageSize}
	for {
		list, err := kube.CoreV1().PersistentVolumes().List(ctx, opts)
		if err != nil {
			return nil, err
		}
		for i := range list.Items {
			pv := &list.Items[i]
			if !ours(pv) {
				continue
			}
			if claim != nil && pv.Name == claim.Spec.VolumeName {
				found = append([]*corev1.PersistentVolume{pv}, found...)
			} else {
				found = append(found, pv)
			}
		}
		if list.Continue == "" {
			return found, nil
		}
		opts.Continue = list.Continue
	}
}
