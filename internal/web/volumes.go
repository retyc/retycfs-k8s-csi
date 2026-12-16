package web

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/retyc/retycfs-k8s-csi/internal/driver"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient"
)

// volumeJSON is a storage space an identity sees, with the PV of the driver that uses it. The PV's
// volume handle is the storage space's ID (CreateVolume answers it as the volume ID).
type volumeJSON struct {
	Identity string `json:"identity"`
	SpaceID  string `json:"spaceID"`
	Name     string `json:"name"`
	// Capacity is the space's reservation, 0 when it draws on its owner's plan instead.
	Capacity  int64  `json:"capacity"`
	Used      int64  `json:"used"`
	CreatedAt string `json:"createdAt"`
	// Role is the identity's role in the space: owner for the spaces it created.
	Role string `json:"role"`
	// Status is the space's: active, expired, or deleted while the API purges it (asynchronous).
	Status string `json:"status"`
	// Provisioning says why a space without PV is not an orphan yet: being restored from a
	// snapshot, or created for a claim whose PV is not written yet. "" otherwise.
	Provisioning string `json:"provisioning"`
	// Orphan is a space the identity owns that no PV uses nor is about to: the one kind it
	// deletes.
	Orphan bool     `json:"orphan"`
	PV     *pvJSON  `json:"pv"`
	PVC    *pvcJSON `json:"pvc"`
}

type pvJSON struct {
	Name          string `json:"name"`
	Phase         string `json:"phase"`
	ReclaimPolicy string `json:"reclaimPolicy"`
	StorageClass  string `json:"storageClass"`
}

type pvcJSON struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

type identityErrorJSON struct {
	Identity string `json:"identity"`
	Error    string `json:"error"`
}

type volumesJSON struct {
	Volumes []volumeJSON        `json:"volumes"`
	Errors  []identityErrorJSON `json:"errors"`
}

// listVolumes is GET /api/volumes[?identity=<id>]: the storage spaces of every ready identity, or
// of the one asked. An identity whose listing fails is reported in errors, the others answered.
func (s *Server) listVolumes(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	idents, err := s.identities(ctx)
	if err != nil {
		fail(w, err)

		return
	}
	out := volumesJSON{Volumes: []volumeJSON{}, Errors: []identityErrorJSON{}}
	if want := r.URL.Query().Get("identity"); want != "" {
		idents = slices.DeleteFunc(idents, func(i *ident) bool { return i.id != want })
		if len(idents) == 0 {
			writeError(w, http.StatusNotFound, fmt.Sprintf("unknown identity %q", want))

			return
		}
		if state, msg := idents[0].state(); state != stateReady {
			out.Errors = append(out.Errors, identityErrorJSON{Identity: want, Error: "identity " + state + ": " + msg})
			writeJSON(w, http.StatusOK, out)

			return
		}
	}
	idents = slices.DeleteFunc(idents, func(i *ident) bool {
		state, _ := i.state()

		return state != stateReady
	})
	select {
	case s.listings <- struct{}{}:
		defer func() { <-s.listings }()
	case <-ctx.Done():
		return
	}
	pvs, err := s.driverPVs(ctx)
	if err != nil {
		fail(w, err)

		return
	}
	claims, err := s.claimsByVolumeName(ctx)
	if err != nil {
		fail(w, err)

		return
	}

	var mu sync.Mutex
	s.forEach(ctx, idents, s.identityTimeout(), func(ctx context.Context, _ int, id *ident) {
		retyc := s.Retyc.WithIdentity(id.creds)
		list, err := retyc.ListSpaces(ctx)
		var vols []volumeJSON
		if err == nil {
			for i := range list.Items {
				sp := &list.Items[i]
				v := volumeOf(id.id, sp, pvs[strings.ToLower(sp.ID)], claims[sp.Title])
				// The listing has no restore status: a space that looks orphan is asked about it.
				if v.Orphan && readRestoreStatus(ctx, retyc, sp) == nil {
					v = volumeOf(id.id, sp, pvs[strings.ToLower(sp.ID)], claims[sp.Title])
				}
				vols = append(vols, v)
			}
		}
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			out.Errors = append(out.Errors, identityErrorJSON{Identity: id.id, Error: err.Error()})

			return
		}
		out.Volumes = append(out.Volumes, vols...)
	})
	slices.SortFunc(out.Volumes, func(a, b volumeJSON) int {
		return cmp.Or(cmp.Compare(a.Identity, b.Identity), cmp.Compare(a.Name, b.Name), cmp.Compare(a.SpaceID, b.SpaceID))
	})
	slices.SortFunc(out.Errors, func(a, b identityErrorJSON) int { return cmp.Compare(a.Identity, b.Identity) })
	writeJSON(w, http.StatusOK, out)
}

// volumeOf is the storage space sp of identity id, used by pvs; claim is the PVC the space is
// named after ("" for none).
func volumeOf(id string, sp *retycclient.Space, pvs []*corev1.PersistentVolume, claim string) volumeJSON {
	v := volumeJSON{
		Identity: id, SpaceID: sp.ID, Name: sp.Title, Used: sp.StorageUsed, CreatedAt: rfc3339(sp.CreatedAt),
		Role: sp.Role, Status: sp.Status, Provisioning: provisioning(sp, pvs, claim),
	}
	if sp.Deleted() {
		v.Status = retycclient.SpaceDeleted
	}
	v.Orphan = len(pvs) == 0 && v.Provisioning == "" && owned(sp) && !sp.Deleted()
	if sp.StorageCapacity != nil {
		v.Capacity = *sp.StorageCapacity
	}
	if len(pvs) > 0 {
		pv := pvs[0]
		v.PV = &pvJSON{
			Name: pv.Name, Phase: string(pv.Status.Phase), ReclaimPolicy: string(pv.Spec.PersistentVolumeReclaimPolicy),
			StorageClass: pv.Spec.StorageClassName,
		}
		if ref := pv.Spec.ClaimRef; ref != nil {
			v.PVC = &pvcJSON{Namespace: ref.Namespace, Name: ref.Name}
		}
	}

	return v
}

// readRestoreStatus sets the restore status of sp, which only the space's own route reports (the
// listing leaves it out).
func readRestoreStatus(ctx context.Context, retyc *retycclient.Client, sp *retycclient.Space) error {
	d, err := retyc.GetSpace(ctx, sp.ID)
	if err != nil {
		return err
	}
	sp.RestoreStatus = d.RestoreStatus

	return nil
}

// owned reports whether the identity owns sp (an API that predates the role: its own spaces only).
func owned(sp *retycclient.Space) bool { return sp.Role == "" || sp.Role == retycclient.RoleOwner }

// provisioning says why sp, without PV, is about to get one: "" when it is not.
func provisioning(sp *retycclient.Space, pvs []*corev1.PersistentVolume, claim string) string {
	switch {
	case len(pvs) > 0, sp.Deleted():
		return ""
	case sp.RestoreStatus == retycclient.RestoreRestoring:
		return "being restored from a snapshot"
	case claim != "":
		return "created for PersistentVolumeClaim " + claim + ", whose PersistentVolume is not written yet"
	}

	return ""
}

// claimsByVolumeName returns "<namespace>/<name>" of every PVC by the name the external-provisioner
// gives its volume, "pvc-<PVC UID>": the title of the space CreateVolume creates for it, before the
// PV exists.
func (s *Server) claimsByVolumeName(ctx context.Context) (map[string]string, error) {
	out := map[string]string{}
	opts := metav1.ListOptions{Limit: pvListPageSize}
	for {
		list, err := s.Kube.CoreV1().PersistentVolumeClaims("").List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("listing the PersistentVolumeClaims: %w", err)
		}
		for i := range list.Items {
			pvc := &list.Items[i]
			out["pvc-"+string(pvc.UID)] = pvc.Namespace + "/" + pvc.Name
		}
		if list.Continue == "" {
			return out, nil
		}
		opts.Continue = list.Continue
	}
}

// pvListPageSize bounds each page of the PV listing.
const pvListPageSize = 500

// driverPVs returns the PVs of the driver by volume handle, the storage space's ID in lower case
// (a static PV's handle is typed by hand), each list sorted by name. Every PV of the cluster is
// listed, page by page: the API has no selector on the driver.
func (s *Server) driverPVs(ctx context.Context) (map[string][]*corev1.PersistentVolume, error) {
	out := map[string][]*corev1.PersistentVolume{}
	opts := metav1.ListOptions{Limit: pvListPageSize}
	for {
		list, err := s.Kube.CoreV1().PersistentVolumes().List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("listing the PersistentVolumes: %w", err)
		}
		for i := range list.Items {
			pv := &list.Items[i]
			if pv.Spec.CSI != nil && pv.Spec.CSI.Driver == driver.DriverName && pv.Spec.CSI.VolumeHandle != "" {
				handle := strings.ToLower(pv.Spec.CSI.VolumeHandle)
				out[handle] = append(out[handle], pv)
			}
		}
		if list.Continue == "" {
			break
		}
		opts.Continue = list.Continue
	}
	for _, pvs := range out {
		slices.SortFunc(pvs, func(a, b *corev1.PersistentVolume) int { return cmp.Compare(a.Name, b.Name) })
	}

	return out, nil
}

// deleteSpace is DELETE /api/identities/{id}/spaces/{spaceID}?confirm=<spaceID>: deletes an orphan
// storage space (see volumeJSON.Orphan), checked here, at the request. With snapshots enabled, a
// space holding a snapshot that a VolumeSnapshotContent uses is refused too: the API deletes the
// snapshots of a space with it. The check and the deletion are not atomic: a PV written in between
// loses its space, as it would to any deletion by hand.
func (s *Server) deleteSpace(w http.ResponseWriter, r *http.Request) {
	ids, err := pathIDs(r, "id", "spaceID")
	if err != nil {
		fail(w, err)

		return
	}
	id, spaceID := ids[0], ids[1]
	err = s.doDeleteSpace(r, id, spaceID)
	audit(r, "delete storage space", id, "space="+spaceID, err)
	if err != nil {
		fail(w, err)

		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) doDeleteSpace(r *http.Request, id, spaceID string) error {
	ctx := r.Context()
	if r.URL.Query().Get("confirm") != spaceID {
		return errorf(http.StatusBadRequest, "confirm must repeat the storage space ID")
	}
	retyc, err := s.client(ctx, id)
	if err != nil {
		return err
	}
	sp, err := space(ctx, retyc, spaceID)
	if err != nil {
		return err
	}
	if !owned(sp) {
		return errorf(http.StatusConflict, fmt.Sprintf("storage space %s is shared with the identity as %s: only "+
			"its owner deletes it", spaceID, sp.Role))
	}
	pvs, err := s.driverPVs(ctx)
	if err != nil {
		return err
	}
	if used := pvs[strings.ToLower(spaceID)]; len(used) > 0 {
		names := make([]string, 0, len(used))
		for _, pv := range used {
			names = append(names, pv.Name)
		}

		return errorf(http.StatusConflict, fmt.Sprintf("storage space %s is used by PersistentVolume %s",
			spaceID, strings.Join(names, ", ")))
	}
	claims, err := s.claimsByVolumeName(ctx)
	if err != nil {
		return err
	}
	if err := readRestoreStatus(ctx, retyc, sp); err != nil {
		return err
	}
	if why := provisioning(sp, nil, claims[sp.Title]); why != "" {
		return errorf(http.StatusConflict, fmt.Sprintf("storage space %s is %s", spaceID, why))
	}
	if s.Snapshots {
		if err := s.checkSpaceSnapshotsUnused(ctx, retyc, spaceID); err != nil {
			return err
		}
	}
	_, err = retyc.DeleteSpace(ctx, spaceID)

	return err
}

// checkSpaceSnapshotsUnused refuses, with 409, a storage space holding a snapshot that a
// VolumeSnapshotContent uses.
func (s *Server) checkSpaceSnapshotsUnused(ctx context.Context, retyc *retycclient.Client, spaceID string) error {
	snaps, err := retyc.ListSnapshots(ctx, spaceID)
	if retycclient.IsSnapshotsUnavailable(err) {
		return nil
	}
	if err != nil {
		return err
	}
	contents, err := s.snapshotContents(ctx)
	if err != nil {
		return err
	}
	for i := range snaps {
		snap := &snaps[i]
		if name := contents.usedBy(snap); name != "" {
			return errorf(http.StatusConflict, fmt.Sprintf("storage space %s holds snapshot %s, which "+
				"VolumeSnapshotContent %s uses: deleting the space would delete it", spaceID, snap.ID, name))
		}
	}

	return nil
}
