package web

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/retyc/retycfs-k8s-csi/internal/driver"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient"
)

// snapshotContentGVR is the resource of the VolumeSnapshotContents (external-snapshotter's CRD).
var snapshotContentGVR = schema.GroupVersionResource{
	Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshotcontents",
}

// snapshotNamePrefix is the csi-snapshotter's default --snapshot-name-prefix: the CSI name of a
// snapshot, the Retyc snapshot's name, is "snapshot-<VolumeSnapshot UID>".
const snapshotNamePrefix = "snapshot-"

// snapshotReady is the state of every snapshot: the API takes it at once and atomically, so it is
// complete, and restorable, as soon as it is listed.
const snapshotReady = "ready"

type snapshotJSON struct {
	SnapshotID string `json:"snapshotID"`
	Name       string `json:"name"`
	CreatedAt  string `json:"createdAt"`
	Size       int64  `json:"size"`
	State      string `json:"state"`
	Orphan     bool   `json:"orphan"`
	// VolumeSnapshotContent is the one that uses the snapshot, "" for none.
	VolumeSnapshotContent string `json:"volumeSnapshotContent"`
}

// maxSnapshotName bounds the name of a snapshot taken here.
const maxSnapshotName = 100

// snapshotsDisabled answers 404 when snapshots are off, and reports whether it did.
func (s *Server) snapshotsDisabled(w http.ResponseWriter) bool {
	if !s.Snapshots {
		writeError(w, http.StatusNotFound, "snapshots are disabled (--enable-snapshots)")
	}

	return !s.Snapshots
}

// createSnapshot is POST /api/identities/{id}/spaces/{spaceID}/snapshots, body {"name"}: takes a
// snapshot of the storage space, outside Kubernetes (no VolumeSnapshot uses it: an orphan). It
// answers 201 and the snapshot.
func (s *Server) createSnapshot(w http.ResponseWriter, r *http.Request) {
	if s.snapshotsDisabled(w) {
		return
	}
	ids, err := pathIDs(r, "id", "spaceID")
	if err != nil {
		fail(w, err)

		return
	}
	var body struct {
		Name string `json:"name"`
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())

		return
	}
	name := strings.TrimSpace(body.Name)
	snap, err := s.doCreateSnapshot(r, ids[0], ids[1], name)
	audit(r, "create snapshot", ids[0], fmt.Sprintf("space=%s name=%q", ids[1], name), err)
	if err != nil {
		fail(w, err)

		return
	}
	writeJSON(w, http.StatusCreated, snapshotJSON{
		SnapshotID: snap.ID, Name: snap.Name, CreatedAt: rfc3339(snap.CreatedAt), Size: snap.Size,
		State: snapshotReady, Orphan: true,
	})
}

func (s *Server) doCreateSnapshot(r *http.Request, id, spaceID, name string) (*retycclient.Snapshot, error) {
	switch {
	case name == "" || len(name) > maxSnapshotName || strings.ContainsFunc(name, unicode.IsControl):
		return nil, errorf(http.StatusBadRequest, fmt.Sprintf("the name must be 1 to %d printable characters",
			maxSnapshotName))
	case strings.HasPrefix(name, snapshotNamePrefix):
		// The csi-snapshotter's names: one taken here would pass for a VolumeSnapshot being cut.
		return nil, errorf(http.StatusBadRequest, fmt.Sprintf("names starting with %q are the CSI snapshotter's",
			snapshotNamePrefix))
	}
	retyc, err := s.spaceClient(r, id, spaceID)
	if err != nil {
		return nil, err
	}

	return retyc.CreateSnapshot(r.Context(), spaceID, name)
}

// spaceSnapshotJSON is a snapshot in the listing of every snapshot, with its storage space.
type spaceSnapshotJSON struct {
	snapshotJSON
	Identity  string `json:"identity"`
	SpaceID   string `json:"spaceID"`
	SpaceName string `json:"spaceName"`
}

type allSnapshotsJSON struct {
	Snapshots []spaceSnapshotJSON `json:"snapshots"`
	Errors    []identityErrorJSON `json:"errors"`
}

// listAllSnapshots is GET /api/snapshots: the snapshots of every storage space of every ready
// identity (but the deleted spaces, and those whose owner's plan has no snapshots). An identity
// whose listing fails is reported in errors, the others answered.
func (s *Server) listAllSnapshots(w http.ResponseWriter, r *http.Request) {
	if s.snapshotsDisabled(w) {
		return
	}
	ctx := r.Context()
	select {
	case s.listings <- struct{}{}:
		defer func() { <-s.listings }()
	case <-ctx.Done():
		return
	}
	idents, err := s.identities(ctx)
	if err != nil {
		fail(w, err)

		return
	}
	idents = slices.DeleteFunc(idents, func(i *ident) bool {
		state, _ := i.state()

		return state != stateReady
	})
	contents, err := s.snapshotContents(ctx)
	if err != nil {
		fail(w, err)

		return
	}
	out := allSnapshotsJSON{Snapshots: []spaceSnapshotJSON{}, Errors: []identityErrorJSON{}}
	var mu sync.Mutex
	s.forEach(ctx, idents, allSnapshotsTimeout, func(ctx context.Context, _ int, id *ident) {
		snaps, err := s.identitySnapshots(ctx, id, contents)
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			out.Errors = append(out.Errors, identityErrorJSON{Identity: id.id, Error: err.Error()})

			return
		}
		out.Snapshots = append(out.Snapshots, snaps...)
	})
	slices.SortFunc(out.Snapshots, func(a, b spaceSnapshotJSON) int {
		return cmp.Or(cmp.Compare(b.CreatedAt, a.CreatedAt), cmp.Compare(a.SnapshotID, b.SnapshotID))
	})
	slices.SortFunc(out.Errors, func(a, b identityErrorJSON) int { return cmp.Compare(a.Identity, b.Identity) })
	writeJSON(w, http.StatusOK, out)
}

// allSnapshotsTimeout bounds the listing of every snapshot of one identity, a call per storage space
// (each bounded by the identity timeout): under the server's WriteTimeout.
const allSnapshotsTimeout = 90 * time.Second

// maxConcurrentSpaces bounds the storage spaces of one identity whose snapshots are listed at once.
const maxConcurrentSpaces = 4

// identitySnapshots lists the snapshots of every live storage space of identity id, a few spaces at
// once, each call bounded by the identity timeout. The first failure is returned.
func (s *Server) identitySnapshots(ctx context.Context, id *ident, contents contentIndex) ([]spaceSnapshotJSON, error) {
	retyc := s.Retyc.WithIdentity(id.creds)
	call, cancel := context.WithTimeout(ctx, s.identityTimeout())
	list, err := retyc.ListSpaces(call)
	cancel()
	if err != nil {
		return nil, err
	}
	var (
		mu       sync.Mutex
		out      []spaceSnapshotJSON
		firstErr error
		wg       sync.WaitGroup
	)
	sem := make(chan struct{}, maxConcurrentSpaces)
	for i := range list.Items {
		sp := &list.Items[i]
		if sp.Deleted() {
			continue
		}
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			call, cancel := context.WithTimeout(ctx, s.identityTimeout())
			defer cancel()
			snaps, err := retyc.ListSnapshots(call, sp.ID)
			if retycclient.IsSnapshotsUnavailable(err) || retycclient.IsNotFound(err) {
				return // the owner's plan has none, or the space went in between
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if firstErr == nil {
					firstErr = fmt.Errorf("storage space %s: %w", sp.ID, err)
				}

				return
			}
			for j := range snaps {
				out = append(out, spaceSnapshotJSON{
					snapshotJSON: snapshotOfJSON(&snaps[j], contents), Identity: id.id, SpaceID: sp.ID, SpaceName: sp.Title,
				})
			}
		})
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}

	return out, nil
}

// snapshotOfJSON is snap in the API, used or not by a VolumeSnapshotContent of contents.
func snapshotOfJSON(snap *retycclient.Snapshot, contents contentIndex) snapshotJSON {
	content := contents.usedBy(snap)

	return snapshotJSON{
		SnapshotID: snap.ID, Name: snap.Name, CreatedAt: rfc3339(snap.CreatedAt), Size: snap.Size,
		State: snapshotReady, Orphan: content == "", VolumeSnapshotContent: content,
	}
}

// listSnapshots is GET /api/identities/{id}/spaces/{spaceID}/snapshots: 404 with snapshots
// disabled.
func (s *Server) listSnapshots(w http.ResponseWriter, r *http.Request) {
	if !s.Snapshots {
		writeError(w, http.StatusNotFound, "snapshots are disabled (--enable-snapshots)")

		return
	}
	ctx := r.Context()
	ids, err := pathIDs(r, "id", "spaceID")
	if err != nil {
		fail(w, err)

		return
	}
	retyc, err := s.client(ctx, ids[0])
	if err != nil {
		fail(w, err)

		return
	}
	if _, err := space(ctx, retyc, ids[1]); err != nil {
		fail(w, err)

		return
	}
	snaps, err := retyc.ListSnapshots(ctx, ids[1])
	if retycclient.IsSnapshotsUnavailable(err) {
		writeError(w, http.StatusConflict, err.Error()+" (the plan of the storage space's owner does not include "+
			"snapshots, or the space predates them)")

		return
	}
	if err != nil {
		fail(w, err)

		return
	}
	contents, err := s.snapshotContents(ctx)
	if err != nil {
		fail(w, err)

		return
	}
	out := make([]snapshotJSON, 0, len(snaps))
	for i := range snaps {
		out = append(out, snapshotOfJSON(&snaps[i], contents))
	}
	slices.SortFunc(out, func(a, b snapshotJSON) int {
		return cmp.Or(cmp.Compare(b.CreatedAt, a.CreatedAt), cmp.Compare(a.SnapshotID, b.SnapshotID))
	})
	writeJSON(w, http.StatusOK, out)
}

// deleteSnapshot is DELETE /api/identities/{id}/snapshots/{snapshotID}?confirm=<snapshotID>:
// deletes a snapshot that no VolumeSnapshotContent of the driver uses, checked here, at the request.
func (s *Server) deleteSnapshot(w http.ResponseWriter, r *http.Request) {
	if !s.Snapshots {
		writeError(w, http.StatusNotFound, "snapshots are disabled (--enable-snapshots)")

		return
	}
	ids, err := pathIDs(r, "id", "snapshotID")
	if err != nil {
		fail(w, err)

		return
	}
	id, snapshotID := ids[0], ids[1]
	err = s.doDeleteSnapshot(r, id, snapshotID)
	audit(r, "delete snapshot", id, "snapshot="+snapshotID, err)
	if err != nil {
		fail(w, err)

		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) doDeleteSnapshot(r *http.Request, id, snapshotID string) error {
	ctx := r.Context()
	if r.URL.Query().Get("confirm") != snapshotID {
		return errorf(http.StatusBadRequest, "confirm must repeat the snapshot ID")
	}
	retyc, err := s.client(ctx, id)
	if err != nil {
		return err
	}
	snap, err := retyc.GetSnapshot(ctx, snapshotID)
	if err != nil {
		return err
	}
	contents, err := s.snapshotContents(ctx)
	if err != nil {
		return err
	}
	if name := contents.usedBy(snap); name != "" {
		return errorf(http.StatusConflict, fmt.Sprintf("snapshot %s is used by VolumeSnapshotContent %s: delete "+
			"its VolumeSnapshot instead", snapshotID, name))
	}

	return retyc.DeleteSnapshot(ctx, snap.ID)
}

// contentIndex is what the VolumeSnapshotContents of the driver use, each by the content's name.
type contentIndex struct {
	// byID: the Retyc snapshot of a content's handle.
	byID map[string]string
	// byName: the Retyc snapshot name of a content being cut (the CSI name, "snapshot-<VolumeSnapshot
	// UID>"), before its status has a handle.
	byName map[string]string
	// bySource: the storage space of a content being cut, before its status has a handle.
	bySource map[string]string
}

// usedBy returns the VolumeSnapshotContent that uses snap, or is cutting a snapshot of its storage
// space and may be about to: "" for none.
func (c contentIndex) usedBy(snap *retycclient.Snapshot) string {
	return cmp.Or(c.byID[strings.ToLower(snap.ID)], c.byName[snap.Name], c.bySource[strings.ToLower(snap.SpaceID)])
}

// snapshotContents indexes the VolumeSnapshotContents of the driver: none when their CRD is not
// installed. A content's snapshot is its status.snapshotHandle, or the spec.source.snapshotHandle of
// a pre-provisioned one; the Retyc ID is the handle's last segment (a tenant's handle is
// "<Secret namespace>/<Secret name>/<Retyc ID>"). A content without either is being cut: by the
// CSI name of its snapshot and by its source volume, which is the storage space's ID (but for a
// content whose cut failed).
func (s *Server) snapshotContents(ctx context.Context) (contentIndex, error) {
	out := contentIndex{byID: map[string]string{}, byName: map[string]string{}, bySource: map[string]string{}}
	if s.Dynamic == nil {
		return out, nil
	}
	list, err := s.Dynamic.Resource(snapshotContentGVR).List(ctx, metav1.ListOptions{})
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return out, nil
	}
	if err != nil {
		return out, fmt.Errorf("listing the VolumeSnapshotContents: %w", err)
	}
	for i := range list.Items {
		obj, name := list.Items[i].Object, list.Items[i].GetName()
		if d, _, _ := unstructured.NestedString(obj, "spec", "driver"); d != driver.DriverName {
			continue
		}
		handled := false
		for _, path := range [][]string{{"status", "snapshotHandle"}, {"spec", "source", "snapshotHandle"}} {
			if handle, _, _ := unstructured.NestedString(obj, path...); handle != "" {
				out.byID[strings.ToLower(handle[strings.LastIndex(handle, "/")+1:])] = name
				handled = true
			}
		}
		if handled {
			continue
		}
		if uid, _, _ := unstructured.NestedString(obj, "spec", "volumeSnapshotRef", "uid"); uid != "" {
			out.byName[snapshotNamePrefix+uid] = name
		}
		// A content whose cut failed (the snapshot limit reached...) may stay so for good: it no longer
		// holds every snapshot of its space, only the one it may still cut on a retry, by name above.
		if failed, _, _ := unstructured.NestedMap(obj, "status", "error"); failed != nil {
			continue
		}
		if source, _, _ := unstructured.NestedString(obj, "spec", "source", "volumeHandle"); source != "" {
			out.bySource[strings.ToLower(source)] = name
		}
	}

	return out, nil
}
