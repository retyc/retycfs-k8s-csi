package retycclient

import (
	"context"
	"fmt"
	"strings"
	"time"

	"k8s.io/klog/v2"

	"github.com/retyc/retyc-cli/core/api"
	"github.com/retyc/retyc-cli/core/service"
)

// Snapshot is a snapshot of a storage space (only the fields this driver needs). The API takes it
// at once and atomically: it is complete, and restorable, as soon as it exists.
type Snapshot struct {
	ID      string
	SpaceID string
	// Name is unique in its storage space.
	Name      string
	CreatedAt time.Time
	// Size is the encrypted size of the file versions the snapshot holds, in bytes: the least
	// reservation a restore of it accepts.
	Size int64
}

func snapshotOf(s *api.DataroomSnapshot) *Snapshot {
	return &Snapshot{ID: s.ID, SpaceID: s.DataroomID, Name: s.Name, CreatedAt: s.CreatedAt, Size: s.Size}
}

// checkSnapshotID refuses an ID that is not one segment of a URL path, as checkSpaceID does: no
// snapshot has such an ID, it is reported as not found without a request.
func checkSnapshotID(op, id string) error {
	if id == "" || strings.ContainsAny(id, "/?#%\\ \t\r\n") {
		return &Error{Op: op, Message: fmt.Sprintf("invalid snapshot ID %q", id), Kind: KindNotFound}
	}

	return nil
}

// CreateSnapshot takes a snapshot named name of storage space spaceID. The identity must be its
// owner or an admin. A name already taken in the space is refused (IsSnapshotNameTaken): the API
// is not idempotent, look the snapshot up with ListSnapshots.
func (c *Client) CreateSnapshot(ctx context.Context, spaceID, name string) (*Snapshot, error) {
	if err := checkSpaceID("space snapshot create", spaceID); err != nil {
		return nil, err
	}
	var snap *api.DataroomSnapshot
	err := c.call(ctx, "space snapshot create", func(ctx context.Context, s *session) error {
		var err error
		// No expiration: a VolumeSnapshot lives until it is deleted.
		snap, err = service.CreateDataroomSnapshot(ctx, s.api, spaceID, name, 0)

		return err
	})
	if err != nil {
		return nil, err
	}

	return snapshotOf(snap), nil
}

// ListSnapshots returns every snapshot of storage space spaceID, all pages walked.
func (c *Client) ListSnapshots(ctx context.Context, spaceID string) ([]Snapshot, error) {
	if err := checkSpaceID("space snapshot ls", spaceID); err != nil {
		return nil, err
	}
	var out []Snapshot
	err := c.call(ctx, "space snapshot ls", func(ctx context.Context, s *session) error {
		snaps, err := service.ListDataroomSnapshots(ctx, s.api, spaceID)
		if err != nil {
			return err
		}
		out = make([]Snapshot, 0, len(snaps))
		for i := range snaps {
			out = append(out, *snapshotOf(&snaps[i]))
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return out, nil
}

// GetSnapshot returns snapshot id.
func (c *Client) GetSnapshot(ctx context.Context, id string) (*Snapshot, error) {
	if err := checkSnapshotID("space snapshot info", id); err != nil {
		return nil, err
	}
	var snap *api.DataroomSnapshot
	err := c.call(ctx, "space snapshot info", func(ctx context.Context, s *session) error {
		var err error
		snap, err = service.GetDataroomSnapshot(ctx, s.api, id)

		return err
	})
	if err != nil {
		return nil, err
	}

	return snapshotOf(snap), nil
}

// DeleteSnapshot deletes snapshot id. The API refuses it while a restore still copies it
// (IsSnapshotRestoring).
func (c *Client) DeleteSnapshot(ctx context.Context, id string) error {
	if err := checkSnapshotID("space snapshot rm", id); err != nil {
		return err
	}

	return c.call(ctx, "space snapshot rm", func(ctx context.Context, s *session) error {
		return service.DeleteDataroomSnapshot(ctx, s.api, id)
	})
}

// Restore statuses of a storage space (Space.RestoreStatus): "" when it is not being restored.
const (
	RestoreRestoring = api.RestoreStatusRestoring
	RestoreFailed    = api.RestoreStatusFailed
)

// RestoreResult is the storage space a restore created.
type RestoreResult struct {
	ID    string
	Title string
	// SnapshotID is the snapshot the space was restored from: another one than asked when the API
	// answered a space of the same title restored earlier.
	SnapshotID string
	// RestoreStatus is RestoreRestoring while the API copies the snapshot's files in the
	// background, RestoreFailed when it gave up, "" once done.
	RestoreStatus string
}

// RestoreSpace restores snapshot snapshotID into a new storage space titled title, owned by the
// identity, which must be owner or admin of the snapshot's space. A non-nil capacity reserves that
// many bytes, at least the snapshot's size; a non-nil versioning sets it (nil: the snapshot's
// space's). The space is read-only until its RestoreStatus clears
// (see GetSpace). Called again with the same title, the API answers the space already restored.
func (c *Client) RestoreSpace(
	ctx context.Context, snapshotID, title string, capacity *int64, versioning *bool,
) (*RestoreResult, error) {
	if err := checkSnapshotID("space snapshot restore", snapshotID); err != nil {
		return nil, err
	}
	var res *service.RestoreDataroomResult
	err := c.call(ctx, "space snapshot restore", func(ctx context.Context, s *session) error {
		var err error
		res, err = service.RestoreDataroomSnapshot(ctx, s.cfg, s.api, snapshotID, title,
			api.DataroomOptions{StorageCapacity: capacity, VersioningEnabled: versioning}, noPassphrase)

		return err
	})
	if err != nil {
		return nil, err
	}
	for _, w := range res.Warnings {
		klog.Warningf("retyc space snapshot restore %s: %s", res.ID, w)
	}

	return &RestoreResult{ID: res.ID, Title: res.Title, SnapshotID: res.SnapshotID, RestoreStatus: res.RestoreStatus}, nil
}

// GetSpace returns storage space id with the details only its own route reports: its restore
// status and its count of snapshots.
func (c *Client) GetSpace(ctx context.Context, id string) (*Space, error) {
	if err := checkSpaceID("space info", id); err != nil {
		return nil, err
	}
	var d *api.Dataroom
	err := c.call(ctx, "space info", func(ctx context.Context, s *session) error {
		var err error
		d, err = s.api.GetDataroom(ctx, id)

		return err
	})
	if err != nil {
		return nil, err
	}
	sp := spaceOf(d)
	sp.SnapshotsCount = d.SnapshotsCount

	return &sp, nil
}

// spaceOf keeps the fields of d this driver needs.
func spaceOf(d *api.Dataroom) Space {
	sp := Space{
		ID: d.ID, Title: d.Title, CreatedAt: d.CreatedAt,
		StorageCapacity: d.StorageCapacity, StorageUsed: d.StorageUsed, VersioningEnabled: d.VersioningEnabled,
		Role: d.Role, SourceSnapshotID: d.SourceSnapshotID, Status: d.Status, DeletedAt: d.DeletedAt,
	}
	if d.RestoreStatus != nil {
		sp.RestoreStatus = *d.RestoreStatus
	}

	return sp
}

// IsSnapshotNameTaken reports whether the API refused a snapshot because its storage space already
// has one of that name.
func IsSnapshotNameTaken(err error) bool { return hasCode(err, api.CodeSnapshotNameTaken) }

// IsSnapshotGone reports whether the snapshot certainly does not exist: the API answered so (its
// SNAPSHOT_NOT_FOUND code; it deletes the snapshots of a storage space with it), or the ID is one no
// snapshot can have (no request sent).
func IsSnapshotGone(err error) bool {
	e, ok := asError(err)
	if !ok {
		return false
	}
	if e.Status == 0 {
		return e.Kind == KindNotFound && e.Err == nil
	}

	return e.Code == api.CodeSnapshotNotFound
}

// IsSnapshotRestoring reports whether the API refused to delete a snapshot, or the storage space
// holding it, while a restore still copies it.
func IsSnapshotRestoring(err error) bool { return hasCode(err, api.CodeSnapshotRestoring) }

// IsSnapshotsUnavailable reports whether the storage space cannot have snapshots: its owner's plan
// does not include them, or the space predates per-space name salts.
func IsSnapshotsUnavailable(err error) bool {
	return hasCode(err, api.CodeSnapshotsNotInPlan) || hasCode(err, api.CodeNodeNameSaltMissing)
}

// IsSnapshotsLimit reports whether the storage space holds the most snapshots its owner's plan
// allows.
func IsSnapshotsLimit(err error) bool { return hasCode(err, api.CodeSnapshotsLimit) }
