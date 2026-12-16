//go:build live

// Tests against a real Retyc API, with a machine account: go test -tags live ./test/live/
// with RETYC_LIVE_API (the API's base URL), RETYC_LIVE_ORG (an
// organization whose administrator approves the machine) and RETYC_LIVE_DIR (the enrollment
// directory, kept between runs: once approved, its machine is reused). The first run waits for
// the approval (Organization > Machines in the web app), up to the test's -timeout.
package live

import (
	"context"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/retyc/retycfs-k8s-csi/internal/driver"
	"github.com/retyc/retycfs-k8s-csi/internal/identity"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient"
)

// liveDir is the enrollment directory of the live machine (RETYC_LIVE_DIR).
func liveDir() string { return os.Getenv("RETYC_LIVE_DIR") }

func liveClient(t *testing.T) (*retycclient.Client, *identity.Credentials, string) {
	t.Helper()
	base, org, dir := os.Getenv("RETYC_LIVE_API"), os.Getenv("RETYC_LIVE_ORG"), os.Getenv("RETYC_LIVE_DIR")
	if base == "" || org == "" || dir == "" {
		t.Skip("RETYC_LIVE_API, RETYC_LIVE_ORG and RETYC_LIVE_DIR are needed")
	}
	c, err := retycclient.New(retycclient.Options{
		BaseURL: base, UserAgent: retycclient.UserAgent(driver.DriverVersion), Timeout: 2 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	creds, err := identity.FromDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if creds.Complete() != nil {
		t.Logf("enrolling in %s: approve the machine in Organization > Machines", dir)
		err := c.Enroll(t.Context(), retycclient.EnrollParams{OrganizationID: org, Dir: dir, Name: "csi-live-test"},
			func(ev retycclient.EnrollEvent) {
				t.Logf("enroll event %s fingerprint=%s machine=%s", ev.Event, ev.Fingerprint, ev.MachineID)
			})
		if err != nil {
			t.Fatalf("enroll: %v", err)
		}
		if creds, err = identity.FromDir(dir); err != nil || creds.Complete() != nil {
			t.Fatalf("identity after enrollment: %v %v", err, creds.Complete())
		}
	}

	return c.WithIdentity(creds), creds, org
}

func TestLive(t *testing.T) {
	c, _, _ := liveClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()

	if err := c.AuthStatusCheck(ctx); err != nil {
		t.Fatalf("auth status: %v", err)
	}
	q, err := c.Quota(ctx)
	if err != nil {
		t.Fatalf("quota: %v", err)
	}
	maxSpaces := "unlimited"
	if q.MaxCountDataroom != nil {
		maxSpaces = strconv.Itoa(*q.MaxCountDataroom)
	}
	t.Logf("quota: %d/%s spaces, %d/%d bytes", q.CountDataroom, maxSpaces, q.UsedStorage, q.MaxStorage)

	// Below the API's minimum (20 GiB): capacity_too_small.
	small := int64(1 << 30)
	if _, err := c.CreateSpace(ctx, "csi-live-small-"+time.Now().Format("150405"), &small, nil); !retycclient.IsCapacityRefused(err) {
		t.Fatalf("create 1 GiB: want capacity_too_small, got %v", err)
	}

	capacity, versioning := int64(20<<30), true
	title := "csi-live-" + time.Now().Format("20060102-150405")
	created, err := c.CreateSpace(ctx, title, &capacity, &versioning)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	t.Logf("created %s %s", created.ID, created.Title)
	defer func() {
		if _, err := c.DeleteSpace(context.WithoutCancel(ctx), created.ID); err != nil && !retycclient.IsNotFound(err) {
			t.Errorf("cleanup delete: %v", err)
		}
	}()

	find := func() *retycclient.Space {
		list, err := c.ListSpaces(ctx)
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		i := slices.IndexFunc(list.Items, func(s retycclient.Space) bool { return s.ID == created.ID })
		if i < 0 {
			return nil
		}

		return &list.Items[i]
	}
	sp := find()
	if sp == nil || sp.Title != title || sp.StorageCapacity == nil || *sp.StorageCapacity != capacity {
		t.Fatalf("listed space: %+v", sp)
	}

	larger := int64(21 << 30)
	if err := c.UpdateSpace(ctx, created.ID, &larger, nil); err != nil {
		t.Fatalf("enlarge: %v", err)
	}
	if err := c.UpdateSpace(ctx, created.ID, &capacity, nil); !retycclient.IsNotEnlarged(err) {
		t.Fatalf("shrink: want capacity_shrink, got %v", err)
	}
	off := false
	if err := c.UpdateSpace(ctx, created.ID, nil, &off); err != nil {
		t.Fatalf("versioning off: %v", err)
	}
	sp = find()
	if sp == nil || *sp.StorageCapacity != larger || sp.VersioningEnabled == nil || *sp.VersioningEnabled {
		t.Fatalf("space after updates: %+v", sp)
	}

	if member := os.Getenv("RETYC_LIVE_MEMBER"); member != "" {
		if err := c.AddMember(ctx, created.ID, member, retycclient.RoleViewer); err != nil {
			t.Fatalf("add member %s: %v", member, err)
		}
		members, err := c.ListMembers(ctx, created.ID)
		if err != nil {
			t.Fatalf("list members: %v", err)
		}
		i := slices.IndexFunc(members, func(m retycclient.Member) bool { return m.Email == member })
		if i < 0 || members[i].UserID == "" || members[i].Role != retycclient.RoleViewer {
			t.Fatalf("member %s not listed as a viewer with a user ID: %+v", member, members)
		}
		if err := c.RemoveMember(ctx, created.ID, members[i].UserID); err != nil {
			t.Fatalf("remove member %s: %v", member, err)
		}
		if members, err = c.ListMembers(ctx, created.ID); err != nil {
			t.Fatalf("list members after removal: %v", err)
		}
		if slices.ContainsFunc(members, func(m retycclient.Member) bool { return m.Email == member }) {
			t.Fatalf("member %s still listed after removal: %+v", member, members)
		}
	}

	if _, err := c.DeleteSpace(ctx, created.ID); err != nil {
		t.Fatalf("delete: %v", err)
	}
	// DeleteVolume's idempotence rests on it: the API's own DATAROOM_NOT_FOUND, not any 404.
	if _, err := c.DeleteSpace(ctx, created.ID); !retycclient.IsSpaceGone(err) {
		t.Fatalf("second delete: want the API's DATAROOM_NOT_FOUND, got %v", err)
	}
	// The deletion is asynchronous: the space stays listed, deleted, until the API purges it.
	if sp = find(); sp != nil && !sp.Deleted() {
		t.Fatalf("space listed after delete, but not deleted: status %q", sp.Status)
	}
	if err := c.UpdateSpace(ctx, created.ID, &larger, nil); !retycclient.IsNotFound(err) {
		t.Fatalf("update a deleted space: want not_found, got %v", err)
	}
}
