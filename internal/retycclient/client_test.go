package retycclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/retyc/retyc-cli/core/api"
	"github.com/retyc/retyc-cli/core/auth"
	"github.com/retyc/retyc-cli/core/config"
	"github.com/retyc/retyc-cli/core/crypto"
	"github.com/retyc/retyc-cli/core/errkind"
	"github.com/retyc/retyc-cli/core/service"

	"github.com/retyc/retycfs-k8s-csi/internal/identity"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient/retyctest"
)

// newClient returns a client of srv, with opts applied.
func newClient(t *testing.T, srv *retyctest.Server, opts ...func(*Options)) *Client {
	t.Helper()
	o := Options{BaseURL: srv.URL(), Transport: srv.Client(), UserAgent: UserAgent("test"), RetryMaxAttempts: 1}
	for _, f := range opts {
		f(&o)
	}
	c, err := New(o)
	if err != nil {
		t.Fatal(err)
	}

	return c
}

// fixture is a fake with one identity "m1" and a client calling as it.
func fixture(t *testing.T) (*retyctest.Server, *retyctest.Identity, *Client) {
	t.Helper()
	srv := retyctest.New(t)
	id := srv.NewIdentity(t, "m1")

	return srv, id, newClient(t, srv).WithIdentity(id.Creds)
}

func ptr[T any](v T) *T { return &v }

// routes returns the routes of the API requests received.
func routes(srv *retyctest.Server) []string {
	var out []string
	for _, r := range srv.APIRequests() {
		out = append(out, r.Route)
	}

	return out
}

func TestNewRequiresBaseURL(t *testing.T) {
	for _, u := range []string{"", "api.example.com", "ftp://api.example.com", "https://"} {
		if _, err := New(Options{BaseURL: u}); err == nil {
			t.Errorf("New with base URL %q succeeded", u)
		}
	}
}

// classify keeps the core's error, its status, code and detail, and the predicates branch on the
// kind only.
func TestClassify(t *testing.T) {
	httpErr := func(status int, code, body string) error {
		return fmt.Errorf("doing it: %w", &api.HTTPError{Status: status, Code: code, Body: body})
	}
	type preds struct {
		notFound, exhausted, capacity, shrink, validation, refused, config, forbidden, rate, old bool
	}
	check := func(err error) preds {
		return preds{
			IsNotFound(err), IsStorageExhausted(err), IsCapacityRefused(err), IsNotEnlarged(err), IsValidation(err),
			IsMachineRefused(err), IsConfig(err), IsForbidden(err), IsRateLimited(err), IsCLITooOld(err),
		}
	}
	for _, tc := range []struct {
		name string
		err  error
		kind string
		want preds
	}{
		{"machine 401", httpErr(401, "", ""), KindAuthRequired, preds{refused: true}},
		{"idp refusal", fmt.Errorf("x: %w", auth.ErrMachineRevoked), KindAuthRequired, preds{refused: true}},
		{"machine config", fmt.Errorf("%w: bad", config.ErrMachineConfig), KindConfig, preds{config: true}},
		// A plan without machine accounts: told forbidden, still a configuration refusal.
		{
			"plan without machines", fmt.Errorf("%w: %w", config.ErrMachineConfig, &api.HTTPError{Status: 403}),
			KindForbidden, preds{config: true, forbidden: true},
		},
		{
			"404", httpErr(404, api.CodeDataroomNotFound, `{"detail":"Dataroom not found"}`),
			KindNotFound, preds{notFound: true},
		},
		{"410", httpErr(410, "", ""), KindGone, preds{notFound: true}},
		{"409", httpErr(409, "", ""), KindConflict, preds{}},
		{"403", httpErr(403, "", ""), KindForbidden, preds{forbidden: true}},
		{"423", httpErr(423, "", ""), errkind.Locked, preds{}},
		{"426", httpErr(426, "", ""), KindCLITooOld, preds{old: true}},
		{"plan code", httpErr(400, api.CodeStoragePlanExceeded, ""), KindPlanExceeded, preds{exhausted: true}},
		{
			"plan legacy", httpErr(400, "", `{"detail":"Not enough storage left on your plan"}`),
			KindPlanExceeded, preds{exhausted: true},
		},
		{"storage code", httpErr(400, api.CodeStorageExceeded, ""), KindStorageExceeded, preds{exhausted: true}},
		{"too small", httpErr(422, api.CodeStorageCapacityTooSmall, ""), KindCapacityTooSmall, preds{capacity: true}},
		{"shrink", httpErr(400, api.CodeStorageCapacityShrink, ""), KindCapacityShrink, preds{shrink: true}},
		{"400", httpErr(400, "", `{"detail":"no"}`), KindInvalid, preds{validation: true}},
		{"422", httpErr(422, "", `{"detail":[{"msg":"a"}]}`), KindInvalid, preds{validation: true}},
		{"rate limit", &api.RateLimitError{Last: &api.HTTPError{Status: 429}}, KindRateLimited, preds{rate: true}},
		{"500", httpErr(500, "", "oops"), KindAPIError, preds{}},
		// The text is never read: a 500 whose body says a refusal stays an API error.
		{"500 lying", httpErr(500, "", `{"detail":"A reservation can only be enlarged"}`), KindAPIError, preds{}},
		{"plain", errors.New("boom"), KindError, preds{}},
		{"denied", service.ErrEnrollmentDenied, KindEnrollmentDenied, preds{}},
		{"expired", service.ErrEnrollmentExpired, KindEnrollmentExpired, preds{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := classify("op", tc.err)
			e, ok := errors.AsType[*Error](err)
			if !ok {
				t.Fatalf("classify = %T", err)
			}
			if e.Kind != tc.kind || e.Op != "op" || e.Message != tc.err.Error() || !errors.Is(err, tc.err) {
				t.Fatalf("classify = %+v, want kind %s", e, tc.kind)
			}
			if got := check(err); got != tc.want {
				t.Fatalf("predicates = %+v, want %+v", got, tc.want)
			}
			if got, want := errors.Is(err, ErrEnrollmentDenied), tc.kind == KindEnrollmentDenied; got != want {
				t.Errorf("Is(ErrEnrollmentDenied) = %v", got)
			}
			if got, want := errors.Is(err, ErrEnrollmentExpired), tc.kind == KindEnrollmentExpired; got != want {
				t.Errorf("Is(ErrEnrollmentExpired) = %v", got)
			}
		})
	}

	// Status, code and detail of an API refusal.
	err := classify("op", httpErr(400, api.CodeStorageCapacityShrink, `{"detail":"only larger"}`))
	if e, _ := errors.AsType[*Error](err); e.Status != 400 || e.Code != api.CodeStorageCapacityShrink ||
		e.Detail != "only larger" || !strings.HasPrefix(e.Error(), "retyc op: ") {
		t.Fatalf("error = %+v", e)
	}
	// A 422's detail is its messages.
	err = classify("op", httpErr(422, "", `{"detail":[{"msg":"a"},{"msg":"b"}]}`))
	if e, _ := errors.AsType[*Error](err); e.Detail != "a; b" {
		t.Fatalf("detail = %q", e.Detail)
	}
	// nil stays nil, an *Error is kept as is.
	if classify("op", nil) != nil {
		t.Fatal("classify(nil) != nil")
	}
	orig := &Error{Op: "first", Kind: KindNotFound}
	if got := classify("second", fmt.Errorf("w: %w", orig)); got != orig {
		t.Fatalf("classify of an *Error = %v", got)
	}
	// A kind unknown here matches no predicate.
	if err := (&Error{Kind: "some_future_kind"}); IsNotFound(err) || IsConfig(err) || IsMachineRefused(err) {
		t.Fatal("an unknown kind matches a predicate")
	}
}

func TestCreateSpace(t *testing.T) {
	srv, id, c := fixture(t)
	res, err := c.CreateSpace(context.Background(), "pvc-1", ptr(int64(25<<30)), ptr(false))
	if err != nil {
		t.Fatal(err)
	}
	d, _, _, ok := srv.Space(res.ID)
	if !ok || res.Title != "pvc-1" || d.Title != "pvc-1" || *d.StorageCapacity != 25<<30 || *d.VersioningEnabled {
		t.Fatalf("created %+v, stored %+v", res, d)
	}
	// Active key, organization key (404: none), then the creation.
	want := []string{retyctest.RouteActiveKey, retyctest.RouteServiceAccount, retyctest.RouteCreateSpace}
	if got := routes(srv); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("routes = %q, want %q", got, want)
	}
	// The session key opens with the machine's key.
	if _, err := crypto.DecryptToString(d.SessionPrivateKeyEnc, id.Age); err != nil {
		t.Fatalf("session key: %v", err)
	}

	// Nil settings are not sent.
	srv.ResetLog()
	if _, err := c.CreateSpace(context.Background(), "pvc-2", nil, nil); err != nil {
		t.Fatal(err)
	}
	reqs := srv.APIRequests()
	var body map[string]any
	if err := json.Unmarshal(reqs[len(reqs)-1].Body, &body); err != nil {
		t.Fatal(err)
	}
	if _, ok := body["storage_capacity"]; ok {
		t.Errorf("storage_capacity sent: %v", body)
	}
	if _, ok := body["versioning_enabled"]; ok {
		t.Errorf("versioning_enabled sent: %v", body)
	}
}

// With an organization key, the session key is encrypted for it too.
func TestCreateSpaceOrganizationKey(t *testing.T) {
	srv, _, c := fixture(t)
	org, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	srv.SetOrganizationKey(org)
	res, err := c.CreateSpace(context.Background(), "pvc-1", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	d, _, _, _ := srv.Space(res.ID)
	if _, err := crypto.DecryptToString(d.SessionPrivateKeyEnc, org); err != nil {
		t.Fatalf("the organization key does not open the space: %v", err)
	}
}

func TestCreateSpaceErrors(t *testing.T) {
	srv, id, c := fixture(t)
	srv.Fail(retyctest.RouteCreateSpace, retyctest.Response{
		Status: 400, Code: api.CodeStoragePlanExceeded, Detail: "Not enough storage left",
	})
	_, err := c.CreateSpace(context.Background(), "pvc-1", ptr(int64(1<<40)), nil)
	if !IsStorageExhausted(err) {
		t.Fatalf("error = %v, want storage exhausted", err)
	}
	if e, _ := errors.AsType[*Error](err); e.Op != "space create" || e.Status != 400 ||
		e.Detail != "Not enough storage left" {
		t.Fatalf("error = %+v", e)
	}

	// An account without active key is a configuration error.
	srv.Clear(retyctest.RouteCreateSpace)
	srv.SetActiveKey(id.ClientID, "")
	if _, err := c.CreateSpace(context.Background(), "pvc-1", nil, nil); !IsConfig(err) {
		t.Fatalf("error = %v, want config", err)
	}
}

func TestUpdateSpace(t *testing.T) {
	srv, id, c := fixture(t)
	ctx := context.Background()
	d := srv.AddSpace(t, id.ClientID, api.Dataroom{Title: "pvc-1", StorageCapacity: ptr(int64(20 << 30))})

	if err := c.UpdateSpace(ctx, d.ID, ptr(int64(30<<30)), ptr(false)); err != nil {
		t.Fatal(err)
	}
	got, _, _, _ := srv.Space(d.ID)
	if *got.StorageCapacity != 30<<30 || *got.VersioningEnabled {
		t.Fatalf("stored %+v", got)
	}
	reqs := srv.APIRequests()
	if len(reqs) != 1 || reqs[0].Method != http.MethodPatch || reqs[0].Path != "/dataroom/"+d.ID {
		t.Fatalf("requests = %+v", reqs)
	}
	var body map[string]any
	_ = json.Unmarshal(reqs[0].Body, &body)
	if len(body) != 2 || body["storage_capacity"] != float64(30<<30) || body["versioning_enabled"] != false {
		t.Fatalf("body = %v", body)
	}

	// Only the settings given are sent; none, nothing is.
	srv.ResetLog()
	if err := c.UpdateSpace(ctx, d.ID, nil, ptr(true)); err != nil {
		t.Fatal(err)
	}
	body = nil
	_ = json.Unmarshal(srv.APIRequests()[0].Body, &body)
	if len(body) != 1 || body["versioning_enabled"] != true {
		t.Fatalf("body = %v", body)
	}
	srv.ResetLog()
	if err := c.UpdateSpace(ctx, d.ID, nil, nil); err != nil || len(srv.Requests()) != 0 {
		t.Fatalf("update with nothing = %v, %d requests", err, len(srv.Requests()))
	}

	// A shrink, a missing space.
	if err := c.UpdateSpace(ctx, d.ID, ptr(int64(1<<30)), nil); !IsNotEnlarged(err) {
		t.Fatalf("shrink = %v", err)
	}
	if err := c.UpdateSpace(ctx, "dr-missing", ptr(int64(1<<30)), nil); !IsNotFound(err) {
		t.Fatalf("missing = %v", err)
	}
}

func TestDeleteSpace(t *testing.T) {
	srv, id, c := fixture(t)
	d := srv.AddSpace(t, id.ClientID, api.Dataroom{Title: "pvc-1"})
	res, err := c.DeleteSpace(context.Background(), d.ID)
	if err != nil {
		t.Fatal(err)
	}
	if res.SpaceID != d.ID {
		t.Fatalf("result = %+v", res)
	}
	if _, _, _, ok := srv.Space(d.ID); ok {
		t.Fatal("space not deleted")
	}
	if _, err := c.DeleteSpace(context.Background(), d.ID); !IsNotFound(err) {
		t.Fatalf("second delete = %v, want not found", err)
	}

	// The deletion is asynchronous: the space stays listed, deleted, until it is purged.
	list, err := c.ListSpaces(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 1 || list.Items[0].ID != d.ID || list.Items[0].Status != SpaceDeleted ||
		list.Items[0].DeletedAt == nil || !list.Items[0].Deleted() {
		t.Fatalf("listing after delete = %+v", list.Items)
	}
	srv.PurgeDeleted()
	if list, err = c.ListSpaces(context.Background()); err != nil || len(list.Items) != 0 {
		t.Fatalf("listing after purge = %+v, %v", list, err)
	}
}

func TestSpaceDeleted(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		sp   Space
		want bool
	}{
		{Space{Status: SpaceActive}, false},
		{Space{Status: SpaceExpired}, false},
		{Space{}, false},
		{Space{Status: SpaceDeleted}, true},
		{Space{DeletedAt: &now}, true}, // an API that reports the date only
	} {
		if got := tc.sp.Deleted(); got != tc.want {
			t.Errorf("%+v.Deleted() = %v, want %v", tc.sp, got, tc.want)
		}
	}
}

func TestListSpaces(t *testing.T) {
	srv, id, c := fixture(t)
	other := srv.NewIdentity(t, "m2")
	srv.AddSpace(t, id.ClientID, api.Dataroom{ID: "dr-a", Title: "a", StorageCapacity: ptr(int64(20 << 30))})
	srv.AddSpace(t, id.ClientID, api.Dataroom{ID: "dr-b", Title: "b", VersioningEnabled: ptr(false), Role: "admin"})
	srv.AddSpace(t, other.ClientID, api.Dataroom{ID: "dr-c", Title: "c"})

	list, err := c.ListSpaces(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 2 || list.Items[0].Role != RoleOwner || list.Items[1].Role != "admin" {
		t.Fatalf("roles = %+v", list.Items)
	}
	if len(list.Items) != 2 || list.Items[0].ID != "dr-a" || *list.Items[0].StorageCapacity != 20<<30 ||
		list.Items[0].VersioningEnabled != nil || list.Items[1].Title != "b" || *list.Items[1].VersioningEnabled ||
		list.Items[1].StorageCapacity != nil || list.Items[0].CreatedAt.IsZero() {
		t.Fatalf("list = %+v", list.Items)
	}
	if r := srv.APIRequests(); len(r) != 1 || r[0].Route != retyctest.RouteListSpaces ||
		!strings.Contains(r[0].Query, "page=1") {
		t.Fatalf("requests = %+v", r)
	}
}

func TestQuota(t *testing.T) {
	srv, id, c := fixture(t)
	srv.SetQuota(id.ClientID, api.UserQuota{
		CountDataroom: 3, MaxCountDataroom: ptr(3), UsedStorage: 5, MaxStorage: 10, IsUploadReadOnly: true,
	})
	q, err := c.Quota(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if q.CountDataroom != 3 || *q.MaxCountDataroom != 3 || q.UsedStorage != 5 || q.MaxStorage != 10 ||
		!q.IsUploadReadOnly {
		t.Fatalf("quota = %+v", q)
	}
	if q.HasSpaceQuota() {
		t.Error("HasSpaceQuota at the maximum")
	}
	if !(&UserQuota{CountDataroom: 100}).HasSpaceQuota() || !(&UserQuota{MaxCountDataroom: ptr(1)}).HasSpaceQuota() {
		t.Error("HasSpaceQuota refuses an unlimited or not full quota")
	}
}

func TestAddMember(t *testing.T) {
	srv, id, c := fixture(t)
	ctx := context.Background()
	res, err := c.CreateSpace(ctx, "pvc-1", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv.ResetLog()
	if err := c.AddMember(ctx, res.ID, "alice@acme.fr", "admin"); err != nil {
		t.Fatal(err)
	}
	_, members, rekeys, _ := srv.Space(res.ID)
	if len(members) != 1 || members[0].Email != "alice@acme.fr" || members[0].Role != "admin" || len(rekeys) != 1 {
		t.Fatalf("members = %+v, rekeys = %d", members, len(rekeys))
	}
	// The rekey opens with the member's key and the machine's.
	if _, err := crypto.DecryptToString(rekeys[0], members[0].Key); err != nil {
		t.Errorf("the rekey does not open with the member's key: %v", err)
	}
	if _, err := crypto.DecryptToString(rekeys[0], id.Age); err != nil {
		t.Errorf("the rekey does not open with the machine's key: %v", err)
	}
	var body map[string]any
	for _, r := range srv.APIRequests() {
		if r.Route == retyctest.RouteAddMember {
			_ = json.Unmarshal(r.Body, &body)
		}
	}
	if body["user_email"] != "alice@acme.fr" || body["role"] != "admin" {
		t.Fatalf("add body = %v", body)
	}

	// The API's refusal of the member.
	srv.Fail(retyctest.RouteAddMember, retyctest.Response{Status: 404, Detail: "unknown user"})
	if err := c.AddMember(ctx, res.ID, "bob@acme.fr", RoleViewer); !IsNotFound(err) {
		t.Fatalf("error = %v, want not found", err)
	}
	if err := c.AddMember(ctx, "dr-missing", "bob@acme.fr", RoleViewer); !IsNotFound(err) {
		t.Fatalf("missing space = %v, want not found", err)
	}
}

func TestListMembers(t *testing.T) {
	srv, id, c := fixture(t)
	ctx := context.Background()
	res, err := c.CreateSpace(ctx, "pvc-1", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.AddMember(ctx, res.ID, "alice@acme.fr", "admin"); err != nil {
		t.Fatal(err)
	}
	srv.ResetLog()
	members, err := c.ListMembers(ctx, res.ID)
	if err != nil {
		t.Fatal(err)
	}
	// The owner, the identity, comes with the members it added.
	if len(members) != 2 || members[0] != (Member{UserID: id.MachineID, Email: id.ClientID, Role: RoleOwner}) ||
		members[1] != (Member{UserID: "user-alice@acme.fr", Email: "alice@acme.fr", Role: "admin"}) {
		t.Fatalf("members = %+v", members)
	}
	if r := srv.APIRequests(); len(r) != 1 || r[0].Route != retyctest.RouteListMembers ||
		r[0].Path != "/dataroom/"+res.ID+"/users" {
		t.Fatalf("requests = %+v", r)
	}

	if _, err := c.ListMembers(ctx, "dr-missing"); !IsSpaceGone(err) {
		t.Fatalf("missing space = %v, want gone", err)
	}
	srv.Fail(retyctest.RouteListMembers, retyctest.Response{Status: 503, Detail: "unavailable"})
	if _, err := c.ListMembers(ctx, res.ID); err == nil || IsNotFound(err) {
		t.Fatalf("error = %v, want an error other than not found", err)
	}
}

func TestRemoveMember(t *testing.T) {
	srv, id, c := fixture(t)
	ctx := context.Background()
	res, err := c.CreateSpace(ctx, "pvc-1", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, email := range []string{"alice@acme.fr", "bob@acme.fr"} {
		if err := c.AddMember(ctx, res.ID, email, RoleViewer); err != nil {
			t.Fatal(err)
		}
	}
	srv.ResetLog()
	if err := c.RemoveMember(ctx, res.ID, "user-alice@acme.fr"); err != nil {
		t.Fatal(err)
	}
	_, members, rekeys, _ := srv.Space(res.ID)
	if len(members) != 1 || members[0].Email != "bob@acme.fr" {
		t.Fatalf("members = %+v", members)
	}
	// The space is rekeyed for the members left: bob and the machine, not alice.
	last := rekeys[len(rekeys)-1]
	if _, err := crypto.DecryptToString(last, members[0].Key); err != nil {
		t.Errorf("the rekey does not open with the member's key: %v", err)
	}
	if _, err := crypto.DecryptToString(last, id.Age); err != nil {
		t.Errorf("the rekey does not open with the machine's key: %v", err)
	}
	var removed bool
	for _, r := range srv.APIRequests() {
		path := "/dataroom/" + res.ID + "/user/user-alice@acme.fr"
		removed = removed || (r.Route == retyctest.RouteRemoveMember && r.Path == path)
	}
	if !removed {
		t.Fatalf("requests = %v", routes(srv))
	}

	if err := c.RemoveMember(ctx, res.ID, "user-nobody@acme.fr"); !IsNotFound(err) {
		t.Fatalf("unknown member = %v, want not found", err)
	}
	srv.ResetLog()
	for _, uid := range []string{"", "a/b", "a?b"} {
		if err := c.RemoveMember(ctx, res.ID, uid); !IsNotFound(err) {
			t.Errorf("user ID %q = %v, want not found", uid, err)
		}
	}
	if err := c.RemoveMember(ctx, "dr/x", "user-bob@acme.fr"); !IsNotFound(err) {
		t.Errorf("space ID = %v, want not found", err)
	}
	if r := srv.APIRequests(); len(r) != 0 {
		t.Fatalf("invalid IDs sent requests: %v", routes(srv))
	}
}

func TestAuthStatusCheck(t *testing.T) {
	ctx := context.Background()

	srv, id, c := fixture(t)
	if err := c.AuthStatusCheck(ctx); err != nil {
		t.Fatal(err)
	}
	if srv.TokenCalls(id.ClientID) != 1 {
		t.Fatalf("token calls = %d", srv.TokenCalls(id.ClientID))
	}

	// The AGE key is not the account's active key: a configuration refusal.
	other, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	srv.SetActiveKey(id.ClientID, other.Recipient().String())
	if err := c.AuthStatusCheck(ctx); !IsConfig(err) || IsMachineRefused(err) {
		t.Fatalf("key mismatch = %v, want config", err)
	}

	// The identity provider refuses the machine.
	srv, id, c = fixture(t)
	srv.Disable(id.ClientID, true)
	err = c.AuthStatusCheck(ctx)
	if !IsMachineRefused(err) || !errors.Is(err, ErrMachineRefused) {
		t.Fatalf("disabled = %v, want refused", err)
	}
	// The identity provider's refusal is final: it is asked once, and the API never.
	if reqs := srv.Requests(); len(reqs) != 1 || reqs[0].Route != retyctest.RouteToken {
		t.Fatalf("requests = %+v, want one token request", reqs)
	}

	// A token is issued but the API refuses the account.
	srv, id, c = fixture(t)
	srv.Refuse(id.ClientID, true)
	if err := c.AuthStatusCheck(ctx); !IsMachineRefused(err) {
		t.Fatalf("refused by the API = %v, want refused", err)
	}
	// Once with a new token, no more.
	if got := routes(srv); len(got) != 2 || srv.TokenCalls(id.ClientID) != 2 {
		t.Fatalf("routes = %q, token calls = %d", got, srv.TokenCalls(id.ClientID))
	}
	if len(c.sessions.byKey) != 0 {
		t.Fatal("the session of a refused machine is kept")
	}
}

// A cached token the API no longer accepts is replaced once, as for every other call: the
// account is not taken for refused.
func TestAuthStatusCheckStaleToken(t *testing.T) {
	srv, id, c := fixture(t)
	ctx := context.Background()
	if _, err := c.Quota(ctx); err != nil {
		t.Fatal(err)
	}
	srv.RevokeTokens()
	if err := c.AuthStatusCheck(ctx); err != nil {
		t.Fatalf("AuthStatusCheck with a stale token = %v", err)
	}
	if n := srv.TokenCalls(id.ClientID); n != 2 {
		t.Fatalf("token calls = %d, want 2", n)
	}
}

// One token serves every call of an identity.
func TestTokenReused(t *testing.T) {
	srv, id, c := fixture(t)
	ctx := context.Background()
	for range 5 {
		if _, err := c.Quota(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.ListSpaces(ctx); err != nil {
		t.Fatal(err)
	}
	// Another copy of the client, with equal credentials, shares the session.
	copied := &identity.Credentials{Files: map[string][]byte{}}
	for k, v := range id.Creds.Files {
		copied.Files[k] = append([]byte(nil), v...)
	}
	if _, err := newClientShared(c).WithIdentity(copied).Quota(ctx); err != nil {
		t.Fatal(err)
	}
	if n := srv.TokenCalls(id.ClientID); n != 1 {
		t.Fatalf("token calls = %d, want 1", n)
	}
	for _, r := range srv.APIRequests() {
		if r.ClientID != id.ClientID {
			t.Fatalf("request %s %s as %q", r.Method, r.Path, r.ClientID)
		}
	}
}

// newClientShared is c without identity, sharing its sessions.
func newClientShared(c *Client) *Client { return c.WithIdentity(nil) }

// A 401 of the API is replayed once with a new token.
func TestReplayOn401(t *testing.T) {
	srv, id, c := fixture(t)
	ctx := context.Background()
	if _, err := c.Quota(ctx); err != nil {
		t.Fatal(err)
	}
	srv.RevokeTokens()
	srv.ResetLog()
	if _, err := c.Quota(ctx); err != nil {
		t.Fatalf("Quota after the token was revoked = %v", err)
	}
	if n := srv.TokenCalls(id.ClientID); n != 2 {
		t.Fatalf("token calls = %d, want 2", n)
	}
	if got := routes(srv); len(got) != 2 {
		t.Fatalf("routes = %q, want the refused request and its replay", got)
	}
}

// A 401 that holds after the replay is the machine refused: no second replay, and the session is
// dropped, so that the next call starts from a new token.
func TestRefusedAfterReplay(t *testing.T) {
	srv, id, c := fixture(t)
	ctx := context.Background()
	if _, err := c.Quota(ctx); err != nil {
		t.Fatal(err)
	}
	srv.Refuse(id.ClientID, true)
	srv.ResetLog()
	_, err := c.Quota(ctx)
	if !IsMachineRefused(err) {
		t.Fatalf("error = %v, want the machine refused", err)
	}
	if e, _ := errors.AsType[*Error](err); e.Kind != KindAuthRequired || e.Status != http.StatusUnauthorized {
		t.Fatalf("error = %+v", e)
	}
	if got := routes(srv); len(got) != 2 {
		t.Fatalf("routes = %q, want two tries", got)
	}
	if n := srv.TokenCalls(id.ClientID); n != 2 {
		t.Fatalf("token calls = %d, want 2", n)
	}
	if len(c.sessions.byKey) != 0 {
		t.Fatal("the session of a refused machine is kept")
	}

	// Enabled again: the next call builds a new session.
	srv.Refuse(id.ClientID, false)
	if _, err := c.Quota(ctx); err != nil {
		t.Fatal(err)
	}
	if n := srv.TokenCalls(id.ClientID); n != 3 {
		t.Fatalf("token calls = %d, want 3", n)
	}
}

// A configuration refusal drops the session too; another error keeps it.
func TestSessionEviction(t *testing.T) {
	srv, id, c := fixture(t)
	ctx := context.Background()
	srv.Fail(retyctest.RouteQuota, retyctest.Response{Status: 500})
	if _, err := c.Quota(ctx); err == nil {
		t.Fatal("no error")
	}
	if len(c.sessions.byKey) != 1 {
		t.Fatal("an API error dropped the session")
	}
	srv.SetActiveKey(id.ClientID, "")
	if _, err := c.CreateSpace(ctx, "x", nil, nil); !IsConfig(err) {
		t.Fatalf("error = %v, want config", err)
	}
	if len(c.sessions.byKey) != 0 {
		t.Fatal("a configuration refusal kept the session")
	}
}

// The sessions are bounded, the least recently used dropped first.
func TestSessionsBounded(t *testing.T) {
	srv := retyctest.New(t)
	c := newClient(t, srv)
	c.sessions.max = 2
	ctx := context.Background()
	ids := []*retyctest.Identity{srv.NewIdentity(t, "a"), srv.NewIdentity(t, "b"), srv.NewIdentity(t, "c")}
	for _, id := range ids {
		if _, err := c.WithIdentity(id.Creds).Quota(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if len(c.sessions.byKey) != 2 {
		t.Fatalf("sessions = %d, want 2", len(c.sessions.byKey))
	}
	// a was dropped: a new token.
	if _, err := c.WithIdentity(ids[0].Creds).Quota(ctx); err != nil {
		t.Fatal(err)
	}
	if n := srv.TokenCalls("a"); n != 2 {
		t.Fatalf("token calls of a = %d, want 2", n)
	}
	if n := srv.TokenCalls("c"); n != 1 {
		t.Fatalf("token calls of c = %d, want 1", n)
	}
}

// Two identities used at once never mix: each request carries its own identity's token.
func TestIdentitiesIsolated(t *testing.T) {
	srv := retyctest.New(t)
	base := newClient(t, srv)
	ids := []*retyctest.Identity{srv.NewIdentity(t, "a"), srv.NewIdentity(t, "b")}
	for i, id := range ids {
		srv.SetQuota(id.ClientID, api.UserQuota{CountDataroom: i + 1})
		srv.AddSpace(t, id.ClientID, api.Dataroom{ID: "dr-" + id.ClientID, Title: id.ClientID})
	}
	var wg sync.WaitGroup
	errs := make(chan error, 100)
	for i, id := range ids {
		c := base.WithIdentity(id.Creds)
		for range 10 {
			wg.Go(func() {
				q, err := c.Quota(context.Background())
				if err != nil {
					errs <- err

					return
				}
				if q.CountDataroom != i+1 {
					errs <- fmt.Errorf("%s got the quota of another identity: %+v", id.ClientID, q)
				}
				list, err := c.ListSpaces(context.Background())
				if err != nil {
					errs <- err

					return
				}
				if len(list.Items) != 1 || list.Items[0].Title != id.ClientID {
					errs <- fmt.Errorf("%s got the spaces of another identity: %+v", id.ClientID, list.Items)
				}
			})
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	for _, id := range ids {
		if n := srv.TokenCalls(id.ClientID); n != 1 {
			t.Errorf("token calls of %s = %d, want 1", id.ClientID, n)
		}
	}
	for _, r := range srv.APIRequests() {
		if r.ClientID != "a" && r.ClientID != "b" {
			t.Errorf("request %s %s without a known token", r.Method, r.Path)
		}
	}
}

// Options.Timeout bounds a call.
func TestTimeout(t *testing.T) {
	srv := retyctest.New(t)
	id := srv.NewIdentity(t, "m1")
	c := newClient(t, srv, func(o *Options) { o.Timeout = 200 * time.Millisecond }).WithIdentity(id.Creds)
	srv.Delay(retyctest.RouteQuota, 10*time.Second)
	start := time.Now()
	_, err := c.Quota(context.Background())
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want the deadline", err)
	}
	if e, _ := errors.AsType[*Error](err); e.Kind != KindError {
		t.Fatalf("kind = %q", e.Kind)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("Quota took %s", d)
	}
	// The caller's context still applies.
	srv.Clear(retyctest.RouteQuota)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Quota(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled = %v", err)
	}
}

// Every request, to the API and to the identity provider, carries the User-Agent, the library's
// first: the API checks its minimum version on it.
func TestUserAgent(t *testing.T) {
	ua := UserAgent("1.2.3")
	if !strings.HasPrefix(ua, "retyc-cli/") || !strings.HasSuffix(ua, " retycfs-k8s-csi/1.2.3") {
		t.Fatalf("UserAgent = %q", ua)
	}
	// The version set at build time, written as retyc-cli's releases write it; "unknown", the
	// Dockerfile's default, is not sent as a version when the build information tells one.
	saved := CoreVersion
	t.Cleanup(func() { CoreVersion = saved })
	CoreVersion = "v1.7.1"
	if ua := UserAgent("x"); !strings.HasPrefix(ua, "retyc-cli/1.7.1 (") {
		t.Errorf("with CoreVersion v1.7.1: UserAgent = %q", ua)
	}
	// A pseudo-version (a commit between releases), in the git describe form the API accepts.
	CoreVersion = "v1.7.2-0.20261210090121-cae430a3fffa"
	if ua := UserAgent("x"); !strings.HasPrefix(ua, "retyc-cli/1.7.1-0-gcae430a3fffa (") {
		t.Errorf("with a pseudo-version: UserAgent = %q", ua)
	}
	CoreVersion = "unknown"
	if ua, want := UserAgent("x"), "retyc-cli/"+describeVersion(coreVersion())+" ("; !strings.HasPrefix(ua, want) {
		t.Errorf("with CoreVersion unknown: UserAgent = %q, want prefix %q", ua, want)
	}
	CoreVersion = saved
	srv, _, c := fixture(t)
	if _, err := c.Quota(context.Background()); err != nil {
		t.Fatal(err)
	}
	reqs := srv.Requests()
	if len(reqs) != 2 || reqs[0].Route != retyctest.RouteToken {
		t.Fatalf("requests = %+v", reqs)
	}
	for _, r := range reqs {
		if r.UserAgent != UserAgent("test") {
			t.Errorf("%s: User-Agent = %q", r.Route, r.UserAgent)
		}
	}
}

func TestNoIdentity(t *testing.T) {
	srv := retyctest.New(t)
	_, err := newClient(t, srv).Quota(context.Background())
	if !IsConfig(err) {
		t.Fatalf("error = %v, want config", err)
	}
	if len(srv.Requests()) != 0 {
		t.Fatal("a request was sent")
	}
}

func TestBadIdentity(t *testing.T) {
	srv := retyctest.New(t)
	id := srv.NewIdentity(t, "m1")
	c := newClient(t, srv)
	for name, edit := range map[string]func(f map[string][]byte){
		"no machine.json": func(f map[string][]byte) { delete(f, identity.MachineFile) },
		"no client_id": func(f map[string][]byte) {
			f[identity.MachineFile] = []byte(`{"version":1,"token_endpoint":"x"}`)
		},
		"machine.json version 2": func(f map[string][]byte) {
			f[identity.MachineFile] = bytes.Replace(f[identity.MachineFile], []byte(`"version":1`), []byte(`"version":2`), 1)
		},
		"classic age key":     func(f map[string][]byte) { f[identity.AgeKeyFile] = []byte("AGE-SECRET-KEY-1ABC\n") },
		"garbage signing key": func(f map[string][]byte) { f[identity.ClientKeyFile] = []byte("nope") },
	} {
		t.Run(name, func(t *testing.T) {
			files := map[string][]byte{}
			for k, v := range id.Creds.Files {
				files[k] = v
			}
			edit(files)
			_, err := c.WithIdentity(&identity.Credentials{Files: files}).Quota(context.Background())
			if !IsConfig(err) {
				t.Fatalf("error = %v, want config", err)
			}
		})
	}
	if len(srv.Requests()) != 0 {
		t.Fatal("a request was sent")
	}
}

// A panic of the library is an error of kind error, not a crash.
func TestCallRecoversPanic(t *testing.T) {
	_, _, c := fixture(t)
	err := c.call(context.Background(), "op", func(context.Context, *session) error { panic("boom") })
	e, ok := errors.AsType[*Error](err)
	if !ok || e.Kind != KindError || e.Op != "op" || !strings.Contains(e.Message, "boom") {
		t.Fatalf("error = %#v", err)
	}
}

func TestEnrollParams(t *testing.T) {
	dir := t.TempDir()
	long := strings.Repeat("é", 64)
	ok := strings.Repeat("é", 63)
	p, err := enrollParams(EnrollParams{
		OrganizationID: "AAAAAAAA-BBBB-4CCC-8DDD-EEEEEEEEEEEE", Dir: dir, Name: ok, ClusterUID: ok,
	})
	if err != nil {
		t.Fatal(err)
	}
	if p.OrganizationID != "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee" || p.Dir != dir || p.DisplayName != ok ||
		p.ClusterUID == nil || *p.ClusterUID != ok {
		t.Fatalf("params = %+v", p)
	}
	// No name: the host name; no cluster UID: none sent.
	p, err = enrollParams(EnrollParams{OrganizationID: retyctest.OrganizationID, Dir: dir})
	if err != nil || p.DisplayName == "" || p.ClusterUID != nil {
		t.Fatalf("params = %+v, %v", p, err)
	}
	for name, bad := range map[string]EnrollParams{
		"not a UUID":       {OrganizationID: "acme", Dir: dir, Name: "n"},
		"UUID with braces": {OrganizationID: "{" + retyctest.OrganizationID + "}", Dir: dir, Name: "n"},
		"no dir":           {OrganizationID: retyctest.OrganizationID, Name: "n"},
		"long name":        {OrganizationID: retyctest.OrganizationID, Dir: dir, Name: long},
		"NUL in name":      {OrganizationID: retyctest.OrganizationID, Dir: dir, Name: "a\x00b"},
		"long cluster UID": {OrganizationID: retyctest.OrganizationID, Dir: dir, Name: "n", ClusterUID: long},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := enrollParams(bad); !errors.Is(err, config.ErrMachineConfig) {
				t.Fatalf("enrollParams = %v, want a configuration error", err)
			}
			// Through Enroll: a configuration error, before any request.
			srv := retyctest.New(t)
			err := newClient(t, srv).Enroll(context.Background(), bad, func(EnrollEvent) { t.Error("event emitted") })
			if !IsConfig(err) || !IsEnrollParams(err) {
				t.Fatalf("Enroll = %v, want config, refused locally", err)
			}
			if len(srv.Requests()) != 0 {
				t.Fatal("a request was sent")
			}
		})
	}
}

func TestEnroll(t *testing.T) {
	srv := retyctest.New(t)
	c := newClient(t, srv)
	dir := filepath.Join(t.TempDir(), "machine")
	var events []EnrollEvent
	err := c.Enroll(context.Background(), EnrollParams{
		OrganizationID: strings.ToUpper(retyctest.OrganizationID), Dir: dir, Name: "node-1", ClusterUID: "uid-1",
	}, func(ev EnrollEvent) { events = append(events, ev) })
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[0].Event != EnrollPending || events[1].Event != service.EnrollApproved {
		t.Fatalf("events = %+v", events)
	}
	pending, approved := events[0], events[1]
	if pending.EnrollmentID != "enr-1" || pending.Fingerprint == "" || pending.ApprovalURI == "" ||
		pending.ExpiresAt.IsZero() {
		t.Fatalf("pending = %+v", pending)
	}
	if approved.ClientID != "enrolled-enr-1" || approved.MachineID == "" ||
		approved.OrganizationID != retyctest.OrganizationID {
		t.Fatalf("approved = %+v", approved)
	}
	req := srv.Enrollments()["enr-1"]
	if req.OrganizationID != retyctest.OrganizationID || req.DisplayName != "node-1" || req.ClusterUID == nil ||
		*req.ClusterUID != "uid-1" {
		t.Fatalf("enrollment request = %+v", req)
	}
	for _, r := range srv.Requests() {
		if r.ClientID != "" {
			t.Errorf("enrollment request %s %s authenticated", r.Method, r.Path)
		}
	}

	// The directory is a working identity.
	creds, err := identity.FromDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.WithIdentity(creds).AuthStatusCheck(context.Background()); err != nil {
		t.Fatalf("AuthStatusCheck of the enrolled identity = %v", err)
	}
}

func TestEnrollOutcomes(t *testing.T) {
	for state, want := range map[string]error{
		api.EnrollmentDenied:  ErrEnrollmentDenied,
		api.EnrollmentExpired: ErrEnrollmentExpired,
	} {
		t.Run(state, func(t *testing.T) {
			srv := retyctest.New(t)
			srv.SetEnrollmentState(state)
			var events []string
			err := newClient(t, srv).Enroll(context.Background(), EnrollParams{
				OrganizationID: retyctest.OrganizationID, Dir: t.TempDir(), Name: "n",
			}, func(ev EnrollEvent) { events = append(events, ev.Event) })
			if !errors.Is(err, want) || IsConfig(err) {
				t.Fatalf("Enroll = %v, want %v", err, want)
			}
			if strings.Join(events, ",") != EnrollPending+","+state {
				t.Fatalf("events = %q", events)
			}
		})
	}

	// A refusal of the API is classified.
	srv := retyctest.New(t)
	srv.Fail(retyctest.RouteEnrollCreate, retyctest.Response{Status: 403, Detail: "no machine accounts on this plan"})
	err := newClient(t, srv).Enroll(context.Background(), EnrollParams{
		OrganizationID: retyctest.OrganizationID, Dir: t.TempDir(), Name: "n",
	}, func(EnrollEvent) {})
	if e, ok := errors.AsType[*Error](err); !ok || e.Status != 403 || e.Op != "machine enroll" {
		t.Fatalf("Enroll = %#v", err)
	}
}

// An enrolled directory is not enrolled again.
func TestEnrollAlreadyEnrolled(t *testing.T) {
	srv := retyctest.New(t)
	c := newClient(t, srv)
	dir := t.TempDir()
	p := EnrollParams{OrganizationID: retyctest.OrganizationID, Dir: dir, Name: "n"}
	if err := c.Enroll(context.Background(), p, func(EnrollEvent) {}); err != nil {
		t.Fatal(err)
	}
	srv.ResetLog()
	var events []string
	if err := c.Enroll(context.Background(), p, func(ev EnrollEvent) { events = append(events, ev.Event) }); err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0] != service.EnrollApproved || len(srv.Requests()) != 0 {
		t.Fatalf("events = %q, requests = %d", events, len(srv.Requests()))
	}
	if _, err := os.Stat(filepath.Join(dir, identity.MachineFile)); err != nil {
		t.Fatal(err)
	}
}

// An ID that is not one segment of a URL path never reaches the API: it would name another of its
// resources ("X/user/U" is a member of X).
func TestInvalidSpaceID(t *testing.T) {
	srv, _, c := fixture(t)
	ctx := context.Background()
	for _, id := range []string{"", "dr-1/user/u-1", "dr-1?x=1", "dr-1#a", "dr-%2F", "dr 1"} {
		if _, err := c.DeleteSpace(ctx, id); !IsNotFound(err) || !IsSpaceGone(err) {
			t.Errorf("DeleteSpace(%q) = %v, want not found and gone", id, err)
		}
		if err := c.UpdateSpace(ctx, id, ptr(int64(21<<30)), nil); !IsNotFound(err) {
			t.Errorf("UpdateSpace(%q) = %v, want not found", id, err)
		}
		if err := c.AddMember(ctx, id, "a@example.com", RoleViewer); !IsNotFound(err) {
			t.Errorf("AddMember(%q) = %v, want not found", id, err)
		}
		if _, err := c.ListMembers(ctx, id); !IsNotFound(err) {
			t.Errorf("ListMembers(%q) = %v, want not found", id, err)
		}
	}
	if n := len(srv.Requests()); n != 0 {
		t.Fatalf("%d requests sent", n)
	}
}
