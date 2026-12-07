package driver

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"

	"github.com/retyc/retyc-cli/core/api"

	"github.com/retyc/retycfs-k8s-csi/internal/identity"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient/retyctest"
)

// tenantSecrets are machineSecrets with a k8s.json enrolling them for the namespace of UID nsUID.
func tenantSecrets(key, nsUID string) map[string]string {
	s := machineSecrets(key)
	s[identity.K8sFile] = `{"mode":"tenant","namespace":"team-a","namespaceUID":"` + nsUID + `"}`

	return s
}

// membersAdded returns the member additions received, as "<path> <email> <role>".
func (f *fakeRetyc) membersAdded() []string {
	f.t.Helper()
	bodies, paths := f.bodies(retyctest.RouteAddMember)
	out := make([]string, len(bodies))
	for i, b := range bodies {
		out[i] = fmt.Sprintf("%s %v %v", paths[i], b["user_email"], b["role"])
	}

	return out
}

// recorded drains the events of a fake recorder.
func recorded(s *ControllerServer) []string {
	s.members.Wait()
	var out []string
	ch := s.Events.(*record.FakeRecorder).Events
	for {
		select {
		case ev := <-ch:
			out = append(out, ev)
		default:
			return out
		}
	}
}

func TestParseInitialMembers(t *testing.T) {
	members, err := parseInitialMembers(map[string]string{
		AnnotationInitialMembers: "alice@acme.fr:admin, bob@acme.fr:editor ,carol@acme.fr",
	})
	want := []member{{"alice@acme.fr", "admin"}, {"bob@acme.fr", "editor"}, {"carol@acme.fr", "viewer"}}
	if err != nil || len(members) != 3 || members[0] != want[0] || members[1] != want[1] || members[2] != want[2] {
		t.Fatalf("members = %v, %v", members, err)
	}
	if m, err := parseInitialMembers(map[string]string{}); m != nil || err != nil {
		t.Fatalf("no annotation: %v, %v", m, err)
	}
	list := func(n int) string {
		entries := make([]string, n)
		for i := range entries {
			entries[i] = fmt.Sprintf("user%d@acme.fr", i)
		}

		return strings.Join(entries, ",")
	}
	if m, err := parseInitialMembers(map[string]string{AnnotationInitialMembers: list(maxInitialMembers)}); err != nil ||
		len(m) != maxInitialMembers {
		t.Fatalf("%d members: %v, %v", maxInitialMembers, m, err)
	}
	for _, raw := range []string{
		list(maxInitialMembers + 1),
		"", " ", "alice@acme.fr,", ",alice@acme.fr", "alice@acme.fr,,bob@acme.fr",
		"alice@acme.fr:owner", "alice@acme.fr:", "alice@acme.fr:Admin", "alice@acme.fr:admin:x",
		"alice", "Alice <alice@acme.fr>", "<alice@acme.fr>",
		"alice@acme.fr,ALICE@acme.fr:admin",
		"-alice@acme.fr", "alice@acme.fr, -x@acme.fr:admin", "--role@acme.fr",
	} {
		if m, err := parseInitialMembers(map[string]string{AnnotationInitialMembers: raw}); err == nil {
			t.Errorf("%q accepted as %v", raw, m)
		}
	}
}

func TestCreateVolume_InitialMembers(t *testing.T) {
	f := newFakeRetyc(t)
	s := f.controller(claim(map[string]string{
		AnnotationUID: "1000", AnnotationInitialMembers: "alice@acme.fr:admin,bob@acme.fr",
	}))
	if _, err := s.CreateVolume(context.Background(), createRequest()); err != nil {
		t.Fatal(err)
	}
	s.members.Wait()
	if got, want := f.membersAdded(), []string{
		"/dataroom/" + createdID + "/users alice@acme.fr admin", "/dataroom/" + createdID + "/users bob@acme.fr viewer",
	}; strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("members added = %q, want %q (calls %q)", got, want, f.calls())
	}
	// Each addition rekeys the storage space for its members.
	if _, members, rekeys, _ := f.srv.Space(createdID); len(members) != 2 || len(rekeys) != 2 {
		t.Fatalf("members = %+v, rekeys = %d", members, len(rekeys))
	}
	if evs := recorded(s); len(evs) != 0 {
		t.Fatalf("events = %q, want none", evs)
	}

	// A retry finding the space does not add them again, and says so.
	before := len(f.calls())
	if _, err := s.CreateVolume(context.Background(), createRequest()); err != nil {
		t.Fatal(err)
	}
	s.members.Wait()
	if calls := f.calls(); len(calls) != before+1 || calls[before] != "default "+retyctest.RouteListSpaces {
		t.Fatalf("calls after the retry = %q", calls[before:])
	}
	if evs := recorded(s); len(evs) != 1 || !strings.HasPrefix(evs[0], "Normal "+reasonInitialMembers+" ") ||
		!strings.Contains(evs[0], "already exists") || !strings.Contains(evs[0], "were added") {
		t.Fatalf("events = %q", evs)
	}
}

// spaceMembers returns the members of storage space id in the fake, as "<email> <role>".
func (f *fakeRetyc) spaceMembers(id string) []string {
	f.t.Helper()
	_, members, _, ok := f.srv.Space(id)
	if !ok {
		f.t.Fatalf("no storage space %s", id)
	}
	out := make([]string, len(members))
	for i, m := range members {
		out[i] = m.Email + " " + m.Role
	}

	return out
}

// A retry reusing a space whose members this controller did not add (the response of its creation
// was lost, or the controller restarted) adds the missing ones only: e-mail addresses compared
// without case, the roles of those already there kept.
func TestCreateVolume_InitialMembersOfAReusedSpace(t *testing.T) {
	annotations := map[string]string{
		AnnotationUID: "1000", AnnotationInitialMembers: "alice@acme.fr:admin,bob@acme.fr:editor,carol@acme.fr",
	}

	// The creation succeeded on the Retyc side, its response lost; alice and carol are there.
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
	f.srv.AddMember(t, "dr-1", "Alice@ACME.fr", "admin")
	f.srv.AddMember(t, "dr-1", "carol@acme.fr", "editor")
	s := f.controller(claim(annotations))
	resp, err := s.CreateVolume(context.Background(), createRequest())
	if err != nil || resp.GetVolume().GetVolumeId() != "dr-1" {
		t.Fatalf("CreateVolume = %v, %v", resp, err)
	}
	s.members.Wait()
	if got, want := f.membersAdded(), []string{"/dataroom/dr-1/users bob@acme.fr editor"}; strings.Join(got, "|") !=
		strings.Join(want, "|") {
		t.Fatalf("members added = %q, want %q", got, want)
	}
	if got := f.spaceMembers("dr-1"); strings.Join(got, "|") !=
		"Alice@ACME.fr admin|carol@acme.fr editor|bob@acme.fr editor" {
		t.Fatalf("members = %q", got)
	}
	evs := recorded(s)
	if len(evs) != 1 || !strings.HasPrefix(evs[0], "Normal "+reasonInitialMembers+" ") ||
		!strings.Contains(evs[0], "already there: alice@acme.fr, carol@acme.fr") ||
		!strings.Contains(evs[0], "carol@acme.fr is editor, not viewer") ||
		!strings.Contains(evs[0], "adding the missing ones: bob@acme.fr") {
		t.Fatalf("events = %q", evs)
	}

	// Another retry finds them added.
	if _, err := s.CreateVolume(context.Background(), createRequest()); err != nil {
		t.Fatal(err)
	}
	if evs := recorded(s); len(evs) != 1 || !strings.Contains(evs[0], "were added") || len(f.membersAdded()) != 1 {
		t.Fatalf("events = %q, members added = %q", evs, f.membersAdded())
	}

	// All there, no admin among them: nothing added, and the claim is told both.
	f = newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
	f.srv.AddMember(t, "dr-1", "alice@acme.fr", "viewer")
	s = f.controller(claim(map[string]string{AnnotationUID: "1000", AnnotationInitialMembers: "alice@acme.fr:admin"}))
	if _, err := s.CreateVolume(context.Background(), createRequest()); err != nil {
		t.Fatal(err)
	}
	evs = recorded(s)
	if len(f.membersAdded()) != 0 || len(evs) != 2 || !strings.Contains(evs[0], "none missing") ||
		!strings.Contains(evs[0], "alice@acme.fr is viewer, not admin") ||
		!strings.HasPrefix(evs[1], "Warning "+reasonNoAdmin+" ") {
		t.Fatalf("members added = %q, events = %q", f.membersAdded(), evs)
	}
}

// A controller restarted while adding the members of the space it created: the retry of the new
// process adds those the first one did not.
func TestCreateVolume_InitialMembersAfterARestart(t *testing.T) {
	annotations := map[string]string{
		AnnotationUID: "1000", AnnotationInitialMembers: "alice@acme.fr:admin,bob@acme.fr:editor",
	}
	f := newFakeRetyc(t)
	f.srv.FailOnce(retyctest.RouteAddMember, retyctest.Response{Status: 503, Detail: "stopping"})
	first := f.controller(claim(annotations))
	if _, err := first.CreateVolume(context.Background(), createRequest()); err != nil {
		t.Fatal(err)
	}
	first.Wait()

	s := f.controller(claim(annotations))
	if _, err := s.CreateVolume(context.Background(), createRequest()); err != nil {
		t.Fatal(err)
	}
	s.members.Wait()
	if got := f.spaceMembers(createdID); strings.Join(got, "|") != "bob@acme.fr editor|alice@acme.fr admin" {
		t.Fatalf("members = %q (added %q)", got, f.membersAdded())
	}
}

// Members that cannot be listed are not added blindly: the claim is warned to check them, and a
// later retry lists them again.
func TestCreateVolume_InitialMembersNotListed(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
	f.srv.Fail(retyctest.RouteListMembers, retyctest.Response{Status: 503, Detail: "unavailable"})
	s := f.controller(claim(map[string]string{AnnotationUID: "1000", AnnotationInitialMembers: "alice@acme.fr:admin"}))
	if _, err := s.CreateVolume(context.Background(), createRequest()); err != nil {
		t.Fatal(err)
	}
	if evs := recorded(s); len(evs) != 1 || !strings.HasPrefix(evs[0], "Warning "+reasonInitialMembers+" ") ||
		!strings.Contains(evs[0], "could not list") || !strings.Contains(evs[0], "retyc space user add") {
		t.Fatalf("events = %q", evs)
	}
	if added := f.membersAdded(); len(added) != 0 {
		t.Fatalf("members added = %q", added)
	}

	f.srv.Clear(retyctest.RouteListMembers)
	if _, err := s.CreateVolume(context.Background(), createRequest()); err != nil {
		t.Fatal(err)
	}
	s.members.Wait()
	if added := f.membersAdded(); len(added) != 1 {
		t.Fatalf("members added = %q, want alice once", added)
	}
}

// A retry while an earlier attempt still adds the members adds nothing twice, whether that attempt
// created the space or reconciles it.
func TestCreateVolume_InitialMembersInProgress(t *testing.T) {
	annotations := map[string]string{AnnotationUID: "1000", AnnotationInitialMembers: "alice@acme.fr:admin"}
	for _, reused := range []bool{false, true} {
		f := newFakeRetyc(t)
		if reused {
			f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
		}
		f.srv.Delay(retyctest.RouteAddMember, 300*time.Millisecond)
		s := f.controller(claim(annotations))
		for range 2 {
			if _, err := s.CreateVolume(context.Background(), createRequest()); err != nil {
				t.Fatal(err)
			}
		}
		evs := recorded(s)
		if !slices.ContainsFunc(evs, func(ev string) bool {
			return strings.HasPrefix(ev, "Normal "+reasonInitialMembers+" ") && strings.Contains(ev, "being added")
		}) {
			t.Fatalf("reused %v: events = %q", reused, evs)
		}
		if added := f.membersAdded(); len(added) != 1 {
			t.Fatalf("reused %v: members added = %q, want one", reused, added)
		}
	}
}

// A space of that title that the identity does not own was not created by it: its members are
// left alone, and the claim is warned.
func TestCreateVolume_InitialMembersOfASpaceNotOwned(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1", Role: "admin"})
	s := f.controller(claim(map[string]string{AnnotationUID: "1000", AnnotationInitialMembers: "alice@acme.fr:admin"}))
	if _, err := s.CreateVolume(context.Background(), createRequest()); err != nil {
		t.Fatal(err)
	}
	if evs := recorded(s); len(evs) != 1 || !strings.HasPrefix(evs[0], "Warning "+reasonInitialMembers+" ") ||
		!strings.Contains(evs[0], "not its owner") {
		t.Fatalf("events = %q", evs)
	}
	for _, c := range f.calls() {
		if strings.HasSuffix(c, retyctest.RouteListMembers) || strings.HasSuffix(c, retyctest.RouteAddMember) {
			t.Fatalf("calls = %q", f.calls())
		}
	}
}

// A member that cannot be added does not fail the volume, is reported and not retried; without
// an admin added, the claim is warned.
func TestCreateVolume_InitialMembersFailure(t *testing.T) {
	f := newFakeRetyc(t)
	f.srv.Fail(retyctest.RouteAddMember, retyctest.Response{Status: 404, Detail: "unknown user"})
	s := f.controller(claim(map[string]string{
		AnnotationUID: "1000", AnnotationInitialMembers: "alice@acme.fr:admin",
	}))
	resp, err := s.CreateVolume(context.Background(), createRequest())
	if err != nil || resp.GetVolume().GetVolumeId() != createdID {
		t.Fatalf("CreateVolume = %v, %v; want the volume despite the member", resp, err)
	}
	s.members.Wait()
	if n := len(f.membersAdded()); n != 1 {
		t.Fatalf("calls = %q, want one try", f.calls())
	}
	evs := strings.Join(recorded(s), "\n")
	if !strings.Contains(evs, "Warning "+reasonInitialMembers+" ") || !strings.Contains(evs, "alice@acme.fr") ||
		!strings.Contains(evs, "Warning "+reasonNoAdmin+" ") {
		t.Fatalf("events = %q", evs)
	}

	// No annotation: no member, and the warning that only the machine can transfer the space.
	f = newFakeRetyc(t)
	s = f.controller(claim(map[string]string{AnnotationUID: "1000"}))
	if _, err := s.CreateVolume(context.Background(), createRequest()); err != nil {
		t.Fatal(err)
	}
	if evs := recorded(s); len(evs) != 1 || !strings.Contains(evs[0], reasonNoAdmin) {
		t.Fatalf("events = %q", evs)
	}
}

func TestCreateVolume_InitialMembersInvalid(t *testing.T) {
	f := newFakeRetyc(t)
	s := f.controller(claim(map[string]string{AnnotationUID: "1000", AnnotationInitialMembers: "alice:boss"}))
	_, err := s.CreateVolume(context.Background(), createRequest())
	wantCode(t, err, codes.InvalidArgument)
	if got := f.calls(); len(got) != 0 {
		t.Fatalf("the API was called: %q", got)
	}
}

// A tenant identity is used only in the namespace it was enrolled for, told by its UID.
func TestCreateVolume_TenantNamespace(t *testing.T) {
	f := newFakeRetyc(t)
	s := f.controller(claim(map[string]string{AnnotationUID: "1000"}))
	req := createRequest()
	req.Secrets = f.tenantSecrets("tenant", "uid-team-a")
	if _, err := s.CreateVolume(context.Background(), req); err != nil {
		t.Fatal(err)
	}

	f = newFakeRetyc(t)
	s = f.controller(claim(map[string]string{AnnotationUID: "1000"}))
	req.Secrets = f.tenantSecrets("tenant", "uid-of-a-former-team-a")
	_, err := s.CreateVolume(context.Background(), req)
	wantCode(t, err, codes.FailedPrecondition)
	if !strings.Contains(err.Error(), "another namespace") {
		t.Fatalf("error = %v", err)
	}
	if got := f.calls(); len(got) != 0 {
		t.Fatalf("the API was called: %q", got)
	}
}

// The default identity awaiting approval: Unavailable, with the fingerprint, nothing run.
func TestCreateVolume_PendingIdentity(t *testing.T) {
	f := newFakeRetyc(t)
	s := f.controller(claim(map[string]string{AnnotationUID: "1000"}))
	s.IdentityDir = identityDir(t, map[string]string{
		identity.ClientKeyFile: "k", identity.AgeKeyFile: "a",
		identity.EnrollmentFile: `{"version":1,"enrollment_id":"e-1"}`,
		identity.K8sFile:        `{"mode":"cluster","fingerprint":"K7QF-2MXA-PD9R-H3TB"}`,
	})
	_, err := s.CreateVolume(context.Background(), createRequest())
	wantCode(t, err, codes.Unavailable)
	if !strings.Contains(err.Error(), "K7QF-2MXA-PD9R-H3TB") {
		t.Fatalf("error = %v, want the fingerprint", err)
	}
	if got := f.calls(); len(got) != 0 {
		t.Fatalf("the API was called: %q", got)
	}
}

func TestNodeStageTenantNamespace(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	if _, err := e.kube.CoreV1().Namespaces().Create(context.Background(),
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team", UID: "uid-team"}},
		metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	_, err := e.s.NodeStageVolume(context.Background(), e.stageRequest(tenantSecrets("t", "uid-elsewhere")))
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "another namespace") {
		t.Fatalf("stage with a tenant identity of another namespace = %v", err)
	}
	if !e.podGone() {
		t.Fatal("a mount pod was created")
	}
	if c := e.stage(e.stageRequest(tenantSecrets("t", "uid-team"))); c != codes.Aborted {
		t.Fatalf("stage in its own namespace = %v, want Aborted (pod starting)", c)
	}

	// Without a claim, a tenant identity cannot be checked: refused.
	e2 := newNodeEnv(t)
	e2.volume()
	req := e2.stageRequest(tenantSecrets("t", "uid-team"))
	req.VolumeContext = map[string]string{AnnotationUID: "1000"}
	if _, err := e2.s.NodeStageVolume(context.Background(), req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("stage of a tenant identity without a claim = %v", err)
	}
}

func TestNodeStagePendingIdentity(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	e.s.IdentityDir = identityDir(t, map[string]string{identity.ClientKeyFile: "k", identity.AgeKeyFile: "a"})
	_, err := e.s.NodeStageVolume(context.Background(), e.stageRequest(nil))
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "awaiting approval") {
		t.Fatalf("stage with a pending identity = %v, want Unavailable", err)
	}
	e.s.IdentityDir = t.TempDir()
	if _, err := e.s.NodeStageVolume(context.Background(), e.stageRequest(nil)); status.Code(err) !=
		codes.FailedPrecondition {
		t.Fatalf("stage without any identity = %v, want FailedPrecondition", err)
	}
	if !e.podGone() {
		t.Fatal("a mount pod was created")
	}
}
