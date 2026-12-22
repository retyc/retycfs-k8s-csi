package driver

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"

	"github.com/retyc/retyc-cli/core/api"

	"github.com/retyc/retycfs-k8s-csi/internal/identity"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient/retyctest"
)

// fakeRetyc is a fake Retyc API (retyctest) with the machine identities the tests name: "default",
// the driver's own, and any other created on first use (see secrets). Responses are programmed on
// srv (Fail, AddSpace, SetQuota…); calls lists the API requests as "<identity> <route>".
type fakeRetyc struct {
	t   *testing.T
	srv *retyctest.Server
	ids map[string]*retyctest.Identity
}

func newFakeRetyc(t *testing.T) *fakeRetyc {
	t.Helper()
	f := &fakeRetyc{t: t, srv: retyctest.New(t), ids: map[string]*retyctest.Identity{}}
	f.srv.SetQuota(f.identity("default").ClientID, api.UserQuota{CountDataroom: 1, MaxCountDataroom: ptr(10)})

	return f
}

func ptr[T any](v T) *T { return &v }

// identity returns the identity name, created on first use.
func (f *fakeRetyc) identity(name string) *retyctest.Identity {
	f.t.Helper()
	id, ok := f.ids[name]
	if !ok {
		id = f.srv.NewIdentity(f.t, name)
		f.ids[name] = id
	}

	return id
}

// secrets are the CSI secrets of the identity name.
func (f *fakeRetyc) secrets(name string) map[string]string {
	f.t.Helper()

	return f.identity(name).Secrets()
}

// tenantSecrets are secrets with a k8s.json enrolling them for the namespace of UID nsUID.
func (f *fakeRetyc) tenantSecrets(name, nsUID string) map[string]string {
	f.t.Helper()
	s := f.secrets(name)
	s[identity.K8sFile] = `{"mode":"tenant","namespace":"team-a","namespaceUID":"` + nsUID + `"}`

	return s
}

// space adds a storage space owned by the identity owner.
func (f *fakeRetyc) space(owner string, d api.Dataroom) {
	f.t.Helper()
	f.srv.AddSpace(f.t, f.identity(owner).ClientID, d)
}

// calls returns the API requests received, as "<identity> <route>" (a retyctest route: method and
// path pattern).
func (f *fakeRetyc) calls() []string {
	var out []string
	for _, r := range f.srv.APIRequests() {
		out = append(out, r.ClientID+" "+r.Route)
	}

	return out
}

// bodies returns the JSON bodies of the requests of route, decoded, and their paths.
func (f *fakeRetyc) bodies(route string) (bodies []map[string]any, paths []string) {
	f.t.Helper()
	for _, r := range f.srv.APIRequests() {
		if r.Route != route {
			continue
		}
		var b map[string]any
		if err := json.Unmarshal(r.Body, &b); err != nil {
			f.t.Fatalf("%s: body %q: %v", route, r.Body, err)
		}
		bodies, paths = append(bodies, b), append(paths, r.Path)
	}

	return bodies, paths
}

// created returns the body of the last storage space creation.
func (f *fakeRetyc) created() map[string]any {
	f.t.Helper()
	bodies, _ := f.bodies(retyctest.RouteCreateSpace)
	if len(bodies) == 0 {
		f.t.Fatalf("no creation: calls = %q", f.calls())
	}

	return bodies[len(bodies)-1]
}

// updated returns the path and body of the last storage space update.
func (f *fakeRetyc) updated() (string, map[string]any) {
	f.t.Helper()
	bodies, paths := f.bodies(retyctest.RouteUpdateSpace)
	if len(bodies) == 0 {
		f.t.Fatalf("no update: calls = %q", f.calls())
	}

	return paths[len(paths)-1], bodies[len(bodies)-1]
}

// wantBody checks that body holds exactly want (JSON numbers are float64).
func wantBody(t *testing.T, body, want map[string]any) {
	t.Helper()
	if len(body) != len(want) {
		t.Fatalf("body = %v, want %v", body, want)
	}
	for k, v := range want {
		if body[k] != v {
			t.Fatalf("body = %v, want %v", body, want)
		}
	}
}

// creation are the requests of a storage space creation, after the listing and the quota.
var creation = []string{
	"default " + retyctest.RouteActiveKey, "default " + retyctest.RouteServiceAccount,
	"default " + retyctest.RouteCreateSpace,
}

// createdID is the ID the fake gives the first storage space created.
const createdID = "dr-new-1"

// machineSecrets are the CSI secrets of a complete machine identity whose signing key is key.
func machineSecrets(key string) map[string]string {
	return map[string]string{
		identity.ClientKeyFile: key, identity.AgeKeyFile: "AGE-SECRET-KEY-1", identity.MachineFile: `{"version":1}`,
	}
}

// identityDir writes an identity directory, as the driver's Secret mounted, from secrets.
func identityDir(t *testing.T, secrets map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, v := range secrets {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	return dir
}

// controller returns a ControllerServer calling the fake API with the default identity "default",
// and a fake Kubernetes API holding pvcs and the namespace team-a.
func (f *fakeRetyc) controller(pvcs ...*corev1.PersistentVolumeClaim) *ControllerServer {
	kube := fake.NewClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", UID: "uid-team-a"}})
	for _, pvc := range pvcs {
		if _, err := kube.CoreV1().PersistentVolumeClaims(pvc.Namespace).Create(
			context.Background(), pvc, metav1.CreateOptions{}); err != nil {
			f.t.Fatal(err)
		}
	}

	retyc, err := retycclient.New(retycclient.Options{
		BaseURL: f.srv.URL(), Transport: f.srv.Client(), UserAgent: retycclient.UserAgent("test"),
		// A 429 is not replayed: the test does not wait.
		RetryMaxAttempts: 1, RetryMaxWait: time.Millisecond,
	})
	if err != nil {
		f.t.Fatal(err)
	}

	return &ControllerServer{
		Retyc:       retyc,
		IdentityDir: identityDir(f.t, f.secrets("default")),
		Kube:        kube,
		Events:      record.NewFakeRecorder(100),
	}
}

func claim(annotations map[string]string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "team-a", Annotations: annotations},
	}
}

func createRequest() *csi.CreateVolumeRequest {
	return &csi.CreateVolumeRequest{
		Name:          "pvc-1",
		CapacityRange: &csi.CapacityRange{RequiredBytes: 25 << 30},
		VolumeCapabilities: []*csi.VolumeCapability{{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER},
		}},
		Parameters: map[string]string{
			pvcNameParameter:                  "data",
			pvcNamespaceParameter:             "team-a",
			"csi.storage.k8s.io/pv/name":      "pvc-1",
			"csi.storage.k8s.io/unknown-meta": "accepted: reserved for the sidecars",
		},
	}
}

func wantCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("error = %v, want code %s", err, code)
	}
}

func TestCreateVolume_CreatesWithCapacityAndVersioning(t *testing.T) {
	f := newFakeRetyc(t)
	s := f.controller(claim(map[string]string{AnnotationUID: "1000"}))
	req := createRequest()
	req.MutableParameters = map[string]string{versioningParameter: "false"}

	resp, err := s.CreateVolume(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	vol := resp.GetVolume()
	if vol.GetVolumeId() != createdID || vol.GetCapacityBytes() != 25<<30 {
		t.Fatalf("volume = %+v", vol)
	}
	ctx := vol.GetVolumeContext()
	if len(ctx) != 2 || ctx[volumeContextPVCName] != "data" || ctx[volumeContextNamespace] != "team-a" {
		t.Fatalf("volume context = %v", ctx)
	}
	want := append([]string{"default " + retyctest.RouteListSpaces, "default " + retyctest.RouteQuota}, creation...)
	if got := f.calls(); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("calls = %q, want %q", got, want)
	}
	body := f.created()
	if body["title"] != "pvc-1" || body["storage_capacity"] != float64(25<<30) || body["versioning_enabled"] != false {
		t.Fatalf("creation = %v", body)
	}
}

func TestCreateVolume_TenantSecretsAndDefaultVersioning(t *testing.T) {
	f := newFakeRetyc(t)
	s := f.controller(claim(map[string]string{AnnotationUID: "0", AnnotationGID: "0"}))
	req := createRequest()
	req.Secrets = f.secrets("tenant")

	if _, err := s.CreateVolume(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	calls := f.calls()
	if last := calls[len(calls)-1]; last != "tenant "+retyctest.RouteCreateSpace {
		t.Fatalf("calls = %q", calls)
	}
	// No mutable parameter: the API's default versioning applies.
	body := f.created()
	if _, ok := body["versioning_enabled"]; ok || body["storage_capacity"] != float64(25<<30) {
		t.Fatalf("creation = %v", body)
	}
}

func TestCreateVolume_ReusesAnExistingSpace(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-other", Title: "pvc-0"})
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
	// The account is full, but the retried create needs no new slot.
	f.srv.SetQuota("default", api.UserQuota{CountDataroom: 10, MaxCountDataroom: ptr(10)})
	s := f.controller(claim(map[string]string{AnnotationUID: "1000"}))

	resp, err := s.CreateVolume(context.Background(), createRequest())
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetVolume().GetVolumeId() != "dr-1" {
		t.Fatalf("volume = %+v", resp.GetVolume())
	}
	if got := f.calls(); len(got) != 1 {
		t.Fatalf("calls = %q, want the listing only", got)
	}
}

// The API lists a deleted storage space, with status deleted, until it purges it: the core library
// hides it, and the controller takes it for gone.
func TestController_DeletedSpaceIsGone(t *testing.T) {
	deleted := api.Dataroom{ID: "dr-1", Title: "pvc-1", StorageCapacity: ptr(int64(30 << 30)), Status: "deleted"}

	// CreateVolume does not reuse it: a new space is created under the same name.
	f := newFakeRetyc(t)
	f.space("default", deleted)
	resp, err := f.controller(claim(map[string]string{AnnotationUID: "1000"})).CreateVolume(context.Background(),
		createRequest())
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.GetVolume(); got.GetVolumeId() != createdID || got.GetCapacityBytes() != 25<<30 {
		t.Fatalf("volume = %+v, want a new storage space", got)
	}

	// ValidateVolumeCapabilities: NotFound.
	f = newFakeRetyc(t)
	f.space("default", deleted)
	s := f.controller()
	_, err = s.ValidateVolumeCapabilities(context.Background(), &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: "dr-1", VolumeCapabilities: createRequest().GetVolumeCapabilities(),
	})
	wantCode(t, err, codes.NotFound)

	// ControllerExpandVolume: its reservation is not reported as covering the request, the update
	// tells NotFound.
	_, err = s.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: "dr-1", CapacityRange: &csi.CapacityRange{RequiredBytes: 10 << 30},
	})
	wantCode(t, err, codes.NotFound)
}

func TestCreateVolume_ExistingSpaceCapacity(t *testing.T) {
	ok := claim(map[string]string{AnnotationUID: "1000"})

	// Reservation larger than requested: reused, the real capacity is reported.
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1", StorageCapacity: ptr(int64(30 << 30))})
	resp, err := f.controller(ok).CreateVolume(context.Background(), createRequest())
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.GetVolume().GetCapacityBytes(); got != 30<<30 {
		t.Fatalf("capacity = %d, want the existing reservation", got)
	}

	// Reservation smaller than requested: AlreadyExists, nothing is created or changed.
	f = newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1", StorageCapacity: ptr(int64(1 << 30))})
	_, err = f.controller(ok).CreateVolume(context.Background(), createRequest())
	wantCode(t, err, codes.AlreadyExists)
	if got := f.calls(); len(got) != 1 {
		t.Fatalf("calls = %q, want the listing only", got)
	}

	// Reservation above limit_bytes: AlreadyExists too.
	f = newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1", StorageCapacity: ptr(int64(30 << 30))})
	req := createRequest()
	req.CapacityRange.LimitBytes = 26 << 30
	_, err = f.controller(ok).CreateVolume(context.Background(), req)
	wantCode(t, err, codes.AlreadyExists)
}

// A retry arriving while the first call still waits on the creation is Aborted, instead of finding
// no space yet and creating a second one.
func TestCreateVolume_PendingSameName(t *testing.T) {
	f := newFakeRetyc(t)
	f.srv.Delay(retyctest.RouteCreateSpace, 500*time.Millisecond)
	s := f.controller(claim(map[string]string{AnnotationUID: "1000"}))

	first := make(chan error, 1)
	go func() {
		_, err := s.CreateVolume(context.Background(), createRequest())
		first <- err
	}()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if _, paths := f.bodies(retyctest.RouteCreateSpace); len(paths) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the first call never reached the creation: calls = %q", f.calls())
		}
	}

	_, err := s.CreateVolume(context.Background(), createRequest())
	wantCode(t, err, codes.Aborted)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if bodies, _ := f.bodies(retyctest.RouteCreateSpace); len(bodies) != 1 {
		t.Fatalf("%d creations, want 1", len(bodies))
	}

	// Once the first call is done, a retry reuses its space.
	resp, err := s.CreateVolume(context.Background(), createRequest())
	if err != nil || resp.GetVolume().GetVolumeId() != createdID {
		t.Fatalf("retry = %v, %v", resp, err)
	}
}

func TestCreateVolume_RefusesBeforeCallingRetyc(t *testing.T) {
	type edit = func(*csi.CreateVolumeRequest)
	invalid := codes.InvalidArgument
	for name, tc := range map[string]struct {
		annotations map[string]string
		edit        edit
		code        codes.Code
	}{
		"no uid annotation": {annotations: map[string]string{AnnotationGID: "1000"}, code: invalid},
		"uid not a number":  {annotations: map[string]string{AnnotationUID: "alice"}, code: invalid},
		"negative uid":      {annotations: map[string]string{AnnotationUID: "-1"}, code: invalid},
		"uid above 32 bits": {annotations: map[string]string{AnnotationUID: "4294967296"}, code: invalid},
		"empty uid":         {annotations: map[string]string{AnnotationUID: ""}, code: invalid},
		"plus-signed uid":   {annotations: map[string]string{AnnotationUID: "+1"}, code: invalid},
		"padded uid":        {annotations: map[string]string{AnnotationUID: " 1000"}, code: invalid},
		"exponent uid":      {annotations: map[string]string{AnnotationUID: "1e3"}, code: invalid},
		"invalid gid": {
			annotations: map[string]string{AnnotationUID: "1000", AnnotationGID: "x"}, code: invalid,
		},
		"mount memory request above its limit": {
			annotations: map[string]string{
				AnnotationUID: "1000", AnnotationMountMemoryRequest: "1Gi", AnnotationMountMemoryLimit: "512Mi",
			},
			code: invalid,
		},
		"mount cpu request above its limit": {
			annotations: map[string]string{
				AnnotationUID: "1000", AnnotationMountCPURequest: "2", AnnotationMountCPULimit: "500m",
			},
			code: invalid,
		},
		"unknown parameter": {edit: func(r *csi.CreateVolumeRequest) { r.Parameters["foo"] = "bar" }, code: invalid},
		"invalid versioning": {
			edit: func(r *csi.CreateVolumeRequest) { r.MutableParameters = map[string]string{"versioning": "maybe"} },
			code: invalid,
		},
		"unknown mutable": {
			edit: func(r *csi.CreateVolumeRequest) { r.MutableParameters = map[string]string{"iops": "1"} },
			code: invalid,
		},
		"no claim metadata": {
			edit: func(r *csi.CreateVolumeRequest) { delete(r.Parameters, pvcNameParameter) }, code: invalid,
		},
		"claim not found": {
			edit: func(r *csi.CreateVolumeRequest) { r.Parameters[pvcNameParameter] = "gone" }, code: codes.NotFound,
		},
		"required above limit": {
			edit: func(r *csi.CreateVolumeRequest) { r.CapacityRange.LimitBytes = 1 }, code: codes.OutOfRange,
		},
		"limit below the floor": {
			edit: func(r *csi.CreateVolumeRequest) { r.CapacityRange = &csi.CapacityRange{LimitBytes: 10 << 30} },
			code: codes.OutOfRange,
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeRetyc(t)
			annotations := tc.annotations
			if annotations == nil {
				annotations = map[string]string{AnnotationUID: "1000"}
			}
			s := f.controller(claim(annotations))
			req := createRequest()
			if tc.edit != nil {
				tc.edit(req)
			}
			_, err := s.CreateVolume(context.Background(), req)
			wantCode(t, err, tc.code)
			if got := f.calls(); len(got) != 0 {
				t.Fatalf("the API was called: %q", got)
			}
		})
	}
}

func TestCreateVolume_QuotaAndAPIErrors(t *testing.T) {
	ok := claim(map[string]string{AnnotationUID: "1000"})

	f := newFakeRetyc(t)
	f.srv.SetQuota("default", api.UserQuota{CountDataroom: 10, MaxCountDataroom: ptr(10)})
	_, err := f.controller(ok).CreateVolume(context.Background(), createRequest())
	wantCode(t, err, codes.ResourceExhausted)

	f = newFakeRetyc(t)
	f.srv.Fail(retyctest.RouteCreateSpace, retyctest.Response{Status: 500, Detail: "plan storage exceeded"})
	_, err = f.controller(ok).CreateVolume(context.Background(), createRequest())
	wantCode(t, err, codes.Internal)
	if !strings.Contains(err.Error(), "plan storage exceeded") {
		t.Fatalf("error = %v, want the API's message", err)
	}

	// A listing that is no JSON: an error of kind error.
	f = newFakeRetyc(t)
	f.srv.Fail(retyctest.RouteListSpaces, retyctest.Response{Status: 200, Body: "boom"})
	_, err = f.controller(ok).CreateVolume(context.Background(), createRequest())
	wantCode(t, err, codes.Internal)

	// The API's refusals of a reservation, with and without X-Error-Code.
	for _, tc := range []struct {
		resp retyctest.Response
		code codes.Code
	}{
		{retyctest.Response{Status: 400, Detail: "Not enough storage left on your plan"}, codes.ResourceExhausted},
		{retyctest.Response{Status: 400, Code: api.CodeStoragePlanExceeded, Detail: "x"}, codes.ResourceExhausted},
		{
			retyctest.Response{Status: 422, Detail: "Reserved storage capacity must be at least 21474836480 bytes"},
			codes.OutOfRange,
		},
		{retyctest.Response{Status: 422, Code: api.CodeStorageCapacityTooSmall, Detail: "x"}, codes.OutOfRange},
		{retyctest.Response{Status: 422, Detail: "title: field required"}, codes.InvalidArgument},
	} {
		f = newFakeRetyc(t)
		f.srv.Fail(retyctest.RouteCreateSpace, tc.resp)
		_, err = f.controller(ok).CreateVolume(context.Background(), createRequest())
		wantCode(t, err, tc.code)
		if !strings.Contains(err.Error(), "API error") {
			t.Fatalf("error = %v, want the API's message", err)
		}
	}
}

// The API refuses a reservation under 20 GiB: smaller requests are rounded up to it.
func TestCreateVolume_CapacityFloor(t *testing.T) {
	ok := claim(map[string]string{AnnotationUID: "1000"})
	f := newFakeRetyc(t)
	req := createRequest()
	req.CapacityRange = &csi.CapacityRange{RequiredBytes: 1 << 30}
	resp, err := f.controller(ok).CreateVolume(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.GetVolume().GetCapacityBytes(); got != MinSpaceCapacity {
		t.Fatalf("capacity = %d, want %d", got, MinSpaceCapacity)
	}
	if got := f.created()["storage_capacity"]; got != float64(MinSpaceCapacity) {
		t.Fatalf("storage_capacity = %v, want %d", got, MinSpaceCapacity)
	}

	// A limit at the floor is met; no range, no reservation.
	for _, tc := range []struct {
		r    *csi.CapacityRange
		want any
	}{
		{&csi.CapacityRange{RequiredBytes: 1 << 30, LimitBytes: 20 << 30}, float64(20 << 30)},
		{nil, nil},
	} {
		f = newFakeRetyc(t)
		req.CapacityRange = tc.r
		if _, err := f.controller(ok).CreateVolume(context.Background(), req); err != nil {
			t.Fatal(err)
		}
		if got := f.created()["storage_capacity"]; got != tc.want {
			t.Fatalf("range %v: storage_capacity = %v, want %v", tc.r, got, tc.want)
		}
	}
}

func TestControllerExpandVolume(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("tenant", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
	s := f.controller()
	resp, err := s.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId:      "dr-1",
		CapacityRange: &csi.CapacityRange{RequiredBytes: 20 << 30},
		Secrets:       f.secrets("tenant"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetCapacityBytes() != 20<<30 || resp.GetNodeExpansionRequired() {
		t.Fatalf("response = %+v", resp)
	}
	if got := f.calls(); len(got) != 2 || got[1] != "tenant "+retyctest.RouteUpdateSpace {
		t.Fatalf("calls = %q", got)
	}
	path, body := f.updated()
	if path != "/dataroom/dr-1" {
		t.Fatalf("update of %s", path)
	}
	wantBody(t, body, map[string]any{"storage_capacity": float64(20 << 30)})

	_, err = s.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{VolumeId: "dr-1"})
	wantCode(t, err, codes.InvalidArgument)

	f.srv.Fail(retyctest.RouteUpdateSpace, retyctest.Response{
		Status: 400, Code: api.CodeStorageCapacityShrink, Detail: "a storage reservation can only be enlarged",
	})
	_, err = s.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: "dr-1", CapacityRange: &csi.CapacityRange{RequiredBytes: 1 << 30},
	})
	wantCode(t, err, codes.OutOfRange)

	f.srv.Fail(retyctest.RouteUpdateSpace, retyctest.Response{
		Status: 404, Code: api.CodeDataroomNotFound, Detail: "Dataroom not found",
	})
	_, err = s.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: "dr-404", CapacityRange: &csi.CapacityRange{RequiredBytes: 1 << 30},
	})
	wantCode(t, err, codes.NotFound)

	f.srv.Fail(retyctest.RouteUpdateSpace, retyctest.Response{
		Status: 400, Detail: "Not enough storage left on your plan",
	})
	_, err = s.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: "dr-1", CapacityRange: &csi.CapacityRange{RequiredBytes: 1 << 40},
	})
	wantCode(t, err, codes.ResourceExhausted)
}

// The kinds of the API's refusals decide the code, whatever the text says.
func TestCreateVolume_ErrorKinds(t *testing.T) {
	ok := claim(map[string]string{AnnotationUID: "1000"})
	for name, tc := range map[string]struct {
		// program fails the creation, the way the API refuses it.
		program func(f *fakeRetyc)
		code    codes.Code
		message string
	}{
		"plan_exceeded": {
			func(f *fakeRetyc) { f.failCreate(400, api.CodeStoragePlanExceeded) }, codes.ResourceExhausted, "API error 400",
		},
		"storage_exceeded": {
			func(f *fakeRetyc) { f.failCreate(400, api.CodeStorageExceeded) }, codes.ResourceExhausted, "API error 400",
		},
		"capacity_too_small": {
			func(f *fakeRetyc) { f.failCreate(400, api.CodeStorageCapacityTooSmall) }, codes.OutOfRange, "API error 400",
		},
		"capacity_shrink": {
			func(f *fakeRetyc) { f.failCreate(400, api.CodeStorageCapacityShrink) }, codes.OutOfRange, "API error 400",
		},
		"invalid": {func(f *fakeRetyc) { f.failCreate(400, "") }, codes.InvalidArgument, "API error 400"},
		// A machine's 401, even after a new token: the account is refused.
		"auth_required": {
			func(f *fakeRetyc) { f.failCreate(401, "") }, codes.FailedPrecondition, "Organization > Machines",
		},
		// The account has no active key: its configuration is refused.
		"config": {
			func(f *fakeRetyc) { f.srv.SetActiveKey("default", "") }, codes.FailedPrecondition, "configuration is refused",
		},
		"cli_too_old":  {func(f *fakeRetyc) { f.failCreate(426, "") }, codes.FailedPrecondition, "too old"},
		"forbidden":    {func(f *fakeRetyc) { f.failCreate(403, "") }, codes.PermissionDenied, "API error 403"},
		"rate_limited": {func(f *fakeRetyc) { f.failCreate(429, "") }, codes.Unavailable, "429"},
		"api_error":    {func(f *fakeRetyc) { f.failCreate(500, "") }, codes.Internal, "API error 500"},
		"error": {
			func(f *fakeRetyc) {
				f.srv.Fail(retyctest.RouteCreateSpace, retyctest.Response{Status: 201, Body: "not json"})
			}, codes.Internal, "decoding response",
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeRetyc(t)
			tc.program(f)
			_, err := f.controller(ok).CreateVolume(context.Background(), createRequest())
			wantCode(t, err, tc.code)
			if !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("error = %v, want %q", err, tc.message)
			}
		})
	}

	// The listing, the quota and the delete go through the same mapping.
	f := newFakeRetyc(t)
	f.srv.Refuse("default", true)
	_, err := f.controller(ok).CreateVolume(context.Background(), createRequest())
	wantCode(t, err, codes.FailedPrecondition)
	if !strings.Contains(err.Error(), "Organization > Machines") {
		t.Fatalf("error = %v, want a hint on the machine account", err)
	}
	f = newFakeRetyc(t)
	f.srv.Fail(retyctest.RouteQuota, retyctest.Response{Status: 426, Detail: "upgrade"})
	_, err = f.controller(ok).CreateVolume(context.Background(), createRequest())
	wantCode(t, err, codes.FailedPrecondition)
	if !strings.Contains(err.Error(), "too old") {
		t.Fatalf("error = %v, want a hint on the library version", err)
	}
	f = newFakeRetyc(t)
	f.srv.Fail(retyctest.RouteDeleteSpace, retyctest.Response{
		Status: 404, Code: api.CodeDataroomNotFound, Detail: "Dataroom not found",
	})
	s := f.controller()
	deleteVolume := func() error {
		_, err := s.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: "dr-1"})

		return err
	}
	if err := deleteVolume(); err != nil {
		t.Fatalf("DeleteVolume of a storage space gone: %v", err)
	}
	f.srv.Fail(retyctest.RouteDeleteSpace, retyctest.Response{Status: 429, Detail: "slow down"})
	wantCode(t, deleteVolume(), codes.Unavailable)
	// A 404 without the API's code is not the API telling the space is gone (a wrong base URL, a
	// proxy): the volume is kept.
	f.srv.Fail(retyctest.RouteDeleteSpace, retyctest.Response{Status: 404, Detail: "Not Found"})
	if err := deleteVolume(); err == nil {
		t.Fatal("DeleteVolume took a 404 without DATAROOM_NOT_FOUND for a storage space gone")
	}

	// A kind wins over the text: an error whose text tells a missing storage space is no missing
	// storage space.
	f.srv.Fail(retyctest.RouteDeleteSpace, retyctest.Response{Status: 500, Detail: "Dataroom not found"})
	wantCode(t, deleteVolume(), codes.Internal)

	// The delete reaches the API, as the volume's identity.
	f.srv.Clear(retyctest.RouteDeleteSpace)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
	if err := deleteVolume(); err != nil {
		t.Fatal(err)
	}
	if calls := f.calls(); calls[len(calls)-1] != "default "+retyctest.RouteDeleteSpace {
		t.Fatalf("calls = %q", calls)
	}
	if _, _, _, found := f.srv.Space("dr-1"); found {
		t.Fatal("the storage space was not deleted")
	}

	f = newFakeRetyc(t)
	f.srv.Fail(retyctest.RouteUpdateSpace, retyctest.Response{Status: 404, Detail: "x"})
	_, err = f.controller().ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: "dr-404", CapacityRange: &csi.CapacityRange{RequiredBytes: 30 << 30},
	})
	wantCode(t, err, codes.NotFound)
}

// failCreate makes the creation of a storage space answer status, with code as X-Error-Code.
func (f *fakeRetyc) failCreate(status int, code string) {
	f.srv.Fail(retyctest.RouteCreateSpace, retyctest.Response{Status: status, Code: code, Detail: "something"})
}

// apiError maps every kind, those the fake API cannot produce included.
func TestAPIErrorKinds(t *testing.T) {
	for kind, code := range map[string]codes.Code{
		retycclient.KindPlanExceeded:     codes.ResourceExhausted,
		retycclient.KindStorageExceeded:  codes.ResourceExhausted,
		retycclient.KindCapacityTooSmall: codes.OutOfRange,
		retycclient.KindCapacityShrink:   codes.OutOfRange,
		retycclient.KindInvalid:          codes.InvalidArgument,
		retycclient.KindAuthRequired:     codes.FailedPrecondition,
		retycclient.KindUnauthenticated:  codes.FailedPrecondition,
		retycclient.KindConfig:           codes.FailedPrecondition,
		retycclient.KindCLITooOld:        codes.FailedPrecondition,
		retycclient.KindForbidden:        codes.PermissionDenied,
		retycclient.KindRateLimited:      codes.Unavailable,
		retycclient.KindAPIError:         codes.Internal,
		retycclient.KindError:            codes.Internal,
		retycclient.KindNotFound:         codes.Internal,
		"some_future_kind":               codes.Internal,
	} {
		err := apiError(&retycclient.Error{Op: "op", Kind: kind, Message: "API error 400: something"}, "doing")
		if status.Code(err) != code || !strings.Contains(err.Error(), "API error 400") {
			t.Errorf("%s: %v, want code %s", kind, err, code)
		}
	}
	// A not found becomes NotFound on an update only.
	if err := updateError("dr-1", &retycclient.Error{Kind: retycclient.KindGone}); status.Code(err) != codes.NotFound {
		t.Errorf("updateError of gone = %v", err)
	}
}

func TestControllerExpandVolume_CapacityFloor(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
	s := f.controller()
	resp, err := s.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: "dr-1", CapacityRange: &csi.CapacityRange{RequiredBytes: 5 << 30},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetCapacityBytes() != MinSpaceCapacity {
		t.Fatalf("capacity = %d, want %d", resp.GetCapacityBytes(), MinSpaceCapacity)
	}
	if calls := f.calls(); calls[len(calls)-1] != "default "+retyctest.RouteUpdateSpace {
		t.Fatalf("calls = %q", calls)
	}
	_, body := f.updated()
	wantBody(t, body, map[string]any{"storage_capacity": float64(MinSpaceCapacity)})
	_, err = s.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
		VolumeId: "dr-1", CapacityRange: &csi.CapacityRange{RequiredBytes: 5 << 30, LimitBytes: 10 << 30},
	})
	wantCode(t, err, codes.OutOfRange)
}

func TestControllerExpandVolume_AlreadyReserved(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1", StorageCapacity: ptr(int64(20 << 30))})
	s := f.controller()
	// Equal and smaller requests succeed without an update, reporting the real reservation.
	for _, required := range []int64{20 << 30, 10 << 30} {
		resp, err := s.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
			VolumeId: "dr-1", CapacityRange: &csi.CapacityRange{RequiredBytes: required},
		})
		if err != nil {
			t.Fatal(err)
		}
		if resp.GetCapacityBytes() != 20<<30 {
			t.Fatalf("capacity = %d", resp.GetCapacityBytes())
		}
	}
	for _, c := range f.calls() {
		if strings.HasSuffix(c, retyctest.RouteUpdateSpace) {
			t.Fatalf("updated: %q", f.calls())
		}
	}
}

func TestControllerUpdates_TenantSecrets(t *testing.T) {
	ctx := context.Background()
	partial := map[string]string{"RETYC_TOKEN": "tenant"} // a former token secret
	expand := func(s *ControllerServer, secrets map[string]string) error {
		_, err := s.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
			VolumeId: "dr-1", CapacityRange: &csi.CapacityRange{RequiredBytes: 1 << 30}, Secrets: secrets,
		})

		return err
	}
	modify := func(s *ControllerServer, secrets map[string]string) error {
		_, err := s.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
			VolumeId: "dr-1", MutableParameters: map[string]string{versioningParameter: "true"}, Secrets: secrets,
		})

		return err
	}
	for name, op := range map[string]func(*ControllerServer, map[string]string) error{
		"expand": expand, "modify": modify,
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeRetyc(t)
			// Partial tenant secrets are refused rather than silently falling back to the default.
			wantCode(t, op(f.controller(), partial), codes.InvalidArgument)

			// No secrets and no default identity: nothing to authenticate with.
			s := f.controller()
			s.IdentityDir = t.TempDir()
			wantCode(t, op(s, nil), codes.FailedPrecondition)

			if got := f.srv.Requests(); len(got) != 0 {
				t.Fatalf("the API was called: %+v", got)
			}
		})
	}
}

func TestControllerModifyVolume(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
	s := f.controller()
	ctx := context.Background()

	_, err := s.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
		VolumeId: "dr-1",
		// Added by csi-resizer --extra-modify-metadata: ignored.
		MutableParameters: map[string]string{versioningParameter: "false", pvcNameParameter: "data"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := f.calls(); len(got) != 1 || got[0] != "default "+retyctest.RouteUpdateSpace {
		t.Fatalf("calls = %q", got)
	}
	path, body := f.updated()
	if path != "/dataroom/dr-1" {
		t.Fatalf("update of %s", path)
	}
	wantBody(t, body, map[string]any{"versioning_enabled": false})

	// No versioning parameter: nothing the driver manages changes, so OK (the resizer then
	// settles the claim) and the API is not called.
	if _, err := s.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{VolumeId: "dr-1"}); err != nil {
		t.Fatal(err)
	}
	if got := f.calls(); len(got) != 1 {
		t.Fatalf("calls = %q", got)
	}

	_, err = s.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
		VolumeId: "dr-1", MutableParameters: map[string]string{"compression": "on"},
	})
	wantCode(t, err, codes.InvalidArgument)

	f.srv.Fail(retyctest.RouteUpdateSpace, retyctest.Response{Status: 500, Detail: "boom"})
	_, err = s.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{
		VolumeId: "dr-1", MutableParameters: map[string]string{versioningParameter: "true"},
	})
	wantCode(t, err, codes.Internal)
}

func TestControllerGetCapabilities(t *testing.T) {
	resp, err := (&ControllerServer{}).ControllerGetCapabilities(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	got := map[csi.ControllerServiceCapability_RPC_Type]bool{}
	for _, c := range resp.GetCapabilities() {
		got[c.GetRpc().GetType()] = true
	}
	for _, want := range []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
		csi.ControllerServiceCapability_RPC_MODIFY_VOLUME,
	} {
		if !got[want] {
			t.Errorf("missing capability %s", want)
		}
	}
}

func TestClaimOwner(t *testing.T) {
	uid, gid, err := claimOwner(map[string]string{AnnotationUID: "1000"})
	if err != nil || uid != 1000 || gid != 1000 {
		t.Fatalf("gid must default to the uid: %d, %d, %v", uid, gid, err)
	}
	uid, gid, err = claimOwner(map[string]string{AnnotationUID: "0", AnnotationGID: "33"})
	if err != nil || uid != 0 || gid != 33 {
		t.Fatalf("explicit root uid and gid: %d, %d, %v", uid, gid, err)
	}
}

func TestClaimNamespace_OnlyNamespaceNames(t *testing.T) {
	for value, want := range map[string]string{
		"team-a":   "team-a",
		"":         "",
		"_default": "", // would read as the cluster-wide identity's tenant
		"a,b":      "",
		"Team-A":   "",
		"-team":    "",
	} {
		if got := claimNamespace(map[string]string{volumeContextNamespace: value}); got != want {
			t.Errorf("claimNamespace(%q) = %q, want %q", value, got, want)
		}
	}
}

func TestIsSupportedCapability_AccessModes(t *testing.T) {
	mount := &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}}
	for mode, want := range map[csi.VolumeCapability_AccessMode_Mode]bool{
		csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER:        true,
		csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER: true, // ReadWriteOncePod
		csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER:  true,
		csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER:   true,
		csi.VolumeCapability_AccessMode_UNKNOWN:                   false,
	} {
		am := &csi.VolumeCapability_AccessMode{Mode: mode}
		got := isSupportedCapability(&csi.VolumeCapability{AccessType: mount, AccessMode: am})
		if got != want {
			t.Errorf("mode %v supported = %v, want %v", mode, got, want)
		}
	}
	block := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER},
	}
	if isSupportedCapability(block) {
		t.Error("block volume accepted")
	}
}

// A claim of a tenant class (provisioner-secret-name) whose request carries empty secrets is
// refused, never created with the driver's identity; a plain class, or secrets, go through.
func TestCreateVolume_TenantClassWithoutSecrets(t *testing.T) {
	f := newFakeRetyc(t)
	class := "tenant"
	pvc := claim(map[string]string{AnnotationUID: "1000"})
	pvc.Spec.StorageClassName = &class
	s := f.controller(pvc)
	ctx := context.Background()
	mkClass := func(params map[string]string) {
		t.Helper()
		sc := &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: class}, Provisioner: DriverName, Parameters: params}
		if _, err := s.Kube.StorageV1().StorageClasses().Create(ctx, sc, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	// Class not found: nothing to check.
	if _, err := s.CreateVolume(ctx, createRequest()); err != nil {
		t.Fatalf("class not found: %v", err)
	}

	mkClass(map[string]string{providerSecretParam: "creds"})
	before := len(f.calls())
	for _, secrets := range []map[string]string{nil, {}} {
		req := createRequest()
		req.Secrets = secrets
		_, err := s.CreateVolume(ctx, req)
		wantCode(t, err, codes.FailedPrecondition)
		if !strings.Contains(err.Error(), "tenant class") {
			t.Fatalf("error = %v", err)
		}
	}
	if n := len(f.calls()); n != before {
		t.Fatalf("the API was called %d times for a refused request", n-before)
	}

	// With the tenant's secrets: accepted.
	req := createRequest()
	req.Secrets = f.secrets("tenant-key")
	if _, err := s.CreateVolume(ctx, req); err != nil {
		t.Fatalf("with secrets: %v", err)
	}
}

// ValidateVolumeCapabilities: capabilities are required, and a volume whose storage space does
// not exist is NotFound, as CSI requires.
func TestValidateVolumeCapabilities(t *testing.T) {
	f := newFakeRetyc(t)
	f.space("default", api.Dataroom{ID: "dr-1", Title: "pvc-1"})
	s := f.controller()
	caps := createRequest().GetVolumeCapabilities()

	resp, err := s.ValidateVolumeCapabilities(context.Background(), &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: "dr-1", VolumeCapabilities: caps,
	})
	if err != nil || resp.GetConfirmed() == nil {
		t.Fatalf("existing volume = %+v, %v; want confirmed", resp, err)
	}

	block := []*csi.VolumeCapability{{
		AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
		AccessMode: caps[0].GetAccessMode(),
	}}
	resp, err = s.ValidateVolumeCapabilities(context.Background(), &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: "dr-1", VolumeCapabilities: block,
	})
	if err != nil || resp.GetConfirmed() != nil || resp.GetMessage() == "" {
		t.Fatalf("block capability = %+v, %v; want not confirmed", resp, err)
	}

	_, err = s.ValidateVolumeCapabilities(context.Background(), &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: "dr-1",
	})
	wantCode(t, err, codes.InvalidArgument)

	_, err = s.ValidateVolumeCapabilities(context.Background(), &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: "dr-gone", VolumeCapabilities: caps,
	})
	wantCode(t, err, codes.NotFound)
}
