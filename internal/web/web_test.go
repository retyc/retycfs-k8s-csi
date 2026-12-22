package web

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/retyc/retyc-cli/core/api"

	"github.com/retyc/retycfs-k8s-csi/internal/driver"
	"github.com/retyc/retycfs-k8s-csi/internal/enroller"
	"github.com/retyc/retycfs-k8s-csi/internal/identity"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient/retyctest"
)

const driverNS = "retycfs-system"

// env is a web server over a fake Retyc API and fake Kubernetes clients, with two ready
// identities: the cluster-wide one and that of namespace team-a.
type env struct {
	srv             *retyctest.Server
	cluster, tenant *retyctest.Identity
	s               *Server
	kube            *fake.Clientset
	h               http.Handler
}

func secret(name string, files map[string][]byte) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: driverNS}, Data: files}
}

func retycIdentity(ns string, spec, status map[string]any) *unstructured.Unstructured {
	gv := identity.RetycIdentityGVR.GroupVersion().String()

	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": gv, "kind": enroller.Kind,
		"metadata": map[string]any{"name": enroller.ObjectName, "namespace": ns},
		"spec":     spec, "status": status,
	}}
}

func snapshotContent(name, handle string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshotContent",
		"metadata": map[string]any{"name": name},
		"spec":     map[string]any{"driver": driver.DriverName},
		"status":   map[string]any{"snapshotHandle": handle},
	}}
}

// pendingContent is a VolumeSnapshotContent being cut: no handle yet.
func pendingContent(name, snapshotUID, source string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshotContent",
		"metadata": map[string]any{"name": name},
		"spec": map[string]any{
			"driver": driver.DriverName, "source": map[string]any{"volumeHandle": source},
			"volumeSnapshotRef": map[string]any{"uid": snapshotUID},
		},
	}}
}

func pv(name, driverName, handle string, claim *corev1.ObjectReference) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{Driver: driverName, VolumeHandle: handle},
			},
			ClaimRef: claim, StorageClassName: "retycfs", PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
}

func newEnv(t *testing.T, kubeObjs []runtime.Object, dynObjs ...runtime.Object) *env {
	t.Helper()
	srv := retyctest.New(t)
	v := &env{srv: srv, cluster: srv.NewIdentity(t, "cluster-m"), tenant: srv.NewIdentity(t, "tenant-m")}
	kubeObjs = append(kubeObjs,
		secret(enroller.ClusterSecretName, v.cluster.Creds.Files),
		secret(enroller.TenantSecretPrefix+"team-a", v.tenant.Creds.Files),
		secret("retycfs-mount-abc", map[string][]byte{"x": []byte("y")}),
	)
	v.kube = fake.NewClientset(kubeObjs...)
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		identity.RetycIdentityGVR: "RetycIdentityList", snapshotContentGVR: "VolumeSnapshotContentList",
	}, dynObjs...)
	retyc, err := retycclient.New(retycclient.Options{
		BaseURL: srv.URL(), Transport: srv.Client(), UserAgent: retycclient.UserAgent("test"), RetryMaxAttempts: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	v.s = &Server{
		Kube: v.kube, Dynamic: dyn, Retyc: retyc, Namespace: driverNS, IdentityDir: t.TempDir(),
		AllowedHosts: []string{"example.com", "*.example.com"},
	}
	v.h = v.s.Handler()

	return v
}

// do sends a request; a mutating one carries the headers of the interface's own page.
func (v *env) do(t *testing.T, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if method != http.MethodGet {
		req.Header.Set(headerCSRF, "1")
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	v.h.ServeHTTP(rec, req)

	return rec
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decoding %q: %v", rec.Body.String(), err)
	}

	return out
}

func wantStatus(t *testing.T, rec *httptest.ResponseRecorder, status int) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status = %d, want %d: %s", rec.Code, status, rec.Body.String())
	}
}

func TestStaticAndHeaders(t *testing.T) {
	v := newEnv(t, nil)
	rec := v.do(t, http.MethodGet, "/", "")
	wantStatus(t, rec, http.StatusOK)
	if !strings.Contains(rec.Header().Get("Content-Type"), "text/html") {
		t.Errorf("Content-Type = %q", rec.Header().Get("Content-Type"))
	}
	for h, want := range map[string]string{
		"Content-Security-Policy": contentSecurityPolicy, "X-Content-Type-Options": "nosniff",
		"Referrer-Policy": "no-referrer",
	} {
		if got := rec.Header().Get(h); got != want {
			t.Errorf("%s = %q, want %q", h, got, want)
		}
	}
	for _, path := range []string{"/healthz", "/readyz"} {
		wantStatus(t, v.do(t, http.MethodGet, path, ""), http.StatusOK)
	}
	rec = v.do(t, http.MethodGet, "/api/nope", "")
	wantStatus(t, rec, http.StatusNotFound)
	if decode[map[string]string](t, rec)["error"] == "" {
		t.Error("no error in a 404 of the API")
	}

	rec = v.do(t, http.MethodGet, "/api/info", "")
	wantStatus(t, rec, http.StatusOK)
	info := decode[map[string]any](t, rec)
	if info["driver"] != driver.DriverName || info["snapshots"] != false || info["version"] != driver.DriverVersion {
		t.Errorf("info = %v", info)
	}
}

func TestIdentities(t *testing.T) {
	pendingFiles := map[string][]byte{identity.ClientKeyFile: []byte("k"), identity.AgeKeyFile: []byte("a")}
	v := newEnv(t, []runtime.Object{secret(enroller.TenantSecretPrefix+"team-b", pendingFiles)},
		retycIdentity("team-b", map[string]any{"organizationID": "org-b"}, map[string]any{
			"phase": enroller.PhasePending, "fingerprint": "AB:CD", "approvalURI": "https://app/approve",
			"expiresAt": "2030-01-01T00:00:00Z",
		}),
		retycIdentity("team-c", nil, map[string]any{"phase": enroller.PhaseDenied, "message": "denied by admin"}),
		retycIdentity("team-d", nil, map[string]any{"phase": enroller.PhaseApproved}),
		retycIdentity(driverNS, nil, map[string]any{"phase": enroller.PhaseApproved}),
		// Enrolled again while its previous Secret still works: ready, as the actions see it.
		retycIdentity("team-a", nil, map[string]any{"phase": enroller.PhasePending}),
	)
	v.srv.SetQuota("cluster-m", api.UserQuota{UsedStorage: 10, MaxStorage: 100})
	rec := v.do(t, http.MethodGet, "/api/identities", "")
	wantStatus(t, rec, http.StatusOK)
	// No key ever leaves the server.
	for _, id := range []*retyctest.Identity{v.cluster, v.tenant} {
		for _, f := range []string{identity.ClientKeyFile, identity.AgeKeyFile} {
			if strings.Contains(rec.Body.String(), strings.TrimSpace(string(id.Creds.Files[f]))) {
				t.Fatalf("the response holds %s", f)
			}
		}
	}
	list := decode[[]identityJSON](t, rec)
	byID := map[string]identityJSON{}
	var order []string
	for _, i := range list {
		byID[i.ID] = i
		order = append(order, i.ID)
	}
	if want := "cluster tenant:team-a tenant:team-b tenant:team-c tenant:team-d"; strings.Join(order, " ") != want {
		t.Fatalf("identities = %v, want %s", order, want)
	}
	c := byID["cluster"]
	if c.Kind != "cluster" || c.State != stateReady || c.Secret != enroller.ClusterSecretName ||
		c.OrganizationID != retyctest.OrganizationID || c.Quota == nil || *c.Quota != (quotaJSON{Used: 10, Total: 100}) ||
		c.MachineID != v.cluster.MachineID {
		t.Errorf("cluster = %+v", c)
	}
	if a := byID["tenant:team-a"]; a.Kind != "tenant" || a.Namespace != "team-a" || a.State != stateReady ||
		a.Secret != "retycfs-identity-team-a" || a.Quota == nil || a.Phase != enroller.PhasePending ||
		!strings.Contains(a.Message, "Pending") {
		t.Errorf("team-a = %+v", a)
	}
	if b := byID["tenant:team-b"]; b.State != statePending || b.Fingerprint != "AB:CD" || b.OrganizationID != "org-b" ||
		b.ApprovalURI != "https://app/approve" || b.ExpiresAt != "2030-01-01T00:00:00Z" || b.Quota != nil {
		t.Errorf("team-b = %+v", b)
	}
	if c := byID["tenant:team-c"]; c.State != stateError || c.Message != "denied by admin" {
		t.Errorf("team-c = %+v", c)
	}
	if d := byID["tenant:team-d"]; d.State != stateMissing {
		t.Errorf("team-d = %+v", d)
	}

	// A refused machine reports its error, the others are answered.
	v.srv.Refuse("tenant-m", true)
	list = decode[[]identityJSON](t, v.do(t, http.MethodGet, "/api/identities", ""))
	if list[1].Error == "" || list[1].Quota != nil || list[0].Error != "" {
		t.Errorf("identities = %+v", list[:2])
	}
}

func TestVolumes(t *testing.T) {
	v := newEnv(t, nil)
	used := v.srv.AddSpace(t, "cluster-m",
		api.Dataroom{Title: "pvc-1", StorageCapacity: ptr(int64(1 << 30)), StorageUsed: 42})
	orphan := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-2"})
	tenantSpace := v.srv.AddSpace(t, "tenant-m", api.Dataroom{Title: "pvc-3"})
	for _, p := range []*corev1.PersistentVolume{
		pv("pv-1", driver.DriverName, used.ID, &corev1.ObjectReference{Namespace: "team-a", Name: "data"}),
		pv("pv-other", "other.csi", orphan.ID, nil),
		pv("pv-3", driver.DriverName, tenantSpace.ID, nil),
	} {
		if _, err := v.kube.CoreV1().PersistentVolumes().Create(context.Background(), p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	rec := v.do(t, http.MethodGet, "/api/volumes", "")
	wantStatus(t, rec, http.StatusOK)
	res := decode[volumesJSON](t, rec)
	if len(res.Volumes) != 3 || len(res.Errors) != 0 {
		t.Fatalf("volumes = %+v", res)
	}
	got := res.Volumes[0]
	if got.Identity != "cluster" || got.SpaceID != used.ID || got.Name != "pvc-1" || got.Capacity != 1<<30 ||
		got.Used != 42 || got.Orphan || got.PV == nil || got.PV.Name != "pv-1" || got.PV.Phase != "Bound" ||
		got.PV.ReclaimPolicy != "Delete" || got.PV.StorageClass != "retycfs" || got.PVC == nil ||
		*got.PVC != (pvcJSON{Namespace: "team-a", Name: "data"}) || got.CreatedAt == "" || got.Role != "owner" {
		t.Errorf("used volume = %+v", got)
	}
	// A PV of another driver does not use the space.
	if o := res.Volumes[1]; o.SpaceID != orphan.ID || !o.Orphan || o.PV != nil || o.PVC != nil || o.Capacity != 0 {
		t.Errorf("orphan volume = %+v", o)
	}
	if tv := res.Volumes[2]; tv.Identity != "tenant:team-a" || tv.Orphan || tv.PVC != nil {
		t.Errorf("tenant volume = %+v", tv)
	}

	res = decode[volumesJSON](t, v.do(t, http.MethodGet, "/api/volumes?identity=tenant:team-a", ""))
	if len(res.Volumes) != 1 || res.Volumes[0].SpaceID != tenantSpace.ID {
		t.Errorf("filtered volumes = %+v", res)
	}
	wantStatus(t, v.do(t, http.MethodGet, "/api/volumes?identity=tenant:nope", ""), http.StatusNotFound)

	// An identity that fails is reported, the others answered.
	v.srv.Refuse("tenant-m", true)
	res = decode[volumesJSON](t, v.do(t, http.MethodGet, "/api/volumes", ""))
	if len(res.Volumes) != 2 || len(res.Errors) != 1 || res.Errors[0].Identity != "tenant:team-a" {
		t.Errorf("volumes = %+v", res)
	}
}

func TestGuard(t *testing.T) {
	v := newEnv(t, nil)
	sp := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-1"})
	target := "/api/identities/cluster/spaces/" + sp.ID + "?confirm=" + sp.ID
	const self = "https://admin.example.com"
	send := func(method, target string, headers map[string]string) int {
		req := httptest.NewRequest(method, target, strings.NewReader(`{}`))
		req.Host = "admin.example.com"
		for k, val := range headers {
			req.Header.Set(k, val)
		}
		rec := httptest.NewRecorder()
		v.h.ServeHTTP(rec, req)

		return rec.Code
	}
	members := "/api/identities/cluster/spaces/" + sp.ID + "/members"
	for name, c := range map[string]struct {
		method, target string
		headers        map[string]string
	}{
		"no header":         {http.MethodDelete, target, nil},
		"header not 1":      {http.MethodDelete, target, map[string]string{headerCSRF: "true"}},
		"post not json":     {http.MethodPost, members, map[string]string{headerCSRF: "1", "Content-Type": "text/plain"}},
		"post no type":      {http.MethodPost, members, map[string]string{headerCSRF: "1"}},
		"cross origin":      {http.MethodDelete, target, map[string]string{headerCSRF: "1", "Origin": "https://x.example"}},
		"bad origin":        {http.MethodDelete, target, map[string]string{headerCSRF: "1", "Origin": "::"}},
		"origin other port": {http.MethodDelete, target, map[string]string{headerCSRF: "1", "Origin": self + ":8443"}},
	} {
		if code := send(c.method, c.target, c.headers); code != http.StatusForbidden {
			t.Errorf("%s: status = %d, want 403", name, code)
		}
	}
	if _, _, _, ok := v.srv.Space(sp.ID); !ok {
		t.Fatal("a refused request deleted the space")
	}
	if code := send(http.MethodDelete, target, map[string]string{headerCSRF: "1", "Origin": self}); code !=
		http.StatusNoContent {
		t.Fatalf("same origin: status = %d", code)
	}
}

func TestDeleteSpace(t *testing.T) {
	v := newEnv(t, nil)
	used := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-1"})
	orphan := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-2"})
	if _, err := v.kube.CoreV1().PersistentVolumes().Create(context.Background(),
		pv("pv-1", driver.DriverName, used.ID, nil), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	path := func(id, space string) string { return "/api/identities/" + id + "/spaces/" + space }

	wantStatus(t, v.do(t, http.MethodDelete, path("cluster", orphan.ID), ""), http.StatusBadRequest)
	wantStatus(t, v.do(t, http.MethodDelete, path("cluster", orphan.ID)+"?confirm="+used.ID, ""), http.StatusBadRequest)
	wantStatus(t, v.do(t, http.MethodDelete, path("cluster", used.ID)+"?confirm="+used.ID, ""), http.StatusConflict)
	wantStatus(t, v.do(t, http.MethodDelete, path("tenant:nope", orphan.ID)+"?confirm="+orphan.ID, ""),
		http.StatusNotFound)
	wantStatus(t, v.do(t, http.MethodDelete, path("tenant:"+driverNS, orphan.ID)+"?confirm="+orphan.ID, ""),
		http.StatusNotFound)
	wantStatus(t, v.do(t, http.MethodDelete, path("bogus", orphan.ID)+"?confirm="+orphan.ID, ""), http.StatusNotFound)
	if _, _, _, ok := v.srv.Space(used.ID); !ok {
		t.Fatal("the used space was deleted")
	}

	wantStatus(t, v.do(t, http.MethodDelete, path("cluster", orphan.ID)+"?confirm="+orphan.ID, ""), http.StatusNoContent)
	if _, _, _, ok := v.srv.Space(orphan.ID); ok {
		t.Fatal("the orphan space is still there")
	}
	// The API deletes asynchronously: the core library hides the space until it is purged.
	wantStatus(t, v.do(t, http.MethodDelete, path("cluster", orphan.ID)+"?confirm="+orphan.ID, ""), http.StatusNotFound)
	v.srv.PurgeDeleted()
	wantStatus(t, v.do(t, http.MethodDelete, path("cluster", orphan.ID)+"?confirm="+orphan.ID, ""), http.StatusNotFound)
}

func TestIdentityNotReady(t *testing.T) {
	pending := map[string][]byte{identity.ClientKeyFile: []byte("k"), identity.AgeKeyFile: []byte("a")}
	v := newEnv(t, []runtime.Object{secret(enroller.TenantSecretPrefix+"team-b", pending)})
	wantStatus(t, v.do(t, http.MethodGet, "/api/identities/tenant:team-b/spaces/dr-1/members", ""), http.StatusConflict)
	res := decode[volumesJSON](t, v.do(t, http.MethodGet, "/api/volumes?identity=tenant:team-b", ""))
	if len(res.Volumes) != 0 || len(res.Errors) != 1 {
		t.Errorf("volumes = %+v", res)
	}
}

func TestMembers(t *testing.T) {
	v := newEnv(t, nil)
	sp := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-1"})
	base := "/api/identities/cluster/spaces/" + sp.ID + "/members"

	for _, body := range []string{
		`{"email":"alice@acme.fr","role":"owner"}`, `{"email":"alice@acme.fr","role":""}`,
		`{"email":"not an email","role":"viewer"}`, `{"email":"Alice <alice@acme.fr>","role":"viewer"}`,
		`{"email":"alice@acme.fr","role":"viewer","extra":1}`, `nope`,
	} {
		wantStatus(t, v.do(t, http.MethodPost, base, body), http.StatusBadRequest)
	}
	rec := v.do(t, http.MethodPost, base, `{"email":"alice@acme.fr","role":"editor"}`)
	wantStatus(t, rec, http.StatusCreated)
	if m := decode[memberJSON](t, rec); m != (memberJSON{UserID: "user-alice@acme.fr", Email: "alice@acme.fr",
		Role: "editor"}) {
		t.Errorf("added = %+v", m)
	}

	members := decode[[]memberJSON](t, v.do(t, http.MethodGet, base, ""))
	if len(members) != 2 || members[0].Role != "owner" || members[0].UserID != v.cluster.MachineID ||
		members[1].Email != "alice@acme.fr" {
		t.Fatalf("members = %+v", members)
	}

	wantStatus(t, v.do(t, http.MethodDelete, base+"/"+v.cluster.MachineID, ""), http.StatusConflict)
	wantStatus(t, v.do(t, http.MethodDelete, base+"/user-nobody", ""), http.StatusNotFound)
	wantStatus(t, v.do(t, http.MethodDelete, base+"/user-alice@acme.fr", ""), http.StatusNoContent)
	if _, left, _, _ := v.srv.Space(sp.ID); len(left) != 0 {
		t.Errorf("members left = %+v", left)
	}
	wantStatus(t, v.do(t, http.MethodGet, "/api/identities/cluster/spaces/dr-missing/members", ""), http.StatusNotFound)

	v.srv.Fail(retyctest.RouteListMembers, retyctest.Response{Status: 503, Detail: "down"})
	wantStatus(t, v.do(t, http.MethodGet, base, ""), http.StatusBadGateway)
}

func TestSnapshots(t *testing.T) {
	v := newEnv(t, nil)
	sp := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-1"})
	base := "/api/identities/cluster/spaces/" + sp.ID + "/snapshots"
	wantStatus(t, v.do(t, http.MethodGet, base, ""), http.StatusNotFound)
	wantStatus(t, v.do(t, http.MethodDelete, "/api/identities/cluster/snapshots/x?confirm=x", ""), http.StatusNotFound)

	retyc := v.s.Retyc.WithIdentity(v.cluster.Creds)
	kept, err := retyc.CreateSnapshot(context.Background(), sp.ID, "snapcontent-1")
	if err != nil {
		t.Fatal(err)
	}
	loose, err := retyc.CreateSnapshot(context.Background(), sp.ID, "snapcontent-2")
	if err != nil {
		t.Fatal(err)
	}
	// A tenant's handle names its Secret before the Retyc ID.
	v = &env{srv: v.srv, cluster: v.cluster, kube: v.kube, s: v.s}
	v.s.Dynamic = dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{snapshotContentGVR: "VolumeSnapshotContentList"},
		snapshotContent("snapcontent-1", driverNS+"/retycfs-identity-team-a/"+kept.ID))
	v.s.Snapshots = true
	v.h = v.s.Handler()

	rec := v.do(t, http.MethodGet, base, "")
	wantStatus(t, rec, http.StatusOK)
	snaps := decode[[]snapshotJSON](t, rec)
	if len(snaps) != 2 {
		t.Fatalf("snapshots = %+v", snaps)
	}
	for _, s := range snaps {
		switch s.SnapshotID {
		case kept.ID:
			if s.Orphan || s.VolumeSnapshotContent != "snapcontent-1" || s.State != snapshotReady || s.CreatedAt == "" {
				t.Errorf("kept = %+v", s)
			}
		case loose.ID:
			if !s.Orphan || s.VolumeSnapshotContent != "" {
				t.Errorf("loose = %+v", s)
			}
		}
	}

	del := func(id, confirm string) *httptest.ResponseRecorder {
		return v.do(t, http.MethodDelete, "/api/identities/cluster/snapshots/"+id+"?confirm="+confirm, "")
	}
	wantStatus(t, del(loose.ID, ""), http.StatusBadRequest)
	wantStatus(t, del(kept.ID, kept.ID), http.StatusConflict)
	// The space holds a snapshot a content uses: deleting it would delete the snapshot.
	wantStatus(t, v.do(t, http.MethodDelete, "/api/identities/cluster/spaces/"+sp.ID+"?confirm="+sp.ID, ""),
		http.StatusConflict)
	wantStatus(t, del(loose.ID, loose.ID), http.StatusNoContent)
	snaps = decode[[]snapshotJSON](t, v.do(t, http.MethodGet, base, ""))
	if len(snaps) != 1 || snaps[0].SnapshotID != kept.ID {
		t.Errorf("snapshots left = %+v", snaps)
	}
}

// Without the CRD of the VolumeSnapshotContents, no snapshot is used.
func TestSnapshotsWithoutCRD(t *testing.T) {
	v := newEnv(t, nil)
	v.s.Snapshots = true
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{snapshotContentGVR: "VolumeSnapshotContentList"})
	dyn.PrependReactor("list", "volumesnapshotcontents", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(snapshotContentGVR.GroupResource(), "")
	})
	v.s.Dynamic = dyn
	v.h = v.s.Handler()
	sp := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-1"})
	if _, err := v.s.Retyc.WithIdentity(v.cluster.Creds).CreateSnapshot(context.Background(), sp.ID, "s"); err != nil {
		t.Fatal(err)
	}
	rec := v.do(t, http.MethodGet, "/api/identities/cluster/spaces/"+sp.ID+"/snapshots", "")
	wantStatus(t, rec, http.StatusOK)
	if snaps := decode[[]snapshotJSON](t, rec); len(snaps) != 1 || !snaps[0].Orphan {
		t.Errorf("snapshots = %+v", snaps)
	}
}

// The cluster-wide identity is read from the identity directory when its Secret is absent.
func TestClusterIdentityFromDir(t *testing.T) {
	v := newEnv(t, nil)
	if err := v.kube.CoreV1().Secrets(driverNS).Delete(context.Background(), enroller.ClusterSecretName,
		metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	for name, data := range v.cluster.Creds.Files {
		writeFile(t, v.s.IdentityDir+"/"+name, data)
	}
	list := decode[[]identityJSON](t, v.do(t, http.MethodGet, "/api/identities", ""))
	if len(list) != 2 || list[0].ID != "cluster" || list[0].State != stateReady || list[0].Secret != "" {
		t.Fatalf("identities = %+v", list)
	}
	wantStatus(t, v.do(t, http.MethodGet, "/api/volumes?identity=cluster", ""), http.StatusOK)
	sp := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-1"})
	wantStatus(t, v.do(t, http.MethodGet, "/api/identities/cluster/spaces/"+sp.ID+"/members", ""), http.StatusOK)
}

func TestRetycStatus(t *testing.T) {
	for _, c := range []struct {
		err  error
		want int
	}{
		{&retycclient.Error{Kind: retycclient.KindNotFound}, http.StatusNotFound},
		{&retycclient.Error{Kind: retycclient.KindInvalid}, http.StatusBadRequest},
		{&retycclient.Error{Kind: retycclient.KindForbidden}, http.StatusForbidden},
		{&retycclient.Error{Kind: retycclient.KindConflict}, http.StatusConflict},
		{&retycclient.Error{Kind: retycclient.KindAPIError, Status: 500}, http.StatusBadGateway},
	} {
		if got := retycStatus(c.err); got != c.want {
			t.Errorf("retycStatus(%s) = %d, want %d", c.err.(*retycclient.Error).Kind, got, c.want)
		}
	}
}

func ptr[T any](v T) *T { return &v }

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestHostGuard(t *testing.T) {
	v := newEnv(t, nil)
	send := func(host, target string, headers map[string]string) int {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		req.Host = host
		for k, val := range headers {
			req.Header.Set(k, val)
		}
		rec := httptest.NewRecorder()
		v.h.ServeHTTP(rec, req)

		return rec.Code
	}
	for _, c := range []struct {
		host, target string
		headers      map[string]string
		want         int
	}{
		{"example.com", "/api/info", nil, http.StatusOK},
		{"EXAMPLE.com:8443", "/", nil, http.StatusOK},
		{"admin.example.com", "/api/info", nil, http.StatusOK},
		{"example.com.", "/api/info", nil, http.StatusOK},
		// DNS rebinding: a page of another name that resolves to the interface.
		{"evil.test:8080", "/api/info", nil, http.StatusForbidden},
		{"evil.test", "/", nil, http.StatusForbidden},
		{"notexample.com", "/api/info", nil, http.StatusForbidden},
		// kubelet's probes, on the pod's IP.
		{"10.0.0.7:8080", "/healthz", nil, http.StatusOK},
		{"10.0.0.7:8080", "/readyz", nil, http.StatusOK},
		{"example.com", "/api/info", map[string]string{"Sec-Fetch-Site": "cross-site"}, http.StatusForbidden},
		{"example.com", "/api/info", map[string]string{"Sec-Fetch-Site": "same-site"}, http.StatusForbidden},
		{"example.com", "/api/info", map[string]string{"Sec-Fetch-Site": "same-origin"}, http.StatusOK},
		// A cross-site link to the page itself is fine: only the API is guarded.
		{"example.com", "/", map[string]string{"Sec-Fetch-Site": "cross-site"}, http.StatusOK},
	} {
		if code := send(c.host, c.target, c.headers); code != c.want {
			t.Errorf("%s %s %v: status = %d, want %d", c.host, c.target, c.headers, code, c.want)
		}
	}

	for _, c := range []struct {
		allowed []string
		host    string
		want    bool
	}{
		{DefaultAllowedHosts, "localhost:8080", true},
		{DefaultAllowedHosts, "127.0.0.1:8080", true},
		{DefaultAllowedHosts, "[::1]:8080", true},
		{DefaultAllowedHosts, "attacker.test:8080", false},
		{[]string{"*"}, "anything", true},
		{[]string{"*.example.com"}, "example.com", false},
		{[]string{"*.example.com"}, "a.b.example.com", true},
		{nil, "localhost", false},
	} {
		if got := hostAllowed(c.allowed, c.host); got != c.want {
			t.Errorf("hostAllowed(%v, %q) = %t, want %t", c.allowed, c.host, got, c.want)
		}
	}
}

// A space is an orphan only when the identity owns it, no PV uses it and none is about to.
func TestOrphanRules(t *testing.T) {
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "data", Namespace: "team-a", UID: "0d5c7a1e-uid",
	}}
	v := newEnv(t, []runtime.Object{claim})
	orphan := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-orphan"})
	provisioning := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-0d5c7a1e-uid"})
	restoring := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-restored"})
	v.srv.SetSpaceRestoreStatus(t, restoring.ID, api.RestoreStatusRestoring)
	shared := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "shared", Role: "admin"})
	// The API deletes asynchronously, and the core library hides the space until it is purged.
	deleting := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-gone", Status: "deleted"})
	// A static PV whose handle was typed in another case.
	upper := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "static"})
	if _, err := v.kube.CoreV1().PersistentVolumes().Create(context.Background(),
		pv("pv-static", driver.DriverName, strings.ToUpper(upper.ID), nil), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	res := decode[volumesJSON](t, v.do(t, http.MethodGet, "/api/volumes?identity=cluster", ""))
	got := map[string]volumeJSON{}
	for _, vol := range res.Volumes {
		got[vol.SpaceID] = vol
	}
	if vol := got[orphan.ID]; !vol.Orphan || vol.Provisioning != "" {
		t.Errorf("orphan = %+v", vol)
	}
	if vol := got[provisioning.ID]; vol.Orphan || !strings.Contains(vol.Provisioning, "team-a/data") {
		t.Errorf("provisioning = %+v", vol)
	}
	if vol := got[restoring.ID]; vol.Orphan || vol.Provisioning == "" {
		t.Errorf("restoring = %+v", vol)
	}
	if vol := got[shared.ID]; vol.Orphan || vol.Role != "admin" {
		t.Errorf("shared = %+v", vol)
	}
	if vol, ok := got[deleting.ID]; ok {
		t.Errorf("deleting = %+v", vol)
	}
	wantStatus(t, v.do(t, http.MethodGet, "/api/identities/cluster/spaces/"+deleting.ID+"/members", ""),
		http.StatusNotFound)
	if vol := got[upper.ID]; vol.Orphan || vol.PV == nil || vol.PV.Name != "pv-static" {
		t.Errorf("static = %+v", vol)
	}

	del := func(id string) *httptest.ResponseRecorder {
		return v.do(t, http.MethodDelete, "/api/identities/cluster/spaces/"+id+"?confirm="+id, "")
	}
	for _, id := range []string{provisioning.ID, restoring.ID, shared.ID, upper.ID} {
		wantStatus(t, del(id), http.StatusConflict)
	}
	wantStatus(t, del(deleting.ID), http.StatusNotFound)
	// IDs are acted on as the identity's listing spells them.
	wantStatus(t, del(strings.ToUpper(orphan.ID)), http.StatusNotFound)
	wantStatus(t, del("dr-unknown"), http.StatusNotFound)
	wantStatus(t, del(orphan.ID), http.StatusNoContent)
}

// IDs from the URL go into the Retyc API's paths and into the audit log: plain IDs only.
func TestPathIDs(t *testing.T) {
	v := newEnv(t, nil)
	sp := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-1"})
	for _, target := range []string{
		"/api/identities/cluster/spaces/%2e%2e/members",
		"/api/identities/cluster/spaces/a%0Ab/members",
		"/api/identities/cluster/spaces/" + sp.ID + "/members/%2e%2e",
		"/api/identities/cluster/spaces/a%20b/members",
		"/api/identities/cluster/spaces/a%2Fb/members",
	} {
		method := http.MethodGet
		if strings.Count(target, "/") == 7 {
			method = http.MethodDelete
		}
		wantStatus(t, v.do(t, method, target, ""), http.StatusBadRequest)
	}
	wantStatus(t, v.do(t, http.MethodGet, "/api/identities/cluster/spaces/dr-unknown/members", ""), http.StatusNotFound)
}

// A content being cut has no handle yet: its snapshot, and the other snapshots of its source
// space, are not deleted under it.
func TestSnapshotsBeingCut(t *testing.T) {
	v := newEnv(t, nil)
	sp := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-1"})
	other := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-2"})
	retyc := v.s.Retyc.WithIdentity(v.cluster.Creds)
	cut, err := retyc.CreateSnapshot(context.Background(), other.ID, snapshotNamePrefix+"vs-uid")
	if err != nil {
		t.Fatal(err)
	}
	older, err := retyc.CreateSnapshot(context.Background(), sp.ID, "older")
	if err != nil {
		t.Fatal(err)
	}
	loose, err := retyc.CreateSnapshot(context.Background(), other.ID, "loose")
	if err != nil {
		t.Fatal(err)
	}
	// A content whose cut failed holds only the snapshot it may still cut, not its whole space.
	third := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-3"})
	freed, err := retyc.CreateSnapshot(context.Background(), third.ID, "freed")
	if err != nil {
		t.Fatal(err)
	}
	retried, err := retyc.CreateSnapshot(context.Background(), third.ID, snapshotNamePrefix+"vs-failed")
	if err != nil {
		t.Fatal(err)
	}
	failed := pendingContent("snapcontent-c", "vs-failed", third.ID)
	failed.Object["status"] = map[string]any{"error": map[string]any{"message": "snapshots limit reached"}}
	v.s.Dynamic = dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{snapshotContentGVR: "VolumeSnapshotContentList"},
		pendingContent("snapcontent-a", "vs-uid", "not-this-space"),
		pendingContent("snapcontent-b", "vs-other", strings.ToUpper(sp.ID)), failed)
	v.s.Snapshots = true
	v.h = v.s.Handler()

	del := func(id string) *httptest.ResponseRecorder {
		return v.do(t, http.MethodDelete, "/api/identities/cluster/snapshots/"+id+"?confirm="+id, "")
	}
	wantStatus(t, del(cut.ID), http.StatusConflict)   // by its CSI name
	wantStatus(t, del(older.ID), http.StatusConflict) // by its source space
	wantStatus(t, del(loose.ID), http.StatusNoContent)
	wantStatus(t, del(retried.ID), http.StatusConflict)
	wantStatus(t, del(freed.ID), http.StatusNoContent)
	snaps := decode[[]snapshotJSON](t, v.do(t, http.MethodGet, "/api/identities/cluster/spaces/"+sp.ID+"/snapshots", ""))
	if len(snaps) != 1 || snaps[0].Orphan || snaps[0].VolumeSnapshotContent != "snapcontent-b" {
		t.Errorf("snapshots = %+v", snaps)
	}
}

func TestCreateSnapshotAndListAll(t *testing.T) {
	v := newEnv(t, nil)
	sp := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-1"})
	tenantSp := v.srv.AddSpace(t, "tenant-m", api.Dataroom{Title: "pvc-t"})
	gone := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-gone", Status: "deleted"})
	create := "/api/identities/cluster/spaces/" + sp.ID + "/snapshots"
	wantStatus(t, v.do(t, http.MethodPost, create, `{"name":"before-upgrade"}`), http.StatusNotFound) // disabled
	wantStatus(t, v.do(t, http.MethodGet, "/api/snapshots", ""), http.StatusNotFound)

	v.s.Snapshots = true
	v.h = v.s.Handler()
	rec := v.do(t, http.MethodPost, create, `{"name":" before-upgrade "}`)
	wantStatus(t, rec, http.StatusCreated)
	if snap := decode[snapshotJSON](t, rec); snap.Name != "before-upgrade" || !snap.Orphan || snap.SnapshotID == "" {
		t.Errorf("created = %+v", snap)
	}
	for body, status := range map[string]int{
		`{"name":"before-upgrade"}`: http.StatusConflict, // taken in the space
		`{"name":""}`:               http.StatusBadRequest,
		`{"name":"a\nb"}`:           http.StatusBadRequest,
		`{"name":"snapshot-abc"}`:   http.StatusBadRequest, // the CSI snapshotter's
		`{"name":"x","extra":1}`:    http.StatusBadRequest,
		`{"name":"` + strings.Repeat("x", maxSnapshotName+1) + `"}`: http.StatusBadRequest,
	} {
		wantStatus(t, v.do(t, http.MethodPost, create, body), status)
	}
	wantStatus(t, v.do(t, http.MethodPost, "/api/identities/cluster/spaces/"+gone.ID+"/snapshots", `{"name":"x"}`),
		http.StatusNotFound)
	// Guarded like every mutation.
	req := httptest.NewRequest(http.MethodPost, create, strings.NewReader(`{"name":"csrf"}`))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	v.h.ServeHTTP(rec, req)
	wantStatus(t, rec, http.StatusForbidden)

	tenantRetyc := v.s.Retyc.WithIdentity(v.tenant.Creds)
	if _, err := tenantRetyc.CreateSnapshot(context.Background(), tenantSp.ID, "t1"); err != nil {
		t.Fatal(err)
	}
	all := decode[allSnapshotsJSON](t, v.do(t, http.MethodGet, "/api/snapshots", ""))
	if len(all.Snapshots) != 2 || len(all.Errors) != 0 {
		t.Fatalf("all snapshots = %+v", all)
	}
	got := map[string]spaceSnapshotJSON{}
	for _, s := range all.Snapshots {
		got[s.Name] = s
	}
	if s := got["before-upgrade"]; s.Identity != "cluster" || s.SpaceID != sp.ID || s.SpaceName != "pvc-1" || !s.Orphan {
		t.Errorf("cluster snapshot = %+v", s)
	}
	if s := got["t1"]; s.Identity != "tenant:team-a" || s.SpaceName != "pvc-t" {
		t.Errorf("tenant snapshot = %+v", s)
	}
}

func TestInfoMachinesURL(t *testing.T) {
	v := newEnv(t, nil)
	// Unknown while the API fails, and asked again on the next call.
	v.srv.FailOnce(retyctest.RoutePublicConfig, retyctest.Response{Status: 503, Detail: "down"})
	if got := decode[map[string]any](t, v.do(t, http.MethodGet, "/api/info", ""))["machinesURL"]; got != "" {
		t.Errorf("machinesURL while the API fails = %v", got)
	}
	want := retyctest.WebURL + "dashboard/organization/machines"
	for range 2 {
		if got := decode[map[string]any](t, v.do(t, http.MethodGet, "/api/info", ""))["machinesURL"]; got != want {
			t.Errorf("machinesURL = %v, want %s", got, want)
		}
	}
	n := 0
	for _, r := range v.srv.Requests() {
		if r.Route == retyctest.RoutePublicConfig {
			n++
		}
	}
	if n != 2 {
		t.Errorf("public configuration asked %d times, want 2 (the failure, then once)", n)
	}
}

// A member mutation is carried through when the browser goes away in the middle: the member is not
// left without the space's key.
func TestMemberMutationOutlivesTheRequest(t *testing.T) {
	v := newEnv(t, nil)
	sp := v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: "pvc-1"})
	base := "/api/identities/cluster/spaces/" + sp.ID + "/members"
	v.srv.Delay(retyctest.RouteAddMember, 300*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	body := strings.NewReader(`{"email":"bob@acme.fr","role":"viewer"}`)
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, base, body)
	req.Header.Set(headerCSRF, "1")
	req.Header.Set("Content-Type", "application/json")
	v.h.ServeHTTP(httptest.NewRecorder(), req)
	if ctx.Err() == nil {
		t.Fatal("the request was not cancelled during the call")
	}
	members := decode[[]memberJSON](t, v.do(t, http.MethodGet, base, ""))
	if !slices.ContainsFunc(members, func(m memberJSON) bool { return m.Email == "bob@acme.fr" }) {
		t.Fatalf("members = %+v: the add was cut", members)
	}
	isRekey := func(r retyctest.Request) bool { return r.Route == retyctest.RouteRekey }
	if !slices.ContainsFunc(v.srv.Requests(), isRekey) {
		t.Error("the space was not rekeyed for the new member")
	}
}

// The snapshots tab bounds each call, not an identity's whole walk over its spaces.
func TestAllSnapshotsTimeoutPerCall(t *testing.T) {
	v := newEnv(t, nil)
	v.s.Snapshots = true
	v.s.IdentityTimeout = 500 * time.Millisecond
	v.h = v.s.Handler()
	for i := range 6 {
		v.srv.AddSpace(t, "cluster-m", api.Dataroom{Title: fmt.Sprintf("pvc-%d", i)})
	}
	v.srv.Delay(retyctest.RouteListSnapshots, 200*time.Millisecond) // 1.2 s one after the other
	all := decode[allSnapshotsJSON](t, v.do(t, http.MethodGet, "/api/snapshots", ""))
	if len(all.Errors) != 0 {
		t.Errorf("errors = %+v", all.Errors)
	}
	// A call past the timeout still fails its identity.
	v.srv.Delay(retyctest.RouteListSnapshots, time.Second)
	all = decode[allSnapshotsJSON](t, v.do(t, http.MethodGet, "/api/snapshots", ""))
	if len(all.Errors) != 1 || all.Errors[0].Identity != "cluster" {
		t.Errorf("errors with a slow call = %+v", all.Errors)
	}
}
