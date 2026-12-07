package driver

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	"github.com/retyc/retycfs-k8s-csi/internal/identity"
)

// addPV creates a PV of the driver for testVolume in class, with or without a node-stage secret
// reference, and the class itself (tenant: with node-stage secrets).
func (e *nodeEnv) addPV(class string, tenant, secretRef bool) {
	e.t.Helper()
	ctx := context.Background()
	if class != "" {
		sc := &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: class}, Provisioner: DriverName}
		if tenant {
			sc.Parameters = map[string]string{ //nolint:gosec // G101: parameter names
				nodeStageSecretParam:                             "retycfs-credentials",
				"csi.storage.k8s.io/node-stage-secret-namespace": "${pvc.namespace}",
			}
		}
		if _, err := e.kube.StorageV1().StorageClasses().Create(ctx, sc, metav1.CreateOptions{}); err != nil {
			e.t.Fatal(err)
		}
	}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-static"},
		Spec: corev1.PersistentVolumeSpec{
			StorageClassName: class,
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
				Driver: DriverName, VolumeHandle: testVolume,
			}},
		},
	}
	if secretRef {
		pv.Spec.CSI.NodeStageSecretRef = &corev1.SecretReference{Name: "retycfs-credentials", Namespace: "team"}
	}
	if _, err := e.kube.CoreV1().PersistentVolumes().Create(ctx, pv, metav1.CreateOptions{}); err != nil {
		e.t.Fatal(err)
	}
}

// A static PV staged without secrets: the driver's own identity is refused for a PV of a tenant
// class, or one naming a node-stage secret, and used for the others.
func TestStageDefaultIdentityTenantCheck(t *testing.T) {
	for _, tc := range []struct {
		name              string
		class             string
		tenant, secretRef bool
		bound             bool // the volume context names the claim, bound to the PV
		want              codes.Code
		message           string
	}{
		{"tenant class, no secret ref", "retycfs-tenant", true, false, false, codes.FailedPrecondition,
			"StorageClass retycfs-tenant is a tenant class"},
		{"tenant class, found from the claim", "retycfs-tenant", true, false, true, codes.FailedPrecondition,
			"tenant class"},
		{"secret ref, no secrets", "retycfs-rwx", false, true, false, codes.FailedPrecondition,
			"names node-stage secret team/retycfs-credentials"},
		{"global class", "retycfs-rwx", false, false, false, codes.Aborted, ""},
		{"no class", "", false, false, false, codes.Aborted, ""},
		{"class deleted", "", false, false, true, codes.Aborted, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newNodeEnv(t)
			e.addPV(tc.class, tc.tenant, tc.secretRef)
			if tc.name == "class deleted" {
				pv, _ := e.kube.CoreV1().PersistentVolumes().Get(context.Background(), "pv-static", metav1.GetOptions{})
				pv.Spec.StorageClassName = "gone"
				if _, err := e.kube.CoreV1().PersistentVolumes().Update(context.Background(), pv,
					metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			req := e.stageRequest(nil)
			req.VolumeContext = map[string]string{AnnotationUID: "1000"}
			if tc.bound {
				pvc := &corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "team", UID: "pvc-uid"},
					Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-static"},
				}
				if _, err := e.kube.CoreV1().PersistentVolumeClaims("team").Create(context.Background(), pvc,
					metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
				pv, _ := e.kube.CoreV1().PersistentVolumes().Get(context.Background(), "pv-static", metav1.GetOptions{})
				pv.Spec.ClaimRef = &corev1.ObjectReference{Namespace: "team", Name: "data", UID: "pvc-uid"}
				if _, err := e.kube.CoreV1().PersistentVolumes().Update(context.Background(), pv,
					metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
				req.VolumeContext[volumeContextPVCName], req.VolumeContext[volumeContextNamespace] = "data", "team"
			}
			_, err := e.s.NodeStageVolume(context.Background(), req)
			if status.Code(err) != tc.want || !strings.Contains(status.Convert(err).Message(), tc.message) {
				t.Fatalf("stage = %v, want %v with %q", err, tc.want, tc.message)
			}
			if tc.want == codes.FailedPrecondition && !e.podGone() {
				t.Fatal("a mount pod was created with the driver's identity")
			}
		})
	}
}

// Tenant secrets in the request: the PVs are not listed (the claim's own is read, see
// checkClaimBound). The API down while checking: Unavailable.
func TestStageDefaultIdentityTenantCheckAPI(t *testing.T) {
	e := newNodeEnv(t)
	e.claim(map[string]string{AnnotationUID: "1000"})
	e.kube.PrependReactor("list", "persistentvolumes", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("connection refused")
	})
	tenant := machineSecrets("tenant-key")
	if c := e.stage(e.stageRequest(tenant)); c != codes.Aborted {
		t.Fatalf("stage with tenant secrets = %v, want Aborted (pod starting)", c)
	}
	e2 := newNodeEnv(t)
	e2.claim(map[string]string{AnnotationUID: "1000"})
	e2.kube.PrependReactor("*", "persistentvolumes", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("connection refused")
	})
	if c := e2.stage(e2.stageRequest(nil)); c != codes.Unavailable {
		t.Fatalf("stage with the API down = %v, want Unavailable", c)
	}
}

// No PV for the handle: the driver's identity is refused. Two PVs on the same space, a global
// one and a tenant one: the tenant one is refused, whichever the listing returns first.
func TestStageDefaultIdentityAllPVs(t *testing.T) {
	e := newNodeEnv(t)
	req := e.stageRequest(nil)
	req.VolumeContext = map[string]string{AnnotationUID: "1000"}
	_, err := e.s.NodeStageVolume(context.Background(), req)
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "no PV") {
		t.Fatalf("stage without a PV = %v, want FailedPrecondition", err)
	}

	e = newNodeEnv(t)
	e.addPV("retycfs-tenant", true, false)
	global := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "a-global"},
		Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{
			CSI: &corev1.CSIPersistentVolumeSource{Driver: DriverName, VolumeHandle: testVolume},
		}},
	}
	if _, err := e.kube.CoreV1().PersistentVolumes().Create(context.Background(), global,
		metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	req = e.stageRequest(nil)
	req.VolumeContext = map[string]string{AnnotationUID: "1000"}
	_, err = e.s.NodeStageVolume(context.Background(), req)
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "tenant class") {
		t.Fatalf("stage with a global and a tenant PV = %v, want FailedPrecondition", err)
	}
	if !e.podGone() {
		t.Fatal("a mount pod was created with the driver's identity")
	}
}

// The PVs are listed page by page, and a tenant PV on a later page is still found.
func TestStageDefaultIdentityPagedPVs(t *testing.T) {
	e := newNodeEnv(t)
	tenantPV := func() *corev1.PersistentVolume {
		e.addPV("retycfs-tenant", true, false)
		pv, err := e.kube.CoreV1().PersistentVolumes().Get(context.Background(), "pv-static", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}

		return pv
	}()
	other := corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "other"}}
	var pages []string
	e.kube.PrependReactor("list", "persistentvolumes", func(a k8stesting.Action) (bool, runtime.Object, error) {
		opts := a.(k8stesting.ListActionImpl).GetListOptions()
		if opts.Limit <= 0 || opts.Limit > pvListPageSize {
			return true, nil, errors.New("unbounded listing")
		}
		pages = append(pages, opts.Continue)
		if opts.Continue == "" {
			return true, &corev1.PersistentVolumeList{
				ListMeta: metav1.ListMeta{Continue: "page-2"}, Items: []corev1.PersistentVolume{other},
			}, nil
		}

		return true, &corev1.PersistentVolumeList{Items: []corev1.PersistentVolume{*tenantPV}}, nil
	})
	req := e.stageRequest(nil)
	req.VolumeContext = map[string]string{AnnotationUID: "1000"}
	_, err := e.s.NodeStageVolume(context.Background(), req)
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "tenant class") {
		t.Fatalf("stage = %v, want FailedPrecondition for the tenant PV of the second page (pages %q)", err, pages)
	}
	if len(pages) != 2 || pages[1] != "page-2" {
		t.Fatalf("pages = %q", pages)
	}
}

// The claim a volume context names must be the one bound to the volume's PV: a static PV written
// for a claim of one namespace and bound by a claim of another is not mounted with the settings and
// the identity of the former.
func TestStageClaimBound(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		change  func(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim)
		message string
	}{
		{"claim not bound", func(_ *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) {
			pvc.Spec.VolumeName = ""
		}, "bound to no PV"},
		{"PV bound to a claim of another namespace", func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) {
			pv.Spec.ClaimRef = &corev1.ObjectReference{Namespace: "other", Name: "data", UID: "other-uid"}
		}, "not bound to that claim"},
		{"PV bound to a former claim of the name", func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) {
			pv.Spec.ClaimRef.UID = "former-uid"
		}, "not bound to that claim"},
		{"PV not bound", func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) {
			pv.Spec.ClaimRef = nil
		}, "not bound to that claim"},
		{"claim bound to a PV of another volume", func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) {
			pv.Spec.CSI.VolumeHandle = "another-space"
		}, "a PV of another volume"},
		{"claim bound to a PV that is gone", func(_ *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) {
			pvc.Spec.VolumeName = "gone"
		}, "is not found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newNodeEnv(t)
			e.claim(map[string]string{AnnotationUID: "1000"})
			pv, _ := e.kube.CoreV1().PersistentVolumes().Get(ctx, "pv-data", metav1.GetOptions{})
			pvc, _ := e.kube.CoreV1().PersistentVolumeClaims("team").Get(ctx, "data", metav1.GetOptions{})
			tc.change(pv, pvc)
			if _, err := e.kube.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := e.kube.CoreV1().PersistentVolumeClaims("team").Update(ctx, pvc, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			// With the tenant's secrets as without: the check comes before the identity.
			for _, secrets := range []map[string]string{nil, machineSecrets("tenant-key")} {
				_, err := e.s.NodeStageVolume(ctx, e.stageRequest(secrets))
				if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), tc.message) {
					t.Fatalf("stage = %v, want FailedPrecondition with %q", err, tc.message)
				}
			}
			if !e.podGone() {
				t.Fatal("a mount pod was created for a claim that is not the PV's")
			}
		})
	}
}

// Two PVs on one storage space: kubelet stages it once per node, so the publish for the second
// claim is refused when its PV mounts the space as another machine, and let through otherwise.
func TestPublishSharedMount(t *testing.T) {
	ctx := context.Background()
	machine := func(id string) map[string]string {
		m := machineSecrets("key-" + id)
		m[identity.MachineFile] = `{"version":1,"machine_id":"` + id + `"}`

		return m
	}
	for _, tc := range []struct {
		name      string
		secret    string // the node-stage Secret of the second PV, "" for none (the driver's identity)
		secretID  string // the machine of that Secret
		want      codes.Code
		wantInMsg string
	}{
		{"same machine, the driver's", "", "", codes.OK, ""},
		{"same machine, from a Secret", "retycfs-identity-other", "m-default", codes.OK, ""},
		{"another machine", "retycfs-identity-other", "m-other", codes.FailedPrecondition, "another Retyc machine"},
		{"Secret gone", "retycfs-identity-gone", "", codes.FailedPrecondition, "not found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newNodeEnv(t)
			e.s.IdentityDir = identityDir(t, machine("m-default"))
			e.claim(map[string]string{AnnotationUID: "1000"})
			e.stageReady()

			pv := &corev1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{Name: "pv-other"},
				Spec: corev1.PersistentVolumeSpec{
					ClaimRef: &corev1.ObjectReference{Namespace: "other", Name: "shared", UID: "other-uid"},
					PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
						Driver: DriverName, VolumeHandle: testVolume,
					}},
				},
			}
			if tc.secret != "" {
				pv.Spec.CSI.NodeStageSecretRef = &corev1.SecretReference{Name: tc.secret, Namespace: testNS}
			}
			if tc.secretID != "" {
				data := map[string][]byte{}
				for k, v := range machine(tc.secretID) {
					data[k] = []byte(v)
				}
				secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: tc.secret, Namespace: testNS}, Data: data}
				if _, err := e.kube.CoreV1().Secrets(testNS).Create(ctx, secret, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "other", UID: "other-uid"},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-other"},
			}
			if _, err := e.kube.CoreV1().PersistentVolumes().Create(ctx, pv, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := e.kube.CoreV1().PersistentVolumeClaims("other").Create(ctx, pvc, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			publish := func(name, namespace string) error {
				_, err := e.s.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
					VolumeId: testVolume, StagingTargetPath: e.staging, TargetPath: e.target,
					VolumeCapability: mountCapability(),
					VolumeContext:    map[string]string{volumeContextPVCName: name, volumeContextNamespace: namespace},
				})

				return err
			}
			err := publish("shared", "other")
			if status.Code(err) != tc.want || !strings.Contains(status.Convert(err).Message(), tc.wantInMsg) {
				t.Fatalf("publish for the second claim = %v, want %v with %q", err, tc.want, tc.wantInMsg)
			}
			// The claim the volume was staged for is never checked.
			if err := publish("data", "team"); err != nil {
				t.Fatalf("publish for the staged claim = %v", err)
			}
		})
	}
}
