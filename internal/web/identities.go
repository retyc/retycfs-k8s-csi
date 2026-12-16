package web

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/klog/v2"

	"github.com/retyc/retycfs-k8s-csi/internal/enroller"
	"github.com/retyc/retycfs-k8s-csi/internal/identity"
	"github.com/retyc/retycfs-k8s-csi/internal/retycclient"
)

// The ID of an identity in the API, safe in a URL path: "cluster" for the cluster-wide identity
// (Secret retycfs-identity, or the --identity-dir directory), "tenant:<namespace>" for the identity
// of a tenant namespace (Secret retycfs-identity-<namespace>). Stable: it names the namespace, not
// the keys, so an identity enrolled again keeps its ID.
const (
	clusterID    = identity.ModeCluster
	tenantPrefix = identity.ModeTenant + ":"
)

// States of an identity.
const (
	stateReady   = "ready"
	statePending = "pending"
	stateError   = "error"
	stateMissing = "missing"
)

// maxConcurrentIdentities bounds the identities a listing calls the Retyc API for at once.
const maxConcurrentIdentities = 8

// ident is an identity of the driver: its Secret's files, its RetycIdentity, or both.
type ident struct {
	id, kind, namespace, secret string
	// creds is nil when the identity has no Secret (nor, for the cluster one, files in the
	// identity directory).
	creds *identity.Credentials
	// cr is the RetycIdentity of the namespace, nil when there is none (an identity made by hand).
	cr *enroller.RetycIdentity
}

// identityJSON is an identity in the API. Nothing of its keys: the machine, organization and
// fingerprint are public.
type identityJSON struct {
	ID             string     `json:"id"`
	Kind           string     `json:"kind"`
	Namespace      string     `json:"namespace"`
	Secret         string     `json:"secret"`
	OrganizationID string     `json:"organizationID"`
	State          string     `json:"state"`
	Message        string     `json:"message"`
	Quota          *quotaJSON `json:"quota"`
	Error          string     `json:"error"`
	// The enrollment, from the RetycIdentity ("" without one).
	Phase       string `json:"phase"`
	MachineID   string `json:"machineID"`
	Fingerprint string `json:"fingerprint"`
	ApprovalURI string `json:"approvalURI"`
	ExpiresAt   string `json:"expiresAt"`
}

type quotaJSON struct {
	Used  int64 `json:"used"`
	Total int64 `json:"total"`
}

// listIdentities is GET /api/identities.
func (s *Server) listIdentities(w http.ResponseWriter, r *http.Request) {
	idents, err := s.identities(r.Context())
	if err != nil {
		fail(w, err)

		return
	}
	out := make([]identityJSON, len(idents))
	s.forEach(r.Context(), idents, s.identityTimeout(), func(ctx context.Context, i int, id *ident) {
		out[i] = id.json()
		if out[i].State != stateReady {
			return
		}
		q, err := s.Retyc.WithIdentity(id.creds).Quota(ctx)
		if err != nil {
			out[i].Error = err.Error()

			return
		}
		out[i].Quota = &quotaJSON{Used: q.UsedStorage, Total: q.MaxStorage}
	})
	writeJSON(w, http.StatusOK, out)
}

// identityTimeout bounds the Retyc calls of one identity in a listing (see forEach), or one call of
// a listing that makes many (identitySnapshots).
func (s *Server) identityTimeout() time.Duration {
	return cmp.Or(s.IdentityTimeout, DefaultIdentityTimeout)
}

// forEach runs fn for each identity, a few at once, each bounded by timeout.
func (s *Server) forEach(ctx context.Context, idents []*ident, timeout time.Duration,
	fn func(ctx context.Context, i int, id *ident),
) {
	sem := make(chan struct{}, maxConcurrentIdentities)
	var wg sync.WaitGroup
	for i, id := range idents {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			fn(ctx, i, id)
		})
	}
	wg.Wait()
}

// identities discovers the identities of the driver: the Secrets retycfs-identity and
// retycfs-identity-<namespace> of the driver's namespace, the RetycIdentities of every namespace,
// and the identity directory for a cluster-wide identity without Secret. The cluster-wide identity
// comes first, then the tenants' by namespace.
func (s *Server) identities(ctx context.Context) ([]*ident, error) {
	byID := map[string]*ident{}
	get := func(id string) *ident {
		if byID[id] == nil {
			byID[id] = s.newIdent(id)
		}

		return byID[id]
	}
	secrets, err := s.Kube.CoreV1().Secrets(s.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing the Secrets of namespace %s: %w", s.Namespace, err)
	}
	for i := range secrets.Items {
		sec := &secrets.Items[i]
		if id, ok := s.secretIdentity(sec.Name); ok {
			get(id).creds = identity.FromData(sec.Data)
		}
	}
	crs, err := s.retycIdentities(ctx)
	if err != nil {
		return nil, err
	}
	for _, cr := range crs {
		get(s.namespaceID(cr.Namespace)).cr = cr
	}
	if c := byID[clusterID]; c == nil || c.creds == nil {
		creds, err := identity.FromDir(s.IdentityDir)
		if err != nil {
			klog.Warningf("web: reading the identity directory %s: %v", s.IdentityDir, err)
		}
		if creds != nil {
			id := get(clusterID)
			id.creds, id.secret = creds, ""
		}
	}

	out := make([]*ident, 0, len(byID))
	for _, id := range byID {
		out = append(out, id)
	}
	slices.SortFunc(out, func(a, b *ident) int {
		if a.kind != b.kind {
			return cmp.Compare(a.kind, b.kind) // "cluster" < "tenant": the cluster first
		}

		return cmp.Compare(a.namespace, b.namespace)
	})

	return out, nil
}

// retycIdentities lists the RetycIdentities of every namespace: none when their CRD is not
// installed.
func (s *Server) retycIdentities(ctx context.Context) ([]*enroller.RetycIdentity, error) {
	if s.Dynamic == nil {
		return nil, nil
	}
	list, err := s.Dynamic.Resource(enroller.GVR).List(ctx, metav1.ListOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("listing the RetycIdentities: %w", err)
	}
	out := make([]*enroller.RetycIdentity, 0, len(list.Items))
	for i := range list.Items {
		var ri enroller.RetycIdentity
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(list.Items[i].Object, &ri); err != nil {
			klog.Warningf("web: decoding RetycIdentity %s/%s: %v", list.Items[i].GetNamespace(),
				list.Items[i].GetName(), err)

			continue
		}
		if ri.Name != enroller.ObjectName {
			continue // the enroller acts on no other
		}
		out = append(out, &ri)
	}

	return out, nil
}

// newIdent returns the identity id, without its Secret or RetycIdentity.
func (s *Server) newIdent(id string) *ident {
	if id == clusterID {
		return &ident{id: id, kind: identity.ModeCluster, namespace: "", secret: enroller.ClusterSecretName}
	}
	ns := strings.TrimPrefix(id, tenantPrefix)

	return &ident{id: id, kind: identity.ModeTenant, namespace: ns, secret: enroller.TenantSecretPrefix + ns}
}

// namespaceID is the ID of the identity of a namespace.
func (s *Server) namespaceID(namespace string) string {
	if namespace == s.Namespace {
		return clusterID
	}

	return tenantPrefix + namespace
}

// secretIdentity is the ID of the identity whose Secret is named name, false for another Secret.
func (s *Server) secretIdentity(name string) (string, bool) {
	if name == enroller.ClusterSecretName {
		return clusterID, true
	}
	ns, ok := strings.CutPrefix(name, enroller.TenantSecretPrefix)
	if !ok || ns == s.Namespace || len(validation.IsDNS1123Label(ns)) > 0 {
		return "", false
	}

	return tenantPrefix + ns, true
}

// resolve returns the complete identity id, for a call to the Retyc API: 404 for an ID that names
// no identity, 409 for one that cannot call yet.
func (s *Server) resolve(ctx context.Context, id string) (*ident, error) {
	var secret string
	if id == clusterID {
		secret = enroller.ClusterSecretName
	} else {
		ns, ok := strings.CutPrefix(id, tenantPrefix)
		if !ok || ns == s.Namespace || len(validation.IsDNS1123Label(ns)) > 0 {
			return nil, errorf(http.StatusNotFound, fmt.Sprintf("unknown identity %q", id))
		}
		secret = enroller.TenantSecretPrefix + ns
	}
	out := s.newIdent(id)
	sec, err := s.Kube.CoreV1().Secrets(s.Namespace).Get(ctx, secret, metav1.GetOptions{})
	switch {
	case err == nil:
		out.creds = identity.FromData(sec.Data)
	case !apierrors.IsNotFound(err):
		return nil, fmt.Errorf("reading Secret %s/%s: %w", s.Namespace, secret, err)
	}
	// As identities does: the directory stands for a cluster-wide Secret without identity files.
	if out.creds == nil && id == clusterID {
		if out.creds, err = identity.FromDir(s.IdentityDir); err != nil {
			return nil, fmt.Errorf("reading the identity directory: %w", err)
		}
		out.secret = ""
	}
	if out.creds == nil {
		return nil, errorf(http.StatusNotFound, fmt.Sprintf("identity %q has no credentials", id))
	}
	if err := out.creds.Complete(); err != nil {
		return nil, errorf(http.StatusConflict, fmt.Sprintf("identity %q cannot call Retyc: %v", id, err))
	}

	return out, nil
}

// client is the Retyc client of identity id: see resolve.
func (s *Server) client(ctx context.Context, id string) (*retycclient.Client, error) {
	i, err := s.resolve(ctx, id)
	if err != nil {
		return nil, err
	}

	return s.Retyc.WithIdentity(i.creds), nil
}

// state is where the identity stands. Ready is the rule of resolve, the one the actions follow:
// complete files, whatever the phase of its RetycIdentity (a Secret made by hand, or the phase of a
// new enrollment), which the message then gives. Otherwise the phase of its RetycIdentity when it
// has one, else the completeness of its files.
func (i *ident) state() (string, string) {
	complete := i.creds.Complete()
	if i.creds != nil && complete == nil {
		if i.cr != nil && i.cr.Status.Phase != enroller.PhaseApproved {
			return stateReady, strings.TrimSuffix("RetycIdentity phase "+cmp.Or(i.cr.Status.Phase, enroller.PhasePending)+
				": "+i.cr.Status.Message, ": ")
		}
		if i.cr != nil {
			return stateReady, i.cr.Status.Message
		}

		return stateReady, ""
	}
	if i.cr != nil {
		st := i.cr.Status
		switch st.Phase {
		case "", enroller.PhasePending:
			return statePending, cmp.Or(st.Message, "awaiting the approval of the enrollment")
		case enroller.PhaseApproved:
			if i.creds == nil {
				return stateMissing, "the RetycIdentity is approved, but its Secret " + i.secret + " is missing"
			}

			return stateError, complete.Error()
		default:
			return stateError, cmp.Or(st.Message, "phase "+st.Phase)
		}
	}
	switch {
	case i.creds == nil:
		return stateMissing, "no credentials"
	case errors.Is(complete, identity.ErrPending):
		return statePending, complete.Error()
	case complete != nil:
		return stateError, complete.Error()
	}

	return stateReady, ""
}

// json is the identity in the API, without its quota.
func (i *ident) json() identityJSON {
	state, msg := i.state()
	out := identityJSON{
		ID: i.id, Kind: i.kind, Namespace: i.namespace, Secret: i.secret,
		OrganizationID: i.organizationID(), State: state, Message: msg,
	}
	if i.cr != nil {
		st := i.cr.Status
		out.Phase, out.MachineID, out.Fingerprint, out.ApprovalURI = st.Phase, st.MachineID, st.Fingerprint, st.ApprovalURI
		if st.ExpiresAt != nil && st.Phase == enroller.PhasePending {
			out.ExpiresAt = rfc3339(st.ExpiresAt.Time)
		}
	}
	if out.MachineID == "" {
		out.MachineID = i.creds.MachineID()
	}

	return out
}

// organizationID is the organization of the machine (machine.json), or the one its RetycIdentity
// asks for.
func (i *ident) organizationID() string {
	if i.creds != nil {
		var m struct {
			OrganizationID string `json:"organization_id"`
		}
		if json.Unmarshal(i.creds.Files[identity.MachineFile], &m) == nil && m.OrganizationID != "" {
			return m.OrganizationID
		}
	}
	if i.cr != nil {
		return i.cr.Spec.OrganizationID
	}

	return ""
}
