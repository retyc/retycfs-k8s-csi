// Package retyctest is a fake Retyc identity provider and API, over TLS, for the tests of
// retycclient and of its callers. It serves what the driver's client calls: the machine token
// endpoint (client_credentials), the storage space routes (create, list, get, update, delete,
// members and rekey), their snapshots (take, list, get, delete, restore), the quota, the active
// key, the organization key, and the machine enrollment.
//
// The fake keeps a little state (identities, storage spaces, members) and does real AGE
// cryptography where the client checks it: a storage space's session key is encrypted for its
// owner's key, so that adding a member opens it. Any route can be programmed to fail (see Fail,
// FailOnce, Delay), and every request is logged with the identity of its bearer token (see
// Requests).
//
// Nothing is verified that a real server would: the client assertion's signature is not checked,
// only its client_id read.
package retyctest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"filippo.io/age"

	"github.com/retyc/retyc-cli/core/api"
	"github.com/retyc/retyc-cli/core/config"
	"github.com/retyc/retyc-cli/core/crypto"
	"github.com/retyc/retyc-cli/core/machinekey"

	"github.com/retyc/retycfs-k8s-csi/internal/identity"
)

// The routes of the fake, as net/http patterns: the keys of Fail, FailOnce, Delay and
// Request.Route.
const (
	RouteToken          = "POST /token"
	RouteActiveKey      = "GET /user/me/key/active"
	RouteQuota          = "GET /user/quota"
	RouteServiceAccount = "GET /organization/service-account"
	RouteListSpaces     = "GET /dataroom"
	RouteCreateSpace    = "POST /dataroom"
	RouteGetSpace       = "GET /dataroom/{id}"
	RouteUpdateSpace    = "PATCH /dataroom/{id}"
	RouteDeleteSpace    = "DELETE /dataroom/{id}"
	RouteListMembers    = "GET /dataroom/{id}/users"
	RouteAddMember      = "POST /dataroom/{id}/users"
	RouteRemoveMember   = "DELETE /dataroom/{id}/user/{uid}"
	RouteRekey          = "PUT /dataroom/{id}/users/rekey"
	RouteEnrollCreate   = "POST /machine/enrollments"
	RouteEnrollGet      = "GET /machine/enrollments/{id}"
	// RouteCreateSnapshot and RouteListSnapshots are routes of a storage space; RouteGetSnapshot and
	// RouteDeleteSnapshot those of a snapshot. A restore is a RouteCreateSpace whose body carries
	// source_snapshot_id.
	RouteCreateSnapshot = "POST /dataroom/{id}/snapshot"
	RouteListSnapshots  = "GET /dataroom/{id}/snapshots"
	RouteGetSnapshot    = "GET /dataroom/snapshot/{sid}"
	RouteDeleteSnapshot = "DELETE /dataroom/snapshot/{sid}"
	// RoutePublicConfig is the public login configuration, with the web application's URL.
	RoutePublicConfig = "GET /login/config/public"
)

// WebURL is the web application the fake announces.
const WebURL = "https://app.retyc.example/"

// OrganizationID is the organization of every identity of the fake.
const OrganizationID = "11111111-1111-4111-8111-111111111111"

// Response is a programmed answer of a route. Body, when set, is sent as is; otherwise the body
// is {"detail": Detail}.
type Response struct {
	Status int
	// Code is sent as the X-Error-Code header when not empty.
	Code   string
	Detail string
	Body   string
	// Header holds extra headers (Retry-After…).
	Header map[string]string
}

// Request is a request the fake received.
type Request struct {
	Method string
	// Path is the URL path, without the query.
	Path  string
	Query string
	// Route is the pattern that matched (a Route* constant), "" when none did.
	Route string
	// ClientID is the identity of the request: that of its bearer token for the API, the
	// client_id of the form for the token endpoint; "" when anonymous or the token is unknown.
	ClientID  string
	UserAgent string
	// Body is the request body, for the JSON ones.
	Body []byte
}

// Identity is a machine identity of the fake.
type Identity struct {
	ClientID  string
	MachineID string
	// Creds are the identity's files: client.key, age.key, machine.json.
	Creds *identity.Credentials
	// Age is the identity's AGE key.
	Age *age.HybridIdentity
}

// Secrets returns the identity's files as CSI secrets.
func (id *Identity) Secrets() map[string]string {
	out := make(map[string]string, len(id.Creds.Files))
	for k, v := range id.Creds.Files {
		out[k] = string(v)
	}

	return out
}

// Member is a member of a storage space, as added by POST /dataroom/{id}/users.
type Member struct {
	Email string
	Role  string
	// Key is the member's generated AGE key, the recipient its rekey must include.
	Key *age.HybridIdentity
}

// space is a storage space of the fake.
type space struct {
	d       api.Dataroom
	owner   string
	members []Member
	// rekeys are the session_private_key_enc pushed by PUT .../users/rekey.
	rekeys []string
}

// machine is the server side of an identity.
type machine struct {
	clientID  string
	machineID string
	// activeKey is the public key GET /user/me/key/active answers, "" for null.
	activeKey string
	// disabled: the token endpoint answers invalid_client.
	disabled bool
	// refused: the API answers 401 whatever the token.
	refused bool
}

// Server is the fake. Its zero value is not usable: see New.
type Server struct {
	srv *httptest.Server

	mu         sync.Mutex
	machines   map[string]*machine
	tokens     map[string]string // access token → client ID
	tokenCalls map[string]int
	tokenSeq   int
	spaces     map[string]*space
	// deleted are the storage spaces deleted but not purged yet: like the API, which deletes
	// asynchronously, GET /dataroom still lists them, with status deleted; every other route
	// answers 404 (see PurgeDeleted).
	deleted   []*space
	spaceSeq  int
	snapshots map[string]*api.DataroomSnapshot
	snapSeq   int
	// snapshotSize is the size of the snapshots taken; restoreStatus the status of the spaces
	// restored (see SetSnapshotSize, SetRestoreStatus).
	snapshotSize  int64
	restoreStatus string
	quotas        map[string]api.UserQuota
	orgKey        *age.HybridIdentity
	fail          map[string]Response
	failOnce      map[string][]Response
	delay         map[string]time.Duration
	log           []Request

	enrollState string
	enrollSeq   int
	enrollments map[string]api.EnrollmentRequest
}

// spaceDeleted is the status of a storage space deleted but not purged yet.
const spaceDeleted = "deleted"

// New starts a fake, closed at the end of t.
func New(t testing.TB) *Server {
	t.Helper()
	s := &Server{
		machines: map[string]*machine{}, tokens: map[string]string{}, tokenCalls: map[string]int{},
		spaces: map[string]*space{}, quotas: map[string]api.UserQuota{}, snapshots: map[string]*api.DataroomSnapshot{},
		restoreStatus: api.RestoreStatusRestoring,
		fail:          map[string]Response{}, failOnce: map[string][]Response{}, delay: map[string]time.Duration{},
		enrollState: api.EnrollmentApproved, enrollments: map[string]api.EnrollmentRequest{},
	}
	mux := http.NewServeMux()
	for route, h := range map[string]http.HandlerFunc{
		RouteToken:          s.token,
		RouteActiveKey:      s.activeKey,
		RouteQuota:          s.quota,
		RouteServiceAccount: s.serviceAccount,
		RouteListSpaces:     s.listSpaces,
		RouteCreateSpace:    s.createSpace,
		RouteGetSpace:       s.getSpace,
		RouteUpdateSpace:    s.updateSpace,
		RouteDeleteSpace:    s.deleteSpace,
		RouteListMembers:    s.listMembers,
		RouteAddMember:      s.addMember,
		RouteRemoveMember:   s.removeMember,
		RouteRekey:          s.rekey,
		RouteEnrollCreate:   s.enrollCreate,
		RouteEnrollGet:      s.enrollGet,
		RouteCreateSnapshot: s.createSnapshot,
		RouteListSnapshots:  s.listSnapshots,
		RoutePublicConfig:   s.publicConfig,
	} {
		mux.Handle(route, s.wrap(route, h))
	}
	notFound := func(w http.ResponseWriter, r *http.Request) {
		s.record(r)
		writeError(w, Response{Status: http.StatusNotFound, Detail: "no route " + r.Method + " " + r.URL.Path})
	}
	mux.HandleFunc("/", notFound)
	// The routes of a snapshot, /dataroom/snapshot/{sid}, conflict in one mux with those of a storage
	// space, /dataroom/{id}/users: they get their own.
	snapMux := http.NewServeMux()
	snapMux.Handle(RouteGetSnapshot, s.wrap(RouteGetSnapshot, s.getSnapshot))
	snapMux.Handle(RouteDeleteSnapshot, s.wrap(RouteDeleteSnapshot, s.deleteSnapshot))
	snapMux.HandleFunc("/", notFound)
	s.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/dataroom/snapshot/") {
			snapMux.ServeHTTP(w, r)

			return
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(s.srv.Close)

	return s
}

// URL is the base URL of the API (and of the identity provider: URL()+"/token").
func (s *Server) URL() string { return s.srv.URL }

// Client returns the transport that trusts the fake's certificate, for retycclient's
// Options.Transport.
func (s *Server) Client() http.RoundTripper { return s.srv.Client().Transport }

// NewIdentity creates a machine identity named clientID and registers it: the token endpoint
// issues it tokens and its active key is its AGE key.
func (s *Server) NewIdentity(t testing.TB, clientID string) *Identity {
	t.Helper()
	sig, err := machinekey.GenerateSigningKey()
	if err != nil {
		t.Fatal(err)
	}
	sigPEM, err := machinekey.MarshalSigningKey(sig)
	if err != nil {
		t.Fatal(err)
	}
	ageID, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	machineID := "machine-" + clientID
	info, err := json.Marshal(config.MachineInfo{
		Version: 1, ClientID: clientID, TokenEndpoint: s.URL() + "/token", Issuer: s.URL(),
		MachineID: machineID, OrganizationID: OrganizationID,
	})
	if err != nil {
		t.Fatal(err)
	}
	s.register(clientID, machineID, ageID.Recipient().String())

	return &Identity{
		ClientID: clientID, MachineID: machineID, Age: ageID,
		Creds: &identity.Credentials{Files: map[string][]byte{
			identity.ClientKeyFile: sigPEM,
			identity.AgeKeyFile:    []byte("# test identity\n" + ageID.String() + "\n"),
			identity.MachineFile:   info,
		}},
	}
}

func (s *Server) register(clientID, machineID, publicKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.machines[clientID] = &machine{clientID: clientID, machineID: machineID, activeKey: publicKey}
}

// machineLocked returns the machine clientID, failing loudly on a typo.
func (s *Server) machineLocked(clientID string) *machine {
	m, ok := s.machines[clientID]
	if !ok {
		panic("retyctest: unknown identity " + clientID)
	}

	return m
}

// SetActiveKey sets the public key GET /user/me/key/active answers to clientID; "" answers null.
func (s *Server) SetActiveKey(clientID, publicKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.machineLocked(clientID).activeKey = publicKey
}

// Disable makes the token endpoint refuse clientID (invalid_client), as a disabled machine.
func (s *Server) Disable(clientID string, disabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.machineLocked(clientID).disabled = disabled
}

// Refuse makes the API answer 401 to every request of clientID, though its tokens are issued.
func (s *Server) Refuse(clientID string, refused bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.machineLocked(clientID).refused = refused
}

// RevokeTokens forgets the access tokens issued so far: the API answers 401 to them, and a new
// token works.
func (s *Server) RevokeTokens() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.tokens)
}

// TokenCalls is the number of tokens issued to clientID.
func (s *Server) TokenCalls(clientID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.tokenCalls[clientID]
}

// SetQuota sets the quota of clientID. Without one, the quota counts the identity's spaces,
// unlimited.
func (s *Server) SetQuota(clientID string, q api.UserQuota) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.quotas[clientID] = q
}

// SetOrganizationKey sets the organization key; nil (the default) answers 404, no service account.
func (s *Server) SetOrganizationKey(k *age.HybridIdentity) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.orgKey = k
}

// SetEnrollmentState sets the state GET /machine/enrollments/{id} answers: approved (the
// default), pending, denied or expired.
func (s *Server) SetEnrollmentState(state string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.enrollState = state
}

// Enrollments returns the enrollment requests received, by enrollment ID.
func (s *Server) Enrollments() map[string]api.EnrollmentRequest {
	s.mu.Lock()
	defer s.mu.Unlock()

	return maps.Clone(s.enrollments)
}

// Fail makes route answer r until Clear.
func (s *Server) Fail(route string, r Response) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail[route] = r
}

// FailOnce makes the next request of route answer r; queued, before Fail.
func (s *Server) FailOnce(route string, r Response) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failOnce[route] = append(s.failOnce[route], r)
}

// Delay holds every request of route d before answering (or until the client gives up).
func (s *Server) Delay(route string, d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delay[route] = d
}

// Clear removes what Fail, FailOnce and Delay programmed on route.
func (s *Server) Clear(route string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.fail, route)
	delete(s.failOnce, route)
	delete(s.delay, route)
}

// Requests returns the requests received so far, in order.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.log)
}

// APIRequests returns the requests received so far but those of the token endpoint.
func (s *Server) APIRequests() []Request {
	var out []Request
	for _, r := range s.Requests() {
		if r.Route != RouteToken {
			out = append(out, r)
		}
	}

	return out
}

// Calls returns the API requests as "<client ID> <method> <path>[?query]", for compact checks.
func (s *Server) Calls() []string {
	var out []string
	for _, r := range s.APIRequests() {
		c := r.ClientID + " " + r.Method + " " + r.Path
		if r.Query != "" {
			c += "?" + r.Query
		}
		out = append(out, c)
	}

	return out
}

// ResetLog forgets the requests received so far.
func (s *Server) ResetLog() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = nil
}

// AddSpace adds a storage space owned by clientID, as if it had created it, and returns it.
// d.ID is generated when empty; its session keys are always generated, encrypted for the owner's
// active key. A d with status deleted is a storage space deleted but not purged yet.
func (s *Server) AddSpace(t testing.TB, clientID string, d api.Dataroom) api.Dataroom {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	owner := s.machineLocked(clientID)
	session, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	d.SessionPublicKey = session.Recipient().String()
	if d.SessionPrivateKeyEnc, err = crypto.EncryptStringForKeys(session.String(), []string{owner.activeKey}); err != nil {
		t.Fatal(err)
	}
	salt, err := crypto.EncryptStringForKeys("00112233445566778899aabbccddeeff", []string{d.SessionPublicKey})
	if err != nil {
		t.Fatal(err)
	}
	d.NodeNameSaltEnc = &salt
	if d.ID == "" {
		s.spaceSeq++
		d.ID = "dr-" + strconv.Itoa(s.spaceSeq)
	}
	if d.CreatedAt.IsZero() {
		d.CreatedAt = time.Now().UTC()
	}
	if d.Role == "" {
		d.Role = "owner"
	}
	if d.Status == spaceDeleted {
		if d.DeletedAt == nil {
			d.DeletedAt = new(time.Now().UTC())
		}
		s.deleted = append(s.deleted, &space{d: d, owner: clientID})

		return d
	}
	s.spaces[d.ID] = &space{d: d, owner: clientID}

	return d
}

// AddMember adds email as role to storage space id, as POST /dataroom/{id}/users does (a second
// addition of the same address adds it twice, as there), without a rekey.
func (s *Server) AddMember(t testing.TB, id, email, role string) {
	t.Helper()
	key, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sp, ok := s.spaces[id]
	if !ok {
		t.Fatalf("no storage space %s", id)
	}
	sp.members = append(sp.members, Member{Email: email, Role: role, Key: key})
}

// Space returns the storage space id as stored, its members and the rekeys pushed.
func (s *Server) Space(id string) (d api.Dataroom, members []Member, rekeys []string, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sp, ok := s.spaces[id]
	if !ok {
		return api.Dataroom{}, nil, nil, false
	}

	return sp.d, slices.Clone(sp.members), slices.Clone(sp.rekeys), true
}

// PurgeDeleted purges the storage spaces deleted: GET /dataroom stops listing them.
func (s *Server) PurgeDeleted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleted = nil
}

// SetSnapshotSize sets the size of the snapshots taken from now on.
func (s *Server) SetSnapshotSize(size int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshotSize = size
}

// SetRestoreStatus sets the restore status of the storage spaces restored from now on: "restoring"
// by default, "" for a restore over at once.
func (s *Server) SetRestoreStatus(status string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.restoreStatus = status
}

// SetSpaceRestoreStatus sets the restore status of storage space id ("" once done).
func (s *Server) SetSpaceRestoreStatus(t testing.TB, id, status string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	sp, ok := s.spaces[id]
	if !ok {
		t.Fatalf("no storage space %s", id)
	}
	sp.d.RestoreStatus = nil
	if status != "" {
		sp.d.RestoreStatus = &status
	}
}

// AddSnapshot adds a snapshot of storage space spaceID, as if it had been taken, and returns it.
func (s *Server) AddSnapshot(t testing.TB, spaceID, name string, size int64) api.DataroomSnapshot {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.spaces[spaceID]; !ok {
		t.Fatalf("no storage space %s", spaceID)
	}

	return *s.addSnapshotLocked(spaceID, name, size)
}

func (s *Server) addSnapshotLocked(spaceID, name string, size int64) *api.DataroomSnapshot {
	s.snapSeq++
	snap := &api.DataroomSnapshot{
		ID: "snap-" + strconv.Itoa(s.snapSeq), DataroomID: spaceID, Name: name, CreatedAt: time.Now().UTC(), Size: size,
	}
	s.snapshots[snap.ID] = snap

	return snap
}

// Snapshots returns the snapshots stored, by ID.
func (s *Server) Snapshots() map[string]api.DataroomSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]api.DataroomSnapshot, len(s.snapshots))
	for id, snap := range s.snapshots {
		out[id] = *snap
	}

	return out
}

// snapshotsOfLocked returns the snapshots of storage space id, oldest first.
func (s *Server) snapshotsOfLocked(id string) []api.DataroomSnapshot {
	var out []api.DataroomSnapshot
	for _, snap := range s.snapshots {
		if snap.DataroomID == id {
			out = append(out, *snap)
		}
	}
	slices.SortFunc(out, func(a, b api.DataroomSnapshot) int { return strings.Compare(a.ID, b.ID) })

	return out
}

// — Plumbing ————————————————————————————————————————————————————————————————————————————

// wrap logs the request, applies the programmed delay and failure, then runs h.
func (s *Server) wrap(route string, h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		r.Body = io.NopCloser(bytes.NewReader(body))
		clientID := ""
		if route == RouteToken {
			_ = r.ParseForm()
			clientID = r.PostForm.Get("client_id")
		}
		s.mu.Lock()
		if route != RouteToken {
			clientID = s.tokens[bearer(r)]
		}
		s.log = append(s.log, Request{
			Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Route: route, ClientID: clientID,
			UserAgent: r.UserAgent(), Body: body,
		})
		delay := s.delay[route]
		resp, failing := s.fail[route]
		if q := s.failOnce[route]; len(q) > 0 {
			resp, failing = q[0], true
			s.failOnce[route] = q[1:]
		}
		s.mu.Unlock()

		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
		}
		if failing {
			writeError(w, resp)

			return
		}
		h(w, r)
	})
}

// record logs a request outside the routes.
func (s *Server) record(r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, Request{
		Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, ClientID: s.tokens[bearer(r)],
		UserAgent: r.UserAgent(),
	})
}

func bearer(r *http.Request) string {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}

	return tok
}

func writeError(w http.ResponseWriter, r Response) {
	for k, v := range r.Header {
		w.Header().Set(k, v)
	}
	if r.Code != "" {
		w.Header().Set(api.ErrorCodeHeader, r.Code)
	}
	body := r.Body
	if body == "" {
		b, _ := json.Marshal(map[string]string{"detail": r.Detail})
		body = string(b)
	}
	w.Header().Set("Content-Type", "application/json")
	status := r.Status
	if status == 0 {
		status = http.StatusInternalServerError
	}
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// caller authenticates an API request: its machine, or nil once a 401 is written.
func (s *Server) caller(w http.ResponseWriter, r *http.Request) *machine {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.machines[s.tokens[bearer(r)]]
	if m == nil || m.refused {
		writeError(w, Response{Status: http.StatusUnauthorized, Detail: "Could not validate credentials"})

		return nil
	}

	return m
}

// spaceOfLocked returns the storage space of the request's {id} visible to m, or nil once a 404 is
// written. Called with s.mu held.
func (s *Server) spaceOfLocked(w http.ResponseWriter, r *http.Request, m *machine) *space {
	sp, ok := s.spaces[r.PathValue("id")]
	if !ok || (sp.owner != m.clientID && !slices.ContainsFunc(sp.members, func(mb Member) bool {
		return mb.Email == m.clientID
	})) {
		writeError(w, Response{Status: http.StatusNotFound, Code: api.CodeDataroomNotFound, Detail: "Dataroom not found"})

		return nil
	}

	return sp
}

// — Identity provider —————————————————————————————————————————————————————————————————————

func (s *Server) token(w http.ResponseWriter, r *http.Request) {
	refuse := func(code string) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": code, "error_description": "refused"})
	}
	if r.PostForm.Get("grant_type") != "client_credentials" || r.PostForm.Get("client_assertion") == "" {
		refuse("invalid_request")

		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.machines[r.PostForm.Get("client_id")]
	if m == nil || m.disabled {
		refuse("invalid_client")

		return
	}
	s.tokenSeq++
	tok := fmt.Sprintf("tok-%s-%d", m.clientID, s.tokenSeq)
	s.tokens[tok] = m.clientID
	s.tokenCalls[m.clientID]++
	writeJSON(w, http.StatusOK, map[string]any{"access_token": tok, "token_type": "Bearer", "expires_in": 3600})
}

// — API ———————————————————————————————————————————————————————————————————————————————————

func (s *Server) activeKey(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	s.mu.Lock()
	key := m.activeKey
	s.mu.Unlock()
	if key == "" {
		writeJSON(w, http.StatusOK, nil)

		return
	}
	writeJSON(w, http.StatusOK, api.UserKey{ID: "key-" + m.clientID, UserID: m.machineID, PublicKey: key})
}

func (s *Server) publicConfig(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"issuer": s.URL(), "client_id": "retyc-cli", "scopes": []string{"openid"}, "web_url": WebURL,
	})
}

func (s *Server) quota(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	s.mu.Lock()
	q, ok := s.quotas[m.clientID]
	if !ok {
		for _, sp := range s.spaces {
			if sp.owner == m.clientID {
				q.CountDataroom++
			}
		}
	}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, q)
}

func (s *Server) serviceAccount(w http.ResponseWriter, r *http.Request) {
	if s.caller(w, r) == nil {
		return
	}
	s.mu.Lock()
	k := s.orgKey
	s.mu.Unlock()
	if k == nil {
		writeError(w, Response{Status: http.StatusNotFound, Detail: "No service account"})

		return
	}
	pub := k.Recipient().String()
	writeJSON(w, http.StatusOK, api.ServiceAccount{ID: "sa-1", Email: "sa@org", PublicKey: &pub, Status: "active"})
}

func (s *Server) listSpaces(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	s.mu.Lock()
	items := []api.Dataroom{}
	// Like the API, the listing leaves out the restore status: only GET /dataroom/{id} reports it.
	listed := func(d api.Dataroom) api.Dataroom {
		d.RestoreStatus = nil

		return d
	}
	for _, sp := range s.spaces {
		if sp.owner == m.clientID {
			items = append(items, listed(sp.d))
		}
	}
	for _, sp := range s.deleted {
		if sp.owner == m.clientID {
			items = append(items, listed(sp.d))
		}
	}
	s.mu.Unlock()
	slices.SortFunc(items, func(a, b api.Dataroom) int { return strings.Compare(a.ID, b.ID) })
	writeJSON(w, http.StatusOK, api.DataroomPage{Items: items, Total: len(items), Page: 1, Pages: 1})
}

func (s *Server) createSpace(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	var body struct {
		Title                string  `json:"title"`
		SessionPrivateKeyEnc string  `json:"session_private_key_enc"`
		SessionPublicKey     string  `json:"session_public_key"`
		NodeNameSaltEnc      *string `json:"node_name_salt_enc"`
		MasterPublicKey      string  `json:"master_public_key"`
		VersioningEnabled    *bool   `json:"versioning_enabled"`
		StorageCapacity      *int64  `json:"storage_capacity"`
		SourceSnapshotID     string  `json:"source_snapshot_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Title == "" ||
		body.SessionPrivateKeyEnc == "" || body.SessionPublicKey == "" {
		writeError(w, Response{Status: http.StatusUnprocessableEntity, Detail: "invalid body"})

		return
	}
	if body.SourceSnapshotID != "" {
		s.restoreSpace(w, m, body.Title, body.SourceSnapshotID, body.SessionPublicKey, body.SessionPrivateKeyEnc,
			body.MasterPublicKey, body.StorageCapacity, body.VersioningEnabled)

		return
	}
	s.mu.Lock()
	if body.MasterPublicKey != "" && (s.orgKey == nil || s.orgKey.Recipient().String() != body.MasterPublicKey) {
		s.mu.Unlock()
		writeError(w, Response{Status: http.StatusConflict, Code: api.CodeMasterKeyMismatch, Detail: "mismatch"})

		return
	}
	s.spaceSeq++
	d := api.Dataroom{
		ID: "dr-new-" + strconv.Itoa(s.spaceSeq), Title: body.Title, SessionPublicKey: body.SessionPublicKey,
		SessionPrivateKeyEnc: body.SessionPrivateKeyEnc, NodeNameSaltEnc: body.NodeNameSaltEnc,
		CreatedAt: time.Now().UTC(), Role: "owner", Status: "active",
		VersioningEnabled: body.VersioningEnabled, StorageCapacity: body.StorageCapacity,
	}
	s.spaces[d.ID] = &space{d: d, owner: m.clientID}
	s.mu.Unlock()
	writeJSON(w, http.StatusCreated, d)
}

func (s *Server) getSpace(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if sp := s.spaceOfLocked(w, r, m); sp != nil {
		d := sp.d
		d.SnapshotsCount = new(len(s.snapshotsOfLocked(d.ID)))
		writeJSON(w, http.StatusOK, d)
	}
}

func (s *Server) updateSpace(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	var u api.DataroomUpdate
	if err := json.NewDecoder(r.Body).Decode(&u); err != nil {
		writeError(w, Response{Status: http.StatusUnprocessableEntity, Detail: "invalid body"})

		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sp := s.spaceOfLocked(w, r, m)
	if sp == nil {
		return
	}
	if u.StorageCapacity != nil {
		if sp.d.StorageCapacity != nil && *u.StorageCapacity < *sp.d.StorageCapacity {
			writeError(w, Response{
				Status: http.StatusBadRequest, Code: api.CodeStorageCapacityShrink,
				Detail: "A reservation can only be enlarged",
			})

			return
		}
		c := *u.StorageCapacity
		sp.d.StorageCapacity = &c
	}
	if u.VersioningEnabled != nil {
		v := *u.VersioningEnabled
		sp.d.VersioningEnabled = &v
	}
	if u.Title != nil {
		sp.d.Title = *u.Title
	}
	writeJSON(w, http.StatusOK, sp.d)
}

func (s *Server) deleteSpace(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if sp := s.spaceOfLocked(w, r, m); sp != nil {
		for _, snap := range s.snapshotsOfLocked(sp.d.ID) {
			if s.restoringLocked(snap.ID) {
				writeError(w, Response{Status: http.StatusConflict, Code: api.CodeSnapshotRestoring, Detail: "restoring"})

				return
			}
		}
		// The API deletes the snapshots of a storage space with it.
		for _, snap := range s.snapshotsOfLocked(sp.d.ID) {
			delete(s.snapshots, snap.ID)
		}
		delete(s.spaces, sp.d.ID)
		sp.d.Status = spaceDeleted
		sp.d.DeletedAt = new(time.Now().UTC())
		s.deleted = append(s.deleted, sp)
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *Server) listMembers(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sp := s.spaceOfLocked(w, r, m)
	if sp == nil {
		return
	}
	owner := s.machines[sp.owner]
	users := []api.DataroomUser{{
		UserID: owner.machineID, UserEmail: owner.clientID, Role: "owner", PublicKey: owner.activeKey,
	}}
	for _, mb := range sp.members {
		pub := mb.Key.Recipient().String()
		users = append(users, api.DataroomUser{
			UserID: "user-" + mb.Email, UserEmail: mb.Email, Role: mb.Role, PublicKey: pub, CurrentPublicKey: &pub,
		})
	}
	writeJSON(w, http.StatusOK, users)
}

func (s *Server) addMember(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	var body struct {
		Email string `json:"user_email"`
		Role  string `json:"role"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Email == "" || body.Role == "" {
		writeError(w, Response{Status: http.StatusUnprocessableEntity, Detail: "invalid body"})

		return
	}
	key, err := crypto.GenerateKeyPair()
	if err != nil {
		writeError(w, Response{Status: http.StatusInternalServerError, Detail: err.Error()})

		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sp := s.spaceOfLocked(w, r, m)
	if sp == nil {
		return
	}
	if sp.d.Restoring() {
		writeError(w, Response{Status: http.StatusConflict, Code: api.CodeDataroomNotRestored, Detail: "restoring"})

		return
	}
	sp.members = append(sp.members, Member{Email: body.Email, Role: body.Role, Key: key})
	pub := key.Recipient().String()
	writeJSON(w, http.StatusOK, api.DataroomUser{
		UserID: "user-" + body.Email, UserEmail: body.Email, Role: body.Role, PublicKey: pub, CurrentPublicKey: &pub,
	})
}

// removeMember removes a member by its user ID ("user-" + its email, as listMembers answers); the
// owner cannot be removed.
func (s *Server) removeMember(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sp := s.spaceOfLocked(w, r, m)
	if sp == nil {
		return
	}
	i := slices.IndexFunc(sp.members, func(mb Member) bool { return "user-"+mb.Email == r.PathValue("uid") })
	if i < 0 {
		writeError(w, Response{Status: http.StatusNotFound, Detail: "User not found"})

		return
	}
	sp.members = slices.Delete(sp.members, i, i+1)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) rekey(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	var body struct {
		Enc string `json:"session_private_key_enc"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Enc == "" {
		writeError(w, Response{Status: http.StatusUnprocessableEntity, Detail: "invalid body"})

		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sp := s.spaceOfLocked(w, r, m)
	if sp == nil {
		return
	}
	if sp.d.Restoring() {
		writeError(w, Response{Status: http.StatusConflict, Code: api.CodeDataroomNotRestored, Detail: "restoring"})

		return
	}
	sp.rekeys = append(sp.rekeys, body.Enc)
	sp.d.SessionPrivateKeyEnc = body.Enc
	w.WriteHeader(http.StatusNoContent)
}

// — Enrollment ————————————————————————————————————————————————————————————————————————————

func (s *Server) enrollCreate(w http.ResponseWriter, r *http.Request) {
	var req api.EnrollmentRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.AgeRecipient == "" || req.SigningJWK.Kid == "" {
		writeError(w, Response{Status: http.StatusUnprocessableEntity, Detail: "invalid body"})

		return
	}
	s.mu.Lock()
	s.enrollSeq++
	id := "enr-" + strconv.Itoa(s.enrollSeq)
	s.enrollments[id] = req
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, api.Enrollment{
		EnrollmentID: id, Fingerprint: machinekey.Fingerprint(req.SigningJWK.Kid, req.AgeRecipient),
		ApprovalURI: s.URL() + "/approve/" + id, ExpiresIn: 600, Interval: 1,
	})
}

// enrollGet answers the programmed state; an approved enrollment registers its machine, whose
// client ID is "enrolled-<enrollment ID>".
func (s *Server) enrollGet(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := r.PathValue("id")
	req, ok := s.enrollments[id]
	if !ok {
		writeError(w, Response{Status: http.StatusNotFound, Detail: "Enrollment not found"})

		return
	}
	if s.enrollState != api.EnrollmentApproved {
		writeJSON(w, http.StatusOK, api.EnrollmentStatus{State: s.enrollState})

		return
	}
	clientID, machineID := "enrolled-"+id, "machine-enrolled-"+id
	if _, ok := s.machines[clientID]; !ok {
		s.machines[clientID] = &machine{clientID: clientID, machineID: machineID, activeKey: req.AgeRecipient}
	}
	org, endpoint, issuer := req.OrganizationID, s.URL()+"/token", s.URL()
	writeJSON(w, http.StatusOK, api.EnrollmentStatus{
		State: api.EnrollmentApproved, MachineID: &machineID, OrganizationID: &org, ClientID: &clientID,
		Issuer: &issuer, TokenEndpoint: &endpoint,
	})
}

// — Snapshots —————————————————————————————————————————————————————————————————————————————

// ownedSpaceLocked returns the storage space of the request's {id} when m owns it; otherwise it
// writes the API's refusal (404, or 403 ROLE_FORBIDDEN to a member) and returns nil.
func (s *Server) ownedSpaceLocked(w http.ResponseWriter, r *http.Request, m *machine) *space {
	sp := s.spaceOfLocked(w, r, m)
	if sp == nil {
		return nil
	}
	if sp.owner != m.clientID {
		writeError(w, Response{Status: http.StatusForbidden, Code: api.CodeRoleForbidden, Detail: "owner or admin"})

		return nil
	}

	return sp
}

// snapshotOfLocked returns the snapshot of the request's {sid} when m owns its storage space, or
// nil once the API's refusal is written: 404 SNAPSHOT_NOT_FOUND only when it does not exist; one
// the caller cannot manage is 403, NOT_A_MEMBER or ROLE_FORBIDDEN, as the API answers.
func (s *Server) snapshotOfLocked(w http.ResponseWriter, r *http.Request, m *machine) *api.DataroomSnapshot {
	return s.snapshotByIDLocked(w, r.PathValue("sid"), m)
}

func (s *Server) snapshotByIDLocked(w http.ResponseWriter, id string, m *machine) *api.DataroomSnapshot {
	snap, ok := s.snapshots[id]
	if !ok {
		writeError(w, Response{Status: http.StatusNotFound, Code: api.CodeSnapshotNotFound, Detail: "Snapshot not found"})

		return nil
	}
	sp := s.spaces[snap.DataroomID]
	switch {
	case sp == nil:
		writeError(w, Response{Status: http.StatusNotFound, Code: api.CodeDataroomNotFound, Detail: "Dataroom not found"})
	case sp.owner == m.clientID:
		return snap
	case slices.ContainsFunc(sp.members, func(mb Member) bool { return mb.Email == m.clientID }):
		writeError(w, Response{Status: http.StatusForbidden, Code: api.CodeRoleForbidden, Detail: "owner or admin"})
	default:
		writeError(w, Response{Status: http.StatusForbidden, Code: api.CodeNotAMember, Detail: "not a member"})
	}

	return nil
}

// restoringLocked reports whether a storage space is still being restored from snapshot id.
func (s *Server) restoringLocked(id string) bool {
	for _, sp := range s.spaces {
		if sp.d.SourceSnapshotID != nil && *sp.d.SourceSnapshotID == id &&
			sp.d.RestoreStatus != nil && *sp.d.RestoreStatus == api.RestoreStatusRestoring {
			return true
		}
	}

	return false
}

func (s *Server) createSnapshot(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	var body struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Name == "" {
		writeError(w, Response{Status: http.StatusUnprocessableEntity, Detail: "invalid body"})

		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sp := s.ownedSpaceLocked(w, r, m)
	if sp == nil {
		return
	}
	for _, snap := range s.snapshotsOfLocked(sp.d.ID) {
		if snap.Name == body.Name {
			writeError(w, Response{
				Status: http.StatusConflict, Code: api.CodeSnapshotNameTaken, Detail: "name taken",
				Header: map[string]string{"X-Data-ID": snap.ID},
			})

			return
		}
	}
	writeJSON(w, http.StatusCreated, s.addSnapshotLocked(sp.d.ID, body.Name, s.snapshotSize))
}

func (s *Server) listSnapshots(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sp := s.ownedSpaceLocked(w, r, m)
	if sp == nil {
		return
	}
	items := s.snapshotsOfLocked(sp.d.ID)
	if items == nil {
		items = []api.DataroomSnapshot{}
	}
	writeJSON(w, http.StatusOK, api.DataroomSnapshotPage{Items: items, Total: len(items), Page: 1, Pages: 1})
}

func (s *Server) getSnapshot(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if snap := s.snapshotOfLocked(w, r, m); snap != nil {
		writeJSON(w, http.StatusOK, snap)
	}
}

func (s *Server) deleteSnapshot(w http.ResponseWriter, r *http.Request) {
	m := s.caller(w, r)
	if m == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := s.snapshotOfLocked(w, r, m)
	if snap == nil {
		return
	}
	if s.restoringLocked(snap.ID) {
		writeError(w, Response{Status: http.StatusConflict, Code: api.CodeSnapshotRestoring, Detail: "restoring"})

		return
	}
	delete(s.snapshots, snap.ID)
	w.WriteHeader(http.StatusNoContent)
}

// restoreSpace is POST /dataroom with source_snapshot_id: the restore of a snapshot into a new
// storage space owned by m, read-only while its restore status is set (see SetRestoreStatus). The
// same title restored again by the same owner answers the space already restored, 200.
func (s *Server) restoreSpace(
	w http.ResponseWriter, m *machine, title, snapshotID, sessionPublic, sessionPrivateEnc, masterKey string,
	capacity *int64, versioning *bool,
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := s.snapshotByIDLocked(w, snapshotID, m)
	if snap == nil {
		return
	}
	src := s.spaces[snap.DataroomID]
	for _, sp := range s.spaces {
		if sp.owner == m.clientID && sp.d.Title == title && sp.d.SourceSnapshotID != nil {
			writeJSON(w, http.StatusOK, sp.d)

			return
		}
	}
	if masterKey != "" && (s.orgKey == nil || s.orgKey.Recipient().String() != masterKey) {
		writeError(w, Response{Status: http.StatusConflict, Code: api.CodeMasterKeyMismatch, Detail: "mismatch"})

		return
	}
	if sessionPublic != src.d.SessionPublicKey {
		writeError(w, Response{Status: http.StatusUnprocessableEntity, Code: api.CodeRestoreSessionKeyMismatch,
			Detail: "session key mismatch"})

		return
	}
	if capacity != nil && *capacity < snap.Size {
		writeError(w, Response{Status: http.StatusBadRequest, Code: api.CodeRestoreCapacityTooSmall, Detail: "too small"})

		return
	}
	s.spaceSeq++
	d := api.Dataroom{
		ID: "dr-new-" + strconv.Itoa(s.spaceSeq), Title: title, SessionPublicKey: sessionPublic,
		SessionPrivateKeyEnc: sessionPrivateEnc, NodeNameSaltEnc: src.d.NodeNameSaltEnc,
		CreatedAt: time.Now().UTC(), Role: "owner", Status: "active", StorageCapacity: capacity,
		VersioningEnabled: src.d.VersioningEnabled, SourceSnapshotID: &snap.ID,
	}
	if versioning != nil {
		d.VersioningEnabled = versioning
	}
	if s.restoreStatus != "" {
		d.RestoreStatus = new(s.restoreStatus)
	}
	s.spaces[d.ID] = &space{d: d, owner: m.clientID}
	writeJSON(w, http.StatusAccepted, d)
}
