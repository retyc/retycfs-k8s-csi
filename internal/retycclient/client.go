// Package retycclient is the CSI driver's only way to talk to the Retyc API, through the Retyc
// library github.com/retyc/retyc-cli/core: the code retyc-cli runs, imported rather than
// executed. Storage space creation is entangled with the AGE key/crypto stack (GetActiveKey,
// rekeys), which lives there and is not something to reimplement against the raw HTTP API.
//
// A Client serves several machine identities in one process. Each identity gets its own session
// (keys parsed in memory, token source, API client), never shared with another; nothing of its keys
// is written to disk nor logged. Only Enroll writes keys, into the directory its caller gives
// (EnrollParams.Dir), as `retyc machine enroll` does. Errors are classified by the library's errkind, the
// classification retyc-cli prints with --json: the Is* predicates branch on the kind, never on the
// text of the error.
package retycclient

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"k8s.io/klog/v2"

	"github.com/retyc/retyc-cli/core/api"
	"github.com/retyc/retyc-cli/core/config"
	"github.com/retyc/retyc-cli/core/service"

	"github.com/retyc/retycfs-k8s-csi/internal/identity"
)

// Options configure a Client.
type Options struct {
	// BaseURL is the Retyc API, e.g. https://api.retyc.com.
	BaseURL string
	// Insecure skips the TLS checks (development builds only, see main).
	Insecure bool
	// UserAgent of every request (see UserAgent).
	UserAgent string
	// RetryMaxWait and RetryMaxAttempts bound the replays of a request the API answers 429.
	RetryMaxWait     time.Duration
	RetryMaxAttempts int
	// Timeout bounds every call but Enroll. Zero means no timeout.
	Timeout time.Duration
	// Transport replaces the library's base transport (tests); nil keeps it.
	Transport http.RoundTripper
}

// maxSessions bounds the sessions kept, one per identity.
const maxSessions = 256

// Client calls the Retyc API as one machine identity (see WithIdentity), or without one (Enroll).
type Client struct {
	opts     Options
	base     http.RoundTripper
	sessions *sessions
	identity *identity.Credentials
}

// New returns a Client without an identity (see WithIdentity). The private CAs of the environment
// (SSL_CERT_FILE, SSL_CERT_DIR) are loaded once, by the first call.
func New(opts Options) (*Client, error) {
	if u, err := url.Parse(opts.BaseURL); err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return nil, fmt.Errorf("retycclient: the API base URL %q is not an http(s) URL", opts.BaseURL)
	}
	if opts.RetryMaxWait <= 0 {
		opts.RetryMaxWait = config.DefaultRetryMaxWait
	}
	if opts.RetryMaxAttempts <= 0 {
		opts.RetryMaxAttempts = config.DefaultRetryMaxAttempts
	}
	if err := initTLSRoots(); err != nil {
		return nil, err
	}

	return &Client{opts: opts, base: baseTransport(opts), sessions: &sessions{max: maxSessions}}, nil
}

var (
	tlsOnce sync.Once
	errTLS  error
)

// initTLSRoots loads the private CAs of the environment into the library's transports.
func initTLSRoots() error {
	tlsOnce.Do(func() { errTLS = api.InitTLSRoots() })

	return errTLS
}

// WithIdentity returns a copy of c that calls as creds, sharing c's sessions. c is unchanged.
func (c *Client) WithIdentity(creds *identity.Credentials) *Client {
	clone := *c
	clone.identity = creds

	return &clone
}

// noPassphrase is the passphrase reader of a machine account: the library never asks one of it.
func noPassphrase() (string, error) {
	return "", fmt.Errorf("%w: a machine account has no key passphrase", config.ErrMachineConfig)
}

// call runs fn with the session of c's identity, bounded by c's timeout, and classifies its error.
// A 401 of the API is replayed once with a new access token before the account is taken for
// refused; a refused account or a refused configuration drops the session. A panic of the library
// becomes an error.
func (c *Client) call(ctx context.Context, op string, fn func(ctx context.Context, s *session) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			klog.Errorf("retycclient: %s panicked: %v\n%s", op, r, debug.Stack())
			err = &Error{Op: op, Message: fmt.Sprintf("internal error: %v", r), Kind: KindError}
			// The session may be left half updated.
			if c.identity != nil {
				c.sessions.forget(c.identity)
			}
		}
	}()
	if c.identity == nil {
		return classify(op, fmt.Errorf("%w: no identity", config.ErrMachineConfig))
	}
	if c.opts.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.opts.Timeout)
		defer cancel()
	}
	s, err := c.sessions.get(c, c.identity)
	if err != nil {
		return classify(op, err)
	}
	err = fn(ctx, s)
	if httpErr, ok := errors.AsType[*api.HTTPError](err); ok && httpErr.Status == http.StatusUnauthorized {
		s.src.Expire()
		err = fn(ctx, s)
	}
	err = classify(op, err)
	if IsMachineRefused(err) || IsConfig(err) {
		c.sessions.forget(c.identity)
	}

	return err
}

// checkSpaceID refuses an ID that is not one segment of a URL path: the library puts it in the
// request's path as is, and "X/user/U" would name another resource of the API. No storage space
// has such an ID: it is reported as not found (a DeleteVolume of it succeeds, idempotent).
func checkSpaceID(op, id string) error {
	if id == "" || strings.ContainsAny(id, "/?#%\\ \t\r\n") {
		return &Error{Op: op, Message: fmt.Sprintf("invalid storage space ID %q", id), Kind: KindNotFound}
	}

	return nil
}

// SpaceCreateResult is the storage space created.
type SpaceCreateResult struct {
	ID    string
	Title string
}

// CreateSpace creates a new storage space titled title (the CSI volume name, always unique). A
// non-nil capacity reserves that many bytes on the owner's plan; a non-nil versioning sets it.
// Nil leaves the API's default.
func (c *Client) CreateSpace(
	ctx context.Context, title string, capacity *int64, versioning *bool,
) (*SpaceCreateResult, error) {
	var result *service.CreateDataroomResult
	err := c.call(ctx, "space create", func(ctx context.Context, s *session) error {
		var err error
		result, err = service.CreateDataroom(ctx, s.cfg, s.api, title,
			api.DataroomOptions{StorageCapacity: capacity, VersioningEnabled: versioning}, noPassphrase)

		return err
	})
	if err != nil {
		return nil, err
	}
	for _, w := range result.Warnings {
		klog.Warningf("retyc space create %s: %s", result.ID, w)
	}

	return &SpaceCreateResult{ID: result.ID, Title: result.Title}, nil
}

// UpdateSpace changes the storage reservation and/or the versioning of storage space id; only the
// non-nil settings are sent, and with both nil nothing is. The reservation can only be enlarged:
// the API refuses a shrink (capacity_shrink) and accepts the current value without effect.
func (c *Client) UpdateSpace(ctx context.Context, id string, capacity *int64, versioning *bool) error {
	if capacity == nil && versioning == nil {
		return nil
	}

	if err := checkSpaceID("space set", id); err != nil {
		return err
	}

	return c.call(ctx, "space set", func(ctx context.Context, s *session) error {
		_, err := service.UpdateDataroom(ctx, s.api, id, api.DataroomUpdate{
			DataroomOptions: api.DataroomOptions{StorageCapacity: capacity, VersioningEnabled: versioning},
		})

		return err
	})
}

// SpaceDeleteResult is the storage space deleted.
type SpaceDeleteResult struct {
	SpaceID string
}

// DeleteSpace deletes the whole storage space identified by id.
func (c *Client) DeleteSpace(ctx context.Context, id string) (*SpaceDeleteResult, error) {
	if err := checkSpaceID("space rm", id); err != nil {
		return nil, err
	}
	err := c.call(ctx, "space rm", func(ctx context.Context, s *session) error {
		return s.api.DeleteDataroom(ctx, id)
	})
	if err != nil {
		return nil, err
	}

	return &SpaceDeleteResult{SpaceID: id}, nil
}

// Space is a storage space (only the fields this driver needs).
type Space struct {
	ID        string
	Title     string
	CreatedAt time.Time
	// StorageCapacity is the reserved capacity in bytes; nil when the storage space is bounded by the
	// owner's plan instead (no reservation).
	StorageCapacity *int64
	// StorageUsed is the storage the space's files take, in bytes.
	StorageUsed int64
	// VersioningEnabled is nil when the API predates the setting (versioning on).
	VersioningEnabled *bool
	// Role is the identity's role in the storage space: RoleOwner for the spaces it created (or was
	// given). Empty when the API predates the field.
	Role string
	// SourceSnapshotID is the snapshot the storage space was restored from, nil when it was not
	// restored.
	SourceSnapshotID *string
	// RestoreStatus is RestoreRestoring while the space is being restored from a snapshot,
	// RestoreFailed when the restore gave up, "" otherwise. The space refuses writes while set.
	RestoreStatus string
	// SnapshotsCount is the number of snapshots the space holds: only GetSpace reports it, nil
	// elsewhere and on an API that predates snapshots.
	SnapshotsCount *int
	// Status is SpaceActive, SpaceExpired or SpaceDeleted: a deletion is asynchronous, and a deleted
	// space stays listed, with DeletedAt, until it is purged. Empty on an API that predates it.
	Status    string
	DeletedAt *time.Time
}

// Statuses of a storage space.
const (
	SpaceActive  = "active"
	SpaceExpired = "expired"
	SpaceDeleted = "deleted"
)

// Deleted reports whether the space is deleted, and only listed until it is purged.
func (sp *Space) Deleted() bool { return sp.Status == SpaceDeleted || sp.DeletedAt != nil }

// SpaceList is the result of ListSpaces.
type SpaceList struct {
	Items []Space
}

// ListSpaces returns every storage space visible to the identity, all pages walked.
func (c *Client) ListSpaces(ctx context.Context) (*SpaceList, error) {
	var list SpaceList
	err := c.call(ctx, "space ls", func(ctx context.Context, s *session) error {
		result, err := service.ListDatarooms(ctx, s.api)
		if err != nil {
			return err
		}
		list.Items = make([]Space, 0, len(result.Items))
		for i := range result.Items {
			list.Items = append(list.Items, spaceOf(&result.Items[i]))
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return &list, nil
}

// UserQuota is the identity's quota, whose field names follow the API (count_dataroom: the storage
// spaces). Nil MaxCountDataroom means unlimited. There is no per-space size cap in the API — only
// these account-wide totals.
type UserQuota struct {
	CountDataroom    int
	MaxCountDataroom *int
	UsedStorage      int64
	MaxStorage       int64
	IsUploadReadOnly bool
}

// Quota returns the identity's current quota usage/limits.
func (c *Client) Quota(ctx context.Context) (*UserQuota, error) {
	var q *api.UserQuota
	err := c.call(ctx, "user quota", func(ctx context.Context, s *session) error {
		var err error
		q, err = s.api.GetQuota(ctx)

		return err
	})
	if err != nil {
		return nil, err
	}

	return &UserQuota{
		CountDataroom: q.CountDataroom, MaxCountDataroom: q.MaxCountDataroom, UsedStorage: q.UsedStorage,
		MaxStorage: q.MaxStorage, IsUploadReadOnly: q.IsUploadReadOnly,
	}, nil
}

// HasSpaceQuota reports whether one more storage space can be created.
func (q *UserQuota) HasSpaceQuota() bool {
	return q.MaxCountDataroom == nil || q.CountDataroom < *q.MaxCountDataroom
}

// AuthStatusCheck obtains an access token for the machine account and checks that its AGE key is
// the account's active one, as `retyc auth status` does: a machine refused wraps
// ErrMachineRefused, a key mismatch ErrConfig.
func (c *Client) AuthStatusCheck(ctx context.Context) error {
	return c.call(ctx, "auth status", func(ctx context.Context, s *session) error {
		st, err := service.MachineAuthStatus(ctx, s.api, s.src, s.id)
		if err == nil && st.Refused && st.RefusedBy == service.RefusedByAPI {
			// The API's 401 is told as Refused, not as the error call replays: the cached token
			// may be the one refused, so it is replaced once here, as call does for the others. A
			// refusal of the identity provider is final: asking it again would not change it.
			s.src.Expire()
			st, err = service.MachineAuthStatus(ctx, s.api, s.src, s.id)
		}
		if err != nil {
			return err
		}
		if st.Refused {
			return &Error{Op: "auth status", Message: "not authenticated: " + ErrMachineRefused.Error(), Kind: KindAuthRequired}
		}

		return nil
	})
}

// Roles of a storage space member: RoleViewer is the read-only one (the live tests add one),
// RoleOwner that of the account the storage space belongs to.
const (
	RoleViewer = "viewer"
	RoleOwner  = "owner"
)

// Member is a member of a storage space (only the fields this driver needs).
type Member struct {
	// UserID identifies the member's account, for RemoveMember.
	UserID string
	Email  string
	// Name is the account's full name, "" when it has none.
	Name string
	// Role is RoleOwner, admin, editor, contributor or viewer.
	Role string
}

// ListMembers returns the members of storage space id, its owner included (the identity, for the
// spaces it created). The API's answer is the accounts holding a key of the space: it tells nothing
// of an invitation that would be pending.
func (c *Client) ListMembers(ctx context.Context, spaceID string) ([]Member, error) {
	if err := checkSpaceID("space user ls", spaceID); err != nil {
		return nil, err
	}
	var members []Member
	err := c.call(ctx, "space user ls", func(ctx context.Context, s *session) error {
		users, err := s.api.GetDataroomUsers(ctx, spaceID)
		if err != nil {
			return err
		}
		members = make([]Member, 0, len(users))
		for _, u := range users {
			members = append(members, Member{UserID: u.UserID, Email: u.UserEmail, Name: u.UserFullName, Role: u.Role})
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return members, nil
}

// AddMember adds email to storage space id with role, and rekeys the space for it.
func (c *Client) AddMember(ctx context.Context, spaceID, email, role string) error {
	if err := checkSpaceID("space user add", spaceID); err != nil {
		return err
	}

	return c.call(ctx, "space user add", func(ctx context.Context, s *session) error {
		return service.AddDataroomUser(ctx, s.cfg, s.api, spaceID, email, role, noPassphrase)
	})
}

// RemoveMember removes the account userID (Member.UserID) from storage space spaceID, and rekeys the
// space for the members left.
func (c *Client) RemoveMember(ctx context.Context, spaceID, userID string) error {
	if err := checkSpaceID("space user rm", spaceID); err != nil {
		return err
	}
	if userID == "" || strings.ContainsAny(userID, "/?#%\\ \t\r\n") {
		return &Error{Op: "space user rm", Message: fmt.Sprintf("invalid user ID %q", userID), Kind: KindNotFound}
	}

	return c.call(ctx, "space user rm", func(ctx context.Context, s *session) error {
		return service.RemoveDataroomUser(ctx, s.cfg, s.api, spaceID, userID, noPassphrase)
	})
}

// Events of an enrollment.
const (
	EnrollPending = service.EnrollPending
	EnrollDenied  = service.EnrollDenied
	EnrollExpired = service.EnrollExpired
)

// EnrollEvent is one step of an enrollment. Only Event is always set: the other fields belong to
// the events that carry them.
type EnrollEvent struct {
	Event          string
	EnrollmentID   string
	Fingerprint    string
	ApprovalURI    string
	ExpiresAt      time.Time
	MachineID      string
	OrganizationID string
	ClientID       string
}

// EnrollParams are the arguments of an enrollment. Name and ClusterUID are optional.
type EnrollParams struct {
	OrganizationID string
	Dir            string
	Name           string
	ClusterUID     string
}

// enrollParams validates p as retyc-cli's machine enroll does, before any network call: the
// machine's name defaults to the host name.
func enrollParams(p EnrollParams) (service.EnrollParams, error) {
	out := service.EnrollParams{OrganizationID: p.OrganizationID, Dir: p.Dir, DisplayName: p.Name}
	if out.DisplayName == "" {
		name, err := service.DefaultMachineName()
		if err != nil {
			return service.EnrollParams{}, err
		}
		out.DisplayName = name
	}
	if p.ClusterUID != "" {
		uid := p.ClusterUID
		out.ClusterUID = &uid
	}

	return service.ValidateEnrollParams(out)
}

// Enroll enrolls a machine account in p.Dir and calls emit with each event as it comes (pending
// first, then approved, denied or expired). It blocks as long as the request lives: the client's
// timeout does not apply, only ctx. It returns nil once approved; ErrEnrollmentExpired (enroll
// again with the same directory: its keys are reused) or ErrEnrollmentDenied for those outcomes.
// The client's identity is not used: enrolling needs no login.
func (c *Client) Enroll(ctx context.Context, p EnrollParams, emit func(EnrollEvent)) (err error) {
	const op = "machine enroll"
	defer func() {
		if r := recover(); r != nil {
			klog.Errorf("retycclient: %s panicked: %v\n%s", op, r, debug.Stack())
			err = &Error{Op: op, Message: fmt.Sprintf("internal error: %v", r), Kind: KindError}
		}
	}()
	params, err := enrollParams(p)
	if err != nil {
		return classify(op, err)
	}

	return classify(op, service.Enroll(ctx, c.apiClient(nil), params, func(ev service.EnrollEvent) {
		emit(EnrollEvent{
			Event: ev.Kind, EnrollmentID: ev.EnrollmentID, Fingerprint: ev.Fingerprint, ApprovalURI: ev.ApprovalURI,
			ExpiresAt: ev.ExpiresAt, MachineID: ev.MachineID, OrganizationID: ev.OrganizationID, ClientID: ev.ClientID,
		})
	}))
}
