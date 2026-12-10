package retycclient

import (
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/retyc/retyc-cli/core/api"
	"github.com/retyc/retyc-cli/core/config"
	"github.com/retyc/retyc-cli/core/errkind"
	"github.com/retyc/retyc-cli/core/service"
)

// Error is every error a Client method returns: the core's error, classified. Message is the
// error's text; Err the core's error itself, reachable through errors.Is/As.
type Error struct {
	// Op names the operation, e.g. "space create".
	Op      string
	Message string
	// Kind is the stable classification of the error (the Kind* constants), the one retyc-cli
	// prints with --json. The Is* predicates branch on it, never on the text of Message.
	Kind string
	// Status is the HTTP status of an API refusal, 0 for any other error.
	Status int
	// Code is the API's stable code of a refusal (X-Error-Code), "" when it sent none.
	Code string
	// Detail is the API's own wording of a refusal: informative only, it may change.
	Detail string
	// Err is the core's error.
	Err error
}

func (e *Error) Error() string {
	return fmt.Sprintf("retyc %s: %s", e.Op, e.Message)
}

func (e *Error) Unwrap() error { return e.Err }

// Sentinels matched by errors.Is on an *Error.
var (
	// ErrMachineRefused: the Retyc side refuses the machine account, disabled or deleted (kind
	// auth_required or unauthenticated). Disabling is reversible, with the same keys.
	ErrMachineRefused = errors.New("machine account refused by Retyc (disabled or deleted)")
	// ErrConfig: the configuration of the machine account is refused (kind config, or the
	// core's config.ErrMachineConfig).
	ErrConfig = errors.New("machine account configuration refused")
	// ErrEnrollmentExpired: the enrollment request expired unanswered; enrolling again in the same
	// directory reuses its keys.
	ErrEnrollmentExpired = errors.New("machine enrollment expired")
	// ErrEnrollmentDenied: an administrator denied the enrollment request.
	ErrEnrollmentDenied = errors.New("machine enrollment denied")
)

// Is matches the sentinels above, from the kind of the error.
func (e *Error) Is(target error) bool {
	switch target {
	case ErrEnrollmentDenied:
		return e.Kind == KindEnrollmentDenied
	case ErrEnrollmentExpired:
		return e.Kind == KindEnrollmentExpired
	case ErrMachineRefused:
		return e.Kind == KindAuthRequired || e.Kind == KindUnauthenticated
	case ErrConfig:
		// A plan without machine accounts is told as forbidden but stays a configuration
		// refusal: the core's error wraps config.ErrMachineConfig all the same.
		return e.Kind == KindConfig || errors.Is(e.Err, config.ErrMachineConfig)
	}

	return false
}

// The kinds this driver tells apart: those of the core's errkind, the classification retyc-cli
// prints with --json. A kind is never renamed nor given another meaning; one unknown here matches
// none of the predicates below, like the generic "error".
const (
	KindAuthRequired      = errkind.AuthRequired
	KindConfig            = errkind.Config
	KindRateLimited       = errkind.RateLimited
	KindStorageExceeded   = errkind.StorageExceeded
	KindPlanExceeded      = errkind.PlanExceeded
	KindCapacityTooSmall  = errkind.CapacityTooSmall
	KindCapacityShrink    = errkind.CapacityShrink
	KindUnauthenticated   = errkind.Unauthenticated
	KindForbidden         = errkind.Forbidden
	KindNotFound          = errkind.NotFound
	KindGone              = errkind.Gone
	KindConflict          = errkind.Conflict
	KindInvalid           = errkind.Invalid
	KindCLITooOld         = errkind.CLITooOld
	KindAPIError          = errkind.APIError
	KindError             = errkind.Error
	KindEnrollmentExpired = errkind.EnrollExpired
	KindEnrollmentDenied  = errkind.EnrollDenied
)

// classify wraps err, from the core, into an *Error of operation op; nil stays nil and an *Error
// is returned as is. Every identity of this driver is a machine account: errkind classifies an
// API 401 as the account refused (auth_required).
func classify(op string, err error) error {
	if err == nil {
		return nil
	}
	if e, ok := errors.AsType[*Error](err); ok {
		return e
	}
	e := &Error{Op: op, Message: err.Error(), Kind: errkind.Of(err, true), Err: err}
	if httpErr, ok := errors.AsType[*api.HTTPError](err); ok {
		e.Status, e.Code, e.Detail = httpErr.Status, httpErr.Code, errkind.Detail(httpErr)
	}

	return e
}

// asError returns err as an *Error.
func asError(err error) (*Error, bool) { return errors.AsType[*Error](err) }

// hasCode reports whether err is an *Error the API refused with its stable code.
func hasCode(err error, code string) bool {
	e, ok := asError(err)

	return ok && e.Code == code
}

// hasKind reports whether err is an *Error of one of kinds.
func hasKind(err error, kinds ...string) bool {
	e, ok := errors.AsType[*Error](err)

	return ok && slices.Contains(kinds, e.Kind)
}

// IsStorageExhausted reports whether err is a refusal for lack of storage: a reservation the
// owner's plan cannot hold (plan_exceeded) or, by prudence, a write refused for lack of storage
// (storage_exceeded).
func IsStorageExhausted(err error) bool { return hasKind(err, KindPlanExceeded, KindStorageExceeded) }

// IsValidation reports whether err is the API's validation refusing the request: kind invalid (a
// 400 or 422 not classified further).
func IsValidation(err error) bool { return hasKind(err, KindInvalid) }

// IsCapacityRefused reports whether err is a reservation below the API's minimum
// (capacity_too_small).
func IsCapacityRefused(err error) bool { return hasKind(err, KindCapacityTooSmall) }

// IsNotEnlarged reports whether err is the API's refusal to shrink a storage reservation
// (capacity_shrink).
func IsNotEnlarged(err error) bool { return hasKind(err, KindCapacityShrink) }

// IsNotFound reports whether err is a missing resource, the API's 404 or 410 (not_found, gone).
func IsNotFound(err error) bool { return hasKind(err, KindNotFound, KindGone) }

// IsSpaceGone reports whether the storage space certainly does not exist: the API itself answered
// so, a 404 carrying its DATAROOM_NOT_FOUND code, or the ID is one no storage space can have
// (checkSpaceID, no request sent). The API tells a space the caller cannot reach with a 403, so this
// never means "no access"; a 404 without the code comes from elsewhere (a wrong base URL, a proxy)
// and says nothing of the space.
func IsSpaceGone(err error) bool {
	e, ok := errors.AsType[*Error](err)
	if !ok {
		return false
	}
	if e.Status == 0 {
		return e.Kind == KindNotFound && e.Err == nil
	}

	return e.Status == http.StatusNotFound && e.Code == api.CodeDataroomNotFound
}

// IsMachineRefused reports whether the machine account is refused, disabled or deleted: see
// ErrMachineRefused.
func IsMachineRefused(err error) bool { return errors.Is(err, ErrMachineRefused) }

// IsConfig reports whether the machine account's configuration is refused: see ErrConfig.
func IsConfig(err error) bool { return errors.Is(err, ErrConfig) }

// IsEnrollParams reports whether err is the library refusing the parameters of an enrollment
// before any request (an organization ID that is no UUID, a display name too long): a
// configuration error (IsConfig) that Retyc never saw.
func IsEnrollParams(err error) bool {
	_, ok := errors.AsType[*service.EnrollParamError](err)

	return ok
}

// IsForbidden reports whether the API answered 403 (a viewer, a storage space over its plan).
func IsForbidden(err error) bool { return hasKind(err, KindForbidden) }

// IsRateLimited reports whether the API's rate limit held after the core's own retries.
func IsRateLimited(err error) bool { return hasKind(err, KindRateLimited) }

// IsCLITooOld reports whether the API refused the Retyc library of this driver as older than the
// minimum it accepts (426): the driver must be upgraded.
func IsCLITooOld(err error) bool { return hasKind(err, KindCLITooOld) }
