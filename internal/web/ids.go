package web

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/retyc/retycfs-k8s-csi/internal/retycclient"
)

// maxIDLength bounds an ID taken from the URL.
const maxIDLength = 128

// pathID returns the path value name, refused with 400 unless it is a plain ID (letters, digits and
// "-_:.@", not "." nor ".."): it goes into the Retyc API's paths and into the audit log, where
// "..", a slash or a line break would mean something else.
func pathID(r *http.Request, name string) (string, error) {
	v := r.PathValue(name)
	if v == "" || v == "." || v == ".." || len(v) > maxIDLength || strings.IndexFunc(v, func(c rune) bool {
		return (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && !strings.ContainsRune("-_:.@", c)
	}) >= 0 {
		return "", errorf(http.StatusBadRequest, fmt.Sprintf("invalid %s", name))
	}

	return v, nil
}

// pathIDs returns the path values names (see pathID), failing at the first invalid one.
func pathIDs(r *http.Request, names ...string) ([]string, error) {
	out := make([]string, 0, len(names))
	for _, n := range names {
		v, err := pathID(r, n)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}

	return out, nil
}

// space returns the storage space spaceID as the identity's listing gives it, 404 when the identity
// does not see it (an ID is only ever acted on as the API spells it), 409 when it is deleted and only
// listed until the API purges it.
func space(ctx context.Context, retyc *retycclient.Client, spaceID string) (*retycclient.Space, error) {
	list, err := retyc.ListSpaces(ctx)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(list.Items, func(sp retycclient.Space) bool { return sp.ID == spaceID })
	if i < 0 {
		return nil, errorf(http.StatusNotFound, fmt.Sprintf("the identity sees no storage space %s", spaceID))
	}
	if list.Items[i].Deleted() {
		return nil, errorf(http.StatusConflict, fmt.Sprintf("storage space %s is being deleted", spaceID))
	}

	return &list.Items[i], nil
}
