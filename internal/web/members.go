package web

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/mail"
	"slices"
	"strings"

	"github.com/retyc/retycfs-k8s-csi/internal/retycclient"
)

// memberRoles are the roles a member can be given here. The owner's is never given, and a role is
// never changed: remove the member and add it again.
var memberRoles = []string{"admin", "editor", retycclient.RoleViewer}

type memberJSON struct {
	UserID string `json:"userID"`
	Email  string `json:"email"`
	Name   string `json:"name"`
	Role   string `json:"role"`
}

func memberOf(m *retycclient.Member) memberJSON {
	return memberJSON{UserID: m.UserID, Email: m.Email, Name: m.Name, Role: m.Role}
}

// listMembers is GET /api/identities/{id}/spaces/{spaceID}/members.
func (s *Server) listMembers(w http.ResponseWriter, r *http.Request) {
	ids, err := pathIDs(r, "id", "spaceID")
	if err != nil {
		fail(w, err)

		return
	}
	retyc, err := s.spaceClient(r, ids[0], ids[1])
	if err != nil {
		fail(w, err)

		return
	}
	members, err := retyc.ListMembers(r.Context(), ids[1])
	if err != nil {
		fail(w, err)

		return
	}
	out := make([]memberJSON, 0, len(members))
	for i := range members {
		out = append(out, memberOf(&members[i]))
	}
	writeJSON(w, http.StatusOK, out)
}

// addMember is POST /api/identities/{id}/spaces/{spaceID}/members, body {"email", "role"}: adds the
// account and rekeys the space for it. It answers 201 and the member.
func (s *Server) addMember(w http.ResponseWriter, r *http.Request) {
	ids, err := pathIDs(r, "id", "spaceID")
	if err != nil {
		fail(w, err)

		return
	}
	id, spaceID := ids[0], ids[1]
	var body struct {
		Email string `json:"email"`
		Role  string `json:"role"`
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())

		return
	}
	member, err := s.doAddMember(r, id, spaceID, strings.TrimSpace(body.Email), body.Role)
	audit(r, "add member", id, fmt.Sprintf("space=%s email=%q role=%q", spaceID, body.Email, body.Role), err)
	if err != nil {
		fail(w, err)

		return
	}
	writeJSON(w, http.StatusCreated, member)
}

func (s *Server) doAddMember(r *http.Request, id, spaceID, email, role string) (*memberJSON, error) {
	if addr, err := mail.ParseAddress(email); err != nil || addr.Address != email {
		return nil, errorf(http.StatusBadRequest, fmt.Sprintf("invalid email address %q", email))
	}
	if !slices.Contains(memberRoles, role) {
		return nil, errorf(http.StatusBadRequest, fmt.Sprintf("role must be one of %s, got %q",
			strings.Join(memberRoles, ", "), role))
	}
	ctx := r.Context()
	retyc, err := s.spaceClient(r, id, spaceID)
	if err != nil {
		return nil, err
	}
	// Adding a member is two calls, the member then the space's key for it: a client gone between
	// them would leave the member without the key. Each call stays bounded by the client's timeout.
	if err := retyc.AddMember(context.WithoutCancel(ctx), spaceID, email, role); err != nil {
		return nil, err
	}
	// The member as the API records it, with its user ID; failing that, as asked.
	out := &memberJSON{Email: email, Role: role}
	if members, err := retyc.ListMembers(ctx, spaceID); err == nil {
		for i := range members {
			if strings.EqualFold(members[i].Email, email) {
				m := memberOf(&members[i])
				out = &m
			}
		}
	}

	return out, nil
}

// removeMember is DELETE /api/identities/{id}/spaces/{spaceID}/members/{userID}: removes a member
// other than the owner, and rekeys the space for the members left.
func (s *Server) removeMember(w http.ResponseWriter, r *http.Request) {
	ids, err := pathIDs(r, "id", "spaceID", "userID")
	if err != nil {
		fail(w, err)

		return
	}
	id, spaceID, userID := ids[0], ids[1], ids[2]
	err = s.doRemoveMember(r, id, spaceID, userID)
	audit(r, "remove member", id, fmt.Sprintf("space=%s user=%s", spaceID, userID), err)
	if err != nil {
		fail(w, err)

		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) doRemoveMember(r *http.Request, id, spaceID, userID string) error {
	ctx := r.Context()
	retyc, err := s.spaceClient(r, id, spaceID)
	if err != nil {
		return err
	}
	members, err := retyc.ListMembers(ctx, spaceID)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(members, func(m retycclient.Member) bool { return m.UserID == userID })
	if i < 0 {
		return errorf(http.StatusNotFound, fmt.Sprintf("%s is not a member of storage space %s", userID, spaceID))
	}
	if members[i].Role == retycclient.RoleOwner {
		return errorf(http.StatusConflict, "the owner of a storage space cannot be removed")
	}

	// Two calls too, the removal then the rekey: carried through if the client goes.
	return retyc.RemoveMember(context.WithoutCancel(ctx), spaceID, userID)
}

// spaceClient is the Retyc client of identity id, 404 unless the identity sees storage space
// spaceID.
func (s *Server) spaceClient(r *http.Request, id, spaceID string) (*retycclient.Client, error) {
	retyc, err := s.client(r.Context(), id)
	if err != nil {
		return nil, err
	}
	if _, err := space(r.Context(), retyc, spaceID); err != nil {
		return nil, err
	}

	return retyc, nil
}
