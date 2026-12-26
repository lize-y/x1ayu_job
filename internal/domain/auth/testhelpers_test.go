package auth

import (
	"context"
	"net/http"
	"time"

	"github.com/lize-y/x1ayu_job/internal/domain/audit"
)

type fakeAuthenticator struct {
	session Session
	err     error
}

func (f *fakeAuthenticator) Authenticate(_ context.Context, _ *http.Request) (Session, error) {
	return f.session, f.err
}

type fakePermissionChecker struct {
	allowed     bool
	err         error
	called      bool
	gotUserID   int64
	gotPermCode string
}

func (f *fakePermissionChecker) HasPermission(_ context.Context, userID int64, permCode string) (bool, error) {
	f.called = true
	f.gotUserID = userID
	f.gotPermCode = permCode
	return f.allowed, f.err
}

type fakeSessionStore struct {
	creds            Credentials
	credsErr         error
	createErr        error
	createCalls      int
	createdUserID    int64
	createdTokenHash string
	createdCSRF      string
	createdExpires   time.Time
	getSession       Session
	getErr           error
	gotTokenHash     string
	deletedHashes    []string
	deleteErr        error
}

func (f *fakeSessionStore) CredentialsByUsername(_ context.Context, _ string) (Credentials, error) {
	if f.credsErr != nil {
		return Credentials{}, f.credsErr
	}
	return f.creds, nil
}

func (f *fakeSessionStore) CreateSession(_ context.Context, userID int64, tokenHash, csrfToken string, expiresAt time.Time) error {
	f.createCalls++
	if f.createErr != nil {
		return f.createErr
	}
	f.createdUserID = userID
	f.createdTokenHash = tokenHash
	f.createdCSRF = csrfToken
	f.createdExpires = expiresAt
	return nil
}

func (f *fakeSessionStore) GetSessionByTokenHash(_ context.Context, tokenHash string) (Session, error) {
	f.gotTokenHash = tokenHash
	if f.getErr != nil {
		return Session{}, f.getErr
	}
	return f.getSession, nil
}

func (f *fakeSessionStore) DeleteSessionByTokenHash(_ context.Context, tokenHash string) error {
	f.deletedHashes = append(f.deletedHashes, tokenHash)
	return f.deleteErr
}

type fakePermissionStore struct {
	perms    []string
	permsErr error
	menus    []Menu
	menusErr error
}

func (f *fakePermissionStore) PermissionsForUser(_ context.Context, _ int64) ([]string, error) {
	if f.permsErr != nil {
		return nil, f.permsErr
	}
	return f.perms, nil
}

func (f *fakePermissionStore) MenusForUser(_ context.Context, _ int64) ([]Menu, error) {
	if f.menusErr != nil {
		return nil, f.menusErr
	}
	return f.menus, nil
}

type fakeAuditRecorder struct {
	entries []audit.Entry
	err     error
}

func (f *fakeAuditRecorder) Record(_ context.Context, entry audit.Entry) error {
	if f.err != nil {
		return f.err
	}
	f.entries = append(f.entries, entry)
	return nil
}
