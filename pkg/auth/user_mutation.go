package auth

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// AccountChange is an administrator's change of one account. A nil field stays
// as it is.
type AccountChange struct {
	// Roles replaces the user's roles; empty, but not nil, leaves none.
	Roles []Role
	// Disabled suspends the account or enables it again.
	Disabled *bool
	// OAuthSubject links the account to this person at the configured OAuth
	// provider, who can sign in to it from then on. "" removes the link and
	// everything that sign-ins through the provider left on the account. If
	// somebody else was linked, or the account was used through the provider
	// without a link, all its tokens end.
	OAuthSubject *string
}

// UpdateRolesAndStatus applies the requested roles and account status together.
// A nil argument leaves that field unchanged; empty, non-nil roles leave the
// user without a role.
func (a *Authenticator) UpdateRolesAndStatus(ctx context.Context, username string, roles []Role, disabled *bool) error {
	return a.UpdateAccount(ctx, username, AccountChange{Roles: roles, Disabled: disabled})
}

// UpdateAccount applies all parts of change together. Existing user mutations
// stage their writes in the shared transaction; caches and audit events publish
// only after the whole request commits.
func (a *Authenticator) UpdateAccount(ctx context.Context, username string, change AccountChange) error {
	if change.Roles == nil && change.Disabled == nil && change.OAuthSubject == nil {
		return nil
	}
	transaction := WithStoreTransaction
	if change.OAuthSubject != nil && a.fgacUsers != nil {
		// Links are replicated under fine-grained access control, as SET AUTH
		// writes them: a standby stops at the change of a record it lacks.
		transaction = withFineGrainedStoreTransaction
	}
	return a.writeUserRecords(ctx, func() (userRecordChange, error) {
		user, exists := a.storedUser(username)
		if !exists {
			return userRecordChange{}, ErrUserNotFound
		}
		var updated *User
		var events []AuditEvent
		return userRecordChange{
			persist: func(ctx context.Context) error {
				return transaction(ctx, a.storage, func(view storage.Engine) error {
					staged := &Authenticator{
						storage: view, users: map[string]*User{username: cloneStoredUser(user)},
						auditLog: func(event AuditEvent) { events = append(events, event) },
					}
					if change.Roles != nil {
						if err := staged.UpdateRoles(ctx, username, change.Roles); err != nil {
							return err
						}
					}
					if change.Disabled != nil {
						var err error
						if *change.Disabled {
							err = staged.ChangeUserState(ctx, username, UserDisable)
						} else {
							err = staged.ChangeUserState(ctx, username, UserEnable)
						}
						if err != nil {
							return err
						}
					}
					if change.OAuthSubject != nil {
						if err := staged.setOAuthSubject(ctx, username, *change.OAuthSubject); err != nil {
							return err
						}
					}
					updated = staged.users[username]
					return nil
				})
			},
			publish: func() {
				a.publishStoredUser(username, updated)
				for _, event := range events {
					a.logAudit(event)
				}
			},
		}, nil
	})
}
