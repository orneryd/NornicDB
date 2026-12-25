package auth

import (
	"context"
	"errors"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// GrantPreparedDatabase commits the creator's lists, privileges and receipt in
// the same system transaction. The catalog acknowledges this separately. If
// that acknowledgement fails, a retry must preserve subsequent admin edits.
func (a *AllowlistStore) GrantPreparedDatabase(ctx context.Context, p *PrivilegesStore, roles []string, database, importID string) error {
	if importID == "" || database == "" {
		return storage.ErrInvalidData
	}
	if !sameSystemStore(a.storage, p.storage) {
		return storage.ErrCrossNamespaceTransaction
	}
	// Match the store order used by role rename and deletion.
	if err := a.writes.lock(ctx); err != nil {
		return err
	}
	defer a.writes.unlock()
	if err := p.writes.lock(ctx); err != nil {
		return err
	}
	defer p.writes.unlock()

	id := storage.NodeID("prepared_grant:" + importID)
	var lists map[string][]string
	err := WithRoleRecords(ctx, a.storage, roles, func(view storage.Engine) error {
		receipt, err := view.GetNode(ctx, id)
		if err == nil {
			if receipt == nil || receipt.Properties["database"] != database {
				return storage.ErrInvalidData
			}
			return nil
		}
		if !errors.Is(err, storage.ErrNotFound) {
			return err
		}
		if _, err := makeDatabaseAccessExplicit(ctx, view); err != nil {
			return err
		}
		lists, err = addDatabaseLists(ctx, view, roles, database)
		if err != nil {
			return err
		}
		for role := range lists {
			if err := putDbPrivilege(ctx, view, role, database, true, true); err != nil {
				return err
			}
		}
		_, err = view.CreateNode(ctx, &storage.Node{
			ID: id, Labels: []string{"_PreparedGrant", "_System"},
			Properties: map[string]any{"database": database},
		})
		return err
	})
	if err != nil || lists == nil {
		return err
	}
	for role := range lists {
		p.publishPrivilege(role, database, true, true)
	}
	a.publish(lists)
	return nil
}
