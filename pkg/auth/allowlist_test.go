package auth

import (
	"context"
	"slices"
	"testing"
)

func TestNewAllowlistDatabaseAccessMode(t *testing.T) {
	allowlist := map[string][]string{
		"admin":  {"nornic", "system"},
		"viewer": {"nornic"},
	}

	// Admin can access nornic and system
	mode := NewAllowlistDatabaseAccessMode(allowlist, []string{"admin"})
	if !mode.CanAccessDatabase("nornic") || !mode.CanAccessDatabase("system") {
		t.Error("admin should access nornic and system")
	}
	if mode.CanAccessDatabase("other") {
		t.Error("admin should not access other when not in allowlist")
	}

	// Viewer can access only nornic
	mode2 := NewAllowlistDatabaseAccessMode(allowlist, []string{"viewer"})
	if !mode2.CanAccessDatabase("nornic") {
		t.Error("viewer should access nornic")
	}
	if mode2.CanAccessDatabase("system") {
		t.Error("viewer should not access system")
	}

	// Role with no allowlist entry = no database
	mode3 := NewAllowlistDatabaseAccessMode(allowlist, []string{"editor"})
	if mode3.CanAccessDatabase("nornic") || mode3.CanAccessDatabase("system") || mode3.CanAccessDatabase("any") {
		t.Error("role with no allowlist should access no database")
	}

	// Empty roles = deny all (returns DenyAll singleton)
	mode4 := NewAllowlistDatabaseAccessMode(allowlist, nil)
	if mode4.CanAccessDatabase("nornic") {
		t.Error("nil roles should deny")
	}
}

func TestAllowlistStore_Load_Save_WriteExplicitAccess(t *testing.T) {
	ctx := context.Background()
	eng := newSystemEngine(t)

	store := NewAllowlistStore(eng)

	// Before Load no role opens anything; a new store opens all databases to
	// the built-in roles, and WriteExplicitAccess stores that.
	if store.CanAccessDatabaseForRoles([]string{"admin"}, "nornic") {
		t.Error("a store that was not loaded opens a database")
	}
	if err := store.Load(ctx); err != nil {
		t.Fatalf("Load: %v", err)
	}
	update, err := store.WriteExplicitAccess(ctx)
	if err != nil {
		t.Fatalf("WriteExplicitAccess: %v", err)
	}
	if !slices.Equal(update.OpensAll, builtinRoleNames) {
		t.Errorf("written roles: %v", update.OpensAll)
	}
	al := store.Allowlist()
	if len(al) != 3 {
		t.Errorf("expected 3 roles, got %d", len(al))
	}
	for _, role := range builtinRoleNames {
		if !slices.Equal(al[role], []string{AllDatabases}) {
			t.Errorf("role %q expected all databases, got %v", role, al[role])
		}
	}

	// SaveRoleDatabases for one role
	if err := NewRoleStore(eng).CreateRole(ctx, "analyst"); err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	if err := store.SaveRoleDatabases(ctx, "analyst", []string{"nornic"}); err != nil {
		t.Fatalf("SaveRoleDatabases: %v", err)
	}
	al2 := store.Allowlist()
	if dbs, ok := al2["analyst"]; !ok || len(dbs) != 1 || dbs[0] != "nornic" {
		t.Errorf("analyst allowlist: got %v", al2["analyst"])
	}

	// Reload from storage (simulate restart)
	store2 := NewAllowlistStore(eng)
	if err := store2.Load(ctx); err != nil {
		t.Fatalf("Load store2: %v", err)
	}
	al3 := store2.Allowlist()
	if len(al3) != 4 {
		t.Errorf("after reload expected 4 roles (admin,editor,viewer,analyst), got %d", len(al3))
	}
}
