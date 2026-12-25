package auth

// The server decides by copies in memory of four kinds of system records: the
// roles, their lists of databases, the database privileges and the
// entitlements. A store publishes its own changes into its copy. What changes
// the records without the store, a replicated entry or snapshot on a standby
// and a restored backup, is reported here, and the next reader reads the
// records again first. While that fails, the copy grants nothing: what it holds
// may have been taken away.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// recordReader reads a store's records and publishes them as its copy. It
// doesn't wait for the store's writers.
type recordReader interface {
	readRecords(ctx context.Context) error
}

// recordCopy says whether a store's copy is current. The zero value is one that
// nothing reports to; it is current with what its store loads and writes.
type recordCopy struct {
	followed bool
	reported atomic.Uint64 // changes reported so far
	seen     atomic.Uint64 // the reports that the copy includes
	reading  sync.Mutex
	// read reads the records again for all requests that wait for them. It ends
	// with the server and not with one of these requests. Whoever reports a
	// change has set it.
	read func() error
}

// changed reports a change of the stored records.
func (c *recordCopy) changed() { c.reported.Add(1) }

// published follows every change that the store publishes itself. A reader that
// read the records before that change may still replace the copy after it, so it
// has to read again.
func (c *recordCopy) published() {
	if c.followed {
		c.changed()
	}
}

// current brings the copy up to date and reports whether it may be used. It
// reads storage only after a reported change.
func (c *recordCopy) current() bool {
	return c.seen.Load() == c.reported.Load() || c.refresh(c.read) == nil
}

func (c *recordCopy) refresh(read func() error) error {
	c.reading.Lock()
	defer c.reading.Unlock()
	for {
		reported := c.reported.Load()
		if c.seen.Load() == reported {
			return nil
		}
		if err := read(); err != nil {
			return err
		}
		c.seen.Store(reported)
	}
}

// FollowRoleRecords makes the copies of these stores follow the records in
// system. Call it once for a server's stores, before they are loaded, so that no
// change falls between. ctx is the server's lifetime: later requests read changed
// records under it. A nil store is left out.
func FollowRoleRecords(ctx context.Context, system storage.Engine, roles *RoleStore, stores RoleMutationStores) error {
	followed := make(map[string][]*recordCopy)
	follow := func(store recordReader, records *recordCopy, prefixes ...string) {
		records.followed = true
		records.read = func() error { return store.readRecords(ctx) }
		for _, prefix := range prefixes {
			followed[prefix] = append(followed[prefix], records)
		}
	}
	if roles != nil {
		follow(roles, &roles.records, rolePrefix)
	}
	if stores.Allowlist != nil {
		// A role without a list is part of what the lists say.
		follow(stores.Allowlist, &stores.Allowlist.records, roleDbAccessPrefix, rolePrefix, string(explicitAccessID))
	}
	if stores.Privileges != nil {
		follow(stores.Privileges, &stores.Privileges.records, dbPrivPrefix)
	}
	if stores.Entitlements != nil {
		follow(stores.Entitlements, &stores.Entitlements.records, roleEntitlementPrefix)
	}
	report := func(id storage.NodeID) {
		for prefix, copies := range followed {
			if strings.HasPrefix(string(id), prefix) {
				for _, records := range copies {
					records.changed()
				}
			}
		}
	}
	return storage.SubscribeEvents(system, storage.EventHandlers{
		NodeWritten: func(notice storage.NodeWriteNotice) { report(notice.ID) },
		NodeDeleted: report,
		NamespaceReset: func(string) {
			for _, copies := range followed {
				for _, records := range copies {
					records.changed()
				}
			}
		},
	})
}

// ReloadRoleRecords makes every later request decide by the records of a store
// that was replaced, for example by a restored backup. The copies from before
// are not used again: where the records can't be read, they grant nothing until a
// later request has read them, and the error says so. ctx is the server's
// lifetime. A nil store is left out.
func ReloadRoleRecords(ctx context.Context, roles *RoleStore, stores RoleMutationStores) error {
	var failed error
	reload := func(what, meanwhile string, records *recordCopy, store recordReader) {
		if records.read == nil {
			records.read = func() error { return store.readRecords(ctx) }
		}
		records.changed()
		if err := records.refresh(records.read); err != nil {
			failed = errors.Join(failed, fmt.Errorf("the %s can't be read, and until they can %s: %w", what, meanwhile, err))
		}
	}
	if roles != nil {
		reload("roles", "only the built-in roles are known", &roles.records, roles)
	}
	if stores.Allowlist != nil {
		reload("databases of the roles", "no role opens a database", &stores.Allowlist.records, stores.Allowlist)
	}
	if stores.Privileges != nil {
		reload("database privileges", "no role opens a database", &stores.Privileges.records, stores.Privileges)
	}
	if stores.Entitlements != nil {
		reload("entitlements of the roles", "no role may do anything", &stores.Entitlements.records, stores.Entitlements)
	}
	return failed
}
