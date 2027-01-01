package storage

import "github.com/orneryd/hbdb/replication/walfile"

func syncDir(dir string) error {
	return walfile.SyncDir(dir)
}
