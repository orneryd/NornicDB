package retention

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestProcessRecordAutoDeleteDisabledArchivesWithoutDeleting(t *testing.T) {
	t.Run("uses default archive path", func(t *testing.T) {
		m := NewManager()
		m.SetAutoDelete(false)
		m.SetDefaultArchivePath("/default-archive")

		var archivedPath string
		deleted := false
		m.SetArchiveCallback(func(ctx context.Context, record *DataRecord, archivePath string) error {
			archivedPath = archivePath
			return nil
		})
		m.SetDeleteCallback(func(ctx context.Context, record *DataRecord) error {
			deleted = true
			return nil
		})
		if err := m.AddPolicy(&Policy{
			ID:              "user",
			Category:        CategoryUser,
			RetentionPeriod: RetentionPeriod{Duration: time.Hour},
			Active:          true,
		}); err != nil {
			t.Fatal(err)
		}

		record := &DataRecord{ID: "rec", Category: CategoryUser, CreatedAt: time.Now().Add(-2 * time.Hour)}
		if err := m.ProcessRecord(context.Background(), record); err != nil {
			t.Fatal(err)
		}
		if archivedPath != "/default-archive" {
			t.Fatalf("expected default archive path, got %q", archivedPath)
		}
		if deleted {
			t.Fatal("auto-delete disabled must not delete expired record")
		}
	})

	t.Run("uses policy archive path", func(t *testing.T) {
		m := NewManager()
		m.SetAutoDelete(false)
		m.SetDefaultArchivePath("/default-archive")

		var archivedPath string
		m.SetArchiveCallback(func(ctx context.Context, record *DataRecord, archivePath string) error {
			archivedPath = archivePath
			return nil
		})
		if err := m.AddPolicy(&Policy{
			ID:              "user",
			Category:        CategoryUser,
			RetentionPeriod: RetentionPeriod{Duration: time.Hour},
			ArchivePath:     "/policy-archive",
			Active:          true,
		}); err != nil {
			t.Fatal(err)
		}

		record := &DataRecord{ID: "rec", Category: CategoryUser, CreatedAt: time.Now().Add(-2 * time.Hour)}
		if err := m.ProcessRecord(context.Background(), record); err != nil {
			t.Fatal(err)
		}
		if archivedPath != "/policy-archive" {
			t.Fatalf("expected policy archive path, got %q", archivedPath)
		}
	})

	t.Run("rejects missing archive path without deleting", func(t *testing.T) {
		m := NewManager()
		m.SetAutoDelete(false)
		deleted := false
		m.SetArchiveCallback(func(ctx context.Context, record *DataRecord, archivePath string) error {
			return nil
		})
		m.SetDeleteCallback(func(ctx context.Context, record *DataRecord) error {
			deleted = true
			return nil
		})
		if err := m.AddPolicy(&Policy{
			ID:              "user",
			Category:        CategoryUser,
			RetentionPeriod: RetentionPeriod{Duration: time.Hour},
			Active:          true,
		}); err != nil {
			t.Fatal(err)
		}

		record := &DataRecord{ID: "rec", Category: CategoryUser, CreatedAt: time.Now().Add(-2 * time.Hour)}
		err := m.ProcessRecord(context.Background(), record)
		if err == nil || !strings.Contains(err.Error(), "archive path required") {
			t.Fatalf("expected archive path error, got %v", err)
		}
		if deleted {
			t.Fatal("missing archive path must not delete expired record")
		}
	})
}

func TestManagerAutoDeleteConfiguration(t *testing.T) {
	m := NewManager()
	if !m.AutoDelete() {
		t.Fatal("auto-delete should default to enabled")
	}
	m.SetAutoDelete(false)
	if m.AutoDelete() {
		t.Fatal("auto-delete should report disabled")
	}
}

func TestProcessRecordAutoDeleteEnabledDeletesWithoutArchive(t *testing.T) {
	m := NewManager()
	archived := false
	deleted := false
	m.SetArchiveCallback(func(ctx context.Context, record *DataRecord, archivePath string) error {
		archived = true
		return nil
	})
	m.SetDeleteCallback(func(ctx context.Context, record *DataRecord) error {
		deleted = true
		return nil
	})
	if err := m.AddPolicy(&Policy{
		ID:              "user",
		Category:        CategoryUser,
		RetentionPeriod: RetentionPeriod{Duration: time.Hour},
		Active:          true,
	}); err != nil {
		t.Fatal(err)
	}

	record := &DataRecord{ID: "rec", Category: CategoryUser, CreatedAt: time.Now().Add(-2 * time.Hour)}
	if err := m.ProcessRecord(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	if archived {
		t.Fatal("auto-delete enabled without archive-before-delete must not archive")
	}
	if !deleted {
		t.Fatal("auto-delete enabled must delete expired record")
	}
}
