package storage_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	chronograph "github.com/udaykr117/chronograph"
	"github.com/udaykr117/chronograph/internal/testutil"
)

// TestEmbeddedMigrationsMatchDisk guards against the drift bug where someone
// edits a SQL file on disk but the binary still embeds the previous version
// (or vice versa). Both must produce identical schema. No DB required.
func TestEmbeddedMigrationsMatchDisk(t *testing.T) {
	diskDir := testutil.MigrationsDir(t)

	diskFiles, err := filepath.Glob(filepath.Join(diskDir, "*.sql"))
	if err != nil {
		t.Fatalf("glob disk: %v", err)
	}
	sort.Strings(diskFiles)

	diskByName := map[string]string{}
	for _, p := range diskFiles {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read disk %s: %v", p, err)
		}
		diskByName[filepath.Base(p)] = string(raw)
	}

	entries, err := fs.ReadDir(chronograph.Migrations, "migrations")
	if err != nil {
		t.Fatalf("read embedded: %v", err)
	}
	embedByName := map[string]string{}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		raw, err := fs.ReadFile(chronograph.Migrations, "migrations/"+e.Name())
		if err != nil {
			t.Fatalf("read embed %s: %v", e.Name(), err)
		}
		embedByName[e.Name()] = string(raw)
	}

	if len(diskByName) != len(embedByName) {
		t.Fatalf("file count mismatch: disk=%d embed=%d", len(diskByName), len(embedByName))
	}
	for name, diskContent := range diskByName {
		embedContent, ok := embedByName[name]
		if !ok {
			t.Fatalf("disk migration %s missing in embedded fs (rebuild the binary)", name)
		}
		if diskContent != embedContent {
			t.Fatalf("migration %s differs between disk and embedded (rebuild the binary)", name)
		}
	}
}
