package storage

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// embeddedMigrations is populated by cmd/chronograph via SetEmbeddedMigrations.
// We can't go:embed across package boundaries (the migrations/ dir lives at
// the repo root), so the binary registers its embed.FS here at init time.
var embeddedMigrations fs.FS

// SetEmbeddedMigrations registers an embedded migrations filesystem. Subsequent
// calls to ApplyMigrations with an empty dir use this fs instead of the disk.
func SetEmbeddedMigrations(fsys fs.FS) {
	embeddedMigrations = fsys
}

// Embed is a thin re-export so callers can pass go:embed FSes without
// pulling in the embed package directly.
type Embed = embed.FS

const schemaMigrationsDDL = `
CREATE TABLE IF NOT EXISTS schema_migrations (
    name TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
)`

// ApplyMigrations applies any *.up.sql files not already in schema_migrations.
// When dir is non-empty it reads from disk; when empty, it reads from the
// embedded fs registered via SetEmbeddedMigrations. Either path is idempotent.
func ApplyMigrations(ctx context.Context, pool *pgxpool.Pool, dir string) ([]string, error) {
	if pool == nil {
		return nil, fmt.Errorf("nil pool")
	}
	if _, err := pool.Exec(ctx, schemaMigrationsDDL); err != nil {
		return nil, fmt.Errorf("ensure schema_migrations: %w", err)
	}

	scripts, err := listMigrationScripts(dir)
	if err != nil {
		return nil, err
	}

	var applied []string
	for _, script := range scripts {
		var exists bool
		err := pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE name = $1)`,
			script.name,
		).Scan(&exists)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return applied, fmt.Errorf("check %s: %w", script.name, err)
		}
		if exists {
			continue
		}

		tx, err := pool.Begin(ctx)
		if err != nil {
			return applied, fmt.Errorf("begin %s: %w", script.name, err)
		}
		if _, err := tx.Exec(ctx, script.sql); err != nil {
			_ = tx.Rollback(ctx)
			return applied, fmt.Errorf("apply %s: %w", script.name, err)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO schema_migrations (name) VALUES ($1)`,
			script.name,
		); err != nil {
			_ = tx.Rollback(ctx)
			return applied, fmt.Errorf("track %s: %w", script.name, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return applied, fmt.Errorf("commit %s: %w", script.name, err)
		}
		applied = append(applied, script.name)
	}
	return applied, nil
}

type migrationScript struct {
	name string
	sql  string
}

func listMigrationScripts(dir string) ([]migrationScript, error) {
	if dir != "" {
		files, err := filepath.Glob(filepath.Join(dir, "*.up.sql"))
		if err != nil {
			return nil, fmt.Errorf("list migrations: %w", err)
		}
		sort.Strings(files)
		out := make([]migrationScript, 0, len(files))
		for _, path := range files {
			raw, err := os.ReadFile(path)
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", path, err)
			}
			out = append(out, migrationScript{name: filepath.Base(path), sql: string(raw)})
		}
		return out, nil
	}

	if embeddedMigrations == nil {
		return nil, fmt.Errorf("no migrations directory and no embedded migrations registered")
	}
	entries, err := fs.ReadDir(embeddedMigrations, "migrations")
	if err != nil {
		// Some embed fs setups use the root path; try both.
		entries, err = fs.ReadDir(embeddedMigrations, ".")
		if err != nil {
			return nil, fmt.Errorf("read embedded migrations: %w", err)
		}
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".up.sql") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	out := make([]migrationScript, 0, len(names))
	for _, name := range names {
		raw, err := fs.ReadFile(embeddedMigrations, "migrations/"+name)
		if err != nil {
			raw, err = fs.ReadFile(embeddedMigrations, name)
			if err != nil {
				return nil, fmt.Errorf("read embedded %s: %w", name, err)
			}
		}
		out = append(out, migrationScript{name: name, sql: string(raw)})
	}
	return out, nil
}
