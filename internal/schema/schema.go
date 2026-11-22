// Package schema applies the coordinator's postgres schema (v1) idempotently.
//
// The DSN is a libpq-style keyword/value conninfo string (e.g. "user=sid
// dbname=pool_dev_scratch"), handed straight to the pgx driver. The schema v1
// script lives in this package and is embedded at build time (go:embed cannot
// reach outside the package), so Apply reads no file at runtime and no
// build-host path is baked into the binary.
package schema

import (
	"context"
	_ "embed"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"pool-coordinator/internal/pooldb"
)

// schemaSQL is the schema v1 script, embedded at build time.
//
//go:embed 0001_init.sql
var schemaSQL []byte

// sourceFile returns the absolute path of the file containing this call's
// package, used to locate sibling SQL scripts without build tags.
func sourceFile() (string, string, bool) {
	_, file, _, ok := runtime.Caller(0)
	return "", file, ok
}

// repoRootDir returns the repo root (two levels up from internal/schema),
// used by tests to locate sql/bootstrap_admin.sql.
func repoRootDir() (string, error) {
	_, thisFile, ok := sourceFile()
	if !ok {
		return "", fmt.Errorf("schema: unable to locate source file")
	}
	return filepath.Join(filepath.Dir(thisFile), "../.."), nil
}

// Apply runs the embedded schema v1 against the database named by dsn,
// idempotently. Every statement is CREATE ... IF NOT EXISTS /
// INSERT ... ON CONFLICT DO NOTHING.
func Apply(ctx context.Context, dsn string) error {
	return ApplySQL(ctx, dsn, string(schemaSQL))
}

// ApplyFile runs the SQL script at path against the database named by dsn.
func ApplyFile(ctx context.Context, dsn, path string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("schema: read %s: %w", path, err)
	}
	return ApplySQL(ctx, dsn, string(b))
}

// ApplySQL runs raw SQL against dsn, idempotently (callers must make it so).
func ApplySQL(ctx context.Context, dsn, sqlStr string) error {
	if strings.TrimSpace(dsn) == "" {
		return fmt.Errorf("schema: empty DSN")
	}
	if strings.TrimSpace(sqlStr) == "" {
		return fmt.Errorf("schema: empty SQL")
	}
	db := pooldb.New(dsn)
	defer db.Close()
	return db.ExecMulti(ctx, sqlStr)
}

// psqlExec runs a single statement against dsn.
func psqlExec(ctx context.Context, dsn, statement string) error {
	db := pooldb.New(dsn)
	defer db.Close()
	return db.Exec(ctx, statement)
}

// psqlQuery runs a query against dsn and returns the rows (each row's columns
// joined with ',').
func psqlQuery(ctx context.Context, dsn, query string) ([]string, error) {
	db := pooldb.New(dsn)
	defer db.Close()
	return db.Query(ctx, query)
}
