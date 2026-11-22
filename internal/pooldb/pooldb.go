// Package pooldb is the coordinator's postgres access layer.
//
// Access goes through a real connection pool (database/sql with the pgx
// driver) instead of spawning psql(1) per query: the spawn was the
// coordinator's known production weakness - fragile under host load and
// MORE fragile on the cloud (process spawn + network RTT per query).
//
// DSNs are libpq-style conninfo strings (e.g. "user=sid dbname=pool_demo");
// pgx parses that format directly. Query rows keep the historic text
// rendering (columns joined with ',', NULL as empty, booleans as t/f,
// timestamptz as RFC3339Nano) so every call site is unchanged.
package pooldb

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

var uuidRE = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// DB is a postgres handle (a connection pool, in practice).
type DB struct {
	dsn string
	sql *sql.DB
}

// New returns a handle for the database named by the libpq-style dsn.
// sql.Open validates the driver name only; the first use (schema.Apply in
// main) surfaces connectivity errors.
func New(dsn string) *DB {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		panic("pooldb: open: " + err.Error())
	}
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxIdleTime(time.Minute)
	// cloud middleboxes (LB, NAT) drop long-lived TCP connections silently
	db.SetConnMaxLifetime(time.Hour)
	return &DB{dsn: dsn, sql: db}
}

// DSN returns the handle's conninfo.
func (db *DB) DSN() string { return db.dsn }

// Close releases the pool.
func (db *DB) Close() error { return db.sql.Close() }

// Ping verifies connectivity (startup use).
func (db *DB) Ping(ctx context.Context) error { return db.sql.PingContext(ctx) }

// sq quotes s as a SQL text literal. Callers validate values first (UUIDs via
// quuid, tags via the router-side allow-list); sq doubles single quotes, which
// is sufficient for text columns.
func sq(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// quuid validates s as a UUID and returns it quoted lowercase, or "" when s is
// not a valid UUID. Callers treat "" as a reject signal.
func quuid(s string) string {
	if !uuidRE.MatchString(s) {
		return ""
	}
	return sq(strings.ToLower(s))
}

// Exec runs one SQL statement; fails the call on any error.
func (db *DB) Exec(ctx context.Context, stmt string) error {
	if _, err := db.sql.ExecContext(ctx, stmt); err != nil {
		return fmt.Errorf("pooldb Exec: %v", err)
	}
	return nil
}

// ExecMulti runs a multi-statement script (the schema v1 script, e.g.); fails
// the call on any statement error. pgx takes a script with several
// statements over the simple query protocol.
func (db *DB) ExecMulti(ctx context.Context, script string) error {
	if _, err := db.sql.ExecContext(ctx, script); err != nil {
		return fmt.Errorf("pooldb ExecMulti: %v", err)
	}
	return nil
}

// Query runs a query and returns the rows, each row's columns joined with ','.
func (db *DB) Query(ctx context.Context, query string) ([]string, error) {
	rows, err := db.sql.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("pooldb Query: %v", err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("pooldb Query: %v", err)
	}
	var out []string
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("pooldb Query: %v", err)
		}
		cells := make([]string, len(cols))
		for i, v := range vals {
			cells[i] = renderCell(v)
		}
		out = append(out, strings.Join(cells, ","))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pooldb Query: %v", err)
	}
	return out, nil
}

// renderCell renders one column the way the psql -tA rendering used to read:
// NULL empty, booleans t/f, timestamptz as RFC3339Nano (dispatch's parseTS
// accepts it; unambiguous UTC instead of the old local offset).
func renderCell(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return t
	case []byte:
		return string(t)
	case bool:
		if t {
			return "t"
		}
		return "f"
	case int:
		return strconv.Itoa(t)
	case int16:
		return strconv.FormatInt(int64(t), 10)
	case int32:
		return strconv.FormatInt(int64(t), 10)
	case int64:
		return strconv.FormatInt(t, 10)
	case float64:
		return strconv.FormatFloat(t, 'g', -1, 64)
	case time.Time:
		return t.UTC().Format(time.RFC3339Nano)
	case [16]byte:
		return fmt.Sprintf("%x-%x-%x-%x-%x", t[0:4], t[4:6], t[6:8], t[8:10], t[10:16])
	default:
		return fmt.Sprint(t)
	}
}

// FirstInt is a convenience wrapper for int-returning scalar queries.
func (db *DB) FirstInt(ctx context.Context, query string) (int, error) {
	s, err := db.oneString(ctx, query)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(s)
}

// FirstBool is a convenience wrapper for boolean-returning scalar queries
// (postgres renders booleans as "t"/"f"; "select 1 ..." existence checks return "1").
func (db *DB) FirstBool(ctx context.Context, query string) (bool, error) {
	s, err := db.oneString(ctx, query)
	if err != nil {
		return false, err
	}
	return s == "t" || s == "1", nil
}

// FirstString returns the first row's first column as a string, or "" (nil
// error) when there is no row. For scalar lookups (user ids, job ids, ...).
func (db *DB) FirstString(ctx context.Context, query string) (string, error) {
	s, err := db.oneString(ctx, query)
	if err != nil {
		return "", nil
	}
	return s, nil
}

// Count is a convenience wrapper for count(*) queries.
func (db *DB) Count(ctx context.Context, query string) (int, error) {
	s, err := db.oneString(ctx, query)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(s)
}

// I64 renders an int64 SQL literal.
func I64(n int64) string { return strconv.FormatInt(n, 10) }

// S renders a string SQL literal; empty renders NULL.
func S(s string) string {
	if s == "" {
		return "NULL"
	}
	return sq(s)
}

// NewUUID returns a random RFC 4122 v4 UUID string.
func NewUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("pooldb: crypto/rand: " + err.Error())
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// UUID renders a UUID SQL literal; empty renders NULL (callers validate first).
func UUID(s string) string {
	if q := quuid(s); q != "" {
		return q
	}
	return "NULL"
}

func (db *DB) oneString(ctx context.Context, query string) (string, error) {
	rows, err := db.Query(ctx, query)
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "", fmt.Errorf("pooldb: no rows")
	}
	return rows[0], nil
}
