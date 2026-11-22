package pooldb

import (
	"context"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// envPGDSN carries the libpq-style conninfo for the integration test; when
// unreachable the test skips cleanly (same convention as the other suites).
const envPGDSN = "PGDSN"

// defaultPGDSN is the conninfo that works on the build host (peer auth as the
// `sid` OS user over the local socket, no TCP password needed).
const defaultPGDSN = "user=sid dbname=postgres"

func targetDB(t *testing.T) *DB {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv(envPGDSN))
	if dsn == "" {
		dsn = defaultPGDSN
	}
	db := New(dsn)
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.Ping(ctx); err != nil {
		t.Skipf("postgres unreachable (%v); set %s to run the integration test", err, envPGDSN)
	}
	return db
}

func TestQuery_RendersCellsLikePsql(t *testing.T) {
	db := targetDB(t)
	ctx := context.Background()

	if err := db.Exec(ctx, "drop table if exists pooldb_render_test"); err != nil {
		t.Fatalf("drop: %v", err)
	}
	t.Cleanup(func() { db.Exec(context.Background(), "drop table if exists pooldb_render_test") })
	if err := db.Exec(ctx, `create table pooldb_render_test (
		id uuid primary key,
		label text,
		n int8,
		f bool,
		empty text,
		at timestamptz
	)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := db.Exec(ctx, `insert into pooldb_render_test
		values ('3f2504e0-4f89-41d3-9a0c-0305e82c3301', 'a''c', 42, true, null, '2026-11-14 09:34:12+00')`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	rows, err := db.Query(ctx, "select id, label, n, f, empty, at from pooldb_render_test")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("want 1 row, got %d", len(rows))
	}
	f := strings.Split(rows[0], ",")
	if len(f) != 6 {
		t.Fatalf("want 6 cells, got %d: %q", len(f), f)
	}
	if f[0] != "3f2504e0-4f89-41d3-9a0c-0305e82c3301" {
		t.Errorf("uuid cell (want lowercase hex): %q", f[0])
	}
	if f[1] != "a'c" {
		t.Errorf("text cell: %q", f[1])
	}
	if f[2] != "42" {
		t.Errorf("int cell: %q", f[2])
	}
	if f[3] != "t" {
		t.Errorf("bool cell: %q", f[3])
	}
	if f[4] != "" {
		t.Errorf("NULL cell (want empty): %q", f[4])
	}
	ts, err := time.Parse(time.RFC3339Nano, f[5])
	if err != nil {
		t.Errorf("timestamptz cell not RFC3339 (dispatch's parseTS needs it): %q: %v", f[5], err)
	} else if !ts.Equal(time.Date(2026, 11, 14, 9, 34, 12, 0, time.UTC)) {
		t.Errorf("timestamptz value: %v", ts)
	}
}

func TestQuery_BooleanAndExistence(t *testing.T) {
	db := targetDB(t)
	ctx := context.Background()

	if ok, err := db.FirstBool(ctx, "select true"); err != nil || !ok {
		t.Errorf("select true: %v %v", ok, err)
	}
	if ok, err := db.FirstBool(ctx, "select false"); err != nil || ok {
		t.Errorf("select false: %v %v", ok, err)
	}
	if n, err := db.FirstInt(ctx, "select 42"); err != nil || n != 42 {
		t.Errorf("select 42: %d %v", n, err)
	}
	if n, err := db.Count(ctx, "select count(*) from pg_class"); err != nil || n <= 0 {
		t.Errorf("count pg_class: %d %v", n, err)
	}
	if s, err := db.FirstString(ctx, "select datname from pg_database limit 1"); err != nil || s == "" {
		t.Errorf("first string: %q %v", s, err)
	}
}

func TestQuery_ConcurrentUse(t *testing.T) {
	db := targetDB(t)
	errs := make(chan error, 50)
	var wg sync.WaitGroup
	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				n, err := db.FirstInt(context.Background(), "select "+strconv.Itoa(g*10+i))
				if err != nil || n != g*10+i {
					errs <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
}

