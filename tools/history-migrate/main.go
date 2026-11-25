// history-migrate moves the orphaned pool_fleet history (the 2026-11-11
// fleet's completed jobs, records, and router rows) into pool_demo, the
// live fleet's database.
//
// The 2026-11-13 decision moved the live fleet from pool_fleet to pool_demo
// and left ~161 completed jobs + their per-job records behind. The portal
// metrics are computed from these tables, so this restores the audit trail.
//
// Moved:
//   routers    as HISTORICAL rows (deleted_at = now: never active, invisible
//              to the active-name unique index and to dispatch)
//   queue_jobs verbatim, user_id remapped old-admin -> new-admin
//   records    verbatim with fresh serial ids, user_id remapped
//   batches    only if present, user_id remapped
//
// Not moved: users/user_tokens (live identity), continuity/exclusions/
// portal_sessions/user_settings (live state), router_models/class_members
// (derived; rebuilt from capacity events).
//
// Idempotent: queue_jobs and batches upsert by id (conflict -> skipped);
// records dedupe on (job_id, created_at, router_id). Safe to run while the
// coordinator runs: it reads these tables and never touches terminal rows.
//
// Usage: history-migrate [-src user=sid dbname=pool_fleet] [-dst user=sid dbname=pool_demo] [-dry-run]
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	srcDSN := flag.String("src", "user=sid dbname=pool_fleet", "source DSN (orphaned history)")
	dstDSN := flag.String("dst", "user=sid dbname=pool_demo", "destination DSN (live fleet)")
	dry := flag.Bool("dry-run", false, "report what would move, change nothing")
	flag.Parse()

	ctx := context.Background()
	src, err := pgxpool.New(ctx, *srcDSN)
	fatal(err, "connect src")
	defer src.Close()
	dst, err := pgxpool.New(ctx, *dstDSN)
	fatal(err, "connect dst")
	defer dst.Close()

	oldAdmin, err := adminID(ctx, src)
	fatal(err, "src admin user")
	newAdmin, err := adminID(ctx, dst)
	fatal(err, "dst admin user")
	fmt.Printf("admin remap: %s -> %s\n", oldAdmin, newAdmin)

	now := time.Now().UTC().Format(time.RFC3339)

	// --- routers (historical) ---
	rMoved, rSkipped := int64(0), int64(0)
	rows, err := src.Query(ctx, `select id::text, router_name, software, last_seen_at::text, created_at::text from routers order by id`)
	fatal(err, "select routers")
	for rows.Next() {
		var id, name, created string
		var software, seen *string
		fatal(rows.Scan(&id, &name, &software, &seen, &created), "scan router")
		if *dry {
			fmt.Printf("  [dry] router %s (%s...)\n", name, id[:8])
			continue
		}
		tag, err := dst.Exec(ctx, `
insert into routers (id, owner_id, router_name, software, last_seen_at, created_at, deleted_at)
values ($1::uuid, $2::uuid, $3, $4, $5::timestamptz, $6::timestamptz, $7::timestamptz)
on conflict (id) do nothing`, id, newAdmin, name, software, seen, created, now)
		fatal(err, "insert router")
		if tag.RowsAffected() == 1 {
			rMoved++
		} else {
			rSkipped++
		}
	}
	rows.Close()
	fmt.Printf("routers:    moved=%d skipped=%d (historical: deleted_at=%s)\n", rMoved, rSkipped, now)

	// --- queue_jobs ---
	qMoved, qSkipped := int64(0), int64(0)
	rows, err = src.Query(ctx, `
select id::text, user_id::text, class_id, priority, est_prompt_tokens, est_ctx_needed,
       conv_key, status, request_id, originating_router_id, serving_router_id,
       origin_template_hash, created_at, updated_at
from queue_jobs order by id`)
	fatal(err, "select queue_jobs")
	for rows.Next() {
		var id, userID, classID, priority, status string
		var convKey, reqID, originRouter, servingRouter, tmplHash *string
		var estPrompt, estCtx int
		var created, updated time.Time
		fatal(rows.Scan(&id, &userID, &classID, &priority, &estPrompt, &estCtx, &convKey,
			&status, &reqID, &originRouter, &servingRouter, &tmplHash, &created, &updated), "scan job")
		if *dry {
			fmt.Printf("  [dry] job %s... %s %s\n", id[:8], classID, status)
			continue
		}
		remapped := remapUser(userID, oldAdmin, newAdmin)
		tag, err := dst.Exec(ctx, `
insert into queue_jobs (id, user_id, class_id, priority, est_prompt_tokens, est_ctx_needed,
       conv_key, status, request_id, originating_router_id, serving_router_id,
       origin_template_hash, created_at, updated_at)
values ($1::uuid, $2::uuid, $3, $4, $5, $6, $7, $8, $9::uuid, $10::uuid, $11::uuid, $12, $13, $14)
on conflict (id) do nothing`,
			id, remapped, classID, priority, estPrompt, estCtx, convKey, status,
			reqID, originRouter, servingRouter, tmplHash, created, updated)
		fatal(err, "insert job")
		if tag.RowsAffected() == 1 {
			qMoved++
		} else {
			qSkipped++
		}
	}
	rows.Close()
	fmt.Printf("queue_jobs: moved=%d skipped=%d\n", qMoved, qSkipped)

	// --- records (fresh serial ids; dedupe on job + created_at + router) ---
	recMoved, recSkipped := int64(0), int64(0)
	rows, err = src.Query(ctx, `
select job_id::text, user_id, class_id, model_id, router_id, priority,
       prompt_tokens, response_tokens, cached_tokens, t_queued_ms, t_service_ms,
       ok, error_code, stop_reason, cont_outcome, cont_reason, created_at
from records order by id`)
	fatal(err, "select records")
	for rows.Next() {
		var jobID string
		var userID, classID, modelID, routerID, priority, errCode, stopReason, contOutcome, contReason *string
		var ptok, rtok, ctok, tque, tserv *int // cached_tokens is NULL in the fleet rows
		var ok bool
		var created time.Time
		fatal(rows.Scan(&jobID, &userID, &classID, &modelID, &routerID, &priority,
			&ptok, &rtok, &ctok, &tque, &tserv, &ok, &errCode, &stopReason,
			&contOutcome, &contReason, &created), "scan record")
		if *dry {
			fmt.Printf("  [dry] record for job %s...\n", jobID[:8])
			continue
		}
		dupQ, err := dst.Query(ctx, `
select 1 from records
where job_id = $1::uuid and created_at = $2 and router_id is not distinct from $3::uuid
limit 1`, jobID, created, routerID)
		fatal(err, "record dedupe query")
		dup := dupQ.Next()
		dupQ.Close()
		if dup {
			recSkipped++
			continue
		}
		remapped := ""
		if userID != nil {
			remapped = remapUser(*userID, oldAdmin, newAdmin)
		}
		var userArg *string
		if remapped != "" {
			userArg = &remapped
		}
		_, err = dst.Exec(ctx, `
insert into records (job_id, user_id, class_id, model_id, router_id, priority,
       prompt_tokens, response_tokens, cached_tokens, t_queued_ms, t_service_ms,
       ok, error_code, stop_reason, cont_outcome, cont_reason, created_at)
values ($1::uuid, $2::uuid, $3, $4, $5::uuid, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)`,
			jobID, userArg, classID, modelID, routerID, priority,
			ptok, rtok, ctok, tque, tserv, ok, errCode, stopReason,
			contOutcome, contReason, created)
		fatal(err, "insert record")
		recMoved++
	}
	rows.Close()
	fmt.Printf("records:    moved=%d skipped=%d (fresh serial ids)\n", recMoved, recSkipped)

	// --- batches (only if present) ---
	var nBatches int
	fatal(src.QueryRow(ctx, `select count(*) from batches`).Scan(&nBatches), "count batches")
	if nBatches == 0 {
		fmt.Println("batches:    (none in source; skipped)")
	} else {
		bMoved, bSkipped := int64(0), int64(0)
		rows, err = src.Query(ctx, `select id::text, user_id::text, status, job_count, done_count, created_at, finished_at from batches order by id`)
		fatal(err, "select batches")
		for rows.Next() {
			var id, userID, status string
			var jobCount, doneCount int
			var created, finished *time.Time
			fatal(rows.Scan(&id, &userID, &status, &jobCount, &doneCount, &created, &finished), "scan batch")
			if *dry {
				fmt.Printf("  [dry] batch %s...\n", id[:8])
				continue
			}
			remapped := remapUser(userID, oldAdmin, newAdmin)
			tag, err := dst.Exec(ctx, `
insert into batches (id, user_id, status, job_count, done_count, created_at, finished_at)
values ($1::uuid, $2::uuid, $3, $4, $5, $6, $7)
on conflict (id) do nothing`, id, remapped, status, jobCount, doneCount, created, finished)
			fatal(err, "insert batch")
			if tag.RowsAffected() == 1 {
				bMoved++
			} else {
				bSkipped++
			}
		}
		rows.Close()
		fmt.Printf("batches:    moved=%d skipped=%d\n", bMoved, bSkipped)
	}

	if *dry {
		fmt.Println("\nDRY RUN - nothing was written.")
		return
	}

	// --- verification ---
	var jq, jdone, jr int
	fatal(dst.QueryRow(ctx, `
select count(*), coalesce(sum(case when status in ('done','failed','evicted','expired') then 1 else 0 end), 0)
from queue_jobs`).Scan(&jq, &jdone), "verify jobs")
	fatal(dst.QueryRow(ctx, `select count(*) from records`).Scan(&jr), "verify records")
	fmt.Printf("\nverification (pool_demo): queue_jobs=%d (terminal=%d), records=%d\n", jq, jdone, jr)
}

func remapUser(userID, oldAdmin, newAdmin string) string {
	if userID == oldAdmin {
		return newAdmin
	}
	return userID
}

func fatal(err error, what string) {
	if err != nil {
		log.Fatalf("%s: %v", what, err)
	}
}

func adminID(ctx context.Context, pool *pgxpool.Pool) (string, error) {
	var id string
	err := pool.QueryRow(ctx, `select id::text from users where email='admin' limit 1`).Scan(&id)
	return id, err
}
