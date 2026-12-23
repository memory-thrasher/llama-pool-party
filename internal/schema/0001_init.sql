-- Schema v1 for the pool coordinator (WS-02).
-- Idempotent: every statement is CREATE IF NOT EXISTS / ON CONFLICT DO NOTHING.
-- Run via: pool-coordinator/internal/schema Apply(ctx, dsn) or `make schema-apply`.

-- gen_random_uuid() lives in pgcrypto (or pg_catalog in PG13+; keep pgcrypto per spec).
create extension if not exists pgcrypto;

-- D-B3 size classes: xs <10B < sm <25B < md <60B < lg <250B < xl <1.5T < 2xl.
-- Boundaries: min inclusive, max exclusive; xs has no min; 2xl has no max.
-- class_kind = 'size' rows below. (pool-text-* capability classes are curated later, D-B2.)
create table if not exists classes (
    id            text primary key,            -- e.g. 'pool-text-xs'
    kind          text not null default 'size' check (kind in ('size', 'capability')),
    size_bucket    text check (size_bucket in ('xs', 'sm', 'md', 'lg', 'xl', '2xl')),
    capability   text,                        -- null for size classes, e.g. 'text', 'image'
    min_params  bigint,                        -- null = no floor
    max_params bigint,                        -- null = no ceiling
    advertised_ctx int,                       -- main context window advertised by the coordinator (D-C3)
    updated_at   timestamptz not null default now()
);

comment on table classes is 'Requestable identifier for a pool capability bucket (size or capability class).';

create table if not exists users (
    id           uuid primary key default gen_random_uuid(),
    email        text unique not null,
    display_name  text not null,
    role       text not null default 'member' check (role in ('member', 'admin')),
    status     text not null default 'active' check (status in ('invited', 'active', 'suspended')),
    created_at  timestamptz not null default now(),
    activated_at timestamptz
);
comment on table users is 'Pool members and admins; invite-only (D-J3).';

create table if not exists user_tokens (
    id          uuid primary key default gen_random_uuid(),
    user_id   uuid not null references users(id) on delete cascade,
    name        text not null default 'default',
    token_hash text not null,                -- sha256 hex of the opaque token (D-J2: hash only)
    created_at timestamptz not null default now(),
    revoked_at   timestamptz
);
comment on table user_tokens is 'Opaque 256-bit user tokens; only the sha256 hash is stored (D-J2).';
-- Plain unique index per spec (D-J2): UNIQUE (user_id, name). The partial form
-- (where revoked_at is null) is NOT spec-conforming: spec-conforming
-- `on conflict (user_id, name)` upserts fail against a partial index, and a user
-- can accumulate multiple revoked 'default' rows.
create unique index if not exists user_tokens_user_name_uq on user_tokens (user_id, name);

create table if not exists routers (
    id          uuid primary key,            -- router_id from the handshake
    owner_id    uuid not null references users(id) on delete cascade,
    router_name text not null,
    software   text,
    last_seen_at timestamptz,
    created_at  timestamptz not null default now(),
    deleted_at    timestamptz
);
comment on table routers is 'Connected member routers (outbound-only, D-A2/D-K1).';

-- Partial unique index per spec: UNIQUE (owner_id, router_name) where deleted_at is null.
-- Implemented as CREATE UNIQUE INDEX IF NOT EXISTS (a plain UNIQUE constraint would
-- also be idempotent, but the index form keeps re-application simple and matches the
-- spec's index wording).
create unique index if not exists routers_active_owner_name_uq on routers (owner_id, router_name) where deleted_at is null;

-- v1 amendment (pre-release): 'gone' status for models announced
-- unloaded by eviction_notice (WS-06 dispatch engine, D-D6).
create table if not exists router_models (
    id         bigserial primary key,
    router_id  uuid not null references routers(id) on delete cascade,
    model_id   text not null,
    tags       text[] not null default '{}',
    n_ctx      int not null,
    n_embd    int not null default 0,
    n_slots    int not null default 1,
    busy_slots int not null default 0,
    status     text not null default 'loaded' check (status in ('loaded', 'excluded', 'gone')),
    vram_mb    int,
    updated_at timestamptz not null default now()
);
comment on table router_models is 'Model load slots per router; exclusion marks are status=''excluded'' (D-F1).';
create unique index if not exists router_models_router_model_uq on router_models (router_id, model_id);

create table if not exists class_members (
    class_id  text not null references classes(id) on delete cascade,
    router_id uuid not null references routers(id) on delete cascade,
    model_id  text not null,
    added_at timestamptz not null default now(),
    primary key (class_id, router_id, model_id)
);
comment on table class_members is 'Which routers/models are loaded per class (D-C1 advertisement basis).';

create table if not exists records (
    id              bigserial primary key,
    job_id           uuid not null,
    user_id         uuid references users(id) on delete set null,
    class_id        text,
    model_id        text,
    router_id        uuid,
    priority        text check (priority in ('live', 'batch')),
    prompt_tokens    int,
    response_tokens int,
    cached_tokens   int,
    t_queued_ms     int,
    t_service_ms   int,
    ok              boolean,
    error_code      text,
    stop_reason      text,
    cont_outcome      text,   -- D-E6: 'skip'|'warm'|'cold'|'denied'; null = not a continuation
    cont_reason      text,   -- D-E6: 'idle'|'gone'|'error'|'evicted'; null = hint honored
    created_at        timestamptz not null default now()
);
comment on table records is 'Per-request telemetry; NO body columns, ever (D-I1).';
create index if not exists records_user_created_idx on records (user_id, created_at desc);
create index if not exists records_class_created_idx on records (class_id, created_at desc);
-- v1 amendment (pre-release, WS-11): the D-F2 served-side aggregate joins
-- records by router_id within the fairness window.
create index if not exists records_router_created_idx on records (router_id, created_at desc);

create table if not exists batches (
    id          uuid primary key default gen_random_uuid(),
    user_id      uuid not null references users(id) on delete cascade,
    status      text not null default 'pending' check (status in ('pending', 'running', 'done', 'failed', 'cancelled')),
    job_count int not null default 0,
    done_count int not null default 0,
    created_at timestamptz not null default now(),
    finished_at timestamptz
);
comment on table batches is 'Batch job containers; per-job queue rows arrive in WS-10.';

-- v1 amendment (pre-release): request_id/originating_router_id/serving_router_id
-- (WS-06 intake idempotency D-G5, origin tracking D-H2, dispatch state D-D2).
create table if not exists queue_jobs (
    id                 uuid primary key,   -- job_id
    user_id            uuid not null references users(id) on delete cascade,
    class_id          text not null,
    priority         text not null check (priority in ('live', 'batch')),
    est_prompt_tokens  int not null default 0,
    est_ctx_needed     int not null default 0,
    conv_key         text check (conv_key is null or length(conv_key) = 64),
    status           text not null default 'pending' check (status in ('pending', 'offered', 'running', 'done', 'failed', 'evicted', 'expired')),
    request_id         uuid,                    -- intake idempotency key (D-G5)
    originating_router_id uuid,              -- router that owns the client socket (D-H2)
    serving_router_id   uuid,              -- current offer/serve target
    accepted_at         timestamptz,       -- offer_accept received (gates body pull + response push)
    origin_template_hash text,             -- WS-17: SHA-256 of the origin member's chat template (null = origin had no local member)
    created_at         timestamptz not null default now(),
    updated_at        timestamptz not null default now()
);
-- v1 amendment (pre-release, WS-06 review): accept gate for body pull /
-- response push (an offered-but-unaccepted router must not read the body or
-- push a response). Existing databases: add the column idempotently.
alter table queue_jobs add column if not exists accepted_at timestamptz;

-- v1 amendment (pre-release, WS-08): continuation outcome metrics (D-E6).
-- Existing databases: add the columns idempotently.
alter table records add column if not exists cont_outcome text;
alter table records add column if not exists cont_reason text;
comment on column records.cont_outcome is 'D-E6 continuation outcome: skip/warm/cold/denied; null = not a continuation.';
comment on column records.cont_reason is 'D-E6 denial reason: idle/gone/error/evicted; null = hint honored.';
comment on table queue_jobs is 'Coordinator-owned job queue; fairness selection (WS-11) scans here.';
create index if not exists queue_jobs_status_idx on queue_jobs (priority, status, created_at);

-- v1 amendment (pre-release, WS-12): the intake idempotency key (D-G5) is
-- scoped to (user_id, request_id): a client retry with the same request_id
-- dedupes, but an identical prompt from another user is fresh work (a global
-- key would let one user's intake capture another's prompt).
drop index if exists queue_jobs_request_id_uq;
create unique index if not exists queue_jobs_request_user_uq on queue_jobs (user_id, request_id) where request_id is not null;

-- v1 amendment (pre-release, WS-17): the origin router's chat template
-- identity (D-M1/D-M2). The serving router compares it to its own to skip the
-- cross-template reformat (byte-identical) or run the pipeline. null = the
-- origin had no local member for the class. Existing databases: add the
-- column idempotently.
alter table queue_jobs add column if not exists origin_template_hash text;
alter table queue_jobs drop constraint if exists queue_jobs_origin_template_hash_check;
alter table queue_jobs add constraint queue_jobs_origin_template_hash_check check (origin_template_hash is null or length(origin_template_hash) = 64);


create table if not exists continuity (
    conv_key        text primary key,   -- 64-hex (SHA-256 of first 8KB of raw client payload, D-E1)
    last_router_id  uuid,
    last_model_id    text,
    last_served_at timestamptz not null default now(),
    last_ok        boolean not null default false,   -- D-E4: false = last service failed, hint invalid
    idle_hint_ms    int
);
comment on table continuity is 'Continuity/affinity tracking for soft pin and skip-the-line (D-E2/D-E3).';

create table if not exists exclusions (
    owner_id    uuid not null references users(id) on delete cascade,
    router_id      uuid not null references routers(id) on delete cascade,
    model_id     text not null,
    excluded     boolean not null default true,
    updated_at    timestamptz not null default now(),
    primary key (owner_id, router_id, model_id)
);
comment on table exclusions is 'Per-user exclusion marks, set via load/unload on the router (D-F1).';

-- v1 amendment (pre-release, WS-14): portal cookie sessions (D-J2). The
-- cookie value is 256-bit random; only its sha256 is stored (anti-memory).
-- Rows are durable state (D-A5): a restart does not kill live sessions.
create table if not exists portal_sessions (
    id          uuid primary key default gen_random_uuid(),
    user_id     uuid not null references users(id) on delete cascade,
    token_hash  text not null,
    created_at  timestamptz not null default now(),
    expires_at  timestamptz not null
);
create index if not exists portal_sessions_token_hash_idx on portal_sessions (token_hash);
create index if not exists portal_sessions_expires_idx on portal_sessions (expires_at);
comment on table portal_sessions is 'Portal cookie sessions; sha256 of the cookie value only (D-J2).';

-- v1 amendment (pre-release, WS-14): per-user priority model list (D-D5).
-- D-D5 corrected (WS-28): stored and portal-editable, but NOT honored by dispatch.
-- This is a dangling feature -- priority_models has no dispatch consumer; the
-- WS-28 priority_rank column is the actual queue-priority mechanism.
create table if not exists user_settings (
    user_id         uuid primary key references users(id) on delete cascade,
    priority_models text[] not null default '{}',
    updated_at      timestamptz not null default now()
);
comment on table user_settings is 'Per-user settings; priority_models (D-D5) is stored/portal-editable but NOT honored by dispatch (dangling; see WS-28 priority_rank).';

-- Seed rows: the six default size classes (D-B3).
-- min inclusive, max exclusive; xs has no min; 2xl has no max.
insert into classes (id, kind, size_bucket, capability, min_params, max_params)
values
    ('pool-text-xs', 'size', 'xs',  'text', null,       10_000_000_000),
    ('pool-text-sm', 'size', 'sm',  'text', 10_000_000_000, 25_000_000_000),
    ('pool-text-md', 'size', 'md',  'text', 25_000_000_000, 60_000_000_000),
    ('pool-text-lg', 'size', 'lg',  'text', 60_000_000_000, 250_000_000_000),
    ('pool-text-xl', 'size', 'xl',  'text', 250_000_000_000, 1_500_000_000_000),
    ('pool-text-2xl', 'size', '2xl', 'text', 1_500_000_000_000, null)
on conflict (id) do nothing;

-- Capability classes the group uses (D-B2). Unknown pool-* tags seen in
-- capacity events are also curated at runtime (ensureClassRow).
insert into classes (id, kind, size_bucket, capability, min_params, max_params)
values ('pool-image-text-xs', 'capability', 'xs', 'image-text', null, 10_000_000_000)
on conflict (id) do nothing;

-- v1 amendment (pre-release, WS-24): fleet metrics (design B4).
-- The member router pushes a compact system-metrics snapshot every ~5 s over the
-- pool link. Latest-only snapshot (upserted) + a short history for the sparkline.
-- Privacy (B2): neutral labels, no process names / peers / user data.
create table if not exists router_metrics (
    router_id     uuid primary key references routers(id) on delete cascade,
    updated_at    timestamptz not null default now(),
    cpu_util      real,
    cpu_load1     real, cpu_load5 real, cpu_load15 real,
    cpu_temp      int,
    cpu_power     real,
    mem_used_mb   bigint,
    mem_total_mb  bigint,
    swap_used_mb  bigint,
    disks         jsonb,
    io            jsonb,
    gpus          jsonb,
    procs         jsonb
);
comment on table router_metrics is 'Latest fleet-metrics snapshot per router (design B4); latest-only, upserted by the member router.';

create table if not exists router_metrics_history (
    router_id    uuid not null references routers(id) on delete cascade,
    ts           timestamptz not null default now(),
    cpu_util     real,
    mem_used_mb  bigint,
    io_r         real,
    io_w         real
);
create index if not exists router_metrics_history_router_ts_idx on router_metrics_history (router_id, ts);
comment on table router_metrics_history is 'Short fleet-metrics history (~15 min) for the sparkline; cpu/mem/io only.';

-- 1 s live-speed samples (effective generation tok/s + busy-slot count) per
-- router/model. ~24 h raw retention: this feeds the live fleet view (10 s window)
-- and short-term analysis. The durable, summarized (parallelism, tok/s) histogram
-- lives on the router itself (speed-hist-<router>.log), so a 24 h cutoff here is fine.
create table if not exists router_speed_samples (
    router_id    uuid not null references routers(id) on delete cascade,
    model_id     text not null,
    ts           timestamptz not null default now(),
    gen_tps      real not null,
    n_busy_slots int  not null
);
create index if not exists router_speed_samples_router_ts_idx on router_speed_samples (router_id, ts);
comment on table router_speed_samples is '1 s live-speed samples (gen_tps + busy slots) per router/model; ~24 h raw retention for the live fleet view.';

-- WS-28 amendment (session-level queue priority): priority_rank is an orthogonal
-- dimension to the live/batch priority tier above. Lower = higher priority; default
-- 0. It reorders a user's queue WITHIN a tier only -- the D-F2 fairness ratio and the
-- live/batch tiers are unchanged. Append-only; rollback: DROP COLUMN priority_rank.
alter table queue_jobs add column if not exists priority_rank int not null default 0;

-- fleet machine grouping + GPU labels: routers on one host share a machine_name
-- (the hostname, or a --machine-name override) so the fleet dashboard renders one
-- card per machine; distinct values split them back out. router_models.gpu carries
-- each model's Vulkan display name so the card shows which physical GPU its
-- slots/tok-s run on. Append-only; rollback: DROP COLUMN.
alter table routers add column if not exists machine_name text;
alter table router_models add column if not exists gpu text;
