# ops/ - pool deployment operations

The persist-valuable operations artifacts for the pool deployment (the
group-facing copies; the local test environment keeps its working copies
on the reference machine).

| file | what it is |
|---|---|
| `launch-fleet.sh` | **the one entry point for the whole local fleet**: coordinator + router1 (27B + Qwen-Drive-4B on :8000) + router2 (second 27B on :8123, the second pool-text-md copy). Stops any running fleet, launches all three, verifies the fleet (class membership, meta.n_ctx), keeps the pool_demo db across launches. `--status` / `--stop` for the whole fleet. Reuses `run-demo.sh` as the coordinator+router1 bring-up engine |
| `bring-up.sh` | single cold start: models + pool router + coordinator (REQ-3). Thin wrapper over `run-demo.sh` (the local machinery: scratch dir, symlinks into the read-only models dir, no-download guard, tag mapping, smoke) - `run-demo.sh` itself stays in the local test environment. Superseded by `launch-fleet.sh` for the two-router fleet (kept as the member-side single-router bring-up) |
| `OPERATIONS.md` | operations runbook: localhost TLS exception, swap/restart procedure, incident records (including the 2026-11-10/11 SSE flush root cause), the pool-link startup gate (D-K5), known weaknesses |
| `fleet-preset.ini` | fleet profile captured live from production 2026-11-08 (record) |
| `swap-fleet.ini` | fleet preset: 27B + gemma (pool-text-md, two members) + Qwen-Drive-4B (pool-image-text-xs), tuned params, class mapping |
| `poolstat.py` | read-only pool state CLI (routers, classes, records via psql) |

Not in this directory (local test environment, machine-specific):
`run-demo.sh`, `swap-to-demo.sh`, `restart-pool.sh`, `restart-coordinator.sh`,
`rollback-standalone.sh`, `RESTORE-8000.md`.

Note: `launch-fleet.sh` (and the scripts above) carry absolute paths for the
reference machine; the group copies are the record of the working setup.
