# pool-mcp

A minimal [Model Context Protocol](https://modelcontextprotocol.io) server
that reports the llama-pool capacity to any MCP-compatible harness.

The point: sub-agents (or the parent agent) can ask "is the pool free?" and
**defer work to another provider when the pool queue is long**, instead of
queueing behind it.

## What it exposes

One tool:

- `pool_status` - the coordinator's `/pool/classes` report: for each
  capability class (e.g. `pool-text-md`) the loaded member count, the
  members that can take a job right now (`available`), the idle members
  (`idle`), the members currently serving a pool job (`serving`), and the
  jobs queued for the class (`queued`). Works against a coordinator without
  the capacity fields too (the extra fields are simply absent).

## Build

Stdlib only - no external Go dependencies, builds with the coordinator's
go env (see the go env block in `ops/run-demo.sh` / `ops/test-pooldb.sh`):

```
cd pool-coordinator
go build -o pool-mcp ./mcp/pool-mcp
```

## Configuration

Environment (all optional, defaults for the local demo fleet):

| Variable         | Default               | Meaning                          |
|------------------|-----------------------|----------------------------------|
| `POOL_MCP_COORD` | `http://127.0.0.1:8125` | coordinator base URL          |
| `POOL_MCP_TOKEN` | `admin`               | bearer token for the coordinator |

The server holds no state; every `pool_status` call hits the coordinator
fresh. Point `POOL_MCP_COORD` at the cloud coordinator's URL to use the
same binary against the cloud pool.

## Harness configuration (pi)

User-level `~/.pi/agent/mcp.json` (this is the wiring used by the local pi
instance, `exposure: direct` so the tool is declared to the model):

```json
{
  "mcpServers": {
    "llama-pool": {
      "command": "/home/sid/projects/llama-pool/bin/pool-mcp",
      "env": {
        "POOL_MCP_COORD": "http://127.0.0.1:8125",
        "POOL_MCP_TOKEN": "admin"
      },
      "exposure": "direct",
      "description": "llama-pool GPU pool capacity (tool: pool_status). ..."
    }
  }
}
```

Note: with `direct` exposure pi declares the tool with the **tool's own
description** (the server-level `description` only reaches the model for
`codemode`/`deferred` servers via the `mcp_servers` system-prompt section),
so the dispatch rule is baked into the tool description in `server.go` -
that is what every model call sees:

> DISPATCH RULE - call this BEFORE dispatching a sub-agent to a pool class
> (pool-text-md, pool-image-text-xs): if that class shows available > 0,
> dispatch to the pool class; if available == 0 and queued > 0 (the pool is
> busy), defer that work to a deepinfra model instead of queueing behind
> the pool (e.g. deepinfra/deepseek-ai/DeepSeek-V4.1-Flash; the -flex and
> -priority ids are 0.8x/1.5x tiers). If isError is true (coordinator
> unreachable), use deepinfra as well.

Rebuild the binary after changing the description:
`go build -o /home/sid/projects/llama-pool/bin/pool-mcp ./mcp/pool-mcp`
(the pi instance picks it up on the next session; `/mcp` -> reconnect works
mid-session).

## Protocol notes

- Transport: stdio, one JSON-RPC 2.0 object per line (the MCP stdio
  convention). Logs go to stderr, never stdout.
- Speaks MCP protocol version `2025-06-18`; answers `initialize`, `ping`,
  `tools/list`, `tools/call`; notifications get no response; malformed
  lines get a JSON-RPC parse error and do not kill the server.
- Coordinator unreachable -> `isError: true` with a readable message in the
  text block (the harness decides what to do - usually fall back).

## Tests

```
go test ./mcp/pool-mcp/ -v
```

In-process: stub coordinator over httptest, the real protocol loop over
pipes (initialize/list/call, coordinator-down, unknown tool/method,
malformed line, old-shape coordinator pass-through).
