// pool-mcp is a minimal Model Context Protocol server that reports the
// llama-pool capacity to any MCP-compatible harness. The point: sub-agents
// (or the parent agent) can ask "is the pool free?" before deciding to
// defer work to another provider.
//
// Transport: stdio, one JSON-RPC 2.0 message per line (the MCP stdio
// convention). Stdlib only - no external module dependencies, so it builds
// with the coordinator's go env and stays a single static binary.
//
// Configuration (environment):
//   POOL_MCP_COORD  coordinator base URL (default http://127.0.0.1:8125)
//   POOL_MCP_TOKEN  bearer token for the coordinator (default admin)
//
// The server reads GET /pool/classes on every pool_status call; it holds no
// state and caches nothing.
package main

import (
	"fmt"
	"os"
)

func main() {
	coord := os.Getenv("POOL_MCP_COORD")
	if coord == "" {
		coord = "http://127.0.0.1:8125"
	}
	token := os.Getenv("POOL_MCP_TOKEN")
	if token == "" {
		token = "admin"
	}
	srv := New(coord, token)
	fmt.Fprintf(os.Stderr, "pool-mcp: coordinator %s\n", coord)
	if err := srv.Serve(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "pool-mcp: %v\n", err)
		os.Exit(1)
	}
}
