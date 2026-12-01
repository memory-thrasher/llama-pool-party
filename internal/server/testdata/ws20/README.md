# WS-20 router golden fixtures

What the fork router (`llama.cpp-pool`, `tools/server/server-models.cpp`) emits for one pool
advertisement, used by `TestOpenAIRead_Golden` to compare the coordinator's direct-intake read
surface against the router. The advertisement is the one that test builds:

- `pool-text-md`: two loaded members, n_ctx 32768 and 131072 -> member_count 2, min 32768,
  max 131072, advertised_ctx = min(round(avg + pop_std), max) = 131072
- `pool-text-sm`: one loaded member, n_ctx 8192 -> advertised_ctx 8192

The fixtures are transcribed field-for-field from the router source, not recorded from a live
router (no router runs in the unit suite):

- `router_models_pool.json`: the pool-class entries of `GET /models` (get_router_models,
  server-models.cpp:2667-2697). `created` is the request time and is ignored by the compare.
- `router_props_class.json`: `GET /props?model=pool-text-md` (get_router_props pool branch,
  server-models.cpp:2397-2420).
- `router_props_root.json`: `GET /props` with no model (server-models.cpp:2368-2393), for a
  router started with a connect code, so `connect_code` is present (the coordinator must drop it).

Router-local values (`max_instances`, `models_autoload`, `ui_settings`, `build_info`,
`cors_proxy_enabled`, `ui_agent`) are the router's defaults; the coordinator emits the same keys
with its own fixed values, so the compare checks those keys for presence, not value.
