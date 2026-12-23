<script>
  import { me, api, fetchMe, fmtAge } from '$lib/store.js';

  let fleet = $state(null); // {routers, classes}
  let msg = $state('');
  let refreshed = $state(''); // last refresh age anchor
  let queue = $state(null); // {panels: [{name, score, jobs}]}
  let timer = null;

  async function load() {
    const { status, data } = await api.fleet();
    if (status === 401) {
      if (typeof location !== 'undefined') location.href = '/';
      return;
    }
    if (status === 200) {
      fleet = data;
      refreshed = new Date().toISOString();
      msg = '';
    } else {
      msg = 'fleet refresh failed (' + status + ')';
    }
    const q = await api.queue();
    if (q.status === 200) queue = q.data;
  }

  function start() {
    load();
    timer = setInterval(load, 2000);
  }
  function stop() {
    if (timer) clearInterval(timer);
    timer = null;
  }

  // helpers
  function pct(used, total) {
    if (!total) return 0;
    return Math.min(100, Math.round((used / total) * 100));
  }
  function gb(mb) {
    return mb ? (mb / 1024).toFixed(1) + 'G' : '0';
  }
  function mbs(v) {
    return v == null ? '-' : v.toFixed(1);
  }
  // effective tokens/s: the live 10 s-window speed when we have it, else the
  // historical per-job median
  function effToks(m) {
    const v = m.live_tok_s != null ? m.live_tok_s : m.tok_s;
    return v != null ? v.toFixed(1) : '-';
  }
  // current parallelism: the live busy-slot count when we have it, else the
  // event-driven advertisement value
  function busyOf(m) {
    return m.live_busy != null ? m.live_busy : m.busy_slots;
  }
  // fmtWaiting: a compact age for how long a job has been queued
  function fmtWaiting(s) {
    if (s == null) return '-';
    if (s < 60) return s + 's';
    if (s < 3600) return Math.floor(s / 60) + 'm';
    return Math.floor(s / 3600) + 'h' + Math.floor((s % 3600) / 60) + 'm';
  }

  // group routers that share a machine_name into a single fleet card. the
  // machine-wide stats (cpu/memory/gpu/disks) render once; only the
  // per-router workload (models, instances) repeats. routers without a
  // machine_name fall back to their own name so they still get a card.
  function groupByMachine(routers) {
    const groups = [];
    const index = new Map();
    for (const r of routers) {
      const key = r.machine_name || r.name;
      if (!index.has(key)) {
        index.set(key, groups.length);
        groups.push({ name: key, routers: [], online: false, metrics: null });
      }
      const g = groups[index.get(key)];
      g.routers.push(r);
      if (r.status === 'online') g.online = true;
      if (!g.metrics && r.metrics) g.metrics = r.metrics;
    }
    return groups;
  }

  // lifecycle
  $effect(() => {
    if ($me && $me.user) {
      start();
      return stop;
    }
  });
</script>

{#if $me && $me.user}
  {#if fleet}
    <div class="card">
      <h2>fleet <span class="dim">{fleet.routers.length} routers</span></h2>
      <p class="dim note">
        live system stats for every member. refreshed every 2s; last at
        {refreshed ? new Date(refreshed).toLocaleTimeString() : '-'}.
      </p>
    </div>

    <div class="grid fleet">
      {#each groupByMachine(fleet.routers) as g (g.name)}
        <div class="card">
          <h2>{g.name} <span class="dot" class:online={g.online}></span>
            <span class="dim">{g.online ? 'online' : 'offline'} &middot; {g.routers.length} router{g.routers.length > 1 ? 's' : ''}</span>
          </h2>

          {#each g.routers as r (r.id)}
            {#if g.routers.length > 1}
              <h3 class="sub">{r.name}</h3>
            {/if}
            {#if r.models.length === 0}
              <p class="dim">none loaded.</p>
            {:else}
              <table>
                <thead><tr><th>model</th><th>gpu</th><th>slots</th><th>t/s</th><th>state</th></tr></thead>
                <tbody>
                  {#each r.models as m (m.model_id)}
                    {@const busy = busyOf(m)}
                    <tr>
                      <td class="mono">{m.model_id}</td>
                      <td class="dim">{m.gpu || '-'}</td>
                      <td>
                        {busy}/{m.n_slots}
                        <div class="bar"><div class="bar-fill" style="width:{m.n_slots ? (busy / m.n_slots) * 100 : 0}%"></div></div>
                      </td>
                      <td class="mono">{effToks(m)}</td>
                      <td class="dim">{m.status}</td>
                    </tr>
                  {/each}
                </tbody>
              </table>
            {/if}

            {#if r.metrics && (r.metrics.procs || []).length}
              <h3 class="sub">instances</h3>
              <table>
                <thead><tr><th>instance</th><th>t/s</th><th>cpu</th><th>rss</th><th>read</th><th>write</th></tr></thead>
                <tbody>
                  {#each r.metrics.procs as p, pi (pi)}
                    <tr>
                      <td class="mono">{p.label}</td>
                      <td class="mono">{p.gen_tps != null ? p.gen_tps.toFixed(1) : '-'}</td>
                      <td>{p.cpu.toFixed(1)}%</td>
                      <td class="mono">{gb(p.rss_mb)}</td>
                      <td class="mono">{mbs(p.r_mb_s)}</td>
                      <td class="mono">{mbs(p.w_mb_s)}</td>
                    </tr>
                  {/each}
                </tbody>
              </table>
            {/if}
          {/each}

          {#if g.metrics}
            <h3 class="sub">cpu</h3>
            <div class="bar big"><div class="bar-fill" style="width:{g.metrics.cpu_util}%"></div></div>
            <p class="dim">
              {g.metrics.cpu_util.toFixed(1)}% &middot; load {g.metrics.cpu_load.map(x => x.toFixed(2)).join(' / ')}
              {#if g.metrics.cpu_temp != null}&middot; {g.metrics.cpu_temp.toFixed(0)}&deg;C{/if}
            </p>

            <h3 class="sub">memory</h3>
            <div class="bar big"><div class="bar-fill" style="width:{pct(g.metrics.mem_used_mb, g.metrics.mem_total_mb)}%"></div></div>
            <p class="dim">{gb(g.metrics.mem_used_mb)} / {gb(g.metrics.mem_total_mb)} RAM &middot; swap {gb(g.metrics.swap_used_mb)}</p>

            {#if (g.metrics.gpus || []).length}
              <h3 class="sub">gpu</h3>
              <table>
                <thead><tr><th></th><th>util</th><th>mem</th><th>temp</th><th>power</th><th>clock</th></tr></thead>
                <tbody>
                  {#each g.metrics.gpus as gpus, gi (gi)}
                    <tr>
                      <td>{gpus.label}</td>
                      <td>
                        {gpus.util}%
                        <div class="bar"><div class="bar-fill" style="width:{gpus.util}%"></div></div>
                      </td>
                      <td class="mono">{gb(gpus.mem_used_mb)}/{gb(gpus.mem_total_mb)}</td>
                      <td>{gpus.temp_c != null ? gpus.temp_c.toFixed(0) + '\u00b0C' : '-'}</td>
                      <td>{gpus.power_w != null ? gpus.power_w.toFixed(0) + 'W' : '-'}</td>
                      <td>{gpus.clock_mhz != null ? gpus.clock_mhz + 'M' : '-'}</td>
                    </tr>
                  {/each}
                </tbody>
              </table>
            {/if}

            {#if (g.metrics.disks || []).length}
              <h3 class="sub">disks</h3>
              <table>
                <thead><tr><th></th><th>used</th><th>size</th></tr></thead>
                <tbody>
                  {#each g.metrics.disks as d, di (di)}
                    <tr>
                      <td>{d.label}</td>
                      <td>
                        {d.pct.toFixed(0)}%
                        <div class="bar"><div class="bar-fill" style="width:{d.pct}%"></div></div>
                      </td>
                      <td class="mono">{gb(d.used_mb)}/{gb(d.size_mb)}</td>
                    </tr>
                  {/each}
                </tbody>
              </table>
              {#if (g.metrics.io || []).length}
                <table>
                  <thead><tr><th>disk io</th><th>read</th><th>write</th></tr></thead>
                  <tbody>
                    {#each g.metrics.io as o, oi (oi)}
                      <tr>
                        <td class="mono">{o.device}</td>
                        <td class="mono">{mbs(o.r_mb_s)} MB/s</td>
                        <td class="mono">{mbs(o.w_mb_s)} MB/s</td>
                      </tr>
                    {/each}
                  </tbody>
                </table>
              {/if}
            {/if}
          {:else}
            <p class="dim">metrics not reporting.</p>
          {/if}
        </div>
      {/each}

      <div class="card">
        <h2>classes</h2>
        {#if fleet.classes.length === 0}
          <p class="dim">no classes advertised.</p>
        {:else}
          <table>
            <thead><tr><th>class</th><th>members</th><th>workers</th><th>busy</th><th>free</th><th>queued</th><th>p50</th><th>p95</th></tr></thead>
            <tbody>
              {#each fleet.classes as c (c.tag)}
                <tr>
                  <td class="mono">{c.tag}</td>
                  <td>{c.members}</td>
                  <td>
                    {c.workers}
                    {#if c.workers > 0}
                      <div class="bar"><div class="bar-fill" style="width:{(c.busy_workers / c.workers) * 100}%"></div></div>
                    {/if}
                  </td>
                  <td>{c.busy_workers}</td>
                  <td>{c.free_workers}</td>
                  <td>{c.queued}</td>
                  <td class="mono">{c.p50_ms != null ? c.p50_ms + 'ms' : '-'}</td>
                  <td class="mono">{c.p95_ms != null ? c.p95_ms + 'ms' : '-'}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        {/if}
      </div>

      <div class="card">
        <h2>queue <span class="dim">{queue ? queue.panels.length : 0} users waiting</span></h2>
        {#if !queue}
          <p class="dim">loading queue...</p>
        {:else if queue.panels.length === 0}
          <p class="dim">queue is empty.</p>
        {:else}
          {#each queue.panels as p, pi (pi)}
            <div class="panel">
              <div class="qhead">
                <span class="qname">{p.name}</span>
                <span class="qscore">priority: {p.score}</span>
              </div>
              {#if p.jobs.length === 0}
                <p class="dim">no queued jobs.</p>
              {:else}
                <table>
                  <thead><tr><th>tier</th><th>rank</th><th>waiting</th><th>job</th></tr></thead>
                  <tbody>
                    {#each p.jobs as j, ji (ji)}
                      <tr>
                        <td>{j.tier}</td>
                        <td class="mono">{j.rank}</td>
                        <td class="mono">{fmtWaiting(j.waiting_s)}</td>
                        <td class="mono">{j.job}</td>
                      </tr>
                    {/each}
                  </tbody>
                </table>
              {/if}
            </div>
          {/each}
        {/if}
      </div>
    </div>

    {#if msg}<p class="dim note">{msg}</p>{/if}
  {:else}
    <div class="card"><p class="dim">loading fleet...</p></div>
  {/if}
{:else if $me === 'anon'}
  <div class="card"><p>not logged in.</p><p><a href="/">log in</a></p></div>
{:else}
  <div class="card"><p class="dim">loading...</p></div>
{/if}

<style>
  .sub { margin: 14px 0 6px; font-size: 0.8rem; text-transform: uppercase; letter-spacing: 0.06em; opacity: 0.7; }
  .bar { height: 6px; background: rgba(128,128,128,0.18); border-radius: 3px; overflow: hidden; margin-top: 4px; }
  .bar.big { height: 10px; }
  .bar-fill { height: 100%; background: currentColor; opacity: 0.75; border-radius: 3px; }
  .note { font-size: 0.85rem; }
  table { width: 100%; border-collapse: collapse; }
  th, td { text-align: left; padding: 3px 8px 3px 0; vertical-align: top; }
  .mono { font-family: ui-monospace, monospace; font-size: 0.9em; }
  .qhead { display: flex; justify-content: space-between; align-items: baseline; gap: 10px; margin-bottom: 6px; }
  .qname { font-family: ui-monospace, monospace; font-size: 0.95em; }
  .qscore { color: var(--dim); font-size: 0.85em; white-space: nowrap; }
</style>