<script>
  import { me, api } from '$lib/store.js';

  // Conversations live in browser storage only; nothing is uploaded except the
  // messages themselves, sent to /portal/chat/completions as they are typed.
  const LS_KEY = 'pool_chat_conversations';
  const LS_ACTIVE = 'pool_chat_active';
  const DEFAULTS = { temperature: 0.7, max_tokens: 1024, top_p: 1.0 };

  let conversations = $state([]);
  let activeId = $state(null);
  let classes = $state([]);
  let model = $state('pool-text-md');
  let input = $state('');
  let sending = $state(false);
  let showSettings = $state(false);
  let error = $state('');
  let msgBox = $state(null);

  let active = $derived(conversations.find((c) => c.id === activeId) ?? null);

  // Reads only localStorage + locals, then assigns once: an $effect tracks every
  // read made during its run (including inside called functions), so a function
  // that both reads and reassigns the same $state would re-trigger itself forever.
  function loadConvs() {
    let convs = [];
    try {
      const raw = localStorage.getItem(LS_KEY);
      convs = raw ? JSON.parse(raw) : [];
    } catch {
      convs = [];
    }
    const stored = localStorage.getItem(LS_ACTIVE);
    const aid = stored && convs.some((c) => c.id === stored) ? stored : (convs[0]?.id ?? null);
    conversations = convs;
    activeId = aid;
  }
  function saveConvs() {
    try {
      localStorage.setItem(LS_KEY, JSON.stringify(conversations));
      if (activeId) localStorage.setItem(LS_ACTIVE, activeId);
    } catch { /* storage full or blocked: the chat still works in-memory */ }
  }

  function newChat() {
    const conv = {
      id: crypto.randomUUID(),
      title: 'new chat',
      model,
      system: '',
      messages: [],
      settings: { ...DEFAULTS },
      created: Date.now(),
      updated: Date.now(),
    };
    conversations = [conv, ...conversations];
    activeId = conv.id;
    saveConvs();
  }
  function selectConv(id) {
    activeId = id;
    error = '';
    saveConvs();
  }
  function deleteConv(id) {
    conversations = conversations.filter((c) => c.id !== id);
    if (activeId === id) activeId = conversations[0]?.id ?? null;
    saveConvs();
  }
  function titleFrom(messages) {
    const first = messages.find((m) => m.role === 'user');
    if (!first) return 'new chat';
    const t = first.content.trim().replace(/\s+/g, ' ');
    return t.length > 38 ? t.slice(0, 38) + '...' : t;
  }

  async function loadClasses() {
    const { status, data } = await api.fleet();
    if (status === 200 && data.classes) {
      classes = data.classes.map((c) => c.tag);
      if (classes.length && !classes.includes(model)) model = classes[0];
    }
  }

  async function send() {
    const text = input.trim();
    if (sending || !text || !active) return;
    const conv = active;
    if (conv.messages.length === 0) conv.title = titleFrom([...conv.messages, { role: 'user', content: text }]);
    conv.messages.push({ role: 'user', content: text });
    conv.updated = Date.now();
    input = '';
    sending = true;
    error = '';

    conv.messages.push({ role: 'assistant', content: '' });
    // re-read through the reactive array: a plain object pushed into $state and
    // then mutated via its local reference does not flow back into the store
    const reply = conv.messages[conv.messages.length - 1];
    saveConvs();
    scrollBottom();

    const payload = {
      model: conv.model,
      stream: true,
      messages: [
        ...(conv.system ? [{ role: 'system', content: conv.system }] : []),
        ...conv.messages.slice(0, -1).map((m) => ({ role: m.role, content: m.content })),
      ],
      temperature: conv.settings.temperature,
      max_tokens: conv.settings.max_tokens,
      top_p: conv.settings.top_p,
    };

    try {
      const res = await fetch('/portal/chat/completions', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });
      if (!res.ok) {
        let msg = 'request failed (' + res.status + ')';
        try {
          const e = await res.json();
          if (e.error && e.error.message) msg = e.error.message;
        } catch { /* non-JSON error body */ }
        fail(conv, reply, msg);
        return;
      }
      const reader = res.body.getReader();
      const dec = new TextDecoder();
      let buf = '';
      let streamErr = '';
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        buf += dec.decode(value, { stream: true });
        let idx;
        while ((idx = buf.indexOf('\n\n')) >= 0) {
          const chunk = buf.slice(0, idx);
          buf = buf.slice(idx + 2);
          for (const line of chunk.split('\n')) {
            if (!line.startsWith('data:')) continue;
            const data = line.slice(5).trim();
            if (data === '[DONE]') continue;
            let obj;
            try { obj = JSON.parse(data); } catch { continue; }
            if (obj.error && obj.error.message) { streamErr = obj.error.message; continue; }
            const delta = obj.choices && obj.choices[0] && obj.choices[0].delta && obj.choices[0].delta.content;
            if (delta) { reply.content += delta; scrollBottom(); }
          }
        }
      }
      if (streamErr && !reply.content) fail(conv, reply, streamErr);
      else { conv.updated = Date.now(); saveConvs(); }
    } catch (e) {
      fail(conv, reply, String(e));
    }
    sending = false;
  }

  function fail(conv, reply, msg) {
    reply.content = reply.content || '';
    error = msg;
    // keep any partial text, but mark the turn so the user can retry
    conv.updated = Date.now();
    saveConvs();
  }

  function retryLast() {
    if (!active || active.messages.length === 0) return;
    // drop the trailing assistant turn and resend the history ending in user
    while (active.messages.length && active.messages[active.messages.length - 1].role === 'assistant') {
      active.messages.pop();
    }
    if (active.messages.length && active.messages[active.messages.length - 1].role === 'user') {
      const lastUser = active.messages.pop();
      input = lastUser.content;
      send();
    }
  }

  // keep the view pinned to the newest token while a reply streams; defer to the
  // next frame so the scroll happens after the new content has rendered
  function scrollBottom() {
    requestAnimationFrame(() => {
      if (msgBox) msgBox.scrollTop = msgBox.scrollHeight;
    });
  }

  $effect(() => {
    if ($me && $me.user) {
      loadConvs();
      loadClasses();
    }
  });
</script>

{#if $me && $me.user}
  <div class="chat-shell">
    <aside class="sidebar">
      <button class="new-btn" onclick={newChat}>+ new chat</button>
      <div class="conv-list">
        {#each conversations as c (c.id)}
          <div class="conv-item" class:active={c.id === activeId}>
            <button class="conv-title" onclick={() => selectConv(c.id)} title={c.title}>{c.title}</button>
            <button class="conv-del" onclick={() => deleteConv(c.id)} title="delete conversation">x</button>
          </div>
        {:else}
          <p class="dim side-note">no conversations yet.</p>
        {/each}
      </div>
    </aside>

    <div class="chat-main">
      {#if active}
        <div class="chat-head">
          <select bind:value={active.model} onchange={saveConvs} title="pool class">
            {#each classes as cl}
              <option value={cl}>{cl}</option>
            {/each}
            {#if !classes.includes(active.model)}
              <option value={active.model}>{active.model}</option>
            {/if}
          </select>
          <button onclick={() => (showSettings = !showSettings)}>{showSettings ? 'hide settings' : 'settings'}</button>
        </div>

        {#if showSettings}
          <div class="settings">
            <label class="set-row">
              <span>system</span>
              <input type="text" bind:value={active.system} onchange={saveConvs} placeholder="optional system prompt" />
            </label>
            <label class="set-row">
              <span>temperature <b>{active.settings.temperature.toFixed(2)}</b></span>
              <input type="range" min="0" max="2" step="0.05" bind:value={active.settings.temperature} onchange={saveConvs} />
            </label>
            <label class="set-row">
              <span>top_p <b>{active.settings.top_p.toFixed(2)}</b></span>
              <input type="range" min="0" max="1" step="0.05" bind:value={active.settings.top_p} onchange={saveConvs} />
            </label>
            <label class="set-row">
              <span>max_tokens</span>
              <input type="number" min="1" max="131072" bind:value={active.settings.max_tokens} onchange={saveConvs} />
            </label>
          </div>
        {/if}

        <div class="messages" bind:this={msgBox}>
          {#each active.messages as m, i (i)}
            <div class="msg {m.role}">
              <div class="msg-role">{m.role === 'user' ? 'you' : m.role}</div>
              <div class="msg-body">{m.content}{sending && i === active.messages.length - 1 && m.role === 'assistant' && !m.content ? '...' : ''}</div>
            </div>
          {/each}
        </div>

        {#if error}
          <div class="turn-error">
            <span class="err">{error}</span>
            <button onclick={retryLast}>retry</button>
          </div>
        {/if}

        <div class="composer">
          <textarea
            bind:value={input}
            rows="2"
            placeholder="send a message (Enter to send, Shift+Enter for a newline)"
            disabled={sending}
            onkeydown={(e) => { if (e.key === 'Enter' && !e.shiftKey) { e.preventDefault(); send(); } }}
          ></textarea>
          <button onclick={send} disabled={sending || !input.trim()}>{sending ? 'sending' : 'send'}</button>
        </div>
      {:else}
        <div class="empty">
          <p class="dim">no conversation selected.</p>
          <button onclick={newChat}>start a chat</button>
        </div>
      {/if}
    </div>
  </div>
{:else if $me === 'anon'}
  <div class="card"><p>not logged in.</p><p><a href="/">log in</a></p></div>
{:else}
  <div class="card"><p class="dim">loading...</p></div>
{/if}

<style>
  .chat-shell {
    display: flex;
    gap: 14px;
    height: calc(100vh - 108px);
    min-height: 420px;
  }

  .sidebar {
    width: 220px;
    flex-shrink: 0;
    display: flex;
    flex-direction: column;
    background: var(--panel);
    border: 1px solid var(--line);
    border-radius: 8px;
    padding: 10px;
    gap: 10px;
  }

  .new-btn { width: 100%; }

  .conv-list {
    flex: 1;
    overflow-y: auto;
    display: flex;
    flex-direction: column;
    gap: 2px;
  }

  .conv-item {
    display: flex;
    align-items: center;
    gap: 4px;
    border-radius: 6px;
  }
  .conv-item.active { background: var(--panel2); }

  .conv-title {
    flex: 1;
    min-width: 0;
    text-align: left;
    background: none;
    border: none;
    color: var(--fg);
    padding: 6px 8px;
    font-size: 13px;
    cursor: pointer;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .conv-title:hover { color: var(--acc); }

  .conv-del {
    background: none;
    border: none;
    color: var(--dim);
    padding: 4px 8px;
    font-size: 13px;
    cursor: pointer;
    border-radius: 4px;
  }
  .conv-del:hover { color: var(--err); }

  .side-note { font-size: 12px; padding: 4px 8px; }

  .chat-main {
    flex: 1;
    min-width: 0;
    display: flex;
    flex-direction: column;
    background: var(--panel);
    border: 1px solid var(--line);
    border-radius: 8px;
    padding: 12px 14px;
  }

  .chat-head {
    display: flex;
    gap: 10px;
    align-items: center;
    padding-bottom: 10px;
    border-bottom: 1px solid var(--line);
  }
  .chat-head select { width: auto; max-width: 320px; }

  .settings {
    display: flex;
    flex-direction: column;
    gap: 10px;
    padding: 12px 0;
    border-bottom: 1px solid var(--line);
  }
  .set-row { display: flex; flex-direction: column; gap: 4px; font-size: 13px; }
  .set-row span { color: var(--dim); }
  .set-row b { color: var(--fg); font-weight: 600; }
  .set-row input[type='range'] { width: 100%; padding: 0; }

  .messages {
    flex: 1;
    overflow-y: auto;
    display: flex;
    flex-direction: column;
    gap: 14px;
    padding: 14px 2px;
  }

  .msg { display: flex; flex-direction: column; gap: 3px; max-width: 88%; }
  .msg.user { align-self: flex-end; align-items: flex-end; }
  .msg.assistant { align-self: flex-start; }

  .msg-role {
    font-size: 11px;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--dim);
  }

  .msg-body {
    white-space: pre-wrap;
    word-break: break-word;
    padding: 8px 12px;
    border-radius: 10px;
    background: var(--panel2);
    font-size: 14px;
  }
  .msg.user .msg-body { background: rgba(122, 162, 247, 0.16); }

  .turn-error {
    display: flex;
    align-items: center;
    gap: 10px;
    padding: 6px 2px;
    font-size: 13px;
  }

  .composer {
    display: flex;
    gap: 10px;
    align-items: flex-end;
    padding-top: 10px;
    border-top: 1px solid var(--line);
  }
  .composer textarea { flex: 1; }
  .composer button { align-self: stretch; }

  .empty {
    flex: 1;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 12px;
  }
</style>