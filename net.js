// Shares the scores between the family's phones, with no account and no server of our own.
// Each phone keeps a full copy. Copies meet through free public message relays (MQTT).
// The family key sits in the link after #room-. Everything sent is encrypted with it, so relays see only scrambled text.
window.familyNet = (() => {
  const RELAYS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt', 'wss://test.mosquitto.org:8081/mqtt'];
  const SEATS = ['s1', 's2', 's3'], isO = v => v && typeof v === 'object' && !Array.isArray(v);
  const canon = v => isO(v) ? '{' + Object.keys(v).sort().map(k => JSON.stringify(k) + ':' + canon(v[k])).join() + '}' : JSON.stringify(v) ?? 'null';
  const deep = (a, b) => { const o = { ...a }; for (const k in b) o[k] = isO(b[k]) ? deep(isO(o[k]) ? o[k] : {}, b[k]) : b[k]; return o; };
  const store = { get(k) { try { return localStorage.getItem(k); } catch { return null; } }, set(k, v) { try { localStorage.setItem(k, v); } catch {} } };
  const KEY = /^#room-([a-z0-9]{20})$/;

  // Two copies of one level: a finished one beats an unfinished one, then the earlier one stands.
  const ended = r => r.t > 0 || r.x, num = v => +v || 0;
  function pickRun(a, b) {
    if (!isO(a)) return b; if (!isO(b)) return a;
    if (!!ended(a) !== !!ended(b)) return ended(a) ? a : b;
    const d = ended(a) ? num(a.a) - num(b.a) : num(a.s) - num(b.s);
    return d < 0 || (!d && canon(a) <= canon(b)) ? a : b;
  }
  // Two copies of one seat. Always gives the same result, whichever phone does it.
  function join(a, b) {
    if (!a?.name) return b?.name ? b : {}; if (!b?.name) return a;
    if (a.cid !== b.cid) return num(a.ct) < num(b.ct) || (num(a.ct) === num(b.ct) && a.cid < b.cid) ? a : b; // first to sit keeps the seat
    const p = num(a.pv) > num(b.pv) || (num(a.pv) === num(b.pv) && canon(a) >= canon(b)) ? a : b, l = num(a.lt) >= num(b.lt) ? a : b, runs = {};
    for (const k of new Set([...Object.keys(a.runs || {}), ...Object.keys(b.runs || {})])) runs[k] = pickRun(a.runs?.[k], b.runs?.[k]);
    return { cid: p.cid, ct: p.ct, name: p.name, color: p.color, face: p.face, pv: p.pv, runs, live: l.live || {}, lt: l.lt || 0 };
  }

  function open(room) {
    const id = 'familyqueens.' + room.slice(0, 6), state = { s1: {}, s2: {}, s3: {} }, seen = [], links = [];
    let sub = null, synced = false, status = () => {}, key, topic;
    try { const o = JSON.parse(store.get(id)); SEATS.forEach(s => { if (isO(o?.[s])) state[s] = o[s]; }); } catch {}
    const emit = () => sub?.({ docs: SEATS.filter(s => state[s].name).map(s => ({ id: s, exists: true, data: () => state[s] })), metadata: { fromCache: !synced } });
    const keep = () => store.set(id, JSON.stringify(state));
    const ready = (async () => {
      const raw = new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode('family-queens:' + room)));
      const name = new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode('topic:' + room)));
      key = await crypto.subtle.importKey('raw', raw, 'AES-GCM', false, ['encrypt', 'decrypt']);
      topic = 'fq/' + [...name.slice(0, 16)].map(x => x.toString(16).padStart(2, '0')).join('') + '/';
    })();
    const seal = async o => { const iv = crypto.getRandomValues(new Uint8Array(12)), c = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, new TextEncoder().encode(JSON.stringify(o)))), m = new Uint8Array(12 + c.length); m.set(iv); m.set(c, 12); return m; };
    const unseal = async m => { try { return JSON.parse(new TextDecoder().decode(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: m.slice(0, 12) }, key, m.slice(12)))); } catch { return null; } };
    // Send a seat to one relay, unless that relay already holds the same copy.
    async function send(i, s) {
      const c = links[i]; if (!c?.connected || !c.up || !state[s].name) return;
      const now = canon(state[s]); if (seen[i][s] === now) return;
      seen[i][s] = now; const m = await seal(state[s]);
      if (canon(state[s]) === now) c.publish(topic + s, m, { retain: true, qos: 1 }, e => { if (e) seen[i][s] = ''; });
    }
    const spread = s => links.forEach((_, i) => send(i, s));
    const online = () => links.some(c => c.connected && c.up);
    async function hear(i, s, bytes) {
      const got = await unseal(bytes); if (!isO(got) || !got.name) return;
      seen[i][s] = canon(got);
      const next = join(state[s], got), was = canon(state[s]), is = canon(next);
      if (is !== was) { state[s] = next; keep(); emit(); links.forEach((_, j) => setTimeout(send, 100 + Math.random() * 500, j, s)); }
      else if (is !== seen[i][s]) setTimeout(send, 200 + Math.random() * 1200, i, s);
    }
    ready.then(() => RELAYS.forEach((url, i) => {
      seen[i] = {};
      const c = links[i] = mqtt.connect(url, { clean: true, reconnectPeriod: 3000, connectTimeout: 8000, keepalive: 30, clientId: 'fq' + Math.random().toString(16).slice(2, 14) });
      c.on('connect', () => c.subscribe(topic + '+', { qos: 1 }, e => {
        if (e) return; seen[i] = {};
        setTimeout(() => { if (!c.connected) return; c.up = true; const first = !synced; synced = true; status(true); if (first) emit(); SEATS.forEach(s => send(i, s)); }, 1500); // saved copies arrive first
      }));
      c.on('close', () => { c.up = false; setTimeout(() => online() || status(false), 5000); });
      c.on('error', () => {});
      c.on('message', (t, m) => { const s = t.slice(topic.length); if (t.startsWith(topic) && SEATS.includes(s)) hear(i, s, new Uint8Array(m)); });
    }));
    document.addEventListener('visibilitychange', () => { if (!document.hidden) links.forEach(c => c.connected || c.reconnect()); });
    const put = (s, d) => { state[s] = d; keep(); emit(); spread(s); };
    const doc = path => {
      const s = path.split('/')[1];
      return {
        get: async () => ({ exists: !!state[s].name, data: () => state[s] }),
        acquire: async () => { if (!synced) throw { code: 'unavailable' }; return { acquired: true }; },
        set: async d => { const t = Date.now(); put(s, { ...d, cid: Math.random().toString(36).slice(2, 12), ct: t, pv: t, lt: 0 }); },
        update: async p => { const t = Date.now(), d = deep(state[s], p); if ('name' in p || 'color' in p || 'face' in p) d.pv = t; if (p.live) d.lt = t; put(s, d); },
      };
    };
    return {
      doc, collection: () => ({ onSnapshot: f => { sub = f; if (SEATS.some(s => state[s].name) || synced) emit(); } }),
      status: f => { status = f; },
      // After sitting down, wait a moment: if someone sat there first, their copy arrives and wins.
      settle: async s => { const mine = state[s].cid; await new Promise(r => setTimeout(r, 1500)); return state[s].cid === mine; },
    };
  }
  return {
    open,
    room() { const h = location.hash.match(KEY)?.[1], r = h || store.get('familyqueens.room'); if (!r || !KEY.test('#room-' + r)) return null; store.set('familyqueens.room', r); if (!h) history.replaceState(null, '', '#room-' + r); return r; },
    create() { const a = 'abcdefghijkmnpqrstuvwxyz23456789', r = [...crypto.getRandomValues(new Uint8Array(20))].map(x => a[x % 32]).join(''); store.set('familyqueens.room', r); history.replaceState(null, '', '#room-' + r); return r; },
    link: () => location.href,
  };
})();
