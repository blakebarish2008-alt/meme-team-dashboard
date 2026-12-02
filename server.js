// Meme team live dashboard (Render / hosted).
// READ-ONLY: never signs, trades, or writes trading flags.
// Wallet stream is local to this process (Solana websocket).
// Team data arrives via POST /ingest from the box pusher.
'use strict';
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');

const PORT = +process.env.PORT || 8787;
const BIND = process.env.BIND || '0.0.0.0';
const DIR = __dirname;
const WALLET = '7dfKGPoVVtpBcMW3ymqYGyXYSWF2gwiVXqHiDwU6oEC9';
const HELIUS = process.env.HELIUS_API_KEY;
const RPC_HTTP = HELIUS ? `https://mainnet.helius-rpc.com/?api-key=${HELIUS}` : 'https://api.mainnet-beta.solana.com';
const RPC_WS = HELIUS ? `wss://mainnet.helius-rpc.com/?api-key=${HELIUS}` : 'wss://api.mainnet-beta.solana.com';
const SOL_MINT = 'So11111111111111111111111111111111111111112';
const TOKEN_PROGRAMS = ['TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA', 'TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb'];
const ACCESS = process.env.ACCESS_CODE || '';
const INGEST = process.env.INGEST_SECRET || '';

if (!ACCESS) { console.error('ACCESS_CODE is required'); process.exit(1); }
if (!INGEST) { console.error('INGEST_SECRET is required'); process.exit(1); }

const log = (...a) => console.log(new Date().toISOString(), ...a);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const safeEq = (a, b) => {
  if (a == null || b == null) return false;
  const ha = crypto.createHash('sha256').update(String(a)).digest();
  const hb = crypto.createHash('sha256').update(String(b)).digest();
  return crypto.timingSafeEqual(ha, hb);
};

const S = {
  wallet: WALLET, rpc: HELIUS ? 'helius' : 'public',
  sol: null, solPrice: null, priceSrc: null, priceAt: null, tokens: [], tokensUsd: 0,
  equityUsd: null, deposits: [], depositsUsd: 0, pnlUsd: null, pnlPct: null,
  fees: { lamports: 0, txCount: 0, scanned: 0, sol: 0 }, recentTx: [],
  state: {}, health: {}, positions: [], investedUsd: 0, openCount: 0,
  feed: [], history: [],
  teamAsOf: null, teamPushedAt: null, teamReason: null,
  ws: { connected: false, since: null, lastMsg: null, reconnects: 0 },
  serverStart: new Date().toISOString(),
};

const clients = new Set();
const wsClients = new Set();
function wsFrame(str) {
  const b = Buffer.from(str); const n = b.length; let h;
  if (n < 126) h = Buffer.from([0x81, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x81; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, b]);
}
function push(type, data) {
  const json = JSON.stringify(data);
  const msg = `event: ${type}\ndata: ${json}\n\n`;
  for (const c of clients) c.write(msg);
  if (wsClients.size) {
    const f = wsFrame(`{"type":${JSON.stringify(type)},"data":${json}}`);
    for (const s of wsClients) { try { s.write(f); } catch {} }
  }
}
setInterval(() => {
  for (const c of clients) c.write(`: hb ${Date.now()}\n\n`);
  for (const s of wsClients) { try { s.write(Buffer.from([0x89, 0])); } catch {} }
  push('hb', { t: Date.now(), ws: S.ws, teamAsOf: S.teamAsOf, teamPushedAt: S.teamPushedAt });
}, 15000);

function computeDeposits() {
  const st = S.state; const dep = [];
  if (st.starting_bankroll_usd != null) dep.push({ ts: '2026-12-01T19:28:00-05:00', usd: +st.starting_bankroll_usd, label: 'Starting bankroll', sol: 0.129088105 });
  for (const e of st.bankroll_events || []) if (/topup|deposit/i.test(e.type || '')) dep.push({ ts: e.ts, usd: +(e.usd_approx ?? e.usd ?? 0), sol: e.sol, sig: e.sig, label: 'Top-up' });
  dep.sort((a, b) => Date.parse(a.ts) - Date.parse(b.ts));
  S.deposits = dep; S.depositsUsd = +dep.reduce((s, d) => s + d.usd, 0).toFixed(2);
}
function recompute(reason) {
  if (S.sol == null || S.solPrice == null) return;
  const eq = S.sol * S.solPrice + S.tokensUsd;
  const changed = S.equityUsd == null || Math.abs(eq - S.equityUsd) >= 0.005;
  S.equityUsd = +eq.toFixed(4);
  S.pnlUsd = +(eq - S.depositsUsd).toFixed(4);
  S.pnlPct = S.depositsUsd ? +(100 * S.pnlUsd / S.depositsUsd).toFixed(3) : null;
  const pt = { t: Date.now(), eq: +eq.toFixed(4), dep: S.depositsUsd, pnl: S.pnlUsd, sol: S.sol, px: S.solPrice, why: reason };
  const last = S.history[S.history.length - 1];
  if (changed || !last || pt.t - last.t > 60000 || last.dep !== pt.dep) {
    S.history.push(pt);
    if (S.history.length > 5000) S.history.splice(0, S.history.length - 5000);
    push('point', pt);
  }
  push('wallet', walletView());
}
function walletView() {
  const st = S.state, bal = S.sol;
  const capPct = st.per_coin_max_pct ?? null;
  return {
    sol: S.sol, solPrice: S.solPrice, priceSrc: S.priceSrc, priceAt: S.priceAt,
    tokens: S.tokens, tokensUsd: S.tokensUsd,
    equityUsd: S.equityUsd, depositsUsd: S.depositsUsd, deposits: S.deposits, pnlUsd: S.pnlUsd, pnlPct: S.pnlPct,
    fees: S.fees, recentTx: S.recentTx.slice(0, 500),
    investedUsd: S.investedUsd, openCount: S.openCount, maxOpen: st.max_open_positions ?? null,
    capPct, capSolLive: capPct != null && bal != null ? +(bal * capPct / 100).toFixed(9) : null,
    capSolState: st.per_coin_max_sol ?? null,
    tradingHalted: st.trading_halted, goLive: st.go_live_confirmed, haltReason: st.halt_reason, trial: st.trial || null,
    ws: S.ws, rpc: S.rpc, teamAsOf: S.teamAsOf, teamPushedAt: S.teamPushedAt, teamReason: S.teamReason,
  };
}

let rpcId = 1;
async function rpc(method, params) {
  for (let i = 0; i < 4; i++) {
    try {
      const r = await fetch(RPC_HTTP, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: rpcId++, method, params }) });
      if (r.status === 429) { await sleep(1500 * (i + 1)); continue; }
      const j = await r.json(); if (j.error) throw new Error(JSON.stringify(j.error)); return j.result;
    } catch (e) { if (i === 3) throw e; await sleep(1000 * (i + 1)); }
  }
}
async function refreshBalance(why) {
  try { const r = await rpc('getBalance', [WALLET, { commitment: 'confirmed' }]); S.sol = r.value / 1e9; recompute(why); }
  catch (e) { log('balance err', e.message); }
}
const tokenPx = {};
async function refreshTokens(why) {
  try {
    const all = [];
    for (const pid of TOKEN_PROGRAMS) {
      const r = await rpc('getTokenAccountsByOwner', [WALLET, { programId: pid }, { encoding: 'jsonParsed', commitment: 'confirmed' }]);
      for (const a of r.value) { const i = a.account.data.parsed.info; const amt = +i.tokenAmount.uiAmountString; if (amt > 0) all.push({ mint: i.mint, amount: amt }); }
    }
    if (all.length) {
      const ids = all.map(t => t.mint).slice(0, 50).join(',');
      try { const j = await (await fetch(`https://lite-api.jup.ag/price/v3?ids=${ids}`)).json(); for (const m in j) tokenPx[m] = j[m]?.usdPrice ?? null; } catch {}
    }
    S.tokens = all.map(t => ({ ...t, priceUsd: tokenPx[t.mint] ?? null, usd: tokenPx[t.mint] != null ? +(t.amount * tokenPx[t.mint]).toFixed(4) : null }));
    S.tokensUsd = +S.tokens.reduce((s, t) => s + (t.usd || 0), 0).toFixed(4);
    recompute(why);
  } catch (e) { log('tokens err', e.message); }
}

let feeCache = { seen: {} };
let feeBusy = false;
async function refreshFees(why) {
  if (feeBusy) return; feeBusy = true;
  try {
    const sigs = await rpc('getSignaturesForAddress', [WALLET, { limit: 200, commitment: 'confirmed' }]);
    const recent = [];
    for (const s of sigs) {
      let rec = feeCache.seen[s.signature];
      if (!rec) {
        const tx = await rpc('getTransaction', [s.signature, { encoding: 'jsonParsed', maxSupportedTransactionVersion: 1, commitment: 'confirmed' }]);
        if (!tx) continue;
        const keys = tx.transaction.message.accountKeys.map(k => k.pubkey || k);
        const idx = keys.indexOf(WALLET);
        const payer = keys[0] === WALLET;
        const solDelta = idx >= 0 ? (tx.meta.postBalances[idx] - tx.meta.preBalances[idx]) / 1e9 : 0;
        const tokDelta = [];
        const pre = (tx.meta.preTokenBalances || []).filter(b => b.owner === WALLET);
        const post = (tx.meta.postTokenBalances || []).filter(b => b.owner === WALLET);
        const mints = new Set([...pre, ...post].map(b => b.mint));
        for (const m of mints) {
          const a = +(pre.find(b => b.mint === m)?.uiTokenAmount.uiAmountString || 0);
          const b = +(post.find(b => b.mint === m)?.uiTokenAmount.uiAmountString || 0);
          if (a !== b) tokDelta.push({ mint: m, delta: b - a });
        }
        rec = { sig: s.signature, slot: s.slot, time: (tx.blockTime || s.blockTime) * 1000, fee: payer ? tx.meta.fee : 0, payer, err: !!tx.meta.err, solDelta, tokDelta };
        feeCache.seen[s.signature] = rec; await sleep(250);
      }
      recent.push(rec);
    }
    const vals = Object.values(feeCache.seen);
    S.fees = { lamports: vals.reduce((s, r) => s + (r.fee || 0), 0), txCount: vals.filter(r => r.payer).length, scanned: vals.length };
    S.fees.sol = S.fees.lamports / 1e9;
    S.recentTx = recent.sort((a, b) => b.time - a.time);
    push('wallet', walletView());
    if (why !== 'startup') push('tx', S.recentTx[0]);
  } catch (e) { log('fees err', e.message); } finally { feeBusy = false; }
}

async function refreshPrice() {
  let px = null, src = null;
  try { const j = await (await fetch(`https://lite-api.jup.ag/price/v3?ids=${SOL_MINT}`)).json(); px = j[SOL_MINT]?.usdPrice; src = 'Jupiter'; } catch {}
  if (!px) try { const j = await (await fetch('https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd')).json(); px = j.solana?.usd; src = 'CoinGecko'; } catch {}
  if (px) { S.solPrice = +px; S.priceSrc = src; S.priceAt = new Date().toISOString(); recompute('price'); if (S.tokens.length) refreshTokens('token-price'); }
}

let solWs, wsPing;
function connectSolana() {
  try { solWs = new WebSocket(RPC_WS); } catch (e) { return setTimeout(connectSolana, 5000); }
  solWs.onopen = () => {
    S.ws = { ...S.ws, connected: true, since: new Date().toISOString() };
    log('solana ws open', S.rpc);
    solWs.send(JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'accountSubscribe', params: [WALLET, { encoding: 'jsonParsed', commitment: 'confirmed' }] }));
    solWs.send(JSON.stringify({ jsonrpc: '2.0', id: 2, method: 'logsSubscribe', params: [{ mentions: [WALLET] }, { commitment: 'confirmed' }] }));
    clearInterval(wsPing); wsPing = setInterval(() => { try { solWs.send(JSON.stringify({ jsonrpc: '2.0', id: 99, method: 'getHealth' })); } catch {} }, 30000);
    push('wallet', walletView());
    refreshBalance('ws-open'); refreshTokens('ws-open');
  };
  solWs.onmessage = ev => {
    S.ws.lastMsg = new Date().toISOString();
    let m; try { m = JSON.parse(ev.data); } catch { return; }
    if (m.method === 'accountNotification') {
      const lam = m.params?.result?.value?.lamports;
      if (lam != null) { S.sol = lam / 1e9; log('account change', S.sol); recompute('on-chain balance change'); }
      refreshTokens('account-change'); refreshFees('account-change');
    } else if (m.method === 'logsNotification') {
      const sig = m.params?.result?.value?.signature; log('logs', sig);
      push('chainlog', { sig, err: m.params?.result?.value?.err, t: Date.now() });
      setTimeout(() => { refreshBalance('tx'); refreshTokens('tx'); refreshFees('tx'); }, 1500);
    }
  };
  const down = () => {
    if (!S.ws.connected && solWs._dead) return;
    solWs._dead = true; S.ws.connected = false; S.ws.reconnects++;
    clearInterval(wsPing); push('wallet', walletView());
    log('solana ws closed; reconnecting'); setTimeout(connectSolana, 3000);
  };
  solWs.onclose = down; solWs.onerror = () => { try { solWs.close(); } catch {} };
}

function computePositions(list) {
  const open = (list || []).filter(x => (x.status || 'open') === 'open');
  S.positions = open; S.openCount = open.length;
  S.investedUsd = +open.reduce((s, x) => {
    const c = x.entry_cost_usd ?? x.entry_usd ?? (x.entry_sol != null && S.solPrice ? x.entry_sol * S.solPrice : null) ?? (x.entry_price_usd && x.entry_qty ? x.entry_price_usd * x.entry_qty : 0);
    return s + (+c || 0);
  }, 0).toFixed(4);
}
function mergeHistory(incoming) {
  if (!Array.isArray(incoming)) return;
  const map = new Map(S.history.filter(p => p && p.t).map(p => [p.t, p]));
  let added = 0;
  for (const p of incoming) {
    if (!p || p.t == null || map.has(p.t)) continue;
    map.set(p.t, p); S.history.push(p); added++;
  }
  S.history.sort((a, b) => a.t - b.t);
  if (S.history.length > 5000) S.history.splice(0, S.history.length - 5000);
  return added;
}
function feedKey(it) { return it._k || crypto.createHash('md5').update((it.src || '') + (it.ts || '') + (it.from || '') + (it.message || '')).digest('hex').slice(0, 12); }
function applyIngest(body) {
  const prevFeed = new Set((S.feed || []).map(feedKey));
  if (body.state && typeof body.state === 'object') { S.state = body.state; computeDeposits(); }
  if (body.health) S.health = body.health;
  if (Array.isArray(body.positions) || (body.positions && body.positions.positions)) {
    computePositions(Array.isArray(body.positions) ? body.positions : body.positions.positions);
  }
  if (Array.isArray(body.feed)) {
    S.feed = body.feed.map(it => ({ ...it, _k: feedKey(it) }));
    S.feed.sort((a, b) => (Date.parse(a.ts) || 0) - (Date.parse(b.ts) || 0));
  }
  if (Array.isArray(body.history)) mergeHistory(body.history);
  S.teamAsOf = body.asOf || S.teamAsOf;
  S.teamPushedAt = new Date().toISOString();
  S.teamReason = body.reason || body.kind || 'ingest';
  if (S.sol != null && S.solPrice != null) recompute('team ingest');
  else push('wallet', walletView());
  if (body.health) push('health', S.health);
  const nowKeys = new Set(S.feed.map(feedKey));
  const added = S.feed.filter(x => !prevFeed.has(x._k));
  const removed = [...prevFeed].some(k => !nowKeys.has(k));
  if (removed || (added.length && added.length === S.feed.length)) push('feed_reset', S.feed);
  else if (added.length) push('feed', added);
}

function authed(req, url) {
  const c = (req.headers.cookie || '').split(/;\s*/).find(x => x.startsWith('mk='));
  return safeEq(url.searchParams.get('k'), ACCESS) || safeEq(c && c.slice(3), ACCESS);
}
function httpsReq(req) { return req.headers['x-forwarded-proto'] === 'https' || (req.socket && req.socket.encrypted); }
function cookieHdr(req, url) {
  if (!url.searchParams.get('k')) return {};
  const secure = httpsReq(req) ? '; Secure' : '';
  return { 'set-cookie': `mk=${ACCESS}; Path=/; Max-Age=31536000; HttpOnly; SameSite=Lax${secure}` };
}
function snapshot() {
  return {
    wallet: walletView(), history: S.history, feed: S.feed, health: S.health, positions: S.positions,
    state: { per_coin_max_pct: S.state.per_coin_max_pct, max_open_positions: S.state.max_open_positions, trading_halted: S.state.trading_halted, go_live_confirmed: S.state.go_live_confirmed, trial: S.state.trial || null },
    teamAsOf: S.teamAsOf, teamPushedAt: S.teamPushedAt, serverTime: Date.now(),
  };
}
function readBody(req, limit = 5_000_000) {
  return new Promise((resolve, reject) => {
    const chunks = []; let n = 0;
    req.on('data', c => { n += c.length; if (n > limit) { req.destroy(); reject(new Error('too large')); } else chunks.push(c); });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}
function ingestAuth(req, raw) {
  const auth = req.headers.authorization || '';
  const bearer = auth.startsWith('Bearer ') && safeEq(auth.slice(7).trim(), INGEST);
  const sig = req.headers['x-signature'] || '';
  const expect = 'sha256=' + crypto.createHmac('sha256', INGEST).update(raw).digest('hex');
  const hmacOk = !!sig && safeEq(sig, expect);
  return bearer || hmacOk;
}

http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/healthz') { res.end('ok'); return; }
  if (req.method === 'POST' && url.pathname === '/ingest') {
    return readBody(req).then(raw => {
      if (!ingestAuth(req, raw)) { res.writeHead(401); res.end('unauthorized'); return; }
      let body; try { body = JSON.parse(raw.toString('utf8')); } catch { res.writeHead(400); res.end('invalid json'); return; }
      applyIngest(body);
      log('ingest', body.reason || body.kind, 'feed', S.feed.length, 'asOf', S.teamAsOf);
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, asOf: S.teamAsOf, pushedAt: S.teamPushedAt, feed: S.feed.length }));
    }).catch(e => { res.writeHead(400); res.end(String(e.message)); });
  }
  if (!authed(req, url)) { res.writeHead(401, { 'content-type': 'text/plain' }); res.end('Access code required. Open the link with ?k=YOUR_CODE'); return; }
  const cookie = cookieHdr(req, url);
  if (url.pathname === '/' || url.pathname === '/index.html') {
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store', ...cookie });
    fs.createReadStream(path.join(DIR, 'public', 'index.html')).pipe(res); return;
  }
  if (url.pathname === '/stream') {
    res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache, no-transform', connection: 'keep-alive', 'x-accel-buffering': 'no', ...cookie });
    res.write(`retry: 2000\n: ${' '.repeat(2048)}\n\n`);
    res.write(`event: snapshot\ndata: ${JSON.stringify(snapshot())}\n\n`);
    clients.add(res); req.on('close', () => clients.delete(res)); return;
  }
  if (url.pathname === '/api/snapshot') { res.writeHead(200, { 'content-type': 'application/json', ...cookie }); res.end(JSON.stringify(snapshot())); return; }
  res.writeHead(404); res.end('not found');
}).on('upgrade', (req, sock) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname !== '/ws' || !authed(req, url) || !req.headers['sec-websocket-key']) { sock.end('HTTP/1.1 401 Unauthorized\r\n\r\n'); return; }
  const accept = crypto.createHash('sha1').update(req.headers['sec-websocket-key'] + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`);
  sock.setNoDelay(true); wsClients.add(sock);
  sock.write(wsFrame(JSON.stringify({ type: 'snapshot', data: snapshot() })));
  sock.on('data', buf => {
    const op = buf[0] & 0x0f;
    if (op === 0x8) { try { sock.end(Buffer.from([0x88, 0])); } catch {} wsClients.delete(sock); }
    else if (op === 0x9) { try { sock.write(Buffer.from([0x8a, 0])); } catch {} }
  });
  const bye = () => wsClients.delete(sock); sock.on('close', bye); sock.on('error', bye);
}).listen(PORT, BIND, () => log('listening', BIND, PORT));

(async () => {
  computeDeposits();
  await refreshPrice(); setInterval(refreshPrice, 30000);
  await refreshBalance('startup'); await refreshTokens('startup');
  connectSolana();
  refreshFees('startup');
  setInterval(() => refreshBalance('reconcile'), 300000);
})();
