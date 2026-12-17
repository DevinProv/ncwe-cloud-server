'use strict';
// Test kit: a fake OPEN//77 master (GET api/v1/accounts/me), the server on a free loopback port,
// and a client that makes the same calls as NCWE-CE's CollabClient.cs / LiveProject.cs.
const http = require('http');
const os = require('os');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const WebSocket = require('ws');
const { createServer } = require('../src/server');
const { DEFAULTS } = require('../src/config');
const schema = require('./schema');

// Every REST answer and live message seen by the test clients, checked against the client's records.
const violations = [];
const checked = { rest: new Set(), live: new Set() };

const ACCOUNTS = {
  'tok-alice': { accountId: '11111111-1111-4111-8111-111111111111', displayName: 'Alice' },
  'tok-bob': { accountId: '22222222-2222-4222-8222-222222222222', displayName: 'Bob' },
  'tok-carol': { accountId: '33333333-3333-4333-8333-333333333333', displayName: 'Carol' },
  'tok-mallory': { accountId: '99999999-9999-4999-8999-999999999999', displayName: 'Mallory' },
};

async function fakeMaster() {
  const state = { calls: 0, down: false, revoked: new Set(), seenAuth: [] };
  const server = http.createServer((req, res) => {
    state.calls++;
    if (state.down) { res.writeHead(502); return res.end(); }
    if (req.url !== '/api/v1/accounts/me') { res.writeHead(404); return res.end(); }
    const token = (req.headers.authorization || '').replace(/^Bearer /, '');
    state.seenAuth.push(token);
    const a = ACCOUNTS[token];
    if (!a || state.revoked.has(token)) { res.writeHead(401, { 'Content-Type': 'application/json' }); return res.end('{"code":"unauthorized"}'); }
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ accountId: a.accountId, email: `${a.displayName.toLowerCase()}@example.test`, emailVerified: true, displayName: a.displayName, role: 'user' }));
  });
  await new Promise(r => server.listen(0, '127.0.0.1', r));
  state.url = `http://127.0.0.1:${server.address().port}/`;
  state.close = () => new Promise(r => server.close(r));
  return state;
}

async function startServer(overrides = {}, master) {
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ncwe-collab-test-'));
  const config = {
    ...DEFAULTS, authCacheSeconds: 300, dataDir, masterUrl: master.url, logRequests: false, minFreeBytes: 0,
    allowedAccounts: [{ accountId: ACCOUNTS['tok-alice'].accountId }, { accountId: ACCOUNTS['tok-bob'].accountId }, { accountId: ACCOUNTS['tok-carol'].accountId }],
    ...overrides,
    limits: { ...DEFAULTS.limits, ...(overrides.limits || {}) },
  };
  const logs = [];
  const app = createServer(config, { log: (...a) => logs.push(a.join(' ')) });
  const addr = await app.listen(0, '127.0.0.1');
  const base = `http://127.0.0.1:${addr.port}/`;
  return { app, config, base, logs, dataDir, async stop() { await app.close(); fs.rmSync(dataDir, { recursive: true, force: true }); } };
}

class ApiFailure extends Error {
  constructor(status, code, message) { super(`${status} ${code}: ${message}`); this.status = status; this.code = code; }
}

const sha256 = buf => crypto.createHash('sha256').update(buf).digest('hex');

// CollabClient.cs, in JavaScript.
class Client {
  constructor(base, token) { this.base = base; this.token = token; }
  async raw(method, p, body) {
    const res = await fetch(new URL(p, this.base), {
      method, headers: { Authorization: `Bearer ${this.token}`, ...(body !== undefined ? { 'Content-Type': 'application/json; charset=utf-8' } : {}) },
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    if (res.ok) return res;
    let err = {};
    try {
      const body = await res.json();
      err = body.error || {};
      for (const v of schema.validate('ApiErrorResponse', body)) violations.push(`${method} ${p}: ${v}`);
    } catch { /* */ }
    throw new ApiFailure(res.status, err.code || `http_${res.status}`, err.message || '');
  }
  async send(method, p, body) {
    const r = await this.raw(method, p, body);
    if (r.status === 204) return null;
    const out = await r.json();
    const type = schema.responseType(method, p.split('?')[0]);
    if (!type) violations.push(`${method} ${p}: no response record known for this route`);
    else { checked.rest.add(type + ' ' + method); for (const v of schema.validate(type, out)) violations.push(`${method} ${p}: ${v}`); }
    return out;
  }
  me() { return this.send('GET', 'v1/me'); }
  // UploadAsync: exactly the returned method, URL (relative to the service) and headers; no bearer.
  async upload(upload, content) {
    const res = await fetch(new URL(upload.url, this.base), { method: upload.method, headers: upload.headers, body: content });
    if (!res.ok) throw new ApiFailure(res.status, 'upload_failed', 'Object storage refused the upload');
  }
  async download(download) {
    const res = await fetch(new URL(download.url, this.base));
    if (!res.ok) throw new ApiFailure(res.status, 'download_failed', 'Object storage refused the download');
    const content = Buffer.from(await res.arrayBuffer());
    if (sha256(content) !== download.sha256.toLowerCase()) throw new ApiFailure(500, 'corrupt_download', 'SHA-256 mismatch');
    return content;
  }
  async uploadVersion(project, content, { note, contentType = 'application/vnd.ncwe.project+zip', baseVersion } = {}) {
    const begin = await this.send('POST', `v1/projects/${project}/versions`, { size: content.length, sha256: sha256(content), note, contentType, baseVersion });
    await this.upload(begin.upload, content);
    return (await this.send('POST', `v1/projects/${project}/versions/${begin.version.version}/commit`)).version;
  }
  async downloadVersion(project, version) {
    const d = await this.send('GET', `v1/projects/${project}/versions/${version ?? 'latest'}/download`);
    return { version: d.version, content: await this.download(d.download) };
  }
  async uploadSnapshot(code, content, seq) {
    const begin = await this.send('POST', `v1/sessions/${encodeURIComponent(code)}/snapshots`, { size: content.length, sha256: sha256(content), seq, contentType: 'application/vnd.ncwe.project+zip' });
    await this.upload(begin.upload, content);
    return (await this.send('POST', `v1/sessions/${encodeURIComponent(code)}/snapshots/${begin.snapshotId}/commit`)).snapshot;
  }
  async downloadSnapshot(code) {
    const d = await this.send('GET', `v1/sessions/${encodeURIComponent(code)}/snapshot`);
    return { snapshot: d.snapshot, content: await this.download(d.download) };
  }
  connect(code, since, clientName = 'NCWE Studio') {
    const q = [since != null ? `since=${since}` : null, clientName ? `client=${encodeURIComponent(clientName)}` : null].filter(Boolean).join('&');
    const url = new URL(`v1/sessions/${encodeURIComponent(code)}/live${q ? '?' + q : ''}`, this.base);
    url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
    return Live.open(url, this.token);
  }
}

// CollabLiveConnection: messages in order, plus helpers to wait for one.
class Live {
  static open(url, token) {
    const ws = new WebSocket(url, 'ncwe-collab.v1', { headers: { Authorization: `Bearer ${token}` } });
    const live = new Live(ws);
    return new Promise((resolve, reject) => {
      ws.once('open', () => resolve(live));
      ws.once('error', reject);
    });
  }
  constructor(ws) {
    this.ws = ws; this.messages = []; this.used = new Set(); this.waiters = []; this.closed = null;
    ws.on('message', d => {
      const m = JSON.parse(d.toString());
      checked.live.add(m.type);
      for (const v of schema.validateServerMessage(m)) violations.push(`live ${m.type}: ${v}`);
      this.messages.push(m); this.pump();
    });
    ws.on('close', (code, reason) => { this.closed = { code, reason: reason.toString() }; this.pump(); });
  }
  pump() {
    for (const w of [...this.waiters]) {
      const i = this.messages.findIndex((m, idx) => !this.used.has(idx) && w.match(m));
      if (i >= 0) { this.used.add(i); this.waiters.splice(this.waiters.indexOf(w), 1); w.resolve(this.messages[i]); }
    }
  }
  // The first message not taken yet that matches type/predicate.
  next(type, predicate = () => true, timeout = 3000) {
    const match = m => m.type === type && predicate(m);
    return new Promise((resolve, reject) => {
      const w = { match, resolve: m => { clearTimeout(t); resolve(m); } };
      const t = setTimeout(() => { this.waiters.splice(this.waiters.indexOf(w), 1); reject(new Error(`timeout waiting for ${type}; got ${this.messages.map(m => m.type).join(',')}`)); }, timeout);
      this.waiters.push(w);
      this.pump();
    });
  }
  all(type) { return this.messages.filter(m => m.type === type); }
  send(m) { this.ws.send(JSON.stringify(m)); }
  waitClose(timeout = 3000) {
    if (this.closed) return Promise.resolve(this.closed);
    return new Promise((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('timeout waiting for close')), timeout);
      this.ws.once('close', () => { clearTimeout(t); setImmediate(() => resolve(this.closed)); });
    });
  }
  close() { this.ws.close(1000, 'Bye.'); return this.waitClose(); }
}

const sleep = ms => new Promise(r => setTimeout(r, ms));
async function expectFail(promise, code, status) {
  try { await promise; } catch (e) {
    if (e.code !== code) throw new Error(`expected ${code}, got ${e.code} (${e.message})`);
    if (status && e.status !== status) throw new Error(`expected status ${status}, got ${e.status}`);
    return e;
  }
  throw new Error(`expected ${code}, but it succeeded`);
}

module.exports = { violations, checked, ACCOUNTS, fakeMaster, startServer, Client, Live, sha256, sleep, expectFail };
