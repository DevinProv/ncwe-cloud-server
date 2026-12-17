'use strict';
// Self-hosted NCWE Studio collaboration + cloud-save service. Speaks the protocol of NCWE-CE's
// src/NCWE.Collab: REST under v1/, uploads/downloads through one-time URLs this
// server hands out, and the live WebSocket relay (sequencer, presence, locks, chat, snapshots).
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const { WebSocketServer } = require('ws');
const { ApiError } = require('./errors');
const { Auth, GUID } = require('./auth');
const { Store } = require('./store');
const { Notifier } = require('./notify');
const path = require('path');
const { Worker } = require('worker_threads');
const { notices: driftNotices } = require('./drift');
const { projectJson, entityIds } = require('./package');

const PROTOCOL = 1;
const SUBPROTOCOL = 'ncwe-collab.v1';
const VERSION = require('../package.json').version;
const MAX_MESSAGE = 1 << 20, MAX_OP = 512 * 1024, MAX_PRESENCE = 8 * 1024, MAX_CHAT = 2000, MAX_LOCK_IDS = 256, MAX_CLIENT_OP_ID = 64;
const CLOSE = { ProtocolError: 4000, Unauthorized: 4001, NotMember: 4002, Kicked: 4003, SessionClosed: 4004, Replaced: 4005, Full: 4006, TooSlow: 4008, AccountRevoked: 4010, RateLimited: 4029, ServerShutdown: 4050 };
const ROLES = { Owner: 'owner', Editor: 'editor', Viewer: 'viewer' };
const canEdit = role => role === ROLES.Owner || role === ROLES.Editor;
const assignable = role => role === ROLES.Editor || role === ROLES.Viewer;
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const SHA = /^[0-9a-f]{64}$/;

const iso = t => new Date(t).toISOString();
const now = () => Date.now();

function newCode() {
  let s = '';
  const bytes = crypto.randomBytes(8);
  for (const b of bytes) s += CODE_ALPHABET[b % CODE_ALPHABET.length];
  return s;
}
const showCode = code => `${code.slice(0, 4)}-${code.slice(4)}`;
function normCode(raw) {
  let c;
  try { c = decodeURIComponent(String(raw)); } catch { return null; }
  c = c.toUpperCase().replace(/[-\s]/g, '');
  return /^[A-Z0-9]{8}$/.test(c) ? c : null;
}

function hashPassword(password, salt = crypto.randomBytes(16).toString('hex')) {
  return { salt, hash: crypto.scryptSync(password, salt, 32).toString('hex') };
}
function checkPassword(password, rec) {
  if (!rec) return false;
  const h = crypto.scryptSync(String(password), rec.salt, 32);
  return crypto.timingSafeEqual(h, Buffer.from(rec.hash, 'hex'));
}

function createServer(config, { log = (...a) => console.log(new Date().toISOString(), ...a) } = {}) {
  const store = new Store(config.dataDir, log);
  const auth = new Auth(config, log);
  const S = store.state;
  const notifier = new Notifier(config, log);
  const rt = new Map();          // session code -> runtime {participants, presence, locks, ops, pending, attempts, emptySince}
  const uploads = new Map();     // token -> upload target
  const downloads = new Map();   // token -> {path, expires}
  let shuttingDown = false;

  // ------------------------------------------------------------------ accounts and limits
  function touchAccount(account) {
    const a = S.accounts[account.accountId] || (S.accounts[account.accountId] = { id: account.accountId, createdAt: iso(now()) });
    if (a.displayName !== account.displayName || !a.lastSeenAt || now() - Date.parse(a.lastSeenAt) > 60000) {
      a.displayName = account.displayName; a.lastSeenAt = iso(now());
      if (account.role) a.platformRole = String(account.role).slice(0, 40);
      store.save();
    }
  }
  const nameOf = id => S.accounts[id]?.displayName || 'Someone';
  const accountInfo = id => ({ accountId: id, displayName: nameOf(id) });
  function limitsOf(id) {
    return { ...config.limits, ...(config.accountLimits[id] || {}), ...(S.accounts[id]?.limits || {}) };
  }
  const planOf = id => S.accounts[id]?.plan || config.accountLimits[id]?.plan || config.plan;

  // ------------------------------------------------------------------ projects
  const ownedProjects = id => Object.values(S.projects).filter(p => p.ownerId === id);
  const projectRole = (p, id) => p.ownerId === id ? ROLES.Owner : (p.members.find(m => m.accountId === id)?.role || null);
  const isShared = p => !!(p.invite && Date.parse(p.invite.expiresAt) > now()) || p.members.length > 0;
  const readyVersions = p => p.versions.filter(v => v.status === 'ready');
  function usedBytes(id) {
    let n = 0;
    for (const p of ownedProjects(id)) for (const v of p.versions) n += v.size;
    return n;
  }
  function sharedCount(id) {
    return Object.values(S.projects).filter(p => (p.ownerId === id && isShared(p)) || p.members.some(m => m.accountId === id)).length;
  }
  function usage(id) {
    const l = limitsOf(id);
    return { usedBytes: usedBytes(id), quotaBytes: l.quotaBytes, projects: ownedProjects(id).length, maxProjects: l.maxProjects, sharedProjects: sharedCount(id), maxSharedProjects: l.maxSharedProjects };
  }
  function versionInfo(v) {
    const o = { version: v.version, size: v.size, sha256: v.sha256, contentType: v.contentType, authorId: v.authorId, createdAt: v.createdAt, status: v.status, authorName: nameOf(v.authorId) };
    if (v.note) o.note = v.note;
    return o;
  }
  function liveSessionOf(p) {
    return Object.values(S.sessions).find(s => s.projectId === p.id) || null;
  }
  function projectInfo(p, viewer) {
    const ready = readyVersions(p);
    const o = {
      id: p.id, name: p.name, createdAt: p.createdAt, updatedAt: p.updatedAt,
      latestVersion: ready.length ? Math.max(...ready.map(v => v.version)) : 0,
      versions: ready.length, bytes: ready.reduce((n, v) => n + v.size, 0),
      owner: accountInfo(p.ownerId), yourRole: projectRole(p, viewer), shared: isShared(p), members: p.members.length,
    };
    if (p.description) o.description = p.description;
    const s = liveSessionOf(p);
    if (s) o.live = { code: showCode(s.code), startedBy: accountInfo(s.startedBy || s.ownerId), startedAt: s.createdAt, online: online(s) };
    return o;
  }
  function getProject(id, viewer) {
    const key = String(id).toLowerCase();
    const p = GUID.test(key) ? S.projects[key] : null;
    if (!p || !projectRole(p, viewer)) throw new ApiError(404, 'not_found', 'No such cloud project.');
    return p;
  }
  function requireOwner(p, viewer) {
    if (p.ownerId !== viewer) throw new ApiError(403, 'owner_only', 'Only the owner of this world can do that.');
  }
  function checkQuota(ownerId, size) {
    const l = limitsOf(ownerId);
    if (size > config.maxObjectBytes) throw new ApiError(413, 'too_large', `That is too large for this server (${Math.round(config.maxObjectBytes / 1048576)} MB at most).`);
    if (usedBytes(ownerId) + size > l.quotaBytes) throw new ApiError(403, 'quota_exceeded', 'The cloud is full.');
  }
  async function checkDisk() {
    let free;
    try { free = await store.freeBytes(); } catch { throw new ApiError(503, 'storage_unavailable', 'The storage is not available.'); }
    if (free < config.minFreeBytes) throw new ApiError(503, 'storage_unavailable', 'The server is low on disk space.');
  }
  // Keeps the newest versionsKept ready versions, and
  // every version younger than versionsKeepHours on top of those: a busy evening of autosaves must not
  // drop the version two people's diverged work would be merged from. Space still wins: when the
  // quota would refuse a save, makeRoom drops those extra versions oldest first.
  const ageProtected = (v, l) => (l.versionsKeepHours || 0) > 0 && now() - Date.parse(v.createdAt) < l.versionsKeepHours * 3600000;
  async function dropVersion(p, v) {
    p.versions = p.versions.filter(x => x !== v);
    await store.remove(store.versionPath(p.id, v.version));
    log(`versions: ${p.name} (${p.id}) v${v.version} dropped`);
  }
  async function trimVersions(p) {
    const l = limitsOf(p.ownerId);
    const ready = readyVersions(p).sort((a, b) => a.version - b.version);
    let extra = ready.length - l.versionsKept;
    for (const v of ready) {
      if (extra <= 0) break;
      if (ageProtected(v, l)) continue;
      await dropVersion(p, v); extra--;
    }
  }
  async function makeRoom(ownerId, size) {
    const l = limitsOf(ownerId);
    if (usedBytes(ownerId) + size <= l.quotaBytes) return;
    const candidates = [];
    for (const p of ownedProjects(ownerId)) {
      const ready = readyVersions(p).sort((a, b) => a.version - b.version);
      ready.slice(0, Math.max(0, ready.length - l.versionsKept)).forEach(v => candidates.push({ p, v }));
    }
    candidates.sort((a, b) => Date.parse(a.v.createdAt) - Date.parse(b.v.createdAt));
    for (const { p, v } of candidates) {
      if (usedBytes(ownerId) + size <= l.quotaBytes) break;
      await dropVersion(p, v);
    }
  }
  // Lost-work guard: a version uploaded straight into a world that lacks objects the newest version
  // (saved by someone else) has was probably made from an older copy. It is kept (deleting objects is
  // legitimate), but its note says so where the versions are listed, and a notice goes out.
  function staleSaveCheck(p, v) {
    if (config.staleSaveCheck === false) return;
    const prev = readyVersions(p).filter(x => x.version < v.version).sort((a, b) => b.version - a.version)[0];
    if (!prev || prev.authorId === v.authorId) return;
    const before = entityIds(projectJson(store.versionPath(p.id, prev.version)));
    if (before.size === 0) return;
    const after = entityIds(projectJson(store.versionPath(p.id, v.version)));
    if (after.size === 0) return;
    let missing = 0;
    const sections = {};
    for (const id of before) if (!after.has(id)) { missing++; const sec = id.slice(0, id.indexOf('/')); sections[sec] = (sections[sec] || 0) + 1; }
    if (missing < (config.staleSaveMinMissing || 1)) return;
    const flag = `Check: lacks ${missing} item${missing === 1 ? '' : 's'} of v${prev.version} by ${nameOf(prev.authorId)}`;
    v.note = (v.note ? `${v.note} | ${flag}` : flag).slice(0, 500);
    v.staleCheck = { against: prev.version, missing, sections };
    notifier.emit({
      type: 'stale_save', projectId: p.id, project: p.name, version: v.version, accountId: v.authorId, who: nameOf(v.authorId),
      against: prev.version, againstBy: nameOf(prev.authorId), missing, sections,
      text: `${nameOf(v.authorId)} saved v${v.version} of "${p.name}" straight to the cloud, and it lacks ${missing} item(s) that v${prev.version} by ${nameOf(prev.authorId)} had (${Object.entries(sections).map(([k, n]) => `${k} ${n}`).join(', ')}). If that was not on purpose, v${prev.version} is still in the version list: merge, do not overwrite.`,
    });
  }
  // A ready version from an existing blob (snapshot -> world, session save).
  async function addVersionFromBlob(p, blob, meta, authorId) {
    await makeRoom(p.ownerId, meta.size);
    checkQuota(p.ownerId, meta.size);
    const n = p.nextVersion++;
    await store.duplicate(blob, store.versionPath(p.id, n));
    const v = { version: n, size: meta.size, sha256: meta.sha256, contentType: meta.contentType, note: meta.note || null, authorId, createdAt: iso(now()), status: 'ready' };
    p.versions.push(v);
    p.updatedAt = v.createdAt;
    await trimVersions(p);
    store.save();
    log(`versions: ${p.name} v${n} saved by ${nameOf(authorId)}${v.note ? ` (${v.note})` : ''}`);
    return v;
  }
  function newProject(ownerId, name, description) {
    const l = limitsOf(ownerId);
    if (ownedProjects(ownerId).length >= l.maxProjects) throw new ApiError(403, 'too_many_projects', `Your cloud holds ${l.maxProjects} worlds at most`);
    name = String(name || '').trim().slice(0, 120);
    if (!name) throw new ApiError(400, 'invalid_request', 'A name is required.');
    const p = { id: crypto.randomUUID(), ownerId, name, description: description ? String(description).slice(0, 2000) : null, createdAt: iso(now()), updatedAt: iso(now()), nextVersion: 1, versions: [], members: [], invite: null };
    S.projects[p.id] = p;
    store.save();
    return p;
  }

  // ------------------------------------------------------------------ blobs (one-time URLs)
  function uploadFor(target) {
    const token = crypto.randomBytes(24).toString('base64url');
    const expires = now() + config.transferTokenSeconds * 1000;
    uploads.set(token, { ...target, expires });
    return { method: 'PUT', url: `v1/blobs/up/${token}`, headers: { 'Content-Type': target.contentType, 'x-ncwe-sha256': target.sha256 }, expiresAt: iso(expires) };
  }
  function downloadFor(filePath, size, sha256) {
    const token = crypto.randomBytes(24).toString('base64url');
    const expires = now() + config.transferTokenSeconds * 1000;
    downloads.set(token, { path: filePath, size, expires });
    return { url: `v1/blobs/down/${token}`, expiresAt: iso(expires), size, sha256 };
  }
  async function receiveUpload(req, res, token) {
    const up = uploads.get(token);
    if (!up || up.expires < now()) throw new ApiError(404, 'not_found', 'This upload link has expired.');
    if (req.method !== 'PUT') throw new ApiError(405, 'invalid_request', 'PUT the content.');
    uploads.delete(token);
    const declared = Number(req.headers['content-length']);
    if (Number.isFinite(declared) && declared !== up.size) { up.onResult('mismatch'); req.resume(); throw new ApiError(400, 'upload_mismatch', 'The upload does not have the announced size.'); }
    const tmp = store.tmpPath(crypto.randomBytes(12).toString('hex'));
    const hash = crypto.createHash('sha256');
    let bytes = 0, tooBig = false;
    await new Promise((resolve, reject) => {
      const out = fs.createWriteStream(tmp, { mode: 0o600 });
      req.on('data', chunk => {
        bytes += chunk.length;
        if (bytes > up.size) { tooBig = true; req.unpipe(out); req.resume(); out.end(); return; }
        hash.update(chunk);
      });
      req.pipe(out);
      out.on('finish', resolve);
      out.on('error', reject);
      req.on('error', reject);
    });
    const sha = hash.digest('hex');
    if (tooBig || bytes !== up.size || sha !== up.sha256) {
      await store.remove(tmp);
      up.onResult('mismatch');
      throw new ApiError(400, 'upload_mismatch', 'The upload does not match its size or SHA-256.');
    }
    await store.place(tmp, up.dest);
    up.onResult('ok');
    res.writeHead(200, { 'Content-Length': 0 }); res.end();
  }
  function serveDownload(req, res, token) {
    const d = downloads.get(token);
    if (!d || d.expires < now() || !fs.existsSync(d.path)) throw new ApiError(404, 'not_found', 'This download link has expired.');
    res.writeHead(200, { 'Content-Type': 'application/octet-stream', 'Content-Length': fs.statSync(d.path).size, 'Cache-Control': 'no-store' });
    if (req.method === 'HEAD') return res.end();
    fs.createReadStream(d.path).pipe(res);
  }

  // ------------------------------------------------------------------ sessions
  function runtime(s) {
    let r = rt.get(s.code);
    if (!r) {
      r = { participants: new Map(), presence: new Map(), locks: new Map(), ops: store.readOps(s.code), pending: new Map(), attempts: [], emptySince: now(), opsBytes: 0 };
      r.opsBytes = r.ops.reduce((n, o) => n + (o.bytes || 0), 0);
      rt.set(s.code, r);
    }
    return r;
  }
  const online = s => rt.get(s.code)?.participants.size || 0;
  function sessionRole(s, id) {
    if (s.bans[id]) return null;
    if (s.projectId) {
      const p = S.projects[s.projectId];
      return p ? projectRole(p, id) : null;
    }
    return s.members[id]?.role || null;
  }
  function memberIds(s) {
    if (s.projectId) {
      const p = S.projects[s.projectId];
      return p ? [p.ownerId, ...p.members.map(m => m.accountId)] : [];
    }
    return Object.keys(s.members);
  }
  function snapshotInfo(snap) {
    return snap ? { id: snap.id, seq: snap.seq, size: snap.size, sha256: snap.sha256, contentType: snap.contentType, createdAt: snap.createdAt, createdBy: snap.createdBy } : undefined;
  }
  function sessionInfo(s, viewer) {
    const o = {
      id: showCode(s.code), name: s.name, owner: accountInfo(s.startedBy || s.ownerId), createdAt: s.createdAt, locked: s.locked,
      maxParticipants: s.maxParticipants, defaultRole: s.defaultRole, online: online(s), members: memberIds(s).length,
      seq: s.seq, yourRole: sessionRole(s, viewer) || ROLES.Viewer, livePath: `v1/sessions/${showCode(s.code)}/live`,
    };
    if (s.snapshot) o.snapshot = snapshotInfo(s.snapshot);
    if (s.projectId) o.projectId = s.projectId;
    return o;
  }
  function getSession(raw) {
    const code = normCode(raw);
    const s = code && S.sessions[code];
    if (!s) throw new ApiError(404, 'not_found', 'No session has this code (or it has closed).');
    return s;
  }
  function memberSession(raw, viewer) {
    const s = getSession(raw);
    if (!sessionRole(s, viewer)) {
      if (s.bans[viewer]) throw new ApiError(403, 'banned', 'You are banned from this session.');
      throw new ApiError(403, 'not_member', 'Join the session first.');
    }
    return s;
  }
  function sessionOwner(raw, viewer) {
    const s = memberSession(raw, viewer);
    if (sessionRole(s, viewer) !== ROLES.Owner) throw new ApiError(403, 'owner_only', 'Only the owner of the session can do that.');
    return s;
  }
  function openSessionsOf(id) { return Object.values(S.sessions).filter(s => s.ownerId === id && !s.projectId).length; }
  async function createSession({ ownerId, name, password, maxParticipants, defaultRole, projectId = null, startedBy = null, base = null }) {
    if (Object.keys(S.sessions).length >= config.maxSessionsTotal) throw new ApiError(503, 'too_many_sessions', 'The server has too many open sessions.');
    let code;
    do code = newCode(); while (S.sessions[code]);
    const s = {
      code, name, ownerId, startedBy, createdAt: iso(now()), locked: false,
      maxParticipants, defaultRole, password: hashPassword(password), projectId, seq: 0, snapshot: null,
      members: {}, bans: {}, lastActivityAt: iso(now()), worldSavedSeq: 0,
    };
    if (!projectId) s.members[ownerId] = { role: ROLES.Owner, joinedAt: iso(now()), lastSeenAt: iso(now()) };
    if (base) {
      const id = crypto.randomUUID();
      await store.duplicate(base.path, store.snapshotPath(code, id));
      s.snapshot = { id, seq: 0, size: base.size, sha256: base.sha256, contentType: base.contentType, createdAt: iso(now()), createdBy: startedBy || ownerId };
    }
    S.sessions[code] = s;
    store.save();
    return s;
  }
  async function closeSession(s, reason) {
    const r = rt.get(s.code);
    if (r) {
      for (const p of r.participants.values()) { send(p, { type: 'session_closed', reason }); p.ws.close(CLOSE.SessionClosed, reason === 'idle' ? 'The session closed after a long idle time.' : 'The session was closed.'); }
      rt.delete(s.code);
    }
    for (const [t, u] of uploads) if (u.session === s.code) uploads.delete(t);
    for (const t of r?.gone?.values() || []) clearTimeout(t.timer);
    delete S.sessions[s.code];
    if (config.keepClosedSessionLogs === false) store.dropOps(s.code);
    else store.archiveOps(s.code);
    log(`live ${s.code}: closed (${reason}) at seq ${s.seq}`);
    await store.remove(store.sessionDir(s.code));
    store.save();
  }
  // Sends a message to every live participant (each SessionInfo with the recipient's own role).
  function broadcast(s, message, { except = null, filter = null } = {}) {
    const r = rt.get(s.code);
    if (!r) return;
    for (const p of r.participants.values()) {
      if (p === except || (filter && !filter(p))) continue;
      send(p, typeof message === 'function' ? message(p) : message);
    }
  }
  function sessionUpdated(s) { broadcast(s, p => ({ type: 'session_updated', session: sessionInfo(s, p.accountId) })); }
  function participantInfo(p) {
    const o = { participantId: p.id, accountId: p.accountId, displayName: p.displayName, role: p.role, connectedAt: p.connectedAt };
    if (p.client) o.client = p.client;
    return o;
  }
  function releaseLocks(s, predicate) {
    const r = rt.get(s.code);
    if (!r) return;
    const released = [];
    for (const [id, l] of r.locks) if (predicate(l)) { r.locks.delete(id); released.push(id); }
    if (released.length) broadcast(s, { type: 'locks', acquired: [], released });
  }
  // A role changed (session or shared world): live participants follow it.
  function applyRole(s, accountId, role) {
    const r = rt.get(s.code);
    if (r) for (const p of r.participants.values()) if (p.accountId === accountId) p.role = role;
    broadcast(s, { type: 'role_changed', accountId, role });
    if (!canEdit(role)) releaseLocks(s, l => l.accountId === accountId);
  }
  // Removes an account's live connections (kicked, banned, removed from the world, left).
  function disconnectAccount(s, accountId, { kicked = false, banned = false, reason = null, leftReason = 'left' }) {
    const r = rt.get(s.code);
    if (!r) return;
    for (const p of [...r.participants.values()]) {
      if (p.accountId !== accountId) continue;
      if (kicked) {
        const m = { type: 'kicked', banned };
        if (reason) m.reason = reason;
        send(p, m);
        p.ws.close(CLOSE.Kicked, (reason || (banned ? 'You were banned from the session.' : 'You were removed from the session.')).slice(0, 120));
      } else p.ws.close(CLOSE.NotMember, 'You are no longer a member of this session.');
      dropParticipant(s, p, leftReason);
    }
  }
  function dropParticipant(s, p, reason) {
    const r = rt.get(s.code);
    if (!r || r.participants.get(p.id) !== p) return;
    r.participants.delete(p.id);
    r.presence.delete(p.id);
    clearInterval(p.recheck);
    releaseLocks(s, l => l.participantId === p.id);
    broadcast(s, { type: 'left', participantId: p.id, accountId: p.accountId, reason });
    log(`live ${s.code}: ${p.displayName} left (${reason}) after ${Math.round((now() - Date.parse(p.connectedAt)) / 1000)} s, ${r.participants.size} still in`);
    if (reason === 'left' && canEdit(p.role)) watchGone(s, r, p);
    if (s.members[p.accountId]) s.members[p.accountId].lastSeenAt = iso(now());
    if (r.participants.size === 0) r.emptySince = now();
    s.lastActivityAt = iso(now());
    store.save();
  }
  // Lost-work guard: an editor whose connection dropped and who does not come back may still have the
  // world open, and keeps editing a copy nobody else gets (the Studio drops out for good on some
  // errors: LiveProject.cs End). After notify.goneAfterSeconds a notice goes out, and the others in the
  // session see it as a chat line.
  const SERVER_ACCOUNT = '00000000-0000-0000-0000-000000000000';
  function serverChat(s, text) {
    if (notifier.config.chatInSession === false) return;
    broadcast(s, { type: 'chat', participantId: 'server', accountId: SERVER_ACCOUNT, displayName: 'Server', text: text.slice(0, MAX_CHAT), at: iso(now()) });
  }
  function watchGone(s, r, p) {
    const after = Number(notifier.config.goneAfterSeconds ?? 90);
    if (!(after > 0)) return;
    r.gone = r.gone || new Map();
    const prior = r.gone.get(p.accountId);
    if (prior) clearTimeout(prior.timer);
    const entry = { since: now(), displayName: p.displayName, notified: false };
    entry.timer = setTimeout(() => {
      if (!S.sessions[s.code] || r.gone.get(p.accountId) !== entry) return;
      if ([...r.participants.values()].some(q => q.accountId === p.accountId)) { r.gone.delete(p.accountId); return; }
      entry.notified = true;
      const proj = s.projectId && S.projects[s.projectId];
      const where = proj ? `"${proj.name}"` : `session ${showCode(s.code)}`;
      const others = [...r.participants.values()].map(q => q.displayName);
      const mins = Math.max(1, Math.round((now() - entry.since) / 60000));
      notifier.emit({
        type: 'participant_gone', session: showCode(s.code), projectId: s.projectId || null, project: proj ? proj.name : null,
        accountId: p.accountId, who: p.displayName, since: iso(entry.since), stillIn: others,
        text: `${p.displayName} dropped out of ${where} ${mins} min ago and has not come back${others.length ? ` (${others.join(', ')} still working in it)` : ''}. If their editor is still open, what they change now stays on their PC: rejoin the world live (or save a file to merge) before editing on.`,
      });
      if (others.length) serverChat(s, `${p.displayName} dropped out of the session ${mins} min ago. Their edits since then are not reaching you.`);
    }, after * 1000);
    entry.timer.unref?.();
    r.gone.set(p.accountId, entry);
  }
  function cameBack(s, r, p) {
    const entry = r.gone?.get(p.accountId);
    if (!entry) return;
    clearTimeout(entry.timer);
    r.gone.delete(p.accountId);
    if (!entry.notified) return;
    const proj = s.projectId && S.projects[s.projectId];
    const mins = Math.max(1, Math.round((now() - entry.since) / 60000));
    notifier.emit({
      type: 'participant_back', session: showCode(s.code), projectId: s.projectId || null, project: proj ? proj.name : null,
      accountId: p.accountId, who: p.displayName, awayMinutes: mins,
      text: `${p.displayName} is back in ${proj ? `"${proj.name}"` : `session ${showCode(s.code)}`} after ${mins} min away. Anything they edited while away is not in the session unless they redo it or merge it.`,
    });
    serverChat(s, `${p.displayName} is back after ${mins} min away.`);
  }
  function send(p, message) {
    if (p.ws.readyState !== 1) return;
    if (p.ws.bufferedAmount > 32 * 1024 * 1024) { p.ws.close(CLOSE.TooSlow, 'Too slow: reconnect.'); return; }
    p.ws.send(JSON.stringify(message));
  }
  function opMessage(o) {
    return { type: 'op', seq: o.seq, accountId: o.accountId, participantId: o.participantId, clientOpId: o.clientOpId, ops: o.ops, at: o.at };
  }
  // Ops after `since`, or null when the log no longer reaches back.
  function opsAfter(s, since) {
    const r = runtime(s);
    const logStart = r.ops.length ? r.ops[0].seq - 1 : s.seq;
    if (since < logStart || since > s.seq) return null;
    return r.ops.filter(o => o.seq > since);
  }
  function trimLog(s) {
    const r = runtime(s);
    if (!s.snapshot) return;
    const cut = s.snapshot.seq - config.keepOpsBeforeSnapshot;
    const before = r.ops.length;
    r.ops = r.ops.filter(o => o.seq > cut);
    if (r.ops.length !== before) {
      r.opsBytes = r.ops.reduce((n, o) => n + (o.bytes || 0), 0);
      store.rewriteOps(s.code, r.ops);
    }
  }

  // Drift check (src/drift.js): every committed snapshot is compared with the op log, one
  // at a time in a worker thread. A notice goes out when what a copy lacks changes, not on every snapshot.
  let driftChain = Promise.resolve();
  function queueDrift(s, ops) {
    if (!config.driftCheck || !ops.length) return;
    const snap = s.snapshot;
    driftChain = driftChain.then(() => checkDrift(s, snap, ops)).catch(e => log(`drift ${s.code}: ${e.message}`));
  }
  async function checkDrift(s, snap, ops) {
    // A second name for the blob: a newer snapshot may remove it while the worker reads.
    const copy = path.join(config.dataDir, 'tmp', `drift-${snap.id}.bin`);
    await store.duplicate(store.snapshotPath(s.code, snap.id), copy);
    let result;
    try {
      result = await new Promise((resolve, reject) => {
        const w = new Worker(path.join(__dirname, 'drift-worker.js'), { workerData: { file: copy, ops, upTo: snap.seq, lastN: config.driftLastOps } });
        w.once('message', resolve);
        w.once('error', reject);
        w.once('exit', c => reject(new Error(`the check ended without a result (${c})`)));
      });
    } finally { await store.remove(copy); }
    if (result.error) return log(`drift ${s.code}: ${result.error}`);
    log(`drift ${s.code}: snapshot seq ${snap.seq}: ${result.checked} edited entries, ${result.drift.length} drifted`);
    const sig = result.drift.length ? crypto.createHash('sha256').update(result.drift.map(d => `${d.kind} ${d.coll}/${d.id} ${d.seq}`).sort().join('\n')).digest('hex') : null;
    if (S.sessions[s.code] !== s || sig === (s.driftSig || null)) return;
    s.driftSig = sig;
    store.save();
    const name = id => (S.accounts[id] && S.accounts[id].displayName) || 'someone';
    for (const n of driftNotices(result, snap.createdBy, name)) {
      notifier.emit({ type: 'snapshot_drift', session: showCode(s.code), projectId: s.projectId || null, seq: snap.seq, holder: name(snap.createdBy), author: name(n.author), missing: n.missing, moved: n.moved, undeleted: n.undeleted, text: n.text });
    }
  }

  // ------------------------------------------------------------------ REST
  const routes = [];
  const route = (method, pattern, handler) => routes.push({ method, re: new RegExp(`^${pattern.replace(/\{(\w+)\}/g, '(?<$1>[^/]+)')}$`), handler });

  route('GET', 'v1/me', async ({ me }) => meResponse(me));
  function meResponse(id) {
    const l = limitsOf(id);
    const a = S.accounts[id];
    const o = { account: accountInfo(id), cloud: usage(id), openSessions: openSessionsOf(id), maxOpenSessions: l.maxOpenSessions, plan: planOf(id), limits: { quotaBytes: l.quotaBytes, maxProjects: l.maxProjects, versionsKept: l.versionsKept, maxSharedProjects: l.maxSharedProjects, maxCollaborators: l.maxCollaborators, maxOpenSessions: l.maxOpenSessions } };
    if (a?.platformRole) o.platformRole = a.platformRole;
    return o;
  }

  // --- sessions
  route('POST', 'v1/sessions', async ({ me, body }) => {
    const name = String(body.name || '').trim().slice(0, 80);
    const password = String(body.password || '');
    if (!name) throw new ApiError(400, 'invalid_request', 'A session name is required.');
    if (password.length < 4 || password.length > 128) throw new ApiError(400, 'invalid_request', 'The password needs 4 characters or more.');
    const max = body.maxParticipants == null ? 8 : Number(body.maxParticipants);
    if (!Number.isInteger(max) || max < 2 || max > config.maxParticipants) throw new ApiError(400, 'invalid_request', `Participants: 2 to ${config.maxParticipants}.`);
    const defaultRole = body.defaultRole == null ? ROLES.Editor : body.defaultRole;
    if (!assignable(defaultRole)) throw new ApiError(400, 'invalid_request', 'defaultRole is editor or viewer.');
    const l = limitsOf(me);
    if (openSessionsOf(me) >= l.maxOpenSessions) throw new ApiError(403, 'too_many_sessions', `You have ${l.maxOpenSessions} open sessions: close one first.`);
    let base = null;
    if (body.projectId != null) {
      const p = getProject(body.projectId, me);
      requireOwner(p, me);
      const ready = readyVersions(p);
      const v = body.projectVersion != null ? ready.find(x => x.version === Number(body.projectVersion)) : ready.sort((a, b) => b.version - a.version)[0];
      if (!v) throw new ApiError(404, 'not_found', 'No such version.');
      base = { path: store.versionPath(p.id, v.version), size: v.size, sha256: v.sha256, contentType: v.contentType };
    }
    const s = await createSession({ ownerId: me, name, password, maxParticipants: max, defaultRole, base });
    return { status: 201, body: { session: sessionInfo(s, me) } };
  });
  route('GET', 'v1/sessions', async ({ me }) => ({ sessions: Object.values(S.sessions).filter(s => sessionRole(s, me)).map(s => sessionInfo(s, me)) }));
  route('GET', 'v1/sessions/{code}', async ({ me, params }) => sessionInfo(memberSession(params.code, me), me));
  route('GET', 'v1/sessions/{code}/preview', async ({ params }) => {
    const s = getSession(params.code);
    return { id: showCode(s.code), name: s.name, ownerName: nameOf(s.startedBy || s.ownerId), online: online(s), maxParticipants: s.maxParticipants, locked: s.locked };
  });
  route('POST', 'v1/sessions/{code}/join', async ({ me, params, body }) => {
    const s = getSession(params.code);
    if (s.bans[me]) throw new ApiError(403, 'banned', 'You are banned from this session.');
    if (sessionRole(s, me)) return { session: sessionInfo(s, me) };   // members come back without the password
    if (s.projectId) throw new ApiError(403, 'forbidden', 'This session belongs to a shared world: join the world with its invite code.');
    if (s.locked) throw new ApiError(403, 'session_locked', 'The session is locked: nobody new can join.');
    const r = runtime(s);
    const cutoff = now() - 10 * 60 * 1000;
    r.attempts = r.attempts.filter(a => a.at > cutoff);
    if (r.attempts.filter(a => a.id === me).length >= 10) throw new ApiError(429, 'too_many_attempts', 'Too many wrong passwords: wait a few minutes.');
    if (!checkPassword(body.password ?? '', s.password)) {
      r.attempts.push({ id: me, at: now() });
      throw new ApiError(403, 'invalid_password', 'Wrong password.');
    }
    s.members[me] = { role: s.defaultRole, joinedAt: iso(now()), lastSeenAt: iso(now()) };
    store.save();
    sessionUpdated(s);
    return { session: sessionInfo(s, me) };
  });
  route('POST', 'v1/sessions/{code}/leave', async ({ me, params }) => {
    const s = memberSession(params.code, me);
    if (s.projectId) { disconnectAccount(s, me, { leftReason: 'left' }); return null; }
    if (s.ownerId === me) throw new ApiError(400, 'invalid_request', 'The owner closes the session instead (or hands it over first).');
    delete s.members[me];
    disconnectAccount(s, me, { leftReason: 'left' });
    store.save();
    sessionUpdated(s);
    return null;
  });
  route('PATCH', 'v1/sessions/{code}', async ({ me, params, body }) => {
    const s = sessionOwner(params.code, me);
    if (body.name != null) { const n = String(body.name).trim().slice(0, 80); if (!n) throw new ApiError(400, 'invalid_request', 'A session name is required.'); s.name = n; }
    if (body.password != null) { const pw = String(body.password); if (pw.length < 4 || pw.length > 128) throw new ApiError(400, 'invalid_request', 'The password needs 4 characters or more.'); s.password = hashPassword(pw); }
    if (body.maxParticipants != null) { const m = Number(body.maxParticipants); if (!Number.isInteger(m) || m < 2 || m > config.maxParticipants) throw new ApiError(400, 'invalid_request', `Participants: 2 to ${config.maxParticipants}.`); s.maxParticipants = m; }
    if (body.defaultRole != null) { if (!assignable(body.defaultRole)) throw new ApiError(400, 'invalid_request', 'defaultRole is editor or viewer.'); s.defaultRole = body.defaultRole; }
    if (body.locked != null) s.locked = !!body.locked;
    store.save();
    sessionUpdated(s);
    return sessionInfo(s, me);
  });
  route('DELETE', 'v1/sessions/{code}', async ({ me, params }) => {
    const s = memberSession(params.code, me);
    const role = sessionRole(s, me);
    // A shared world's session is closed by the last editor leaving (MainWindow.Worlds.cs:157-170).
    if (!(role === ROLES.Owner || (s.projectId && canEdit(role)))) throw new ApiError(403, 'owner_only', 'Only the owner can close the session.');
    await closeSession(s, 'closed');
    return null;
  });
  route('GET', 'v1/sessions/{code}/members', async ({ me, params }) => {
    const s = memberSession(params.code, me);
    const r = rt.get(s.code);
    const onlineIds = new Set(r ? [...r.participants.values()].map(p => p.accountId) : []);
    const members = memberIds(s).map(id => {
      const m = s.members[id] || {};
      const pm = s.projectId ? S.projects[s.projectId]?.members.find(x => x.accountId === id) : null;
      return { accountId: id, displayName: nameOf(id), role: sessionRole(s, id) || ROLES.Viewer, online: onlineIds.has(id), joinedAt: m.joinedAt || pm?.addedAt || s.createdAt, lastSeenAt: onlineIds.has(id) ? iso(now()) : (m.lastSeenAt || S.accounts[id]?.lastSeenAt || s.createdAt) };
    });
    return { members };
  });
  route('POST', 'v1/sessions/{code}/kick', async ({ me, params, body }) => {
    const s = sessionOwner(params.code, me);
    const target = String(body.accountId || '').toLowerCase();
    if (!GUID.test(target)) throw new ApiError(400, 'invalid_request', 'accountId is required.');
    if (target === me) throw new ApiError(400, 'invalid_request', 'You cannot remove yourself.');
    if (s.projectId && S.projects[s.projectId]?.ownerId === target) throw new ApiError(403, 'forbidden', 'The owner of the world cannot be removed.');
    const ban = !!body.ban;
    const reason = body.reason ? String(body.reason).slice(0, 200) : null;
    if (ban) s.bans[target] = { bannedBy: me, reason, createdAt: iso(now()) };
    delete s.members[target];
    disconnectAccount(s, target, { kicked: true, banned: ban, reason, leftReason: ban ? 'banned' : 'kicked' });
    store.save();
    sessionUpdated(s);
    return null;
  });
  route('GET', 'v1/sessions/{code}/bans', async ({ me, params }) => {
    const s = sessionOwner(params.code, me);
    return { bans: Object.entries(s.bans).map(([id, b]) => { const o = { accountId: id, displayName: nameOf(id), bannedBy: b.bannedBy, createdAt: b.createdAt }; if (b.reason) o.reason = b.reason; return o; }) };
  });
  route('DELETE', 'v1/sessions/{code}/bans/{account}', async ({ me, params }) => {
    const s = sessionOwner(params.code, me);
    delete s.bans[String(params.account).toLowerCase()];
    store.save();
    return null;
  });
  route('POST', 'v1/sessions/{code}/role', async ({ me, params, body }) => {
    const s = sessionOwner(params.code, me);
    const target = String(body.accountId || '').toLowerCase();
    if (!assignable(body.role)) throw new ApiError(400, 'invalid_request', 'role is editor or viewer.');
    if (s.projectId) throw new ApiError(400, 'invalid_request', 'Roles of a shared world are set on the world (its members).');
    if (!s.members[target] || target === s.ownerId) throw new ApiError(404, 'not_found', 'Not a member of this session.');
    s.members[target].role = body.role;
    store.save();
    applyRole(s, target, body.role);
    return null;
  });
  route('POST', 'v1/sessions/{code}/transfer', async ({ me, params, body }) => {
    const s = sessionOwner(params.code, me);
    if (s.projectId) throw new ApiError(400, 'invalid_request', 'A shared world session belongs to its world.');
    const target = String(body.accountId || '').toLowerCase();
    if (!s.members[target] || target === me) throw new ApiError(404, 'not_found', 'Not a member of this session.');
    s.members[me].role = ROLES.Editor;
    s.members[target].role = ROLES.Owner;
    s.ownerId = target;
    store.save();
    applyRole(s, target, ROLES.Owner);
    applyRole(s, me, ROLES.Editor);
    sessionUpdated(s);
    return sessionInfo(s, me);
  });

  // --- snapshots
  route('POST', 'v1/sessions/{code}/snapshots', async ({ me, params, body }) => {
    const s = memberSession(params.code, me);
    if (!canEdit(sessionRole(s, me))) throw new ApiError(403, 'read_only', 'Viewers do not upload snapshots.');
    const size = Number(body.size), seq = Number(body.seq), sha256 = String(body.sha256 || '').toLowerCase();
    if (!Number.isSafeInteger(size) || size <= 0 || !SHA.test(sha256) || !Number.isSafeInteger(seq) || seq < 0) throw new ApiError(400, 'invalid_request', 'size, sha256 and seq are required.');
    if (seq > s.seq) throw new ApiError(409, 'conflict', 'That sequence number is ahead of the session.');
    if (size > config.maxObjectBytes) throw new ApiError(413, 'too_large', 'The snapshot is too large.');
    await checkDisk();
    const r = runtime(s);
    const id = crypto.randomUUID();
    const pending = { id, seq, size, sha256, contentType: body.contentType || 'application/octet-stream', createdBy: me, state: 'waiting', expires: now() + config.transferTokenSeconds * 1000 };
    r.pending.set(id, pending);
    const upload = uploadFor({ session: s.code, size, sha256, contentType: pending.contentType, dest: store.snapshotPath(s.code, id), onResult: st => { pending.state = st; } });
    return { status: 201, body: { snapshotId: id, upload } };
  });
  route('POST', 'v1/sessions/{code}/snapshots/{id}/commit', async ({ me, params }) => {
    const s = memberSession(params.code, me);
    const r = runtime(s);
    const pending = r.pending.get(params.id);
    if (!pending || pending.createdBy !== me) throw new ApiError(404, 'not_found', 'No such snapshot upload.');
    if (pending.state === 'mismatch') { r.pending.delete(params.id); throw new ApiError(400, 'upload_mismatch', 'The upload did not match its SHA-256.'); }
    if (pending.state !== 'ok') throw new ApiError(400, 'upload_missing', 'The snapshot was not uploaded.');
    r.pending.delete(params.id);
    if (s.snapshot && pending.seq < s.snapshot.seq) {
      await store.remove(store.snapshotPath(s.code, pending.id));
      throw new ApiError(409, 'conflict', 'A newer snapshot exists.');
    }
    const previous = s.prevSnapshotId;
    if (s.snapshot) s.prevSnapshotId = s.snapshot.id;   // one older blob stays, for downloads in flight
    if (previous && previous !== s.prevSnapshotId) await store.remove(store.snapshotPath(s.code, previous));
    s.snapshot = { id: pending.id, seq: pending.seq, size: pending.size, sha256: pending.sha256, contentType: pending.contentType, createdAt: iso(now()), createdBy: me };
    s.lastActivityAt = iso(now());
    queueDrift(s, r.ops.filter(o => o.seq <= pending.seq));   // before the log is trimmed
    trimLog(s);
    store.save();
    broadcast(s, { type: 'snapshot', snapshot: snapshotInfo(s.snapshot) });
    return { snapshot: snapshotInfo(s.snapshot) };
  });
  route('GET', 'v1/sessions/{code}/snapshot', async ({ me, params }) => {
    const s = memberSession(params.code, me);
    if (!s.snapshot) throw new ApiError(404, 'not_found', 'The session has no snapshot yet.');
    return { snapshot: snapshotInfo(s.snapshot), download: downloadFor(store.snapshotPath(s.code, s.snapshot.id), s.snapshot.size, s.snapshot.sha256) };
  });
  route('POST', 'v1/sessions/{code}/snapshot/save', async ({ me, params, body }) => {
    const s = memberSession(params.code, me);
    const role = sessionRole(s, me);
    if (!s.snapshot) throw new ApiError(409, 'snapshot_required', 'The session has no snapshot yet.');
    let p;
    if (s.projectId) {
      if (!canEdit(role)) throw new ApiError(403, 'read_only', 'Viewers cannot save the world.');
      p = S.projects[s.projectId];
      if (!p) throw new ApiError(404, 'not_found', 'The shared world no longer exists.');
    } else {
      if (role !== ROLES.Owner) throw new ApiError(403, 'owner_only', 'Only the owner can save the session to their cloud.');
      p = body.projectId != null ? getProject(body.projectId, me) : newProject(me, body.name || s.name, null);
      requireOwner(p, me);
    }
    const snap = s.snapshot;
    const v = await addVersionFromBlob(p, store.snapshotPath(s.code, snap.id), { size: snap.size, sha256: snap.sha256, contentType: snap.contentType, note: body.note ? String(body.note).slice(0, 500) : null }, me);
    if (s.projectId) s.worldSavedSeq = snap.seq;
    store.save();
    return { version: versionInfo(v), download: downloadFor(store.versionPath(p.id, v.version), v.size, v.sha256) };
  });

  // --- projects
  route('GET', 'v1/projects', async ({ me }) => ({
    projects: Object.values(S.projects).filter(p => projectRole(p, me)).map(p => projectInfo(p, me)),
    usage: usage(me),
  }));
  route('POST', 'v1/projects', async ({ me, body }) => ({ status: 201, body: { project: projectInfo(newProject(me, body.name, body.description), me) } }));
  route('GET', 'v1/projects/{id}', async ({ me, params }) => {
    const p = getProject(params.id, me);
    const o = { project: projectInfo(p, me), versions: p.versions.map(versionInfo) };
    if (p.ownerId === me && p.invite && Date.parse(p.invite.expiresAt) > now()) o.invite = { code: showCode(p.invite.code), role: p.invite.role, expiresAt: p.invite.expiresAt };
    return o;
  });
  route('PATCH', 'v1/projects/{id}', async ({ me, params, body }) => {
    const p = getProject(params.id, me);
    requireOwner(p, me);
    if (body.name != null) { const n = String(body.name).trim().slice(0, 120); if (!n) throw new ApiError(400, 'invalid_request', 'A name is required.'); p.name = n; }
    if (body.description != null) p.description = String(body.description).slice(0, 2000) || null;
    p.updatedAt = iso(now());
    store.save();
    return { project: projectInfo(p, me) };
  });
  route('DELETE', 'v1/projects/{id}', async ({ me, params }) => {
    const p = getProject(params.id, me);
    requireOwner(p, me);
    const s = liveSessionOf(p);
    if (s) await closeSession(s, 'closed');
    delete S.projects[p.id];
    await store.remove(store.projectDir(p.id));
    store.save();
    return null;
  });
  route('POST', 'v1/projects/{id}/versions', async ({ me, params, body }) => {
    const p = getProject(params.id, me);
    if (!canEdit(projectRole(p, me))) throw new ApiError(403, 'read_only', 'You can only look at this world.');
    const size = Number(body.size), sha256 = String(body.sha256 || '').toLowerCase();
    if (!Number.isSafeInteger(size) || size <= 0 || !SHA.test(sha256)) throw new ApiError(400, 'invalid_request', 'size and sha256 are required.');
    const ready = readyVersions(p);
    const latest = ready.length ? Math.max(...ready.map(v => v.version)) : 0;
    if (body.baseVersion != null && Number(body.baseVersion) < latest) throw new ApiError(409, 'version_conflict', `Someone saved version ${latest} meanwhile.`);
    // Lost-work guard: while people work on a world live, a copy saved from outside that session
    // (a file, an editor that dropped out of it) would become the newest version over their work.
    const live = liveSessionOf(p);
    if (live && online(live) > 0 && config.liveWorldUploads !== 'allow') {
      const names = [...new Set([...rt.get(live.code).participants.values()].map(q => q.displayName))].join(', ');
      const refused = config.liveWorldUploads !== 'warn';
      notifier.emit({
        type: 'save_while_live', projectId: p.id, project: p.name, accountId: me, who: nameOf(me), online: names, refused,
        text: `${nameOf(me)} ${refused ? 'tried to save' : 'saved'} a copy of "${p.name}" from outside its live session while ${names} ${names.includes(',') ? 'are' : 'is'} in it${refused ? ' (refused)' : ''}.`,
      });
      if (refused) throw new ApiError(409, 'version_conflict', `"${p.name}" is open live (${names}) and this copy is not in that session: saving it would replace their work. Rejoin the world live, or save this copy as a file and merge it.`);
    } else if (live && online(live) === 0) {
      // An idle live session of this world (nobody connected) started from an older version: its
      // unsaved work goes into the world first, then it closes, so this save is the newest version
      // and the next opening starts from it (not from the session's older snapshot).
      if (live.snapshot && live.snapshot.seq > (live.worldSavedSeq || 0)) {
        try { await addVersionFromBlob(p, store.snapshotPath(live.code, live.snapshot.id), { size: live.snapshot.size, sha256: live.snapshot.sha256, contentType: live.snapshot.contentType, note: 'Autosave (session ended)' }, live.snapshot.createdBy); }
        catch (e) { log(`versions: idle session ${live.code} autosave failed: ${e.message}`); }
      }
      await closeSession(live, 'closed');
    }
    // Pending uploads older than the link lifetime no longer reserve space.
    p.versions = p.versions.filter(v => v.status === 'ready' || Date.parse(v.createdAt) + config.transferTokenSeconds * 1000 > now());
    await makeRoom(p.ownerId, size);
    checkQuota(p.ownerId, size);
    await checkDisk();
    const v = { version: p.nextVersion++, size, sha256, contentType: body.contentType || 'application/octet-stream', note: body.note ? String(body.note).slice(0, 500) : null, authorId: me, createdAt: iso(now()), status: 'pending', upload: 'waiting' };
    p.versions.push(v);
    store.save();
    const upload = uploadFor({ size, sha256, contentType: v.contentType, dest: store.versionPath(p.id, v.version), onResult: st => { v.upload = st; store.save(); } });
    return { status: 201, body: { version: versionInfo(v), upload } };
  });
  route('POST', 'v1/projects/{id}/versions/{n}/commit', async ({ me, params }) => {
    const p = getProject(params.id, me);
    const v = p.versions.find(x => x.version === Number(params.n));
    if (!v) throw new ApiError(404, 'not_found', 'No such version.');
    if (v.status === 'ready') return { version: versionInfo(v) };
    if (v.authorId !== me) throw new ApiError(403, 'forbidden', 'Only its uploader commits a version.');
    if (v.upload === 'mismatch') { p.versions = p.versions.filter(x => x !== v); store.save(); throw new ApiError(400, 'upload_mismatch', 'The upload did not match its SHA-256.'); }
    if (v.upload !== 'ok') throw new ApiError(400, 'upload_missing', 'The version was not uploaded.');
    staleSaveCheck(p, v);
    v.status = 'ready';
    delete v.upload;
    p.updatedAt = iso(now());
    log(`versions: ${p.name} v${v.version} saved by ${nameOf(v.authorId)} (direct upload)${v.note ? ` (${v.note})` : ''}`);
    await trimVersions(p);
    store.save();
    return { version: versionInfo(v) };
  });
  route('GET', 'v1/projects/{id}/versions/{n}/download', async ({ me, params }) => {
    const p = getProject(params.id, me);
    const ready = readyVersions(p);
    const v = params.n === 'latest' ? ready.sort((a, b) => b.version - a.version)[0] : ready.find(x => x.version === Number(params.n));
    if (!v) throw new ApiError(404, 'not_found', 'No such version.');
    return { version: versionInfo(v), download: downloadFor(store.versionPath(p.id, v.version), v.size, v.sha256) };
  });
  route('DELETE', 'v1/projects/{id}/versions/{n}', async ({ me, params }) => {
    const p = getProject(params.id, me);
    requireOwner(p, me);
    const v = p.versions.find(x => x.version === Number(params.n));
    if (!v) throw new ApiError(404, 'not_found', 'No such version.');
    p.versions = p.versions.filter(x => x !== v);
    await store.remove(store.versionPath(p.id, v.version));
    store.save();
    return null;
  });

  // --- shared worlds
  route('POST', 'v1/projects/{id}/invite', async ({ me, params, body }) => {
    const p = getProject(params.id, me);
    requireOwner(p, me);
    const role = body.role == null ? ROLES.Editor : body.role;
    if (!assignable(role)) throw new ApiError(400, 'invalid_request', 'role is editor or viewer.');
    const hours = body.expiresInHours == null ? config.inviteDefaultHours : Number(body.expiresInHours);
    if (!(hours > 0) || hours > config.inviteMaxHours) throw new ApiError(400, 'invalid_request', `expiresInHours: 1 to ${config.inviteMaxHours}.`);
    if (!isShared(p) && sharedCount(me) >= limitsOf(me).maxSharedProjects) throw new ApiError(403, 'too_many_shared', `You take part in ${limitsOf(me).maxSharedProjects} shared worlds at most.`);
    let code;
    do code = newCode(); while (Object.values(S.projects).some(x => x.invite?.code === code));
    p.invite = { code, role, expiresAt: iso(now() + hours * 3600 * 1000) };
    store.save();
    return { invite: { code: showCode(code), role, expiresAt: p.invite.expiresAt } };
  });
  route('DELETE', 'v1/projects/{id}/invite', async ({ me, params }) => {
    const p = getProject(params.id, me);
    requireOwner(p, me);
    p.invite = null;
    store.save();
    return null;
  });
  route('POST', 'v1/shared/join', async ({ me, body }) => {
    const code = normCode(body.code || '');
    const p = code && Object.values(S.projects).find(x => x.invite?.code === code && Date.parse(x.invite.expiresAt) > now());
    if (!p) throw new ApiError(404, 'not_found', 'No shared world has this code (it may have expired).');
    if (projectRole(p, me)) return { project: projectInfo(p, me) };
    if (p.members.length >= limitsOf(p.ownerId).maxCollaborators) throw new ApiError(403, 'project_full', 'This world has its maximum of collaborators.');
    if (sharedCount(me) >= limitsOf(me).maxSharedProjects) throw new ApiError(403, 'too_many_shared', `You take part in ${limitsOf(me).maxSharedProjects} shared worlds at most.`);
    p.members.push({ accountId: me, role: p.invite.role, addedAt: iso(now()) });
    store.save();
    const s = liveSessionOf(p);
    if (s) sessionUpdated(s);
    return { project: projectInfo(p, me) };
  });
  route('GET', 'v1/projects/{id}/members', async ({ me, params }) => {
    const p = getProject(params.id, me);
    return { members: [{ accountId: p.ownerId, displayName: nameOf(p.ownerId), role: ROLES.Owner, addedAt: p.createdAt }, ...p.members.map(m => ({ accountId: m.accountId, displayName: nameOf(m.accountId), role: m.role, addedAt: m.addedAt }))] };
  });
  route('PATCH', 'v1/projects/{id}/members/{account}', async ({ me, params, body }) => {
    const p = getProject(params.id, me);
    requireOwner(p, me);
    if (!assignable(body.role)) throw new ApiError(400, 'invalid_request', 'role is editor or viewer.');
    const m = p.members.find(x => x.accountId === String(params.account).toLowerCase());
    if (!m) throw new ApiError(404, 'not_found', 'Not a member of this world.');
    m.role = body.role;
    store.save();
    const s = liveSessionOf(p);
    if (s) applyRole(s, m.accountId, m.role);
    return null;
  });
  route('DELETE', 'v1/projects/{id}/members/{account}', async ({ me, params }) => {
    const p = getProject(params.id, me);
    const target = String(params.account).toLowerCase();
    if (target !== me) requireOwner(p, me);
    if (target === p.ownerId) throw new ApiError(400, 'invalid_request', 'The owner deletes the world instead.');
    const before = p.members.length;
    p.members = p.members.filter(x => x.accountId !== target);
    if (p.members.length === before) throw new ApiError(404, 'not_found', 'Not a member of this world.');
    store.save();
    const s = liveSessionOf(p);
    if (s) {
      if (target === me) disconnectAccount(s, target, { leftReason: 'left' });
      else disconnectAccount(s, target, { kicked: true, reason: 'You were removed from the shared world.', leftReason: 'kicked' });
      sessionUpdated(s);
    }
    return null;
  });
  route('POST', 'v1/projects/{id}/live', async ({ me, params }) => {
    const p = getProject(params.id, me);
    const role = projectRole(p, me);
    const existing = liveSessionOf(p);
    if (existing) return { session: sessionInfo(existing, me), started: false };
    if (!canEdit(role)) throw new ApiError(409, 'not_live', 'Nobody is working on this world right now.');
    const latest = readyVersions(p).sort((a, b) => b.version - a.version)[0];
    const base = latest ? { path: store.versionPath(p.id, latest.version), size: latest.size, sha256: latest.sha256, contentType: latest.contentType } : null;
    const s = await createSession({ ownerId: p.ownerId, startedBy: me, name: p.name, password: crypto.randomBytes(18).toString('base64url'), maxParticipants: Math.min(config.maxParticipants, limitsOf(p.ownerId).maxCollaborators + 1), defaultRole: ROLES.Editor, projectId: p.id, base });
    return { status: 201, body: { session: sessionInfo(s, me), started: true } };
  });

  async function readJson(req) {
    const chunks = [];
    let n = 0;
    for await (const c of req) { n += c.length; if (n > MAX_MESSAGE) throw new ApiError(413, 'too_large', 'The request is too large.'); chunks.push(c); }
    if (!n) return {};
    try { const v = JSON.parse(Buffer.concat(chunks).toString('utf8')); return v && typeof v === 'object' ? v : {}; } catch { throw new ApiError(400, 'invalid_request', 'The body is not JSON.'); }
  }
  function reply(res, status, body) {
    if (body == null) { res.writeHead(status === 200 ? 204 : status); return res.end(); }
    const data = JSON.stringify(body);
    res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': Buffer.byteLength(data), 'Cache-Control': 'no-store' });
    res.end(data);
  }
  const basePath = (config.basePath || '/').replace(/\/?$/, '/');
  const redact = p => p.replace(/(blobs\/(?:up|down)\/)[^/?]+/, '$1<token>');

  async function handle(req, res) {
    const started = now();
    const url = new URL(req.url, 'http://x');
    let rel = url.pathname.startsWith(basePath) ? url.pathname.slice(basePath.length) : null;
    let status = 500;
    try {
      if (rel === null) throw new ApiError(404, 'not_found', 'Not found.');
      rel = rel.replace(/\/+$/, '');
      if (rel === 'v1/health' && (req.method === 'GET' || req.method === 'HEAD')) {
        let storage = 'ok';
        try { if ((await store.freeBytes()) < config.minFreeBytes) storage = 'low'; } catch { storage = 'unavailable'; }
        status = 200;
        return reply(res, 200, { status: shuttingDown ? 'stopping' : 'ok', version: VERSION, protocol: PROTOCOL, storage, time: iso(now()) });
      }
      let m;
      if ((m = /^v1\/blobs\/up\/([\w-]+)$/.exec(rel))) { await receiveUpload(req, res, m[1]); status = 200; return; }
      if ((m = /^v1\/blobs\/down\/([\w-]+)$/.exec(rel)) && (req.method === 'GET' || req.method === 'HEAD')) { status = 200; return serveDownload(req, res, m[1]); }
      const token = Auth.bearer(req.headers.authorization);
      let found = null, methodMismatch = false;
      for (const r of routes) {
        const mm = r.re.exec(rel);
        if (!mm) continue;
        if (r.method !== req.method) { methodMismatch = true; continue; }
        found = { r, params: mm.groups || {} };
        break;
      }
      if (!found) throw methodMismatch ? new ApiError(405, 'invalid_request', 'Method not allowed.') : new ApiError(404, 'not_found', 'Not found.');
      const account = await auth.account(token);
      touchAccount(account);
      const body = ['POST', 'PUT', 'PATCH'].includes(req.method) ? await readJson(req) : {};
      const out = await found.r.handler({ me: account.accountId, account, params: found.params, body, req });
      if (out && typeof out === 'object' && 'status' in out && 'body' in out) { status = out.status; return reply(res, out.status, out.body); }
      status = out == null ? 204 : 200;
      return reply(res, status, out);
    } catch (e) {
      if (!(e instanceof ApiError)) { log(`error: ${req.method} ${redact(url.pathname)}: ${e.stack || e.message}`); e = new ApiError(500, 'internal', 'The server failed.'); }
      status = e.status;
      if (!res.headersSent) reply(res, e.status, { error: { code: e.code, message: e.message } });
      else res.destroy();
    } finally {
      if (config.logRequests !== false) log(`${req.method} ${redact(url.pathname)} ${status} ${now() - started}ms`);
    }
  }

  // ------------------------------------------------------------------ live WebSocket
  const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_MESSAGE, handleProtocols: protocols => protocols.has(SUBPROTOCOL) ? SUBPROTOCOL : false });

  async function upgrade(req, socket, head) {
    const url = new URL(req.url, 'http://x');
    const rel = url.pathname.startsWith(basePath) ? url.pathname.slice(basePath.length) : '';
    const m = /^v1\/sessions\/([^/]+)\/live\/?$/.exec(rel);
    const offered = String(req.headers['sec-websocket-protocol'] || '').split(',').map(s => s.trim());
    if (!m || !offered.includes(SUBPROTOCOL)) {
      socket.end(`HTTP/1.1 ${m ? 400 : 404} ${m ? 'Bad Request' : 'Not Found'}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
      return;
    }
    const token = Auth.bearer(req.headers.authorization);
    let account = null, failure = null;
    try { account = await auth.account(token); touchAccount(account); } catch (e) { failure = e; }
    wss.handleUpgrade(req, socket, head, ws => {
      if (failure) {
        // Unauthorized is final for the client; an unreachable account service is not (it retries).
        if (failure.code === 'account_service_unavailable') return ws.close(1013, 'Account service unavailable.');
        return ws.close(CLOSE.Unauthorized, failure.message.slice(0, 120));
      }
      connect(ws, account, token, m[1], url.searchParams);
    });
  }

  function connect(ws, account, token, rawCode, query) {
    if (shuttingDown) return ws.close(CLOSE.ServerShutdown, 'The server is restarting.');
    const code = normCode(rawCode);
    const s = code && S.sessions[code];
    if (!s) return ws.close(CLOSE.SessionClosed, 'The session no longer exists.');
    if (s.bans[account.accountId]) return ws.close(CLOSE.Kicked, 'You are banned from this session.');
    const role = sessionRole(s, account.accountId);
    if (!role) return ws.close(CLOSE.NotMember, 'Join the session first.');
    const r = runtime(s);
    // The same account again: the older connection is replaced.
    for (const old of [...r.participants.values()]) if (old.accountId === account.accountId) { old.ws.close(CLOSE.Replaced, 'Opened again elsewhere.'); dropParticipant(s, old, 'replaced'); }
    if (r.participants.size >= s.maxParticipants) return ws.close(CLOSE.Full, 'The session is full.');
    const p = {
      id: 'p_' + crypto.randomBytes(6).toString('hex'), accountId: account.accountId, displayName: account.displayName, role,
      connectedAt: iso(now()), client: (query.get('client') || '').slice(0, 64) || null, ws, presenceAt: [], bucket: 200, bucketAt: now(),
    };
    r.participants.set(p.id, p);
    r.emptySince = null;
    if (s.members[p.accountId]) s.members[p.accountId].lastSeenAt = iso(now());
    else if (s.projectId) s.members[p.accountId] = { role, joinedAt: iso(now()), lastSeenAt: iso(now()) };
    // Replay: from where the client is, or from the newest snapshot when the log no longer reaches back.
    const sinceRaw = query.get('since');
    let since = sinceRaw != null && /^\d+$/.test(sinceRaw) ? Number(sinceRaw) : (s.snapshot ? s.snapshot.seq : 0);
    let replay = opsAfter(s, since);
    let replayFrom = since;
    if (!replay) { replayFrom = s.snapshot ? s.snapshot.seq : 0; replay = opsAfter(s, replayFrom) || []; }
    const welcome = {
      type: 'welcome', protocol: PROTOCOL, session: sessionInfo(s, p.accountId), you: participantInfo(p),
      participants: [...r.participants.values()].map(participantInfo), seq: s.seq, replayFrom,
      presence: [...r.presence.entries()].map(([pid, v]) => ({ participantId: pid, accountId: v.accountId, data: v.data })),
      locks: [...r.locks.values()],
    };
    if (s.snapshot) welcome.base = snapshotInfo(s.snapshot);
    send(p, welcome);
    for (const o of replay) send(p, opMessage(o));
    send(p, { type: 'replay_done', seq: s.seq });
    broadcast(s, { type: 'joined', participant: participantInfo(p) }, { except: p });
    log(`live ${s.code}: ${p.displayName} joined (since ${sinceRaw ?? '-'}, replay from ${replayFrom} to ${s.seq}), ${r.participants.size} in`);
    cameBack(s, r, p);
    store.save();
    // The OPEN//77 session may end while connected (close 4010).
    p.recheck = setInterval(async () => {
      try { await auth.account(token, { fresh: true }); } catch { p.ws.close(CLOSE.AccountRevoked, 'Your Open//77 session ended.'); dropParticipant(s, p, 'left'); }
    }, (config.liveRecheckSeconds || Math.max(30, config.authCacheSeconds)) * 1000);
    p.recheck.unref?.();

    ws.on('message', (data, isBinary) => {
      if (isBinary) return ws.close(CLOSE.ProtocolError, 'Text frames only.');
      let msg;
      try { msg = JSON.parse(data.toString('utf8')); } catch { return ws.close(CLOSE.ProtocolError, 'Malformed message.'); }
      if (!msg || typeof msg !== 'object' || typeof msg.type !== 'string') return ws.close(CLOSE.ProtocolError, 'Malformed message.');
      if (!S.sessions[s.code] || r.participants.get(p.id) !== p) return;
      // Token bucket: 200 burst, 100 messages a second.
      const t = now();
      p.bucket = Math.min(200, p.bucket + (t - p.bucketAt) / 10); p.bucketAt = t;
      if (p.bucket < 1) {
        if (msg.type === 'op') send(p, { type: 'op_rejected', clientOpId: String(msg.clientOpId || ''), code: 'rate_limited', message: 'Too many edits at once.' });
        else if (msg.type !== 'presence') send(p, { type: 'error', code: 'rate_limited', message: 'Too many messages.' });
        return;
      }
      p.bucket -= 1;
      try { onMessage(s, r, p, msg, data.length); } catch (e) { log(`live ${s.code}: ${e.stack || e.message}`); send(p, { type: 'error', code: 'invalid_request', message: 'The message could not be handled.' }); }
    });
    ws.on('close', () => { if (S.sessions[s.code]) dropParticipant(s, p, 'left'); else clearInterval(p.recheck); });
    ws.on('error', () => {});
  }

  function onMessage(s, r, p, msg, bytes) {
    switch (msg.type) {
      case 'op': {
        const clientOpId = typeof msg.clientOpId === 'string' ? msg.clientOpId : '';
        if (!clientOpId || clientOpId.length > MAX_CLIENT_OP_ID) return p.ws.close(CLOSE.ProtocolError, 'clientOpId is required.');
        const reject = (code, message) => send(p, { type: 'op_rejected', clientOpId, code, message });
        if (!canEdit(p.role)) return reject('read_only', 'You can only watch this session.');
        if (msg.ops === undefined) return reject('invalid_request', 'The edit is empty.');
        const size = Buffer.byteLength(JSON.stringify(msg.ops));
        if (size > MAX_OP) return reject('too_large', 'The edit is too large.');
        const since = s.seq - (s.snapshot ? s.snapshot.seq : 0);
        if (since >= config.maxLogOps) return reject('snapshot_required', 'The session needs a snapshot first.');
        const o = { seq: ++s.seq, accountId: p.accountId, participantId: p.id, clientOpId, ops: msg.ops, at: iso(now()), bytes: size };
        r.ops.push(o);
        r.opsBytes += size;
        store.appendOp(s.code, o);
        s.lastActivityAt = o.at;
        store.save();
        broadcast(s, opMessage(o));
        const n = since + 1;
        if (n >= config.snapshotEvery && n % config.snapshotEvery === 0)
          broadcast(s, { type: 'snapshot_requested', seq: s.seq, opsSinceSnapshot: n, required: n >= config.snapshotRequiredAt }, { filter: q => canEdit(q.role) });
        return;
      }
      case 'presence': {
        const t = now();
        p.presenceAt = p.presenceAt.filter(x => x > t - 1000);
        if (p.presenceAt.length >= 20) return;   // extra updates are dropped (LiveMessages.cs:30-31)
        if (Buffer.byteLength(JSON.stringify(msg.data ?? null)) > MAX_PRESENCE) return send(p, { type: 'error', code: 'too_large', message: 'Presence is too large.' });
        p.presenceAt.push(t);
        r.presence.set(p.id, { accountId: p.accountId, data: msg.data ?? null });
        return broadcast(s, { type: 'presence', participantId: p.id, accountId: p.accountId, data: msg.data ?? null }, { except: p });
      }
      case 'lock': {
        const requestId = typeof msg.requestId === 'string' ? msg.requestId.slice(0, 64) : '';
        const ids = Array.isArray(msg.ids) ? msg.ids.filter(x => typeof x === 'string' && x.length > 0 && x.length <= 256) : [];
        if (ids.length > MAX_LOCK_IDS) return send(p, { type: 'error', code: 'invalid_request', message: `${MAX_LOCK_IDS} locks at most per request.` });
        if (!canEdit(p.role)) return send(p, { type: 'lock_result', requestId, granted: [], denied: [] });
        const granted = [], denied = [], acquired = [];
        let mine = [...r.locks.values()].filter(l => l.participantId === p.id).length;
        for (const id of [...new Set(ids)]) {
          const held = r.locks.get(id);
          if (held && held.accountId !== p.accountId) { denied.push(held); continue; }
          if (!held && mine >= 4 * MAX_LOCK_IDS) { continue; }
          const info = { id, accountId: p.accountId, participantId: p.id };
          if (!held) mine++;
          r.locks.set(id, info);
          granted.push(id);
          if (!held || held.participantId !== p.id) acquired.push(info);
        }
        send(p, { type: 'lock_result', requestId, granted, denied });
        if (acquired.length) broadcast(s, { type: 'locks', acquired, released: [] });
        return;
      }
      case 'unlock': {
        const ids = new Set(Array.isArray(msg.ids) ? msg.ids.filter(x => typeof x === 'string') : []);
        return releaseLocks(s, l => ids.has(l.id) && l.accountId === p.accountId);
      }
      case 'chat': {
        const text = typeof msg.text === 'string' ? msg.text.trim() : '';
        if (!text) return;
        if (text.length > MAX_CHAT) return send(p, { type: 'error', code: 'too_large', message: 'The message is too long.' });
        return broadcast(s, { type: 'chat', participantId: p.id, accountId: p.accountId, displayName: p.displayName, text, at: iso(now()) });
      }
      case 'ping':
        return send(p, { type: 'pong', t: Number(msg.t) || 0, serverTime: iso(now()) });
      case 'resync': {
        const since = Number(msg.since);
        const ops = Number.isSafeInteger(since) && since >= 0 ? opsAfter(s, since) : null;
        if (!ops) {
          const m = { type: 'resync_required', replayFrom: s.snapshot ? s.snapshot.seq : 0, reason: 'log_trimmed' };
          if (s.snapshot) m.base = snapshotInfo(s.snapshot);
          return send(p, m);
        }
        for (const o of ops) send(p, opMessage(o));
        return send(p, { type: 'replay_done', seq: s.seq });
      }
      default:
        return p.ws.close(CLOSE.ProtocolError, `Unknown message type "${String(msg.type).slice(0, 32)}".`);
    }
  }

  // ------------------------------------------------------------------ housekeeping
  async function sweep() {
    const t = now();
    if (config.keepClosedSessionLogs !== false) store.pruneClosedOps((config.closedLogsDays || 30) * 86400000);
    for (const [k, u] of uploads) if (u.expires < t) uploads.delete(k);
    for (const [k, d] of downloads) if (d.expires < t) downloads.delete(k);
    for (const s of Object.values(S.sessions)) {
      const r = rt.get(s.code);
      if (r) for (const [id, pnd] of r.pending) if (pnd.expires < t) { r.pending.delete(id); await store.remove(store.snapshotPath(s.code, id)); }
      if (online(s) > 0) continue;
      const idleSince = r?.emptySince ?? Date.parse(s.lastActivityAt);
      if (s.projectId) {
        if (t - idleSince < config.worldIdleMinutes * 60000) continue;
        const p = S.projects[s.projectId];
        // Nobody left in the world's session: its newest snapshot goes into the world, then it closes.
        if (p && s.snapshot && s.snapshot.seq > (s.worldSavedSeq || 0)) {
          try {
            await addVersionFromBlob(p, store.snapshotPath(s.code, s.snapshot.id), { size: s.snapshot.size, sha256: s.snapshot.sha256, contentType: s.snapshot.contentType, note: 'Autosave (session ended)' }, s.snapshot.createdBy);
          } catch (e) { log(`sweep: world ${p.id} autosave failed: ${e.message}`); }
        }
        await closeSession(s, 'idle');
      } else if (t - idleSince >= config.sessionIdleHours * 3600000) await closeSession(s, 'idle');
    }
  }

  const server = http.createServer((req, res) => { handle(req, res); });
  server.requestTimeout = 0;            // large uploads
  server.headersTimeout = 60000;
  server.on('upgrade', (req, socket, head) => { upgrade(req, socket, head).catch(() => socket.destroy()); });
  const sweeper = setInterval(() => { sweep().catch(e => log(`sweep: ${e.message}`)); }, 60000);
  sweeper.unref();

  // Sessions restored from disk start with nobody online.
  for (const s of Object.values(S.sessions)) runtime(s).emptySince = now();

  return {
    server, store, sweep, notifier,
    driftIdle: () => driftChain,
    listen(port = config.port, host = config.bind) { return new Promise(resolve => server.listen(port, host, () => resolve(server.address()))); },
    async close() {
      shuttingDown = true;
      clearInterval(sweeper);
      await driftChain;
      for (const r of rt.values()) for (const p of r.participants.values()) { clearInterval(p.recheck); p.ws.close(CLOSE.ServerShutdown, 'The server is restarting.'); }
      await new Promise(resolve => server.close(() => resolve()));
      store.close();
    },
  };
}

module.exports = { createServer, normCode, showCode, CLOSE, SUBPROTOCOL };
