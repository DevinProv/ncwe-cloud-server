'use strict';
// Durable state: one JSON file (accounts, projects, versions, members, invites, sessions) written
// atomically, an append-only op log per session, and the blobs (versions, snapshots) as files.
//
// <dataDir>/state.json
// <dataDir>/oplogs/<CODE>.jsonl
// <dataDir>/oplogs/closed/<CODE>-<time>.jsonl   (closed sessions, kept closedLogsDays)
// <dataDir>/events.jsonl                       (lost-work notices, src/notify.js)
// <dataDir>/blobs/projects/<projectId>/v<n>.bin
// <dataDir>/blobs/sessions/<CODE>/<snapshotId>.bin
// <dataDir>/tmp/
const fs = require('fs');
const fsp = require('fs/promises');
const path = require('path');

class Store {
  constructor(dataDir, log) {
    this.dir = dataDir;
    this.log = log;
    for (const d of ['oplogs', 'blobs/projects', 'blobs/sessions', 'tmp']) fs.mkdirSync(path.join(dataDir, d), { recursive: true });
    this.file = path.join(dataDir, 'state.json');
    this.state = { version: 1, accounts: {}, projects: {}, sessions: {} };
    if (fs.existsSync(this.file)) this.state = JSON.parse(fs.readFileSync(this.file, 'utf8'));
    this.timer = null;
    this.writing = Promise.resolve();
    this.logs = new Map();   // code -> write stream
    // Uploads left half-written by a crash.
    for (const f of fs.readdirSync(path.join(dataDir, 'tmp'))) fs.rmSync(path.join(dataDir, 'tmp', f), { force: true });
  }

  save() {
    if (this.timer) return;
    this.timer = setTimeout(() => { this.timer = null; this.flush(); }, 150);
  }

  flush() {
    const data = JSON.stringify(this.state);
    const tmp = `${this.file}.tmp`;
    this.writing = this.writing.then(async () => {
      await fsp.writeFile(tmp, data, { mode: 0o600 });
      await fsp.rename(tmp, this.file);
    }).catch(e => this.log(`store: state write failed: ${e.message}`));
    return this.writing;
  }

  flushSync() {
    if (this.timer) { clearTimeout(this.timer); this.timer = null; }
    const tmp = `${this.file}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify(this.state), { mode: 0o600 });
    fs.renameSync(tmp, this.file);
  }

  // --- paths ---
  tmpPath(name) { return path.join(this.dir, 'tmp', name); }
  versionPath(projectId, n) { return path.join(this.dir, 'blobs/projects', projectId, `v${n}.bin`); }
  snapshotPath(code, id) { return path.join(this.dir, 'blobs/sessions', code, `${id}.bin`); }
  projectDir(projectId) { return path.join(this.dir, 'blobs/projects', projectId); }
  sessionDir(code) { return path.join(this.dir, 'blobs/sessions', code); }

  // Moves a verified upload into place.
  async place(tmp, dest) {
    await fsp.mkdir(path.dirname(dest), { recursive: true });
    await fsp.rename(tmp, dest);
  }

  // A second name for a blob (hard link; a copy where links are not possible).
  async duplicate(src, dest) {
    await fsp.mkdir(path.dirname(dest), { recursive: true });
    try { await fsp.link(src, dest); } catch (e) { if (e.code === 'EEXIST') return; await fsp.copyFile(src, dest); }
  }

  async remove(p) { await fsp.rm(p, { force: true, recursive: true }).catch(() => {}); }

  // --- op logs ---
  readOps(code) {
    const p = path.join(this.dir, 'oplogs', `${code}.jsonl`);
    if (!fs.existsSync(p)) return [];
    const ops = [];
    for (const line of fs.readFileSync(p, 'utf8').split('\n')) {
      if (!line) continue;
      try { ops.push(JSON.parse(line)); } catch { /* a torn last line after a crash */ }
    }
    return ops;
  }

  appendOp(code, op) {
    let stream = this.logs.get(code);
    if (!stream) {
      stream = fs.createWriteStream(path.join(this.dir, 'oplogs', `${code}.jsonl`), { flags: 'a', mode: 0o600 });
      stream.on('error', e => this.log(`store: op log ${code}: ${e.message}`));
      this.logs.set(code, stream);
    }
    stream.write(JSON.stringify(op) + '\n');
  }

  // After trimming: the log holds exactly `ops`.
  rewriteOps(code, ops) {
    this.closeLog(code);
    const p = path.join(this.dir, 'oplogs', `${code}.jsonl`);
    fs.writeFileSync(`${p}.tmp`, ops.map(o => JSON.stringify(o) + '\n').join(''), { mode: 0o600 });
    fs.renameSync(`${p}.tmp`, p);
  }

  closeLog(code) {
    const stream = this.logs.get(code);
    if (stream) { stream.end(); this.logs.delete(code); }
  }

  dropOps(code) {
    this.closeLog(code);
    fs.rmSync(path.join(this.dir, 'oplogs', `${code}.jsonl`), { force: true });
  }

  // A closed session's op log is kept (oplogs/closed/<CODE>-<time>.jsonl): who did what, and when,
  // is what a merge after lost work needs. pruneClosedOps drops the old ones.
  archiveOps(code) {
    this.closeLog(code);
    const from = path.join(this.dir, 'oplogs', `${code}.jsonl`);
    if (!fs.existsSync(from)) return null;
    const dir = path.join(this.dir, 'oplogs', 'closed');
    fs.mkdirSync(dir, { recursive: true });
    const to = path.join(dir, `${code}-${new Date().toISOString().replace(/[:.]/g, '-')}.jsonl`);
    try { fs.renameSync(from, to); } catch (e) { this.log(`store: op log ${code}: ${e.message}`); return null; }
    return to;
  }

  pruneClosedOps(maxAgeMs) {
    const dir = path.join(this.dir, 'oplogs', 'closed');
    if (!fs.existsSync(dir)) return;
    for (const f of fs.readdirSync(dir)) {
      const p = path.join(dir, f);
      try { if (Date.now() - fs.statSync(p).mtimeMs > maxAgeMs) fs.rmSync(p, { force: true }); } catch { /* */ }
    }
  }

  async freeBytes() {
    const s = await fsp.statfs(this.dir);
    return Number(s.bavail) * Number(s.bsize);
  }

  close() {
    for (const code of [...this.logs.keys()]) this.closeLog(code);
    this.flushSync();
  }
}

module.exports = { Store };
