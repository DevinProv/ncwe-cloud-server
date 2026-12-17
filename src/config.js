'use strict';
// Configuration: defaults, overridden by a JSON file (NCWE_COLLAB_CONFIG or ./config.json) and a few env vars.
const fs = require('fs');
const path = require('path');

const GiB = 1024 ** 3;

const DEFAULTS = {
  bind: '127.0.0.1',
  port: 8231,
  dataDir: './data',
  // The OPEN//77 master the Studio signs in against (Open77Account.cs:17). Tokens are checked with
  // GET {masterUrl}api/v1/accounts/me.
  masterUrl: null,
  authCacheSeconds: 0,
  authNegativeCacheSeconds: 30,
  authTimeoutMs: 10000,
  allowedAccounts: [],
  // Service defaults (Contracts.cs:16 AccountLimits); per account in accountLimits {"<guid>": {...}}.
  // versionsKeepHours: versions younger than this are kept on top of versionsKept (the quota can
  // still drop them, oldest first, when a save would not fit).
  limits: { quotaBytes: 20 * GiB, maxProjects: 100, versionsKept: 20, versionsKeepHours: 72, maxSharedProjects: 20, maxCollaborators: 10, maxOpenSessions: 5 },
  accountLimits: {},
  plan: 'self-hosted',
  maxObjectBytes: 2 * GiB,          // one upload (version or snapshot); the Studio unpacks at most 2 GiB (ProjectPackage.cs:35)
  minFreeBytes: 50 * GiB,           // refuse uploads when the disk has less free space
  snapshotEvery: 200,               // ops between snapshot_requested
  snapshotRequiredAt: 2000,         // ... with required=true from here
  maxLogOps: 10000,                 // ops since the last snapshot before op_rejected snapshot_required
  keepOpsBeforeSnapshot: 500,       // ops kept before the newest snapshot (short reconnects avoid a reload)
  sessionIdleHours: 72,             // a session nobody is connected to closes after this
  worldIdleMinutes: 30,             // a shared world's session nobody is connected to: saved into the world, then closed
  maxParticipants: 64,
  inviteDefaultHours: 168,
  inviteMaxHours: 720,
  transferTokenSeconds: 3600,
  maxSessionsTotal: 200,
  // Lost-work guards.
  // A version uploaded straight into a world while people are in its live session: 'refuse' (409
  // version_conflict, the Studio shows the message), 'warn' (saved, notice sent) or 'allow'.
  liveWorldUploads: 'refuse',
  // A version uploaded straight into a world that lacks items the newest version (by someone else)
  // has: its note says so and a notice goes out. staleSaveMinMissing: how many items before it does.
  staleSaveCheck: true,
  staleSaveMinMissing: 1,
  // Every committed session snapshot is checked against the op log (src/drift.js); driftLastOps: only
  // the newest N ops (0: all the log still holds).
  driftCheck: true,
  driftLastOps: 0,
  // Closed sessions' op logs are kept this long in oplogs/closed/ (false: deleted at close).
  keepClosedSessionLogs: true,
  closedLogsDays: 30,
  // Notices (events.jsonl + webhooks): see src/notify.js.
  notify: { webhooks: [], goneAfterSeconds: 90, chatInSession: true },
};

function load(file) {
  const configPath = file || process.env.NCWE_COLLAB_CONFIG || path.join(process.cwd(), 'config.json');
  let fromFile = {};
  if (fs.existsSync(configPath)) fromFile = JSON.parse(fs.readFileSync(configPath, 'utf8'));
  const config = { ...DEFAULTS, ...fromFile, limits: { ...DEFAULTS.limits, ...(fromFile.limits || {}) } };
  if (process.env.NCWE_COLLAB_PORT) config.port = Number(process.env.NCWE_COLLAB_PORT);
  if (process.env.NCWE_COLLAB_BIND) config.bind = process.env.NCWE_COLLAB_BIND;
  if (process.env.NCWE_COLLAB_DATA) config.dataDir = process.env.NCWE_COLLAB_DATA;
  if (process.env.NCWE_COLLAB_MASTER) config.masterUrl = process.env.NCWE_COLLAB_MASTER;
  if (config.devAuth || !Array.isArray(config.allowedAccounts) ||
      config.allowedAccounts.some(a => typeof a?.accountId !== 'string' || !require('./auth').GUID.test(a.accountId))) {
    throw new Error('Use allowedAccounts with accountId GUIDs only. Development authentication is disabled.');
  }
  if (config.masterUrl || config.allowedAccounts.length) {
    const url = new URL(config.masterUrl);
    if (url.protocol !== 'https:' || url.username || url.password || url.search || url.hash)
      throw new Error('Expected an HTTPS account service base URL');
    if (!url.pathname.endsWith('/')) url.pathname += '/';
    config.masterUrl = url.href;
  }
  config.dataDir = path.resolve(config.dataDir);
  config.configPath = configPath;
  return config;
}

module.exports = { load, DEFAULTS };
