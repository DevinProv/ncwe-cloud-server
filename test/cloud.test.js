'use strict';
// REST conformance: auth, /v1/me, cloud saves (Cloud.cs flows), versions, quotas, SHA checks.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const crypto = require('crypto');
const { ACCOUNTS, fakeMaster, startServer, Client, sha256, expectFail } = require('./helpers');
const { violations, checked } = require('./helpers');

let master, srv, alice, bob, mallory;
test.before(async () => {
  master = await fakeMaster();
  srv = await startServer({
    limits: { versionsKept: 3, versionsKeepHours: 0 },
    accountLimits: { [ACCOUNTS['tok-bob'].accountId]: { quotaBytes: 4096, maxProjects: 2 } },
    maxObjectBytes: 1 << 20,
  }, master);
  alice = new Client(srv.base, 'tok-alice');
  bob = new Client(srv.base, 'tok-bob');
  mallory = new Client(srv.base, 'tok-mallory');
});
test.after(async () => { await srv.stop(); await master.close(); });

test('health needs no token (Contracts.cs:175)', async () => {
  const res = await fetch(new URL('v1/health', srv.base));
  assert.equal(res.status, 200);
  const h = await res.json();
  assert.deepEqual(require('./schema').validate('HealthResponse', h), []);
  assert.equal(h.status, 'ok'); assert.equal(h.protocol, 1); assert.equal(h.storage, 'ok'); assert.ok(Date.parse(h.time));
});

test('auth: no token 401, bad token 401, not allow-listed 403, master down 503', async () => {
  await expectFail(new Client(srv.base, '').me(), 'unauthorized', 401);
  await expectFail(new Client(srv.base, 'nope').me(), 'unauthorized', 401);
  await expectFail(mallory.me(), 'forbidden', 403);
  const fresh = new Client(srv.base, 'tok-carol');
  master.down = true;
  await expectFail(fresh.me(), 'account_service_unavailable', 503);
  master.down = false;
  assert.equal((await fresh.me()).account.displayName, 'Carol');
  assert.ok(!srv.logs.some(l => /tok-/.test(l)), 'tokens never logged');
});

test('auth cache: the master is asked once per token per cache window', async () => {
  const before = master.calls;
  await alice.me(); await alice.me(); await alice.me();
  assert.ok(master.calls - before <= 1);
  assert.ok(master.seenAuth.includes('tok-alice'), 'the bearer is forwarded to accounts/me as-is');
});

test('GET v1/me has the MeResponse shape with the configured limits', async () => {
  const me = await alice.me();
  assert.deepEqual(me.account, { accountId: ACCOUNTS['tok-alice'].accountId, displayName: 'Alice' });
  assert.equal(me.cloud.quotaBytes, 20 * 1024 ** 3);
  assert.equal(me.cloud.usedBytes, 0);
  assert.equal(me.limits.versionsKept, 3);
  assert.equal(typeof me.openSessions, 'number');
  assert.equal(me.maxOpenSessions, 5);
  const b = await bob.me();
  assert.equal(b.cloud.quotaBytes, 4096);
  assert.equal(b.limits.maxProjects, 2);
});

test('cloud save flow: create, begin/PUT/commit, list, details, download with SHA (Cloud.cs:136-248)', async () => {
  const list0 = await alice.send('GET', 'v1/projects');
  assert.deepEqual(list0.projects, []);
  const { project } = await alice.send('POST', 'v1/projects', { name: 'Night City block' });
  assert.equal(project.name, 'Night City block'); assert.equal(project.latestVersion, 0); assert.equal(project.yourRole, 'owner');
  const v1content = crypto.randomBytes(3000);
  const v1 = await alice.uploadVersion(project.id, v1content, { note: 'first' });
  assert.equal(v1.version, 1); assert.equal(v1.status, 'ready'); assert.equal(v1.sha256, sha256(v1content)); assert.equal(v1.authorName, 'Alice');
  const v2content = crypto.randomBytes(5000);
  const v2 = await alice.uploadVersion(project.id, v2content, { baseVersion: 1 });
  assert.equal(v2.version, 2);
  // Optimistic concurrency (Contracts.cs:130-131).
  await expectFail(alice.uploadVersion(project.id, v1content, { baseVersion: 1 }), 'version_conflict', 409);
  const list = await alice.send('GET', 'v1/projects');
  assert.equal(list.projects.length, 1);
  assert.equal(list.projects[0].latestVersion, 2); assert.equal(list.projects[0].versions, 2); assert.equal(list.projects[0].bytes, 8000);
  assert.equal(list.usage.usedBytes, 8000); assert.equal(list.usage.projects, 1);
  const details = await alice.send('GET', `v1/projects/${project.id}`);
  assert.deepEqual(details.versions.map(v => [v.version, v.status]), [[1, 'ready'], [2, 'ready']]);
  const latest = await alice.downloadVersion(project.id);
  assert.equal(latest.version.version, 2); assert.ok(latest.content.equals(v2content));
  const old = await alice.downloadVersion(project.id, 1);
  assert.ok(old.content.equals(v1content));
  // Other accounts do not see it.
  await expectFail(bob.send('GET', `v1/projects/${project.id}`), 'not_found', 404);
  // Rename, then delete: a later save gets 404 and the client creates a new project (Cloud.cs:159-164).
  const renamed = await alice.send('PATCH', `v1/projects/${project.id}`, { name: 'Renamed' });
  assert.equal(renamed.project.name, 'Renamed');
  await alice.send('DELETE', `v1/projects/${project.id}`);
  await expectFail(alice.uploadVersion(project.id, v1content), 'not_found', 404);
  assert.equal((await alice.me()).cloud.usedBytes, 0);
});

test('versions kept: the oldest is dropped past versionsKept, its blob deleted', async () => {
  const { project } = await alice.send('POST', 'v1/projects', { name: 'Keep test' });
  const contents = [];
  for (let i = 0; i < 5; i++) { const c = Buffer.from(`version ${i} `.repeat(50)); contents.push(c); await alice.uploadVersion(project.id, c); }
  const details = await alice.send('GET', `v1/projects/${project.id}`);
  assert.deepEqual(details.versions.map(v => v.version), [3, 4, 5]);
  await expectFail(alice.downloadVersion(project.id, 1), 'not_found', 404);
  assert.ok(!fs.existsSync(srv.app.store.versionPath(project.id, 1)));
  assert.ok((await alice.downloadVersion(project.id, 5)).content.equals(contents[4]));
  await alice.send('DELETE', `v1/projects/${project.id}/versions/5`);
  assert.equal((await alice.downloadVersion(project.id)).version.version, 4);
  await alice.send('DELETE', `v1/projects/${project.id}`);
});

test('SHA-256 is checked on upload: wrong bytes 400, commit upload_mismatch; no upload upload_missing', async () => {
  const { project } = await alice.send('POST', 'v1/projects', { name: 'Sha test' });
  const good = Buffer.from('the real content');
  const begin = await alice.send('POST', `v1/projects/${project.id}/versions`, { size: good.length, sha256: sha256(good) });
  assert.equal(begin.upload.method, 'PUT');
  assert.ok(!begin.upload.url.startsWith('/'), 'relative URL keeps a service path prefix');
  const bad = Buffer.from('the fake content');   // same length, other bytes
  const res = await fetch(new URL(begin.upload.url, srv.base), { method: 'PUT', headers: begin.upload.headers, body: bad });
  assert.equal(res.status, 400);
  await expectFail(alice.send('POST', `v1/projects/${project.id}/versions/${begin.version.version}/commit`), 'upload_mismatch', 400);
  const again = await alice.send('POST', `v1/projects/${project.id}/versions`, { size: good.length, sha256: sha256(good) });
  await expectFail(alice.send('POST', `v1/projects/${project.id}/versions/${again.version.version}/commit`), 'upload_missing', 400);
  // A one-time URL: a second PUT is refused.
  await alice.upload(again.upload, good);
  const reuse = await fetch(new URL(again.upload.url, srv.base), { method: 'PUT', headers: again.upload.headers, body: good });
  assert.equal(reuse.status, 404);
  const v = (await alice.send('POST', `v1/projects/${project.id}/versions/${again.version.version}/commit`)).version;
  assert.equal(v.status, 'ready');
  // Only ready versions count toward the listing.
  const details = await alice.send('GET', `v1/projects/${project.id}`);
  assert.deepEqual(details.versions.filter(x => x.status === 'ready').map(x => x.version), [v.version]);
  await alice.send('DELETE', `v1/projects/${project.id}`);
});

test('quota: quota_exceeded past quotaBytes, too_large past maxObjectBytes, too_many_projects', async () => {
  const { project } = await bob.send('POST', 'v1/projects', { name: 'Bob 1' });
  await bob.uploadVersion(project.id, Buffer.alloc(3000, 1));
  const e = await expectFail(bob.uploadVersion(project.id, Buffer.alloc(2000, 2)), 'quota_exceeded', 403);
  assert.ok(e);
  await expectFail(alice.send('POST', `v1/projects/${(await alice.send('POST', 'v1/projects', { name: 'big' })).project.id}/versions`, { size: (1 << 20) + 1, sha256: 'a'.repeat(64) }), 'too_large', 413);
  await bob.send('POST', 'v1/projects', { name: 'Bob 2' });
  await expectFail(bob.send('POST', 'v1/projects', { name: 'Bob 3' }), 'too_many_projects', 403);
  // Deleting frees the space again.
  await bob.send('DELETE', `v1/projects/${project.id}`);
  assert.equal((await bob.me()).cloud.usedBytes, 0);
});

test('errors use the {"error":{"code","message"}} shape and unknown routes 404', async () => {
  const res = await fetch(new URL('v1/nope', srv.base), { headers: { Authorization: 'Bearer tok-alice' } });
  assert.equal(res.status, 404);
  const body = await res.json();
  assert.equal(body.error.code, 'not_found'); assert.equal(typeof body.error.message, 'string');
});

test('dev limits route is refused', async () => {
  await expectFail(alice.send('PUT', `v1/dev/accounts/${ACCOUNTS['tok-alice'].accountId}/limits`, { plan: 'x' }), 'not_found', 404);
});

test('state survives a restart (versions and blobs)', async () => {
  const { project } = await alice.send('POST', 'v1/projects', { name: 'Persist' });
  const c = crypto.randomBytes(1234);
  await alice.uploadVersion(project.id, c);
  await srv.app.store.flush();
  const { createServer } = require('../src/server');
  const app2 = createServer(srv.config, { log: () => {} });
  const addr = await app2.listen(0, '127.0.0.1');
  const c2 = new Client(`http://127.0.0.1:${addr.port}/`, 'tok-alice');
  const got = await c2.downloadVersion(project.id);
  assert.ok(got.content.equals(c));
  await new Promise(r => app2.server.close(r));
});

test('every REST answer and live message matched the client records (test/contracts.json)', () => {
  console.log(`# checked REST records: ${[...checked.rest].sort().join(', ')}`);
  console.log(`# checked live types: ${[...checked.live].sort().join(', ')}`);
  assert.deepEqual(violations, []);
});

test('expired success cannot authorize during an account service outage', async () => {
  const isolated = await startServer({ authCacheSeconds: 0 }, master);
  try {
    const client = new Client(isolated.base, 'tok-alice');
    await client.me();
    master.down = true;
    await expectFail(client.me(), 'account_service_unavailable', 503);
  } finally {
    master.down = false;
    await isolated.stop();
  }
});

test('empty list denies verified users', async () => {
  const isolated = await startServer({ allowedAccounts: [] }, master);
  try {
    await expectFail(new Client(isolated.base, 'tok-alice').me(), 'forbidden', 403);
  } finally { await isolated.stop(); }
});

test('reject unsafe account configuration', () => {
  const { load } = require('../src/config');
  const file = require('path').join(srv.dataDir, 'unsafe.json');
  for (const config of [{ devAuth: true }, { masterUrl: 'http://example.invalid/' },
    { masterUrl: 'https://example.invalid/', allowedAccounts: [{ displayName: 'Alice' }] }]) {
    fs.writeFileSync(file, JSON.stringify(config));
    assert.throws(() => load(file));
  }
});
