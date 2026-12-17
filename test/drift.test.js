'use strict';
// Drift check: fixture ops against fixture projects, then the notice on a committed snapshot.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const path = require('path');
const { replay, compare, notices } = require('../src/drift');
const { zipProject } = require('./pkg');
const { ACCOUNTS, fakeMaster, startServer, Client, sleep } = require('./helpers');

const A = ACCOUNTS['tok-alice'].accountId, B = ACCOUNTS['tok-bob'].accountId;
const at = x => ({ Position: { X: x, Y: 0, Z: 0 }, Rotation: { IsIdentity: true, X: 0, Y: 0, Z: 0, W: 1 }, Scale: { X: 1, Y: 1, Z: 1 } });
const obj = (id, x) => ({ Id: id, Transform: at(x) });
const del = (deleted = true) => ({ Transform: null, Deleted: deleted });
const op = (seq, accountId, delta) => ({ seq, accountId, ops: { v: 1, name: 'x', delta } });
const project = changes => ({ SchemaVersion: 1, Id: 'p', Changes: { Modified: {}, Added: {}, Elements: {}, Collisions: {}, ...changes } });
const OPS = [
  op(1, A, { Added: { 'a:1': obj('a:1', 1) } }),
  op(2, B, { Added: { 'a:2': obj('a:2', 2), 'a:3': obj('a:3', 3) }, Modified: { 's:1': del() } }),
  op(3, B, { Added: { 'a:2': obj('a:2', 20) } }),          // moved: the last op wins
  op(4, B, { Added: { 'a:3': null }, Collisions: { 'c:1': obj('c:1', 5) } }),
];
const GOOD = project({ Added: { 'a:1': obj('a:1', 1.0000001), 'a:2': obj('a:2', 20) }, Modified: { 's:1': del() }, Collisions: { 'c:1': obj('c:1', 5) } });
const STALE = project({ Added: { 'a:1': obj('a:1', 1), 'a:2': obj('a:2', 2), 'a:3': obj('a:3', 3) } });

test('a copy that holds the log has no drift (float noise ignored)', () => {
  const r = compare(GOOD, replay(OPS));
  assert.equal(r.checked, 5);
  assert.deepEqual(r.drift, []);
});

test('a stale copy: missing, moved and not-deleted counts per author', () => {
  const r = compare(STALE, replay(OPS));
  assert.deepEqual(r.byAuthor, { [B]: { missing: 2, moved: 1, undeleted: 1, total: 4 } });
  const [n] = notices(r, A, id => (id === A ? 'Alice' : 'Bob'));
  assert.equal(n.text, "Alice's copy is missing 4 of Bob's edits: rejoin the session before exporting");
});

test('upTo and lastN limit the ops that count', () => {
  assert.equal(compare(STALE, replay(OPS, { upTo: 1 })).drift.length, 0);
  assert.equal(replay(OPS, { lastN: 1 }).size, 2);
});

test('server: a committed snapshot that lacks the other editor\'s ops posts one notice', async () => {
  const master = await fakeMaster();
  const srv = await startServer({}, master);
  try {
    const alice = new Client(srv.base, 'tok-alice'), bob = new Client(srv.base, 'tok-bob');
    const { session } = await alice.send('POST', 'v1/sessions', { name: 'Drift', password: 'hunter22', maxParticipants: 8, defaultRole: 'editor' });
    await alice.uploadSnapshot(session.id, zipProject(project({})), 0);
    await bob.send('POST', `v1/sessions/${session.id}/join`, { password: 'hunter22' });
    const live = await bob.connect(session.id, 0);
    live.send({ type: 'op', clientOpId: 'b-1', ops: { v: 1, name: 'add', delta: { Added: { 'a:2': obj('a:2', 2) } } } });
    await live.next('op');
    const sent = () => srv.app.notifier.sent.filter(e => e.type === 'snapshot_drift');
    const upload = async p => { await alice.uploadSnapshot(session.id, zipProject(p), 1); await srv.app.driftIdle(); };
    await upload(project({}));
    assert.equal(sent().length, 1);
    assert.equal(sent()[0].text, "Alice's copy is missing 1 of Bob's edits: rejoin the session before exporting");
    assert.equal(sent()[0].author, 'Bob');
    await upload(project({}));
    assert.equal(sent().length, 1, 'the same drift is not repeated');
    await upload(project({ Added: { 'a:2': obj('a:2', 2) } }));
    await upload(project({}));
    assert.equal(sent().length, 2, 'drift that comes back is reported again');
    await sleep(20);
    assert.deepEqual(fs.readdirSync(path.join(srv.dataDir, 'tmp')).filter(f => f.startsWith('drift-')), []);
    live.close?.();
  } finally { await srv.stop(); await master.close(); }
});
