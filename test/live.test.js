'use strict';
// Live conformance: the sequences LiveProject.cs and MainWindow.Collab/Worlds.cs drive, with two
// (and three) simulated clients on one session.
const test = require('node:test');
const assert = require('node:assert/strict');
const crypto = require('crypto');
const WebSocket = require('ws');
const { ACCOUNTS, fakeMaster, startServer, Client, sha256, sleep, expectFail } = require('./helpers');
const { violations, checked } = require('./helpers');

const A = ACCOUNTS['tok-alice'].accountId, B = ACCOUNTS['tok-bob'].accountId, C = ACCOUNTS['tok-carol'].accountId;
let master, srv, alice, bob, carol;
test.before(async () => {
  master = await fakeMaster();
  srv = await startServer({ snapshotEvery: 5, snapshotRequiredAt: 10, maxLogOps: 30, keepOpsBeforeSnapshot: 2, authCacheSeconds: 300 }, master);
  alice = new Client(srv.base, 'tok-alice');
  bob = new Client(srv.base, 'tok-bob');
  carol = new Client(srv.base, 'tok-carol');
});
test.after(async () => { await srv.stop(); await master.close(); });

const op = (n, name = 'Move') => ({ v: 1, name, delta: { added: { [`obj-${n}`]: { x: n } } } });   // LiveProject.cs:454 shape; opaque to the server

// LiveProject.HostAsync: create, upload snapshot 0, connect since=0.
async function host(name = 'Session', password = 'hunter22', extra = {}) {
  const { session } = await alice.send('POST', 'v1/sessions', { name, password, maxParticipants: 8, defaultRole: 'editor', ...extra });
  assert.match(session.id, /^[A-Z0-9]{4}-[A-Z0-9]{4}$/);
  assert.equal(session.yourRole, 'owner');
  let snap = session.snapshot;
  const content = Buffer.from(`project ${name}`);
  if (!snap) snap = await alice.uploadSnapshot(session.id, content, 0);
  const live = await alice.connect(session.id, 0);
  return { session, snap, content, live };
}

test('host + join: welcome, replay, joined, the snapshot round trip (LiveProject.cs:101-157, 290-306)', async () => {
  const { session, snap, content, live: la } = await host('Two clients');
  const w = await la.next('welcome');
  assert.equal(w.protocol, 1); assert.equal(w.seq, 0); assert.equal(w.replayFrom, 0);
  assert.equal(w.base.id, snap.id); assert.equal(w.you.accountId, A); assert.equal(w.you.role, 'owner');
  assert.equal(w.participants.length, 1); assert.equal(w.you.client, 'NCWE Studio');
  await la.next('replay_done');
  // Bob: preview, wrong password, join (code without the dash, lower case), download the snapshot.
  const preview = await bob.send('GET', `v1/sessions/${session.id}/preview`);
  assert.deepEqual(preview, { id: session.id, name: 'Two clients', ownerName: 'Alice', online: 1, maxParticipants: 8, locked: false });
  await expectFail(bob.send('POST', `v1/sessions/${session.id}/join`, { password: 'nope' }), 'invalid_password', 403);
  await expectFail(bob.send('GET', `v1/sessions/${session.id}/snapshot`), 'not_member', 403);
  const joined = await bob.send('POST', `v1/sessions/${session.id.replace('-', '').toLowerCase()}/join`, { password: 'hunter22' });
  assert.equal(joined.session.yourRole, 'editor');
  const { snapshot, content: got } = await bob.downloadSnapshot(session.id);
  assert.ok(got.equals(content)); assert.equal(snapshot.sha256, sha256(content));
  const lb = await bob.connect(session.id, snapshot.seq);
  const wb = await lb.next('welcome');
  assert.equal(wb.participants.length, 2); assert.equal(wb.you.role, 'editor');
  const j = await la.next('joined');
  assert.equal(j.participant.accountId, B);

  // Edits: the server orders them; each comes back to everyone, the sender with its clientOpId.
  la.send({ type: 'op', clientOpId: 'a-1', ops: op(1) });
  const a1 = await la.next('op'); const b1 = await lb.next('op');
  assert.equal(a1.seq, 1); assert.equal(a1.clientOpId, 'a-1'); assert.equal(a1.accountId, A); assert.deepEqual(a1.ops, op(1));
  assert.deepEqual(b1, a1);
  // Interleaved edits from both: both see one identical order, seq 2..41 without gaps.
  for (let i = 0; i < 20; i++) { la.send({ type: 'op', clientOpId: `a-x${i}`, ops: op(100 + i) }); lb.send({ type: 'op', clientOpId: `b-x${i}`, ops: op(200 + i) }); }
  await la.next('op', m => m.seq === 26).catch(() => {});
  await sleep(200);
  // maxLogOps 30 with snapshotEvery 5: some may be refused with snapshot_required; check order only.
  const seqA = la.all('op').map(m => `${m.seq}:${m.clientOpId}`), seqB = lb.all('op').map(m => `${m.seq}:${m.clientOpId}`);
  assert.deepEqual(seqA, seqB);
  const nums = la.all('op').map(m => m.seq);
  assert.deepEqual(nums, nums.map((_, i) => i + 1), 'contiguous sequence numbers');
  // snapshot_requested reached the editors, required once past snapshotRequiredAt.
  assert.ok(la.all('snapshot_requested').length > 0 && lb.all('snapshot_requested').length > 0);
  assert.ok(la.all('snapshot_requested').some(m => m.required));
  const rejected = [...la.all('op_rejected'), ...lb.all('op_rejected')];
  assert.ok(rejected.every(r => r.code === 'snapshot_required'));
  assert.equal(nums.length, 30, 'the log stops at maxLogOps until a snapshot');
  // The keeper (owner) uploads a snapshot at its seq; everyone hears about it; edits flow again.
  const s30 = await alice.uploadSnapshot(session.id, Buffer.from('state at 30'), 30);
  assert.equal(s30.seq, 30);
  assert.equal((await lb.next('snapshot')).snapshot.id, s30.id);
  la.send({ type: 'op', clientOpId: 'a-after', ops: op(9) });
  assert.equal((await lb.next('op', m => m.clientOpId === 'a-after')).seq, 31);

  // Presence: relayed to the others only, kept for newcomers.
  la.send({ type: 'presence', data: { camera: [1, 2, 3, 0, 0, 1], heading: 0, pitch: 0, selection: ['obj-1'], tool: 'Select' } });
  const pr = await lb.next('presence');
  assert.equal(pr.accountId, A); assert.deepEqual(pr.data.selection, ['obj-1']);
  await sleep(50);
  assert.equal(la.all('presence').length, 0);

  // Locks follow the selection; Bob is denied what Alice holds (LiveProject.cs:263-270, 473-484).
  la.send({ type: 'lock', requestId: 'selection', ids: ['obj-1', 'obj-2'] });
  const lr = await la.next('lock_result');
  assert.deepEqual(lr.granted.sort(), ['obj-1', 'obj-2']); assert.deepEqual(lr.denied, []);
  const lk = await lb.next('locks');
  assert.deepEqual(lk.acquired.map(l => l.id).sort(), ['obj-1', 'obj-2']);
  lb.send({ type: 'lock', requestId: 'selection', ids: ['obj-2', 'obj-3'] });
  const lrb = await lb.next('lock_result');
  assert.deepEqual(lrb.granted, ['obj-3']); assert.equal(lrb.denied[0].id, 'obj-2'); assert.equal(lrb.denied[0].accountId, A);
  la.send({ type: 'unlock', ids: ['obj-1'] });
  assert.deepEqual((await lb.next('locks', m => m.released.length > 0)).released, ['obj-1']);

  // Chat: to everyone, the sender included (the client only shows what comes back).
  lb.send({ type: 'chat', text: '  hello there  ' });
  const ca = await la.next('chat'), cb = await lb.next('chat');
  assert.equal(ca.text, 'hello there'); assert.equal(ca.displayName, 'Bob'); assert.deepEqual(ca, cb);
  lb.send({ type: 'chat', text: 'x'.repeat(2001) });
  assert.equal((await lb.next('error')).code, 'too_large');

  // Ping.
  la.send({ type: 'ping', t: 42 });
  const pong = await la.next('pong');
  assert.equal(pong.t, 42); assert.ok(Date.parse(pong.serverTime));

  // Role: Bob becomes a viewer, his edits are refused, his locks go.
  await alice.send('POST', `v1/sessions/${session.id}/role`, { accountId: B, role: 'viewer' });
  assert.deepEqual(await lb.next('role_changed'), { type: 'role_changed', accountId: B, role: 'viewer' });
  assert.deepEqual((await la.next('locks', m => m.released.includes('obj-3'))).released, ['obj-3']);
  lb.send({ type: 'op', clientOpId: 'b-viewer', ops: op(7) });
  const rej = await lb.next('op_rejected', m => m.clientOpId === 'b-viewer');
  assert.equal(rej.code, 'read_only'); assert.equal(rej.clientOpId, 'b-viewer');
  await alice.send('POST', `v1/sessions/${session.id}/role`, { accountId: B, role: 'editor' });
  await lb.next('role_changed', m => m.role === 'editor');

  // Bob drops off, Alice edits, Bob reconnects since=31 and gets exactly the missed ops (LiveProject.cs:176-223).
  await lb.close();
  const left = await la.next('left');
  assert.equal(left.accountId, B); assert.equal(left.reason, 'left');
  la.send({ type: 'op', clientOpId: 'a-32', ops: op(32) });
  la.send({ type: 'op', clientOpId: 'a-33', ops: op(33) });
  await la.next('op', m => m.seq === 33);
  const lb2 = await bob.connect(session.id, 31);
  const w2 = await lb2.next('welcome');
  assert.equal(w2.replayFrom, 31); assert.equal(w2.seq, 33);
  assert.deepEqual([(await lb2.next('op')).seq, (await lb2.next('op')).seq], [32, 33]);
  assert.equal((await lb2.next('replay_done')).seq, 33);
  // resync: inside the log, replay; before it (trimmed past keepOpsBeforeSnapshot), resync_required with the base.
  lb2.send({ type: 'resync', since: 32 });
  assert.equal((await lb2.next('op', m => m.seq === 33)).clientOpId, 'a-33');
  await lb2.next('replay_done');
  lb2.send({ type: 'resync', since: 1 });
  const rr = await lb2.next('resync_required');
  assert.equal(rr.base.id, s30.id); assert.equal(rr.replayFrom, 30);
  // A client far behind connects: welcome points at the newest snapshot (LiveProject.cs:303-305).
  await lb2.close(); await la.next('left');
  const lb3 = await bob.connect(session.id, 1);
  const w3 = await lb3.next('welcome');
  assert.equal(w3.replayFrom, 30); assert.equal(w3.base.id, s30.id);
  await lb3.next('replay_done');
  assert.deepEqual(lb3.all('op').map(m => m.seq), [31, 32, 33]);

  // Same account again: the old connection is replaced (4005), the others see "replaced".
  const lb4 = await bob.connect(session.id, 33);
  await lb4.next('welcome');
  assert.equal((await lb3.waitClose()).code, 4005);
  assert.equal((await la.next('left', m => m.reason === 'replaced')).accountId, B);

  // Members and settings (owner).
  const members = (await alice.send('GET', `v1/sessions/${session.id}/members`)).members;
  assert.deepEqual(members.map(m => [m.displayName, m.role, m.online]).sort(), [['Alice', 'owner', true], ['Bob', 'editor', true]]);
  const upd = await alice.send('PATCH', `v1/sessions/${session.id}`, { locked: true, maxParticipants: 4, defaultRole: 'viewer' });
  assert.equal(upd.locked, true); assert.equal(upd.maxParticipants, 4);
  const su = await lb4.next('session_updated', m => m.session.locked);
  assert.equal(su.session.yourRole, 'editor', 'session_updated carries the recipient role');
  await expectFail(bob.send('PATCH', `v1/sessions/${session.id}`, { locked: false }), 'owner_only', 403);
  await expectFail(carol.send('POST', `v1/sessions/${session.id}/join`, { password: 'hunter22' }), 'session_locked', 403);
  await alice.send('PATCH', `v1/sessions/${session.id}`, { locked: false, password: 'newpass1' });

  // Carol joins, then is banned: kicked message + close 4003, others see "banned", the ban is listed.
  await carol.send('POST', `v1/sessions/${session.id}/join`, { password: 'newpass1' });
  const lc = await carol.connect(session.id, 33);
  await lc.next('welcome');
  assert.equal(carolJoinedRole(await carol.send('GET', `v1/sessions/${session.id}`)), 'viewer');
  await alice.send('POST', `v1/sessions/${session.id}/kick`, { accountId: C, ban: true, reason: 'test' });
  const kicked = await lc.next('kicked');
  assert.equal(kicked.banned, true); assert.equal(kicked.reason, 'test');
  assert.equal((await lc.waitClose()).code, 4003);
  assert.equal((await la.next('left', m => m.accountId === C)).reason, 'banned');
  await expectFail(carol.send('POST', `v1/sessions/${session.id}/join`, { password: 'newpass1' }), 'banned', 403);
  const bans = (await alice.send('GET', `v1/sessions/${session.id}/bans`)).bans;
  assert.equal(bans[0].accountId, C); assert.equal(bans[0].bannedBy, A);
  await alice.send('DELETE', `v1/sessions/${session.id}/bans/${C}`);
  assert.equal((await alice.send('GET', `v1/sessions/${session.id}/bans`)).bans.length, 0);

  // Transfer, then the new owner closes: session_closed + 4004 for everyone.
  const t = await alice.send('POST', `v1/sessions/${session.id}/transfer`, { accountId: B });
  assert.equal(t.yourRole, 'editor');
  await lb4.next('role_changed', m => m.accountId === B && m.role === 'owner');
  await expectFail(alice.send('DELETE', `v1/sessions/${session.id}`), 'owner_only', 403);
  await bob.send('DELETE', `v1/sessions/${session.id}`);
  assert.equal((await la.next('session_closed')).reason, 'closed');
  assert.equal((await la.waitClose()).code, 4004);
  assert.equal((await lb4.waitClose()).code, 4004);
  await expectFail(alice.send('GET', `v1/sessions/${session.id}/preview`), 'not_found', 404);
});

function carolJoinedRole(info) { return info.yourRole; }

test('live refusals: bad token 4001, not a member 4002, unknown session 4004, missing subprotocol 400', async () => {
  const { session, live } = await host('Refusals');
  await live.next('welcome');
  const bad = await new Client(srv.base, 'tok-nobody').connect(session.id, 0);
  assert.equal((await bad.waitClose()).code, 4001);
  const notMember = await carol.connect(session.id, 0);
  assert.equal((await notMember.waitClose()).code, 4002);
  const gone = await alice.connect('ZZZZ-ZZZZ', 0);
  assert.equal((await gone.waitClose()).code, 4004);
  const url = new URL(`v1/sessions/${session.id}/live`, srv.base); url.protocol = 'ws:';
  await assert.rejects(new Promise((resolve, reject) => {
    const ws = new WebSocket(url, { headers: { Authorization: 'Bearer tok-alice' } });
    ws.on('open', resolve); ws.on('error', reject);
  }));
  // Malformed messages close with 4000; viewers' and oversized ops are refused.
  live.send({ type: 'op', clientOpId: 'big', ops: { blob: 'x'.repeat(600 * 1024) } });
  assert.equal((await live.next('op_rejected')).code, 'too_large');
  live.ws.send('not json');
  assert.equal((await live.waitClose()).code, 4000);
  await alice.send('DELETE', `v1/sessions/${session.id}`);
});

test('the OPEN//77 session ending while connected closes with 4010', async () => {
  const s2 = await startServer({ authCacheSeconds: 1, authNegativeCacheSeconds: 1, liveRecheckSeconds: 1 }, master);
  const b2 = new Client(s2.base, 'tok-bob');
  const { session } = await b2.send('POST', 'v1/sessions', { name: 'Revoke', password: 'abcd' });
  const l = await b2.connect(session.id, 0);
  await l.next('welcome');
  master.revoked.add('tok-bob');
  try {
    assert.equal((await l.waitClose(5000)).code, 4010);
    await expectFail(b2.me(), 'unauthorized', 401);
  } finally { master.revoked.delete('tok-bob'); }
  await s2.stop();
});

test('shared world: invite, join, open live (started / joined), save into the world, not_live, last editor closes (Worlds.cs)', async () => {
  const { project } = await alice.send('POST', 'v1/projects', { name: 'Shared block' });
  const v1 = Buffer.from('world v1');
  await alice.uploadVersion(project.id, v1);
  // The owner opens the sharing panel: no invite yet, one is made at once (Worlds.cs:294-296).
  assert.equal((await alice.send('GET', `v1/projects/${project.id}`)).invite, undefined);
  const { invite } = await alice.send('POST', `v1/projects/${project.id}/invite`, {});
  assert.match(invite.code, /^[A-Z0-9]{4}-[A-Z0-9]{4}$/); assert.equal(invite.role, 'editor');
  assert.equal((await alice.send('GET', `v1/projects/${project.id}`)).invite.code, invite.code);
  await expectFail(bob.send('POST', 'v1/shared/join', { code: 'AAAA-AAAA' }), 'not_found', 404);
  const joined = await bob.send('POST', 'v1/shared/join', { code: invite.code.toLowerCase() });
  assert.equal(joined.project.yourRole, 'editor'); assert.equal(joined.project.owner.displayName, 'Alice'); assert.equal(joined.project.shared, true);
  assert.equal((await bob.send('GET', 'v1/projects')).projects.find(p => p.id === project.id).yourRole, 'editor');
  const members = (await bob.send('GET', `v1/projects/${project.id}/members`)).members;
  assert.deepEqual(members.map(m => [m.displayName, m.role]), [['Alice', 'owner'], ['Bob', 'editor']]);
  // Bob opens it first: a session starts from the newest version.
  const opened = await bob.send('POST', `v1/projects/${project.id}/live`);
  assert.equal(opened.started, true); assert.equal(opened.session.projectId, project.id); assert.equal(opened.session.yourRole, 'editor');
  assert.equal(opened.session.snapshot.sha256, sha256(v1));
  const { content } = await bob.downloadSnapshot(opened.session.id);
  assert.ok(content.equals(v1));
  const lb = await bob.connect(opened.session.id, 0);
  await lb.next('welcome');
  // Alice joins the same session, no password.
  const again = await alice.send('POST', `v1/projects/${project.id}/live`);
  assert.equal(again.started, false); assert.equal(again.session.id, opened.session.id); assert.equal(again.session.yourRole, 'owner');
  const listed = (await alice.send('GET', 'v1/projects')).projects.find(p => p.id === project.id);
  assert.equal(listed.live.code, opened.session.id); assert.equal(listed.live.startedBy.displayName, 'Bob'); assert.equal(listed.live.online, 1);
  const la = await alice.connect(opened.session.id, 0);
  const wa = await la.next('welcome');
  assert.equal(wa.participants.length, 2);
  lb.send({ type: 'op', clientOpId: 'b1', ops: op(1) });
  await la.next('op');
  // Saving the world: a snapshot at the current seq, then snapshot/save (Worlds.cs:114-146).
  const v2 = Buffer.from('world v2 after edit');
  await bob.uploadSnapshot(opened.session.id, v2, 1);
  const saved = await bob.send('POST', `v1/sessions/${opened.session.id}/snapshot/save`, { note: 'Autosave' });
  assert.equal(saved.version.version, 2); assert.equal(saved.version.note, 'Autosave'); assert.equal(saved.version.authorName, 'Bob');
  assert.ok((await bob.download(saved.download)).equals(v2));
  // It counts in the owner's storage, not Bob's.
  assert.equal((await alice.me()).cloud.usedBytes >= v1.length + v2.length, true);
  assert.equal((await bob.me()).cloud.usedBytes, 0);
  // Owner makes Bob a viewer through the world: the live session follows.
  await alice.send('PATCH', `v1/projects/${project.id}/members/${B}`, { role: 'viewer' });
  assert.equal((await lb.next('role_changed')).role, 'viewer');
  lb.send({ type: 'op', clientOpId: 'b2', ops: op(2) });
  assert.equal((await lb.next('op_rejected')).code, 'read_only');
  // Alice, the last editor, leaves: she closes the session. Bob (viewer) then gets not_live.
  await lb.close();
  await alice.send('DELETE', `v1/sessions/${opened.session.id}`);
  assert.equal((await la.waitClose()).code, 4004);
  await expectFail(bob.send('POST', `v1/projects/${project.id}/live`), 'not_live', 409);
  // A viewer opens the newest version as a copy instead.
  assert.ok((await bob.downloadVersion(project.id)).content.equals(v2));
  // Removing a member: their live connection is kicked; leaving works for the member itself.
  await alice.send('PATCH', `v1/projects/${project.id}/members/${B}`, { role: 'editor' });
  const o2 = await bob.send('POST', `v1/projects/${project.id}/live`);
  const lb2 = await bob.connect(o2.session.id, 0);
  await lb2.next('welcome');
  await alice.send('DELETE', `v1/projects/${project.id}/members/${B}`);
  await lb2.next('kicked');
  assert.equal((await lb2.waitClose()).code, 4003);
  await expectFail(bob.send('GET', `v1/projects/${project.id}`), 'not_found', 404);
  // Revoke the invite; the code stops working.
  await alice.send('DELETE', `v1/projects/${project.id}/invite`);
  await expectFail(bob.send('POST', 'v1/shared/join', { code: invite.code }), 'not_found', 404);
  // Idle world session: the sweep saves nothing new and closes it.
  srv.config.worldIdleMinutes = 0;
  await srv.app.sweep();
  srv.config.worldIdleMinutes = 30;
  await expectFail(alice.send('GET', `v1/sessions/${o2.session.id}/preview`), 'not_found', 404);
  await alice.send('DELETE', `v1/projects/${project.id}`);
});

test('session from a cloud version, and the owner saving a session to the cloud', async () => {
  const { project } = await alice.send('POST', 'v1/projects', { name: 'Base' });
  const v = Buffer.from('cloud version');
  await alice.uploadVersion(project.id, v);
  const { session } = await alice.send('POST', 'v1/sessions', { name: 'From cloud', password: 'abcd', projectId: project.id, projectVersion: 1 });
  assert.equal(session.snapshot.seq, 0); assert.equal(session.snapshot.sha256, sha256(v));
  const saved = await alice.send('POST', `v1/sessions/${session.id}/snapshot/save`, { name: 'Session copy', note: 'kept' });
  assert.equal(saved.version.version, 1);
  const list = (await alice.send('GET', 'v1/projects')).projects.map(p => p.name).sort();
  assert.deepEqual(list, ['Base', 'Session copy']);
  const sessions = (await alice.send('GET', 'v1/sessions')).sessions;
  assert.ok(sessions.some(s => s.id === session.id));
  assert.equal((await alice.me()).openSessions >= 1, true);
  // A member leaves: membership ends, joining again asks for the password (MainWindow.Collab.cs:321).
  await bob.send('POST', `v1/sessions/${session.id}/join`, { password: 'abcd' });
  const lb = await bob.connect(session.id, 0);
  await lb.next('welcome');
  await bob.send('POST', `v1/sessions/${session.id}/leave`);
  assert.equal((await lb.waitClose()).code, 4002);
  await expectFail(bob.send('GET', `v1/sessions/${session.id}`), 'not_member', 403);
  await expectFail(bob.send('POST', `v1/sessions/${session.id}/join`, { password: 'wrong' }), 'invalid_password', 403);
  await expectFail(alice.send('POST', `v1/sessions/${session.id}/leave`), 'invalid_request', 400);
  // Online cap: maxParticipants 2 -> a third connection closes with 4006.
  await alice.send('PATCH', `v1/sessions/${session.id}`, { maxParticipants: 2 });
  await bob.send('POST', `v1/sessions/${session.id}/join`, { password: 'abcd' });
  await carol.send('POST', `v1/sessions/${session.id}/join`, { password: 'abcd' });
  const c1 = await alice.connect(session.id, 0); await c1.next('welcome');
  const c2 = await bob.connect(session.id, 0); await c2.next('welcome');
  const c3 = await carol.connect(session.id, 0);
  assert.equal((await c3.waitClose()).code, 4006);
  await c1.close(); await c2.close();
  await alice.send('DELETE', `v1/sessions/${session.id}`);
  for (const p of (await alice.send('GET', 'v1/projects')).projects) await alice.send('DELETE', `v1/projects/${p.id}`);
});

test('development tokens are refused', async () => {
  await expectFail(new Client(srv.base, 'dev:tester@local').me(), 'unauthorized', 401);
});

test('every REST answer and live message matched the client records (test/contracts.json)', () => {
  console.log(`# checked REST records: ${[...checked.rest].sort().join(', ')}`);
  console.log(`# checked live types: ${[...checked.live].sort().join(', ')}`);
  assert.deepEqual(violations, []);
});
