'use strict';
// Lost-work guards (README "Lost-work guards"): version retention by age, kept op logs, the
// "participant gone" notice, refusing a direct save into a world people are in live, the idle-session
// handover, and the stale-save check.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const path = require('path');
const http = require('http');
const zlib = require('zlib');
const { ACCOUNTS, fakeMaster, startServer, Client, sha256, sleep, expectFail } = require('./helpers');
const { violations } = require('./helpers');

const B = ACCOUNTS['tok-bob'].accountId;
let master, srv, alice, bob, hook;
test.before(async () => {
  master = await fakeMaster();
  hook = { bodies: [] };
  hook.server = http.createServer((req, res) => {
    let data = '';
    req.on('data', c => { data += c; });
    req.on('end', () => { hook.bodies.push(JSON.parse(data)); res.writeHead(204); res.end(); });
  });
  await new Promise(r => hook.server.listen(0, '127.0.0.1', r));
  srv = await startServer({
    limits: { versionsKept: 2, versionsKeepHours: 72 },
    notify: { webhooks: [{ url: `http://127.0.0.1:${hook.server.address().port}/hook`, format: 'discord' }], goneAfterSeconds: 0.3, chatInSession: true },
  }, master);
  alice = new Client(srv.base, 'tok-alice');
  bob = new Client(srv.base, 'tok-bob');
});
test.after(async () => { await srv.stop(); await master.close(); await new Promise(r => hook.server.close(r)); });

// A minimal NCWE package: project.ncwe.json (stored) in a zip, like ProjectPackage.Pack's layout.
function pkg(added, extra = 'x') {
  const project = { SchemaVersion: 1, Id: '55555555-5555-4555-8555-555555555555', Name: 'W', ArchiveProfile: 'vanilla-content-v1', Sources: {},
    Changes: { Modified: {}, Added: Object.fromEntries(added.map(k => [k, { Id: k, Name: k }])), Outliner: { Folders: {}, Entries: {} } }, Pad: extra };
  const data = Buffer.from(JSON.stringify(project));
  const name = Buffer.from('project.ncwe.json');
  const crc = zlib.crc32(data);
  const local = Buffer.alloc(30); local.writeUInt32LE(0x04034b50, 0); local.writeUInt16LE(20, 4); local.writeUInt32LE(crc, 14);
  local.writeUInt32LE(data.length, 18); local.writeUInt32LE(data.length, 22); local.writeUInt16LE(name.length, 26);
  const central = Buffer.alloc(46); central.writeUInt32LE(0x02014b50, 0); central.writeUInt16LE(20, 4); central.writeUInt16LE(20, 6);
  central.writeUInt32LE(crc, 16); central.writeUInt32LE(data.length, 20); central.writeUInt32LE(data.length, 24); central.writeUInt16LE(name.length, 28);
  const cdOffset = local.length + name.length + data.length;
  const end = Buffer.alloc(22); end.writeUInt32LE(0x06054b50, 0); end.writeUInt16LE(1, 8); end.writeUInt16LE(1, 10);
  end.writeUInt32LE(central.length + name.length, 12); end.writeUInt32LE(cdOffset, 16);
  return Buffer.concat([local, name, data, central, name, end]);
}

async function sharedWorld(name) {
  const { project } = await alice.send('POST', 'v1/projects', { name });
  await alice.uploadVersion(project.id, pkg(['a:1']));
  const { invite } = await alice.send('POST', `v1/projects/${project.id}/invite`, {});
  await bob.send('POST', 'v1/shared/join', { code: invite.code });
  return project;
}
const events = type => srv.app.notifier.sent.filter(e => e.type === type);

test('versions younger than versionsKeepHours are kept past versionsKept; old ones still go', async () => {
  const { project } = await alice.send('POST', 'v1/projects', { name: 'Keep by age' });
  for (let i = 0; i < 4; i++) await alice.uploadVersion(project.id, Buffer.from(`v${i} `.repeat(20)));
  let details = await alice.send('GET', `v1/projects/${project.id}`);
  assert.deepEqual(details.versions.map(v => v.version), [1, 2, 3, 4]);
  // Age versions 1 and 2 past the window: the next save drops them (newest 2 + young ones stay).
  const p = srv.app.store.state.projects[project.id];
  for (const v of p.versions.filter(v => v.version <= 2)) v.createdAt = new Date(Date.now() - 73 * 3600000).toISOString();
  await alice.uploadVersion(project.id, Buffer.from('v4 '.repeat(20)));
  details = await alice.send('GET', `v1/projects/${project.id}`);
  assert.deepEqual(details.versions.map(v => v.version), [3, 4, 5]);
  assert.ok(!fs.existsSync(srv.app.store.versionPath(project.id, 1)));
  await alice.send('DELETE', `v1/projects/${project.id}`);
});

test('the quota drops age-kept versions (oldest first) instead of refusing a save', async () => {
  srv.config.accountLimits[B] = { quotaBytes: 1000, versionsKept: 1, versionsKeepHours: 72 };
  const { project } = await bob.send('POST', 'v1/projects', { name: 'Tight' });
  for (let i = 0; i < 3; i++) await bob.uploadVersion(project.id, Buffer.alloc(300, i));
  assert.deepEqual((await bob.send('GET', `v1/projects/${project.id}`)).versions.map(v => v.version), [1, 2, 3]);
  await bob.uploadVersion(project.id, Buffer.alloc(300, 9));     // 4 x 300 > 1000: v1 makes room
  assert.deepEqual((await bob.send('GET', `v1/projects/${project.id}`)).versions.map(v => v.version), [2, 3, 4]);
  await expectFail(bob.uploadVersion(project.id, Buffer.alloc(1001, 1)), 'quota_exceeded', 403);
  await bob.send('DELETE', `v1/projects/${project.id}`);
  delete srv.config.accountLimits[B];
});

test('participant gone: notice + chat after goneAfterSeconds, "back" when they return; quick reconnects stay quiet', async () => {
  const project = await sharedWorld('Gone test');
  const opened = await alice.send('POST', `v1/projects/${project.id}/live`);
  const code = opened.session.id;
  const la = await alice.connect(code, 0); await la.next('welcome');
  await bob.send('POST', `v1/projects/${project.id}/live`);
  let lb = await bob.connect(code, 0); await lb.next('welcome');
  // A quick reconnect (the Studio's backoff) is not news.
  await lb.close();
  lb = await bob.connect(code, 0); await lb.next('welcome');
  await sleep(450);
  assert.equal(events('participant_gone').length, 0);
  // Bob's editor drops out for good.
  await lb.close();
  const chat = await la.next('chat', m => m.displayName === 'Server', 2000);
  assert.match(chat.text, /Bob dropped out of the session/);
  assert.equal(chat.accountId, '00000000-0000-0000-0000-000000000000');
  const gone = events('participant_gone');
  assert.equal(gone.length, 1);
  assert.equal(gone[0].who, 'Bob'); assert.equal(gone[0].project, 'Gone test'); assert.deepEqual(gone[0].stillIn, ['Alice']);
  await sleep(100);
  assert.ok(hook.bodies.some(b => /Bob dropped out of "Gone test"/.test(b.content)), 'discord webhook got the notice');
  const lines = fs.readFileSync(path.join(srv.dataDir, 'events.jsonl'), 'utf8').trim().split('\n').map(l => JSON.parse(l));
  assert.ok(lines.some(e => e.type === 'participant_gone' && e.who === 'Bob'));
  // He comes back.
  lb = await bob.connect(code, 0); await lb.next('welcome');
  await la.next('chat', m => m.displayName === 'Server' && /is back/.test(m.text));
  assert.equal(events('participant_back').length, 1);
  await lb.close(); await la.close();
  await alice.send('DELETE', `v1/sessions/${code}`);
  await alice.send('DELETE', `v1/projects/${project.id}`);
});

test('closed sessions keep their op log in oplogs/closed/', async () => {
  const project = await sharedWorld('Log test');
  const opened = await alice.send('POST', `v1/projects/${project.id}/live`);
  const la = await alice.connect(opened.session.id, 0); await la.next('welcome');
  la.send({ type: 'op', clientOpId: 'o1', ops: { v: 1, name: 'Move', delta: {} } });
  await la.next('op');
  await la.close();
  await alice.send('DELETE', `v1/sessions/${opened.session.id}`);
  const dir = path.join(srv.dataDir, 'oplogs', 'closed');
  const kept = fs.readdirSync(dir).filter(f => f.startsWith(opened.session.id.replace('-', '')));
  assert.equal(kept.length, 1);
  const ops = fs.readFileSync(path.join(dir, kept[0]), 'utf8').trim().split('\n').map(l => JSON.parse(l));
  assert.equal(ops[0].clientOpId, 'o1'); assert.equal(ops[0].accountId, ACCOUNTS['tok-alice'].accountId);
  assert.ok(!fs.existsSync(path.join(srv.dataDir, 'oplogs', `${opened.session.id.replace('-', '')}.jsonl`)));
  await alice.send('DELETE', `v1/projects/${project.id}`);
});

test('a direct save into a world people are in live is refused (409 version_conflict); warn mode lets it through', async () => {
  const project = await sharedWorld('Live guard');
  const opened = await bob.send('POST', `v1/projects/${project.id}/live`);
  const lb = await bob.connect(opened.session.id, 0); await lb.next('welcome');
  const e = await expectFail(alice.uploadVersion(project.id, pkg(['a:1', 'a:casino'])), 'version_conflict', 409);
  assert.match(e.message, /open live \(Bob\)/);
  assert.equal(events('save_while_live').at(-1).refused, true);
  srv.config.liveWorldUploads = 'warn';
  const v = await alice.uploadVersion(project.id, pkg(['a:1', 'a:casino']));
  assert.equal(v.version, 2);
  assert.equal(events('save_while_live').at(-1).refused, false);
  srv.config.liveWorldUploads = 'refuse';
  await lb.close();
  await bob.send('DELETE', `v1/sessions/${opened.session.id}`);
  await alice.send('DELETE', `v1/projects/${project.id}`);
});

test('a direct save into a world whose live session is idle: the session\'s unsaved work is saved first, then it closes', async () => {
  const project = await sharedWorld('Idle handover');
  const opened = await bob.send('POST', `v1/projects/${project.id}/live`);
  const code = opened.session.id;
  const lb = await bob.connect(code, 0); await lb.next('welcome');
  lb.send({ type: 'op', clientOpId: 'b1', ops: { v: 1, name: 'Add', delta: {} } });
  await lb.next('op');
  const bobsWork = pkg(['a:1', 'a:hospital']);
  await bob.uploadSnapshot(code, bobsWork, 1);
  await lb.close();                                 // nobody connected now; the session is still open
  const mine = pkg(['a:1', 'a:hospital', 'a:casino']);
  const v = await alice.uploadVersion(project.id, mine);
  const versions = (await alice.send('GET', `v1/projects/${project.id}`)).versions;
  assert.deepEqual(versions.map(x => [x.version, x.authorName, x.note || null]), [[1, 'Alice', null], [2, 'Bob', 'Autosave (session ended)'], [3, 'Alice', null]]);
  assert.equal(v.version, 3);
  assert.ok((await alice.downloadVersion(project.id)).content.equals(mine));
  await expectFail(alice.send('GET', `v1/sessions/${code}/preview`), 'not_found', 404);
  // The next opening starts from the newest version.
  const again = await alice.send('POST', `v1/projects/${project.id}/live`);
  assert.equal(again.started, true); assert.equal(again.session.snapshot.sha256, sha256(mine));
  await alice.send('DELETE', `v1/sessions/${again.session.id}`);
  await alice.send('DELETE', `v1/projects/${project.id}`);
});

test('stale save: a direct upload lacking items of the newest version by someone else is flagged in its note', async () => {
  const project = await sharedWorld('Stale check');
  // Bob adds the hospital through the live session; it is saved into the world.
  const opened = await bob.send('POST', `v1/projects/${project.id}/live`);
  const lb = await bob.connect(opened.session.id, 0); await lb.next('welcome');
  lb.send({ type: 'op', clientOpId: 'b1', ops: { v: 1, name: 'Add', delta: {} } });
  await lb.next('op');
  await bob.uploadSnapshot(opened.session.id, pkg(['a:1', 'a:hospital1', 'a:hospital2']), 1);
  await bob.send('POST', `v1/sessions/${opened.session.id}/snapshot/save`, { note: 'Autosave' });
  await lb.close();
  await bob.send('DELETE', `v1/sessions/${opened.session.id}`);
  // Alice saves her old local copy (casino work, no hospital) straight to the cloud.
  const v = await alice.uploadVersion(project.id, pkg(['a:1', 'a:casino']), { note: 'casino' });
  assert.equal(v.note, 'casino | Check: lacks 2 items of v2 by Bob');
  const stale = events('stale_save').at(-1);
  assert.equal(stale.missing, 2); assert.equal(stale.against, 2); assert.deepEqual(stale.sections, { Added: 2 });
  assert.equal((await alice.send('GET', `v1/projects/${project.id}`)).versions.find(x => x.version === 3).note, v.note);
  // Her own next save on top of her own version is not flagged; neither is a superset of Bob's.
  const v4 = await alice.uploadVersion(project.id, pkg(['a:1', 'a:casino', 'a:hospital1', 'a:hospital2']));
  assert.equal(v4.note, undefined);
  await alice.send('DELETE', `v1/projects/${project.id}`);
});

test('every live message (server chat lines included) matched the client records', () => {
  assert.deepEqual(violations, []);
});
