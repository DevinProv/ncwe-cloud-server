'use strict';
// Drift check: does a project (an uploaded snapshot, a project zip or ncwe.json) hold
// what the session's op log says it should? The log is replayed last-write-wins per entity; every
// Added / Modified / Elements / Collisions entry must sit at its last op's position, and entries an
// op removed (null) must be gone. Pure functions.
const COLLECTIONS = ['Modified', 'Added', 'Elements', 'Collisions'];
const EPSILON = 1e-3;

// ops: op-log records ({seq, accountId, at, ops: {delta}}). Returns Map "<coll>/<id>" -> {coll, id, value, accountId, seq}.
function replay(ops, { upTo = Infinity, lastN = 0 } = {}) {
  let list = ops.filter(o => o && o.seq <= upTo).sort((a, b) => a.seq - b.seq);
  if (lastN > 0) list = list.slice(-lastN);
  const state = new Map();
  for (const o of list) {
    const delta = o.ops && o.ops.delta;
    if (!delta) continue;
    for (const coll of COLLECTIONS) {
      const entries = delta[coll];
      if (!entries || typeof entries !== 'object') continue;
      for (const [id, value] of Object.entries(entries)) state.set(`${coll}/${id}`, { coll, id, value, accountId: o.accountId, seq: o.seq });
    }
  }
  return state;
}

// Numbers within EPSILON; "IsIdentity" is derived from the quaternion and not compared.
function same(a, b) {
  if (typeof a === 'number' && typeof b === 'number') return Math.abs(a - b) <= EPSILON;
  if (!a || !b || typeof a !== 'object' || typeof b !== 'object') return a === b || (a == null && b == null);
  const keys = new Set([...Object.keys(a), ...Object.keys(b)]);
  keys.delete('IsIdentity');
  for (const k of keys) if (!same(a[k], b[k])) return false;
  return true;
}

const placement = v => ({ Transform: v.Transform ?? null, Position: v.Position ?? null, Deleted: v.Deleted ?? false });

// -> {checked, drift: [{kind: 'missing'|'moved'|'undeleted', coll, id, accountId, seq}], byAuthor: {id: {missing, moved, undeleted, total}}}
function compare(project, state) {
  const changes = (project && project.Changes) || {};
  const drift = [];
  for (const e of state.values()) {
    const map = changes[e.coll] || {};
    const have = Object.prototype.hasOwnProperty.call(map, e.id) ? map[e.id] : undefined;
    let kind = null;
    if (e.value === null) { if (have !== undefined && have !== null) kind = 'undeleted'; }
    else if (have === undefined || have === null) kind = 'missing';
    else if (!same(placement(e.value), placement(have))) kind = 'moved';
    if (kind) drift.push({ kind, coll: e.coll, id: e.id, accountId: e.accountId, seq: e.seq });
  }
  const byAuthor = {};
  for (const d of drift) {
    const a = byAuthor[d.accountId] || (byAuthor[d.accountId] = { missing: 0, moved: 0, undeleted: 0, total: 0 });
    a[d.kind]++; a.total++;
  }
  return { checked: state.size, drift, byAuthor };
}

// One notice per author whose edits the copy lacks. `name(accountId)` -> display name.
function notices(result, holder, name) {
  return Object.entries(result.byAuthor).map(([author, n]) => ({
    author, ...n,
    text: `${name(holder)}'s copy is missing ${n.total} of ${author === holder ? 'its own' : `${name(author)}'s`} edits: rejoin the session before exporting`,
  }));
}

module.exports = { COLLECTIONS, replay, compare, notices, same };
