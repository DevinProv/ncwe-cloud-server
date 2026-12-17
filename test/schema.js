'use strict';
// Checks a JSON value against a C# record of NCWE.Collab (test/contracts.json, extracted from the
// client source), the way System.Text.Json would read it: no unknown fields (strict, to catch typos),
// every non-optional field present, no null for value types, the right JSON kinds.
const contracts = require('./contracts.json');

const GUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function checkType(type, value, where, errors) {
  let m;
  if ((m = /^IReadOnlyList<(.+)>$/.exec(type)) || (m = /^(.+)\[\]$/.exec(type))) {
    if (!Array.isArray(value)) return errors.push(`${where}: expected array (${type})`);
    return value.forEach((v, i) => checkType(m[1], v, `${where}[${i}]`, errors));
  }
  if ((m = /^IReadOnlyDictionary<string,\s*(.+)>$/.exec(type))) {
    if (!value || typeof value !== 'object' || Array.isArray(value)) return errors.push(`${where}: expected object (${type})`);
    return Object.entries(value).forEach(([k, v]) => checkType(m[1], v, `${where}.${k}`, errors));
  }
  switch (type) {
    case 'string': if (typeof value !== 'string') errors.push(`${where}: expected string`); return;
    case 'bool': if (typeof value !== 'boolean') errors.push(`${where}: expected bool`); return;
    case 'int': case 'long': if (!Number.isInteger(value)) errors.push(`${where}: expected integer`); return;
    case 'Guid': if (typeof value !== 'string' || !GUID.test(value)) errors.push(`${where}: expected Guid, got ${JSON.stringify(value)}`); return;
    case 'DateTimeOffset': if (typeof value !== 'string' || Number.isNaN(Date.parse(value))) errors.push(`${where}: expected ISO time`); return;
    case 'JsonElement': return;
    default:
      if (!contracts.records[type]) return errors.push(`${where}: unknown type ${type}`);
      return checkRecord(type, value, where, errors);
  }
}

function checkRecord(name, value, where, errors) {
  const fields = contracts.records[name];
  if (!value || typeof value !== 'object' || Array.isArray(value)) return errors.push(`${where}: expected ${name} object`);
  const known = new Set(fields.map(f => f.name));
  for (const k of Object.keys(value)) if (k !== 'type' && !known.has(k)) errors.push(`${where}.${k}: not a field of ${name}`);
  for (const f of fields) {
    const v = value[f.name];
    if (v === undefined) { if (!f.nullable && !f.optional) errors.push(`${where}.${f.name}: missing (${name})`); continue; }
    if (v === null) { if (!f.nullable) errors.push(`${where}.${f.name}: null in a non-nullable ${f.type}`); continue; }
    checkType(f.type, v, `${where}.${f.name}`, errors);
  }
}

function validate(name, value) {
  const errors = [];
  checkRecord(name, value, name, errors);
  return errors;
}

function validateServerMessage(m) {
  const record = contracts.discriminators.server[m.type];
  if (!record) return [`unknown server message type "${m.type}" (the client would throw)`];
  return validate(record, m);
}

// The response record of each REST route (CollabClient.cs:46-167).
const ROUTES = [
  ['GET', /^v1\/health$/, 'HealthResponse'],
  ['GET', /^v1\/me$/, 'MeResponse'],
  ['POST', /^v1\/sessions$/, 'CreateSessionResponse'],
  ['GET', /^v1\/sessions$/, 'SessionListResponse'],
  ['GET', /^v1\/sessions\/[^/]+$/, 'SessionInfo'],
  ['PATCH', /^v1\/sessions\/[^/]+$/, 'SessionInfo'],
  ['GET', /^v1\/sessions\/[^/]+\/preview$/, 'SessionPreview'],
  ['POST', /^v1\/sessions\/[^/]+\/join$/, 'JoinSessionResponse'],
  ['GET', /^v1\/sessions\/[^/]+\/members$/, 'MemberListResponse'],
  ['GET', /^v1\/sessions\/[^/]+\/bans$/, 'BanListResponse'],
  ['POST', /^v1\/sessions\/[^/]+\/transfer$/, 'SessionInfo'],
  ['POST', /^v1\/sessions\/[^/]+\/snapshots$/, 'BeginSnapshotResponse'],
  ['POST', /^v1\/sessions\/[^/]+\/snapshots\/[^/]+\/commit$/, 'SnapshotResponse'],
  ['GET', /^v1\/sessions\/[^/]+\/snapshot$/, 'SnapshotDownloadResponse'],
  ['POST', /^v1\/sessions\/[^/]+\/snapshot\/save$/, 'VersionDownloadResponse'],
  ['GET', /^v1\/projects$/, 'ProjectListResponse'],
  ['POST', /^v1\/projects$/, 'ProjectResponse'],
  ['GET', /^v1\/projects\/[^/]+$/, 'ProjectDetailsResponse'],
  ['PATCH', /^v1\/projects\/[^/]+$/, 'ProjectResponse'],
  ['POST', /^v1\/projects\/[^/]+\/versions$/, 'BeginVersionResponse'],
  ['POST', /^v1\/projects\/[^/]+\/versions\/\d+\/commit$/, 'VersionResponse'],
  ['GET', /^v1\/projects\/[^/]+\/versions\/[^/]+\/download$/, 'VersionDownloadResponse'],
  ['POST', /^v1\/projects\/[^/]+\/invite$/, 'InviteResponse'],
  ['POST', /^v1\/shared\/join$/, 'ProjectResponse'],
  ['GET', /^v1\/projects\/[^/]+\/members$/, 'ProjectMembersResponse'],
  ['POST', /^v1\/projects\/[^/]+\/live$/, 'ProjectLiveResponse'],
  ['PUT', /^v1\/dev\/accounts\/[^/]+\/limits$/, 'MeResponse'],
];
function responseType(method, p) {
  const hit = ROUTES.find(([m, re]) => m === method && re.test(p));
  return hit ? hit[2] : null;
}

module.exports = { validate, validateServerMessage, responseType, ROUTES };
