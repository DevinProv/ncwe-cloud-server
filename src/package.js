'use strict';
// Reads the project out of an NCWE project package (a zip with project.ncwe.json, ProjectPackage.cs)
// or a plain project file, for the stale-save check. Returns null when it cannot (never throws).
const fs = require('fs');
const zlib = require('zlib');

const MAX_PROJECT_BYTES = 256 * 1024 * 1024;

function projectJson(file) {
  try {
    const buf = fs.readFileSync(file);
    if (buf.length >= 4 && buf[0] === 0x50 && buf[1] === 0x4b && buf[2] === 3 && buf[3] === 4) return fromZip(buf, 'project.ncwe.json');
    if (buf.length > MAX_PROJECT_BYTES) return null;
    return JSON.parse(buf.toString('utf8'));
  } catch { return null; }
}

function fromZip(buf, name) {
  // End of central directory: the last 22..65557 bytes.
  let eocd = -1;
  for (let i = buf.length - 22; i >= Math.max(0, buf.length - 65557); i--) if (buf.readUInt32LE(i) === 0x06054b50) { eocd = i; break; }
  if (eocd < 0) return null;
  const count = buf.readUInt16LE(eocd + 10);
  let at = buf.readUInt32LE(eocd + 16);
  for (let n = 0; n < count && at + 46 <= buf.length; n++) {
    if (buf.readUInt32LE(at) !== 0x02014b50) return null;
    const method = buf.readUInt16LE(at + 10);
    const csize = buf.readUInt32LE(at + 20), usize = buf.readUInt32LE(at + 24);
    const nlen = buf.readUInt16LE(at + 28), xlen = buf.readUInt16LE(at + 30), clen = buf.readUInt16LE(at + 32);
    const local = buf.readUInt32LE(at + 42);
    const entry = buf.toString('utf8', at + 46, at + 46 + nlen);
    at += 46 + nlen + xlen + clen;
    if (entry !== name) continue;
    if (usize > MAX_PROJECT_BYTES || buf.readUInt32LE(local) !== 0x04034b50) return null;
    const start = local + 30 + buf.readUInt16LE(local + 26) + buf.readUInt16LE(local + 28);
    const data = buf.subarray(start, start + csize);
    const raw = method === 0 ? data : method === 8 ? zlib.inflateRawSync(data, { maxOutputLength: MAX_PROJECT_BYTES }) : null;
    return raw ? JSON.parse(raw.toString('utf8')) : null;
  }
  return null;
}

// Every keyed entity of a project, as "<map>/<key>" (Changes.<X> and the outliner's folders; Sources are
// sector baselines the editor adds by itself, so they are left out).
function entityIds(project) {
  const ids = new Set();
  if (!project || typeof project !== 'object') return ids;
  const add = (prefix, map) => { if (map && typeof map === 'object' && !Array.isArray(map)) for (const k of Object.keys(map)) ids.add(`${prefix}/${k}`); };
  const changes = project.Changes || {};
  for (const [k, v] of Object.entries(changes)) {
    // Outliner entries mirror the objects (and stay behind for deleted ones): only its folders count.
    if (k === 'Outliner') add('Outliner.Folders', v && v.Folders);
    else add(k, v);
  }
  return ids;
}

module.exports = { projectJson, entityIds };
