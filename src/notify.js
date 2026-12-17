'use strict';
// Server-side notices about work that may be getting lost (see README "Lost-work guards"):
// every event is appended to <dataDir>/events.jsonl and POSTed to the configured webhooks.
//
// config.notify = {
//   goneAfterSeconds: 90,     // a participant whose connection dropped and who has not come back
//   chatInSession: true,      // also tell the others in the session, as a chat line from "Server"
// }
const fs = require('fs');
const path = require('path');

class Notifier {
  constructor(config, log) {
    this.config = { webhooks: [], goneAfterSeconds: 90, chatInSession: true, ...(config.notify || {}) };
    this.file = path.join(config.dataDir, 'events.jsonl');
    this.log = log;
    this.sent = [];   // tests look at this
  }

  // event: {type, text, ...fields}. Never throws.
  emit(event) {
    const e = { at: new Date().toISOString(), ...event };
    this.sent.push(e);
    try { fs.appendFileSync(this.file, JSON.stringify(e) + '\n', { mode: 0o600 }); } catch (err) { this.log(`notify: events file: ${err.message}`); }
    this.log(`notice ${e.type}: ${e.text}`);
    for (const hook of this.config.webhooks || []) {
      if (!hook || !hook.url) continue;
      const body = hook.format === 'discord' ? { content: String(e.text).slice(0, 1900) } : e;
      const ctl = new AbortController();
      const timer = setTimeout(() => ctl.abort(), 10000);
      fetch(hook.url, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body), signal: ctl.signal })
        .then(res => { if (!res.ok) this.log(`notify: webhook answered ${res.status}`); })
        .catch(err => this.log(`notify: webhook failed: ${err.message}`))
        .finally(() => clearTimeout(timer));
    }
  }
}

module.exports = { Notifier };
