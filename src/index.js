'use strict';
const { load } = require('./config');
const { createServer } = require('./server');

const config = load();
const app = createServer(config);
app.listen().then(addr => {
  console.log(`${new Date().toISOString()} ncwe-collab listening on ${addr.address}:${addr.port}, data ${config.dataDir}, master ${config.masterUrl}, ${config.allowedAccounts.length} allowed account(s)`);
});
let stopping = false;
for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, async () => {
  if (stopping) return;
  stopping = true;
  await app.close().catch(() => {});
  process.exit(0);
});
