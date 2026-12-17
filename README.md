# ncwe-cloud-server

An independent, single-process server for NCWE Studio cloud saves, version history, shared worlds and live editing. Intended for small trusted groups. This project has no official support or endorsement from the upstream project.

## Start locally

Copy `config.example.json` to `config.json`. The sample accepts no accounts and contacts no account service. Keep this file private and readable by the container's node user (UID 1000). From this directory run

```sh
docker compose config -q
docker compose up --build -d
curl http://127.0.0.1:8231/v1/health
```

Health is public. Check both status and storage. Low storage prevents uploads even when health returns HTTP 200. Compose publishes only on host loopback. The service listens on all interfaces inside its container, so keep other workloads off its network. Use one instance per volume.

For a local Node.js 22 installation, run `npm ci --ignore-scripts`, `npm test`, then `npm start` instead. Node binds to loopback and stores state under `./data`. Tests use temporary directories, synthetic identities and local servers.

## Allow trusted accounts

Studio sends its OPEN//77 account bearer token to this server. The server forwards it to the configured account service for `GET api/v1/accounts/me` to verify the account ID. Anyone controlling either endpoint or a TLS terminator could reuse the token with the user's privileges. Use only trusted operators. Never put a token in configuration.

Verify the HTTPS account service base URL against the sign-in service used by your Studio build. Set `masterUrl` to that URL with a trailing slash. Add each verified account GUID to `allowedAccounts` in this form, replacing both placeholders before use.

```json
{
  "masterUrl": "https://accounts.example.invalid/",
  "allowedAccounts": [{"accountId": "11111111-1111-4111-8111-111111111111"}]
}
```

Recreate the container with `docker compose up -d --force-recreate` after edits. Display names cannot grant access. Development tokens are disabled. Successful checks are uncached by default. Verification outages block sign-in and disconnect live users at the next failed check (normally every 30 seconds). Raising `authCacheSeconds` can delay revocation for HTTP requests.

Before signing in, configure a trusted HTTPS reverse proxy to loopback. Forward the root path, Authorization header, WebSocket upgrades and subprotocol. Allow large request bodies and long connections. Restrict network access and rate-limit requests. Disable logging of headers and sensitive paths. Blob URLs authorize transfers on their own for up to an hour by default. Protect logs, backups and data as private user content.

In a shell that launches a compatible upstream NCWE Studio build, set `NCWE_COLLAB_URL` to your proxy base URL including the trailing slash, for example in PowerShell

```powershell
$env:NCWE_COLLAB_URL = 'https://cloud.example.invalid/'
```

Replace the example host and restart Studio from that shell. This changes the collaboration endpoint only. Unset the variable and restart to return to the client's default. Saves do not migrate automatically.

## Lost-work guards

Defaults in `src/config.js` allow 100 projects and 20 GiB per account, 2 GiB per object and require 50 GiB of free disk. Adjust `minFreeBytes` to suit local capacity. The newest 20 committed versions per project are retained plus saves under 72 hours old. Quota pressure may remove extra versions oldest first. Saves can still fail when space runs out.

Direct uploads to an actively edited world are refused by default. Snapshot checks can flag missing edits in `events.jsonl`. They cannot reconstruct all changes. Closed session logs normally persist for 30 days.

## Backup and restore

Stop writes with `docker compose stop`. From the same directory, archive the complete named volume, including state, blobs and operation logs. Save the configuration and server version separately. Use a fresh archive name each time and secure it outside the checkout.

```sh
docker compose run --rm -T --no-deps cloud tar -C /data -cf - . > cloud.tar
tar -tf cloud.tar
docker compose start
```

Test restoration in a separate directory with the same source and configuration and a fresh Compose project name. Build the image and extract into an empty volume only.

```sh
docker compose -p restorecheck build
docker compose -p restorecheck run --rm -T --no-deps cloud tar -C /data -xf - < cloud.tar
```

Stop any service using the same port before starting the restored project with `docker compose -p restorecheck up -d`. Check health and download a known version before switching users over. Keep the original volume for rollback. Avoid `down -v` on valuable volumes. For native installs stop the process and copy or restore the entire data directory while stopped.

## Compatibility and credits

This release targets REST v1 and WebSocket `ncwe-collab.v1`. It follows the client protocol in [Open2077/NCWE-CE](https://github.com/Open2077/NCWE-CE) at `fc1c9a5`. Credit goes to the NCWE-CE contributors for the client contracts. The bundled test fixture `test/contracts.json` records field shapes and message discriminators extracted from `src/NCWE.Collab/Contracts.cs` and `LiveMessages.cs` for that protocol baseline. It contains schema data. The exact extraction revision was not recorded in the fixture.

Local tests exercise simulated clients. Real Studio interoperability remains unverified. Idle expiry, snapshot cadence, retention and invite policies are inferred. New required fields, routes or live protocol versions may break compatibility. Compare client records and test with disposable projects before upgrading.

Server and bundled tests are distributed under GPL-3.0-only (see LICENSE). Changes for self-hosting on 2026-12-17 include authentication restrictions, sanitized fixtures, packaging and dependency updates. The sole installed npm dependency is ws 8.23.3, MIT (see LICENSE.ws for copyright and terms). Optional native peers are not installed. Node.js and the Debian container base retain their own licenses and notices.
