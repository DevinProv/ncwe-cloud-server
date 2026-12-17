'use strict';
// Bearer validation: the caller's OPEN//77 session token is checked against the master the Studio
// itself uses (GET api/v1/accounts/me, Open77Account.cs:121-131), cached briefly. Cache keys are
// SHA-256 digests.
const crypto = require('crypto');
const { ApiError } = require('./errors');

const GUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

class Auth {
  constructor(config, log) {
    this.config = config;
    this.log = log;
    this.cache = new Map();      // sha256(token) -> {until, account|null}
  }

  static digest(token) { return crypto.createHash('sha256').update(token, 'utf8').digest('hex'); }

  static bearer(header) {
    if (typeof header !== 'string') return null;
    const m = /^Bearer\s+(.+)$/i.exec(header.trim());
    return m ? m[1].trim() : null;
  }

  // The account behind a token, or an ApiError (unauthorized, account_service_unavailable, forbidden).
  async account(token, { fresh = false } = {}) {
    if (!token) throw new ApiError(401, 'unauthorized', 'Sign in to Open//77.');
    const account = await this.resolve(token, fresh);
    if (!account) throw new ApiError(401, 'unauthorized', 'Your Open//77 session is not valid: sign in again.');
    if (!this.allowed(account)) {
      throw new ApiError(403, 'forbidden', 'This collaboration server is private: your account is not on its list.');
    }
    return account;
  }

  allowed(account) {
    return this.config.allowedAccounts.some(entry =>
      typeof entry?.accountId === 'string' && entry.accountId.toLowerCase() === account.accountId);
  }

  async resolve(token, fresh) {
    if (token.startsWith('dev:') || !this.config.masterUrl) return null;
    const key = Auth.digest(token);
    const now = Date.now();
    const hit = this.cache.get(key);
    if (hit && hit.until > now && !fresh) return hit.account;
    let response;
    try {
      response = await fetch(new URL('api/v1/accounts/me', this.config.masterUrl), {
        redirect: 'error', headers: { Authorization: `Bearer ${token}`, Accept: 'application/json', 'User-Agent': 'ncwe-collab-selfhost' },
        signal: AbortSignal.timeout(this.config.authTimeoutMs),
      });
    } catch {
      throw new ApiError(503, 'account_service_unavailable', 'The Open//77 account service could not be reached.');
    }
    if (response.status === 401 || response.status === 403) {
      this.cache.set(key, { until: now + this.config.authNegativeCacheSeconds * 1000, account: null });
      return null;
    }
    if (!response.ok) {
      throw new ApiError(503, 'account_service_unavailable', `The Open//77 account service answered ${response.status}.`);
    }
    let me;
    try { me = await response.json(); } catch { throw new ApiError(503, 'account_service_unavailable', 'The Open//77 account service sent an unreadable answer.'); }
    const accountId = String(me.accountId ?? me.AccountId ?? '').toLowerCase();
    if (!GUID.test(accountId)) throw new ApiError(503, 'account_service_unavailable', 'The Open//77 account service sent no account id.');
    const account = { accountId, displayName: String(me.displayName ?? me.DisplayName ?? 'Someone').slice(0, 64), role: me.role ?? me.Role ?? null };
    this.cache.set(key, { until: now + this.config.authCacheSeconds * 1000, account });
    if (this.cache.size > 5000) for (const [k, v] of this.cache) if (v.until <= now) this.cache.delete(k);
    return account;
  }
}

module.exports = { Auth, GUID };
