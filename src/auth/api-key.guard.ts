import { CanActivate, ExecutionContext, Injectable, Logger, UnauthorizedException } from '@nestjs/common';
import { createHash, timingSafeEqual } from 'crypto';
import { ADMIN, Principal } from './principal';

const sha256 = (value: string) => createHash('sha256').update(value).digest();

/**
 * API-key authentication. API_KEYS is a comma-separated list; each entry is either
 *   <secret>             an admin key: full access, including system accounts
 *   <client>:<secret>    a client key: only the accounts that client owns
 * Clients send `Authorization: Bearer <secret>` or `X-API-Key: <secret>`.
 * Health checks and /metrics stay open for the orchestrator and Prometheus.
 * Without API_KEYS the API is open and every caller is admin (local development).
 */
@Injectable()
export class ApiKeyGuard implements CanActivate {
  private readonly keys: Array<{ hash: Buffer; principal: Principal }> = (process.env.API_KEYS ?? '')
    .split(',')
    .map((entry) => entry.trim())
    .filter(Boolean)
    .map((entry) => {
      const colon = entry.indexOf(':');
      return colon === -1
        ? { hash: sha256(entry), principal: ADMIN }
        : { hash: sha256(entry.slice(colon + 1)), principal: { id: entry.slice(0, colon), admin: false } };
    });

  constructor() {
    const clients = this.keys.filter((k) => !k.principal.admin).length;
    new Logger(ApiKeyGuard.name).log(
      this.keys.length
        ? `API-key authentication is on (${this.keys.length - clients} admin key(s), ${clients} client key(s))`
        : 'API-key authentication is off (API_KEYS not set); every caller is admin',
    );
  }

  canActivate(context: ExecutionContext): boolean {
    const req = context.switchToHttp().getRequest<{ path: string; headers: Record<string, string | string[] | undefined>; principal?: Principal }>();
    if (this.keys.length === 0) {
      req.principal = ADMIN;
      return true;
    }
    if (req.path === '/metrics' || req.path.startsWith('/health/')) return true;

    const authorization = req.headers['authorization'];
    const presented =
      typeof authorization === 'string' && authorization.startsWith('Bearer ')
        ? authorization.slice('Bearer '.length)
        : req.headers['x-api-key'];
    if (typeof presented === 'string') {
      // Compare hashes in constant time, so response timing does not reveal how much of a key matched.
      const hash = sha256(presented);
      const match = this.keys.find((key) => timingSafeEqual(key.hash, hash));
      if (match) {
        req.principal = match.principal;
        return true;
      }
    }
    throw new UnauthorizedException('missing or invalid API key');
  }
}
