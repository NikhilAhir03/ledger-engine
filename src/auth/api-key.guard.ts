import { CanActivate, ExecutionContext, Injectable, Logger, UnauthorizedException } from '@nestjs/common';
import { createHash, timingSafeEqual } from 'crypto';

const sha256 = (value: string) => createHash('sha256').update(value).digest();

/**
 * API-key authentication. Keys come from API_KEYS (comma separated); clients send
 * `Authorization: Bearer <key>` or `X-API-Key: <key>`.
 * Health checks and /metrics stay open for the orchestrator and Prometheus.
 * Without API_KEYS the API is open, which is the default for local development.
 */
@Injectable()
export class ApiKeyGuard implements CanActivate {
  private readonly keys = (process.env.API_KEYS ?? '')
    .split(',')
    .map((k) => k.trim())
    .filter(Boolean)
    .map(sha256);

  constructor() {
    new Logger(ApiKeyGuard.name).log(
      this.keys.length ? `API-key authentication is on (${this.keys.length} key(s))` : 'API-key authentication is off (API_KEYS not set)',
    );
  }

  canActivate(context: ExecutionContext): boolean {
    if (this.keys.length === 0) return true;
    const req = context.switchToHttp().getRequest<{ path: string; headers: Record<string, string | string[] | undefined> }>();
    if (req.path === '/metrics' || req.path.startsWith('/health/')) return true;

    const authorization = req.headers['authorization'];
    const presented =
      typeof authorization === 'string' && authorization.startsWith('Bearer ')
        ? authorization.slice('Bearer '.length)
        : req.headers['x-api-key'];
    if (typeof presented === 'string') {
      // Compare hashes in constant time, so response timing does not reveal how much of a key matched.
      const hash = sha256(presented);
      if (this.keys.some((key) => timingSafeEqual(key, hash))) return true;
    }
    throw new UnauthorizedException('missing or invalid API key');
  }
}
