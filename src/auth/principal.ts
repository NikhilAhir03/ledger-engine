import { ExecutionContext, ForbiddenException, createParamDecorator } from '@nestjs/common';

/** Who is calling. `admin` keys may do everything; client keys only touch their own accounts. */
export interface Principal {
  id: string;
  admin: boolean;
}

export const ADMIN: Principal = { id: 'admin', admin: true };

/** Injects the caller into a controller method. */
export const Caller = createParamDecorator(
  (_data: unknown, context: ExecutionContext): Principal => context.switchToHttp().getRequest().principal ?? ADMIN,
);

export function requireAdmin(caller: Principal) {
  if (!caller.admin) throw new ForbiddenException('this operation needs an admin key');
}

/** Accounts without an owner (system accounts, admin-created accounts) are admin-only. */
export function canAccess(caller: Principal, owner: string | null) {
  return caller.admin || (owner !== null && owner === caller.id);
}

/** Idempotency keys are private to a client: two clients may use the same key without seeing each other's responses. */
export function scopedKey(caller: Principal, key: string) {
  return caller.admin ? key : `${caller.id}/${key}`;
}
