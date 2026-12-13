import { Injectable, Logger, OnApplicationShutdown } from '@nestjs/common';
import { Pool, PoolClient } from 'pg';

@Injectable()
export class DbService implements OnApplicationShutdown {
  private readonly log = new Logger(DbService.name);
  readonly pool = new Pool({
    connectionString: process.env.DATABASE_URL ?? 'postgres://ledger:ledger@localhost:5432/ledger',
    max: Number(process.env.PG_POOL_MAX ?? 20),
    // A request that cannot get a connection in time fails instead of waiting forever.
    connectionTimeoutMillis: Number(process.env.PG_POOL_CONNECTION_TIMEOUT_MS ?? 10_000),
  });

  constructor() {
    // An idle connection that dies (database restart, network drop) emits 'error' on the pool.
    // Without a listener Node treats that as an uncaught exception and the process exits.
    this.pool.on('error', (err) => this.log.warn(`idle database connection lost: ${err.message}`));
  }

  query(text: string, params?: unknown[]) {
    return this.pool.query(text, params);
  }

  /** Runs fn inside BEGIN/COMMIT; any thrown error rolls everything back. */
  async tx<T>(fn: (client: PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    let broken = false;
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      try {
        await client.query('ROLLBACK');
      } catch {
        broken = true; // the connection itself is gone; do not put it back into the pool
      }
      throw err;
    } finally {
      client.release(broken);
    }
  }

  /**
   * The pool is closed in the LAST shutdown phase (onApplicationShutdown), after the HTTP
   * server stopped and finished its in-flight requests and after the workers stopped.
   * Closing it earlier (onModuleDestroy) breaks requests that are still running, and a query
   * that is queued for a connection at that moment would never return.
   */
  onApplicationShutdown() {
    return this.close();
  }

  async close() {
    await this.pool.end();
  }
}
