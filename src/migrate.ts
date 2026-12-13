import 'dotenv/config';
import { readdirSync, readFileSync } from 'fs';
import { join } from 'path';
import { Client } from 'pg';

// Minimal migration runner: applies db/migrations/*.sql in order, once each.
// Lives in src/ so the production image can run it as `node dist/migrate.js`.
/** Connects, waiting up to a minute for a database that is still starting (containers, Kubernetes). */
async function connect(): Promise<Client> {
  const connectionString = process.env.DATABASE_URL ?? 'postgres://ledger:ledger@localhost:5432/ledger';
  for (let attempt = 1; ; attempt++) {
    const client = new Client({ connectionString });
    try {
      await client.connect();
      return client;
    } catch (err) {
      await client.end().catch(() => undefined);
      if (attempt >= 30) throw err;
      console.log(`database not ready (${(err as Error).message}), retrying in 2s`);
      await new Promise((r) => setTimeout(r, 2000));
    }
  }
}

async function main() {
  const client = await connect();
  // Only one migrator at a time, even if several instances start together. Released on disconnect.
  await client.query('SELECT pg_advisory_lock(7234001)');
  await client.query(`CREATE TABLE IF NOT EXISTS schema_migrations (name TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`);

  const dir = join(__dirname, '..', 'db', 'migrations');
  for (const file of readdirSync(dir).filter((f) => f.endsWith('.sql')).sort()) {
    const done = await client.query('SELECT 1 FROM schema_migrations WHERE name = $1', [file]);
    if (done.rowCount) continue;
    console.log(`applying ${file}`);
    await client.query('BEGIN');
    try {
      await client.query(readFileSync(join(dir, file), 'utf8'));
      await client.query('INSERT INTO schema_migrations(name) VALUES ($1)', [file]);
      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    }
  }
  await client.end();
  console.log('migrations up to date');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
