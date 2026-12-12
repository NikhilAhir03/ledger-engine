import 'dotenv/config';
import 'reflect-metadata';
import { DbService } from '../src/db/db.service';
import { ProjectionService } from '../src/projections/projection.service';

/** Drops the read models and rebuilds them from the event log:  npm run rebuild-read-model */
async function main() {
  const db = new DbService();
  try {
    const started = Date.now();
    const { events, applied } = await new ProjectionService(db).rebuild();
    console.log(`read models rebuilt from ${events} events (${applied} postings applied) in ${Date.now() - started}ms`);
  } finally {
    await db.onModuleDestroy();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
