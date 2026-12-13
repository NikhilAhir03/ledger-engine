/**
 * Verifies the monitoring stack end to end:  npm run observability-check
 * Needs the API running and:  docker compose --profile observability up -d --wait
 *
 *  - /metrics exposes the application metrics
 *  - Prometheus scrapes the API
 *  - every query of the Grafana dashboard is valid and returns data
 *  - Grafana has the dashboard and can query Prometheus
 */
import 'dotenv/config';
import { readFileSync } from 'fs';
import { join } from 'path';

const API = process.env.BASE_URL ?? `http://127.0.0.1:${process.env.PORT ?? 3000}`;
const PROM = process.env.PROMETHEUS_URL ?? 'http://localhost:9090';
const GRAFANA = process.env.GRAFANA_URL ?? 'http://localhost:3001';

let failures = 0;
function check(name: string, ok: boolean, detail?: unknown) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${ok ? '' : '  ' + JSON.stringify(detail)}`);
  if (!ok) failures++;
}

async function promQuery(expr: string) {
  const res = await fetch(`${PROM}/api/v1/query?query=${encodeURIComponent(expr)}`);
  const body: any = await res.json().catch(() => ({}));
  return { ok: res.ok && body.status === 'success', series: body.data?.result?.length ?? 0, error: body.error };
}

async function eventually<T>(fn: () => Promise<T>, good: (v: T) => boolean, timeoutMs = 60_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let last = await fn();
  while (!good(last) && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 2000));
    last = await fn();
  }
  return last;
}

async function main() {
  const metrics = await (await fetch(`${API}/metrics`)).text();
  for (const name of [
    'http_request_duration_seconds_bucket', 'ledger_transfers_total', 'payouts_finalized_total',
    'outbox_unpublished_events', 'pg_pool_connections', 'nodejs_eventloop_lag_p99_seconds',
  ]) {
    check(`/metrics exposes ${name}`, metrics.includes(`\n${name}`), undefined);
  }

  const up = await eventually(() => promQuery('up{job="ledger-engine"} == 1'), (r) => r.series === 1);
  check('Prometheus scrapes the API (up == 1)', up.series === 1, up);

  const dashboard = JSON.parse(readFileSync(join(__dirname, '..', 'ops', 'grafana', 'dashboards', 'ledger-engine.json'), 'utf8'));
  for (const panel of dashboard.panels) {
    for (const target of panel.targets) {
      const expr = String(target.expr).replaceAll('$__rate_interval', '1m');
      const r = await eventually(() => promQuery(expr), (v) => v.ok && v.series > 0);
      check(`dashboard panel "${panel.title}" returns data`, r.ok && r.series > 0, { expr, ...r });
    }
  }

  const found = await eventually(
    () => fetch(`${GRAFANA}/api/dashboards/uid/${dashboard.uid}`).then(async (r) => ({ status: r.status, body: (await r.json().catch(() => ({}))) as any })),
    (r) => r.status === 200,
  );
  check('Grafana has the provisioned dashboard', found.status === 200 && found.body.dashboard?.title === dashboard.title, found.status);

  const viaGrafana = await fetch(`${GRAFANA}/api/ds/query`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      from: 'now-5m',
      to: 'now',
      queries: [{ refId: 'A', datasource: { type: 'prometheus', uid: 'prometheus' }, expr: 'up{job="ledger-engine"}', instant: true, intervalMs: 1000, maxDataPoints: 100 }],
    }),
  });
  const viaBody: any = await viaGrafana.json().catch(() => ({}));
  check('Grafana can query Prometheus', viaGrafana.status === 200 && (viaBody.results?.A?.frames?.length ?? 0) > 0, { status: viaGrafana.status, viaBody });

  console.log(failures === 0 ? '\nALL PASSED' : `\n${failures} FAILED`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
