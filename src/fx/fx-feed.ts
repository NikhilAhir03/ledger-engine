import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { DbService } from '../db/db.service';
import { fxFeedFailuresTotal, fxFeedLastSuccess } from '../observability/metrics';

/**
 * Public reference rates from Frankfurter (European Central Bank data, no API key).
 * These are daily reference rates, not live market quotes.
 */
export const FRANKFURTER_URL = 'https://api.frankfurter.dev/v1/latest?base={base}&symbols={quotes}';

/** A JS number as a plain decimal string (never "1e-7"), for exact arithmetic in the database. */
function toDecimal(n: number) {
  return n.toFixed(12).replace(/\.?0+$/, '');
}

/**
 * Fetches how many units of each quote currency one unit of `base` buys.
 * Expects the Frankfurter shape: { "base": "USD", "date": "...", "rates": { "INR": 83.1, "EUR": 0.92 } }.
 * Anything that is not a finite positive number is left out; a response without usable rates throws.
 */
export async function fetchRates(urlTemplate: string, base: string, quotes: string[], timeoutMs = 10_000): Promise<Record<string, string>> {
  const url = urlTemplate.replace('{base}', base).replace('{quotes}', quotes.join(','));
  const res = await fetch(url, { signal: AbortSignal.timeout(timeoutMs), headers: { accept: 'application/json' } });
  if (!res.ok) throw new Error(`rate feed answered ${res.status}`);
  const body = (await res.json()) as { base?: unknown; rates?: unknown };
  if (typeof body.base === 'string' && body.base.toUpperCase() !== base) {
    throw new Error(`rate feed answered for ${body.base}, not ${base}`);
  }
  if (typeof body.rates !== 'object' || body.rates === null) throw new Error('rate feed response has no "rates" object');
  const rates: Record<string, string> = {};
  for (const quote of quotes) {
    const value = (body.rates as Record<string, unknown>)[quote];
    if (typeof value === 'number' && Number.isFinite(value) && value > 0) rates[quote] = toDecimal(value);
  }
  if (Object.keys(rates).length === 0) throw new Error('rate feed response contains none of the requested currencies');
  return rates;
}

/**
 * Keeps fx_rates up to date from the feed. Off unless FX_FEED_URL is set
 * ("frankfurter" selects the public Frankfurter API; any URL with {base} and {quotes} works).
 *
 *  - FX_FEED_CURRENCIES   currencies to keep rates between (default INR,USD,EUR)
 *  - FX_FEED_SPREAD_BPS   margin taken off every rate, in basis points (default 0)
 *  - FX_FEED_INTERVAL_MS  refresh interval (default one hour)
 *
 * A rate an admin set by hand is never overwritten. If the feed fails, the old rates stay;
 * FxService refuses feed rates older than FX_RATE_MAX_AGE_HOURS, so a dead feed cannot make
 * the system convert at last week's price.
 */
@Injectable()
export class FxFeedService implements OnModuleInit, OnModuleDestroy {
  private readonly log = new Logger(FxFeedService.name);
  private readonly configured = process.env.FX_FEED_URL ?? '';
  readonly url = this.configured === 'frankfurter' ? FRANKFURTER_URL : this.configured;
  private readonly currencies = (process.env.FX_FEED_CURRENCIES ?? 'INR,USD,EUR')
    .split(',').map((c) => c.trim().toUpperCase()).filter((c) => /^[A-Z]{3}$/.test(c));
  private readonly spreadBps = Number(process.env.FX_FEED_SPREAD_BPS ?? 0);
  private timer?: NodeJS.Timeout;
  private inFlight: Promise<unknown> = Promise.resolve();

  constructor(private readonly db: DbService) {}

  get enabled() {
    return this.url !== '';
  }

  onModuleInit() {
    if (!this.enabled) return;
    const everyMs = Number(process.env.FX_FEED_INTERVAL_MS ?? 3_600_000);
    this.log.log(`exchange-rate feed on for ${this.currencies.join(', ')} (spread ${this.spreadBps} bps)`);
    const run = () => {
      this.inFlight = this.refresh().catch((err) => this.log.error(`rate refresh failed: ${(err as Error).message}`));
    };
    run(); // do not block startup on the feed
    this.timer = setInterval(run, everyMs);
  }

  async onModuleDestroy() {
    if (this.timer) clearInterval(this.timer);
    await this.inFlight;
  }

  /** Fetches every base currency once. Returns what was written and which bases failed. */
  async refresh(): Promise<{ updated: number; keptManual: number; failed: string[] }> {
    const summary = { updated: 0, keptManual: 0, failed: [] as string[] };
    for (const base of this.currencies) {
      const quotes = this.currencies.filter((c) => c !== base);
      if (quotes.length === 0) continue;
      try {
        const rates = await fetchRates(this.url, base, quotes);
        for (const [quote, rate] of Object.entries(rates)) {
          const { rowCount } = await this.db.query(
            `INSERT INTO fx_rates AS r (base, quote, rate, source)
             VALUES ($1, $2, $3::numeric * (1 - $4::numeric / 10000), 'feed')
             ON CONFLICT (base, quote) DO UPDATE SET rate = EXCLUDED.rate, updated_at = now()
             WHERE r.source = 'feed'`,
            [base, quote, rate, this.spreadBps],
          );
          if (rowCount) summary.updated++;
          else summary.keptManual++;
        }
      } catch (err) {
        summary.failed.push(base);
        fxFeedFailuresTotal.inc();
        this.log.warn(`rate feed failed for ${base}: ${(err as Error).message}; keeping the previous rates`);
      }
    }
    if (summary.failed.length === 0) fxFeedLastSuccess.setToCurrentTime();
    return summary;
  }
}
