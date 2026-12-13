/**
 * Calls the real public rate feed once with the same code the API uses:  npm run fx-feed-live-check
 * Needs internet access. No API key and no account are involved.
 */
import { FRANKFURTER_URL, fetchRates } from '../src/fx/fx-feed';

async function main() {
  const rates = await fetchRates(FRANKFURTER_URL, 'USD', ['INR', 'EUR', 'JPY']);
  console.log('1 USD =', rates);
  const inr = Number(rates.INR);
  const eur = Number(rates.EUR);
  const jpy = Number(rates.JPY);
  // Wide sanity bounds: this checks the response format, not the market.
  const ok = inr > 30 && inr < 300 && eur > 0.3 && eur < 3 && jpy > 30 && jpy < 1000;
  console.log(ok ? 'PASS  the public feed answers in the expected format with plausible rates' : 'FAIL  unexpected values');
  process.exit(ok ? 0 : 1);
}

main().catch((err) => {
  console.error(`FAIL  ${(err as Error).message}`);
  process.exit(1);
});
