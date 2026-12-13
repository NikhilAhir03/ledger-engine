/**
 * Tests currency conversion against a running server (admin key or open API):  npm run fx-test
 */
import 'reflect-metadata';
import { randomUUID } from 'crypto';
import { DbService } from '../src/db/db.service';
import { call, get } from './lib/api';

let failures = 0;
function check(name: string, ok: boolean, detail?: unknown) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${ok ? '' : '  ' + JSON.stringify(detail)}`);
  if (!ok) failures++;
}

async function main() {
  const db = new DbService();
  const system = async (kind: string, currency: string) => (await get(`/system-accounts/${kind}/${currency}`)).id as string;
  const balance = async (id: string) => (await get(`/accounts/${id}`)).balance as string;
  const account = async (name: string, currency: string) => (await call('POST', '/accounts', { name, currency })).body;
  const deposit = async (to: string, currency: string, amount: number) =>
    call('POST', '/transfers', { fromAccountId: await system('world', currency), toAccountId: to, amount, currency }, randomUUID());

  // 1 INR = 0.012 USD, 1 USD = 83 INR (each direction has its own rate, like a real spread), 1 INR = 1.8 JPY
  const r1 = await call('PUT', '/fx-rates/INR/USD', { rate: '0.012' });
  await call('PUT', '/fx-rates/USD/INR', { rate: '83' });
  await call('PUT', '/fx-rates/INR/JPY', { rate: '1.8' });
  check('rates can be set', r1.status === 200 && Number(r1.body.rate) === 0.012, r1);

  const inr = await account('fx-inr', 'INR');
  const usd = await account('fx-usd', 'USD');
  const jpy = await account('fx-jpy', 'JPY');
  const eur = await account('fx-eur', 'EUR');
  await deposit(inr.id, 'INR', 1_000_000); // Rs 10,000.00
  await deposit(usd.id, 'USD', 100_000);   // $1,000.00
  const fxInr = await system('fx', 'INR');
  const fxUsd = await system('fx', 'USD');
  const [fxInrBefore, fxUsdBefore] = [BigInt(await balance(fxInr)), BigInt(await balance(fxUsd))];

  // Rs 500.00 -> $6.00
  const key = randomUUID();
  const conv = await call('POST', '/fx-transfers', { fromAccountId: inr.id, toAccountId: usd.id, amount: 50_000 }, key);
  check('Rs 500.00 converts to $6.00', conv.status === 201 && conv.body.sourceAmount === '50000' && conv.body.targetAmount === '600' && conv.body.targetCurrency === 'USD', conv);
  check('sender debited in INR, receiver credited in USD', (await balance(inr.id)) === '950000' && (await balance(usd.id)) === '100600');
  check('fx positions moved by exactly the same amounts',
    BigInt(await balance(fxInr)) - fxInrBefore === 50_000n && BigInt(await balance(fxUsd)) - fxUsdBefore === -600n);

  const replay = await call('POST', '/fx-transfers', { fromAccountId: inr.id, toAccountId: usd.id, amount: 50_000 }, key);
  check('retry with the same Idempotency-Key is replayed, not converted twice',
    replay.body.replayed === true && replay.body.debitTransactionId === conv.body.debitTransactionId && (await balance(inr.id)) === '950000', replay);

  // Rounding: Rs 0.99 x 0.012 = $0.01188 -> 1 cent (rounded down, never up)
  const dust = await call('POST', '/fx-transfers', { fromAccountId: inr.id, toAccountId: usd.id, amount: 99 }, randomUUID());
  check('conversion rounds down to a whole cent', dust.status === 201 && dust.body.targetAmount === '1', dust);
  const tiny = await call('POST', '/fx-transfers', { fromAccountId: inr.id, toAccountId: usd.id, amount: 50 }, randomUUID());
  check('an amount worth less than one cent is rejected (422)', tiny.status === 422, tiny);

  // Currencies with a different number of minor-unit digits: Rs 100.00 -> 180 yen (yen has no decimals)
  const yen = await call('POST', '/fx-transfers', { fromAccountId: inr.id, toAccountId: jpy.id, amount: 10_000 }, randomUUID());
  check('Rs 100.00 converts to 180 yen (minor units differ)', yen.status === 201 && yen.body.targetAmount === '180' && (await balance(jpy.id)) === '180', yen);

  const noRate = await call('POST', '/fx-transfers', { fromAccountId: usd.id, toAccountId: eur.id, amount: 100 }, randomUUID());
  check('no exchange rate for the pair -> 422', noRate.status === 422, noRate);
  const same = await call('POST', '/fx-transfers', { fromAccountId: inr.id, toAccountId: inr.id, amount: 100 }, randomUUID());
  check('same currency is refused by /fx-transfers (422)', same.status === 422, same);
  const mixed = await call('POST', '/transfers', { fromAccountId: inr.id, toAccountId: usd.id, amount: 100, currency: 'INR' }, randomUUID());
  check('a plain transfer between different currencies is still refused (422)', mixed.status === 422, mixed);
  const overdraw = await call('POST', '/fx-transfers', { fromAccountId: jpy.id, toAccountId: inr.id, amount: 100 }, randomUUID());
  check('conversion without a rate or funds does not move money', overdraw.status === 422 && (await balance(jpy.id)) === '180', overdraw);

  // Opposite conversions at the same time must not deadlock on the fx accounts.
  const before = { inr: BigInt(await balance(inr.id)), usd: BigInt(await balance(usd.id)) };
  const burst = await Promise.all([
    ...Array.from({ length: 20 }, () => call('POST', '/fx-transfers', { fromAccountId: inr.id, toAccountId: usd.id, amount: 10_000 }, randomUUID())),
    ...Array.from({ length: 20 }, () => call('POST', '/fx-transfers', { fromAccountId: usd.id, toAccountId: inr.id, amount: 100 }, randomUUID())),
  ]);
  check('40 concurrent conversions in both directions all succeed', burst.every((r) => r.status === 201), burst.map((r) => r.status));
  // 20 x (Rs 100 -> $1.20) and 20 x ($1.00 -> Rs 83.00)
  check('balances after the burst are exact',
    BigInt(await balance(inr.id)) - before.inr === BigInt(20 * 8_300 - 20 * 10_000) &&
    BigInt(await balance(usd.id)) - before.usd === BigInt(20 * 120 - 20 * 100));

  // A payout in a currency other than INR uses that currency's clearing and world accounts.
  const payout = (await call('POST', '/payouts', { accountId: usd.id, amount: 500, currency: 'USD', destination: 'iban:US-TEST' }, randomUUID())).body;
  let status = '';
  for (let i = 0; i < 150 && status !== 'SETTLED'; i++) {
    await new Promise((r) => setTimeout(r, 200));
    status = (await get(`/payouts/${payout.id}`)).status;
  }
  check('a USD payout settles through the USD system accounts', status === 'SETTLED' && (await balance(await system('payouts-clearing', 'USD'))) === '0', status);

  // The fundamental invariant, per currency.
  const { rows } = await db.query(
    `SELECT a.currency, sum(e.amount)::text AS total FROM entries e JOIN accounts a ON a.id = e.account_id GROUP BY a.currency`);
  check('entries sum to zero in every currency', rows.length >= 3 && rows.every((r) => r.total === '0'), rows);
  check('no transaction mixes currencies', (await db.query(
    `SELECT count(*)::int AS n FROM (
       SELECT e.transaction_id FROM entries e JOIN accounts a ON a.id = e.account_id
        GROUP BY e.transaction_id HAVING count(DISTINCT a.currency) > 1) t`)).rows[0].n === 0);

  await db.onModuleDestroy();
  console.log(failures === 0 ? '\nALL PASSED' : `\n${failures} FAILED`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
