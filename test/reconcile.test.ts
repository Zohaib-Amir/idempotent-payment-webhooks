import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { localRows, parseSettlementCsv, reconcile } from '../src/reconcile.js';

const read = (path: string) => readFileSync(new URL(`../${path}`, import.meta.url), 'utf8');

test('the sample settlement CSV says it is sample data', () => {
  assert.match(read('sample/settlement.csv').split('\n')[0], /^# SAMPLE DATA/);
});

test('flags rows missing locally, with a different amount or a different status', () => {
  const settlement = parseSettlementCsv(read('sample/settlement.csv'));
  const local = localRows(JSON.parse(read('sample/local-ledger.json')));
  assert.deepEqual(
    reconcile(local, settlement).map((m) => `${m.paymentId}: ${m.issue}`),
    [
      'sample_pay_003: amount differs',
      'sample_pay_004: status differs',
      'sample_pay_006: missing locally',
      'sample_pay_007: missing in settlement',
    ],
  );
});

test('reports nothing when both sides agree', () => {
  const rows = [{ paymentId: 'p1', status: 'paid', amount: 100 }];
  assert.deepEqual(reconcile(rows, [...rows]), []);
});
