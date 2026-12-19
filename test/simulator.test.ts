import assert from 'node:assert/strict';
import { test } from 'node:test';
import { compare, simulate, generateStream, describeStream } from '../src/simulator.js';

const clean = { duplicateLedgerEntries: 0, paidToPending: 0, droppedEvents: 0, deadLettered: 0 };

test('default seed 42: naive handler shows duplicates and regressions, idempotent shows none', async () => {
  const { stream, results } = await compare(42);
  const [naive, idempotent] = results;
  const { deliveries, http500, timeouts } = describeStream(stream);
  assert.deepEqual({ deliveries, http500, timeouts }, { deliveries: 126, http500: 4, timeouts: 4 });
  assert.deepEqual(naive, { handler: 'naive', duplicateLedgerEntries: 20, paidToPending: 10, droppedEvents: 1, deadLettered: 0 });
  assert.deepEqual(idempotent, { handler: 'idempotent', ...clean });
});

test('the same seed gives the same stream and the same results', async () => {
  assert.deepEqual(await compare(7), await compare(7));
});

test('the idempotent handler stays clean on 25 other seeds', async () => {
  for (let seed = 1; seed <= 25; seed++) {
    assert.deepEqual(await simulate('idempotent', generateStream(seed)), { handler: 'idempotent', ...clean }, `seed ${seed}`);
  }
});
