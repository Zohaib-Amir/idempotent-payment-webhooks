import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { SQSRecord } from 'aws-lambda';
import type { EventType, LedgerEntry, WebhookEvent } from '../src/events.js';
import { createHandler } from '../src/handler.js';
import { createNaiveHandler, NaiveDb } from '../src/naive.js';
import { SIM_SECRET, sqsRecord } from '../src/simulator.js';
import { MemoryStore } from '../src/store.js';

const T0 = 1_767_225_600;

function event(id: string, type: EventType, paymentId = 'pay_1', amount = 2500): WebhookEvent {
  return { id, type, created: T0, data: { paymentId, amount } };
}

function setup(store = new MemoryStore()) {
  const clock = { now: T0 };
  const logs: string[] = [];
  const handler = createHandler({
    store,
    secret: SIM_SECRET,
    now: () => clock.now,
    inProgressTtlSec: 120,
    log: (message) => logs.push(message),
  });
  const send = (...records: SQSRecord[]) => handler({ Records: records });
  return { store, clock, logs, send };
}

// Makes addLedgerEntry throw for chosen calls, standing in for a crash or a failing dependency.
function failLedgerWrites(store: MemoryStore, shouldFail: (entry: LedgerEntry, call: number) => boolean) {
  const original = store.addLedgerEntry.bind(store);
  let call = 0;
  store.addLedgerEntry = async (entry) => {
    if (shouldFail(entry, ++call)) throw new Error('simulated failure');
    return original(entry);
  };
}

test('five deliveries of one event give one ledger entry', async () => {
  const { store, send } = setup();
  const succeeded = event('evt_1', 'payment.succeeded');
  await send(sqsRecord('m1', succeeded, T0), sqsRecord('m2', succeeded, T0));
  for (const id of ['m3', 'm4', 'm5']) await send(sqsRecord(id, succeeded, T0 + 30));

  assert.deepEqual(await store.ledgerFor('pay_1'), [{ eventId: 'evt_1', paymentId: 'pay_1', amount: 2500 }]);
  assert.equal((await store.getPayment('pay_1'))?.status, 'paid');
});

test('for comparison, the naive handler records the same five deliveries five times', async () => {
  const db = new NaiveDb();
  const handler = createNaiveHandler({ db, secret: SIM_SECRET });
  const succeeded = event('evt_1', 'payment.succeeded');
  for (const id of ['m1', 'm2', 'm3', 'm4', 'm5']) await handler({ Records: [sqsRecord(id, succeeded, T0)] });
  assert.equal((await db.ledgerFor('pay_1')).length, 5);
});

test("'succeeded' arriving before 'created' still ends paid", async () => {
  const { store, send } = setup();
  await send(sqsRecord('m1', event('evt_2', 'payment.succeeded'), T0));
  await send(sqsRecord('m2', event('evt_1', 'payment.created'), T0 + 1));
  assert.equal((await store.getPayment('pay_1'))?.status, 'paid');
});

test('a refund arriving before its capture ends refunded with both ledger entries', async () => {
  const { store, send } = setup();
  await send(sqsRecord('m1', event('evt_3', 'payment.refunded'), T0));
  await send(sqsRecord('m2', event('evt_2', 'payment.succeeded'), T0 + 1));
  assert.equal((await store.getPayment('pay_1'))?.status, 'refunded');
  assert.deepEqual((await store.ledgerFor('pay_1')).map((e) => e.amount).sort(), [-2500, 2500]);
});

test('a crash between the dedupe write and the ledger write is retried after the claim expires', async () => {
  const store = new MemoryStore();
  failLedgerWrites(store, (_, call) => call === 1);
  const { clock, send } = setup(store);
  const message = sqsRecord('m1', event('evt_1', 'payment.succeeded'), T0);

  // The handler never releases a claim on error, so this leaves the same state a killed process would.
  assert.deepEqual(await send(message), { batchItemFailures: [{ itemIdentifier: 'm1' }] });

  // Before the in-progress record expires, a retry is sent back to the queue untouched.
  clock.now = T0 + 120;
  assert.deepEqual(await send(message), { batchItemFailures: [{ itemIdentifier: 'm1' }] });
  assert.equal((await store.ledgerFor('pay_1')).length, 0);

  // After it expires, the retry takes over the claim and finishes the work.
  clock.now = T0 + 121;
  assert.deepEqual(await send(message), { batchItemFailures: [] });
  assert.equal((await store.ledgerFor('pay_1')).length, 1);
  assert.equal((await store.getPayment('pay_1'))?.status, 'paid');
  assert.equal(await store.claim('evt_1', clock.now, 120), 'completed');
});

test('bad signatures and stale timestamps are rejected without a retry', async () => {
  const { store, logs, send } = setup();
  const succeeded = event('evt_1', 'payment.succeeded');
  const response = await send(
    sqsRecord('bad-sig', succeeded, T0, { secret: 'not-the-shared-secret' }),
    sqsRecord('stale', succeeded, T0 + 600, { signedAt: T0 }),
  );

  assert.deepEqual(response, { batchItemFailures: [] });
  assert.deepEqual(logs, ['rejected bad-sig: bad-signature', 'rejected stale: stale']);
  assert.equal(await store.getPayment('pay_1'), undefined);

  // A rejected delivery must not claim the event id: the genuine delivery still applies.
  await send(sqsRecord('genuine', succeeded, T0 + 5));
  assert.equal((await store.getPayment('pay_1'))?.status, 'paid');
});

test('the SQS batch response lists only the failed message ids', async () => {
  const store = new MemoryStore();
  failLedgerWrites(store, (entry) => entry.eventId === 'evt_b');
  const { send } = setup(store);

  const response = await send(
    sqsRecord('m-a', event('evt_a', 'payment.succeeded', 'pay_a'), T0),
    sqsRecord('m-b', event('evt_b', 'payment.succeeded', 'pay_b'), T0),
    sqsRecord('m-c', event('evt_c', 'payment.succeeded', 'pay_c'), T0),
  );

  assert.deepEqual(response, { batchItemFailures: [{ itemIdentifier: 'm-b' }] });
  assert.equal((await store.getPayment('pay_a'))?.status, 'paid');
  assert.equal((await store.getPayment('pay_c'))?.status, 'paid');
});
