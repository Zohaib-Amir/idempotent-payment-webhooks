import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import type { Payment, PaymentStatus } from '../src/events.js';
import type { Store } from '../src/store.js';

// The Store contract, run against every adapter (store.memory.test.ts, store.dynamodb.test.ts).
export function storeSuite(name: string, makeStore: () => Promise<Store>) {
  const now = 1_767_225_600;
  const payment = (status: PaymentStatus, lastEventId: string): Payment => ({
    paymentId: 'pay_1',
    status,
    amount: 2500,
    lastEventId,
  });

  describe(`store contract: ${name}`, () => {
    it('claims an event once, then reports it in progress, then completed', async () => {
      const store = await makeStore();
      assert.equal(await store.claim('evt_1', now, 60), 'claimed');
      assert.equal(await store.claim('evt_1', now + 1, 60), 'in-progress');
      await store.complete('evt_1', now + 2);
      assert.equal(await store.claim('evt_1', now + 3, 60), 'completed');
    });

    it('lets a new claim take over only once the in-progress record has expired', async () => {
      const store = await makeStore();
      await store.claim('evt_1', now, 60);
      assert.equal(await store.claim('evt_1', now + 60, 60), 'in-progress');
      assert.equal(await store.claim('evt_1', now + 61, 60), 'claimed');
      assert.equal(await store.claim('evt_1', now + 62, 60), 'in-progress');
    });

    it('never re-claims a completed event', async () => {
      const store = await makeStore();
      await store.claim('evt_1', now, 60);
      await store.complete('evt_1', now + 1);
      assert.equal(await store.claim('evt_1', now + 86_400, 60), 'completed');
    });

    it('lets exactly one of several concurrent claims win', async () => {
      const store = await makeStore();
      const results = await Promise.all(Array.from({ length: 5 }, () => store.claim('evt_1', now, 60)));
      assert.deepEqual(results.filter((r) => r === 'claimed'), ['claimed']);
    });

    it('records a ledger entry once per event id', async () => {
      const store = await makeStore();
      const entry = { eventId: 'evt_1', paymentId: 'pay_1', amount: 2500 };
      assert.equal(await store.addLedgerEntry(entry), true);
      assert.equal(await store.addLedgerEntry(entry), false);
      assert.deepEqual(await store.ledgerFor('pay_1'), [entry]);
    });

    it('moves payment status forward only', async () => {
      const store = await makeStore();
      assert.equal(await store.savePayment(payment('paid', 'evt_2')), true);
      assert.equal(await store.savePayment(payment('pending', 'evt_1')), false);
      assert.equal(await store.savePayment(payment('paid', 'evt_2')), false);
      assert.deepEqual(await store.getPayment('pay_1'), payment('paid', 'evt_2'));
      assert.equal(await store.savePayment(payment('refunded', 'evt_3')), true);
      assert.equal((await store.getPayment('pay_1'))?.status, 'refunded');
    });
  });
}
