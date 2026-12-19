import { createHash } from 'node:crypto';
import type { SQSBatchResponse, SQSEvent, SQSRecord } from 'aws-lambda';
import { ledgerEntryFor, RANK, STATUS_FOR, type EventType, type LedgerEntry, type Payment, type WebhookEvent } from './events.js';
import { createHandler } from './handler.js';
import { createNaiveHandler, NaiveDb } from './naive.js';
import { sign } from './signature.js';
import { MemoryStore, type PaymentsDb, type Store } from './store.js';

// Everything here is simulated: ids, amounts, timings, failures and the signing secret.
export const SIM_SECRET = 'simulated-secret-not-a-real-key';
const START = 1_767_225_600; // 2026-01-01T00:00:00Z, origin of the simulated clock
const FAULTS_PER_KIND = 4;

// Visibility timeout is 6x an assumed 30 s function timeout, maxReceiveCount is 5, and the
// in-progress claim expiry sits between the function timeout and the visibility timeout.
export const QUEUE = { batchSize: 5, visibilityTimeoutSec: 180, maxReceives: 5, inProgressTtlSec: 120 };

export type Fault = 'http-500' | 'timeout';
export type HandlerKind = 'naive' | 'idempotent';
export type Delivery = { messageId: string; event: WebhookEvent; sentAt: number };

export interface Stream {
  seed: number;
  events: WebhookEvent[];
  deliveries: Delivery[];
  faults: Map<string, Fault>; // by event id, applied to the first ledger write of that event
}

export interface SimResult {
  handler: HandlerKind;
  duplicateLedgerEntries: number;
  paidToPending: number;
  droppedEvents: number;
  deadLettered: number;
}

// mulberry32: a small seeded PRNG, so one seed always gives the same stream.
export function seededRandom(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = Math.imul(a ^ (a >>> 15), a | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const pad = (n: number, width: number) => String(n).padStart(width, '0');

export function generateStream(seed: number, payments = 40): Stream {
  const random = seededRandom(seed);
  const events: WebhookEvent[] = [];
  for (let p = 1; p <= payments; p++) {
    const paymentId = `sim_pay_${pad(p, 3)}`;
    const amount = 500 + Math.floor(random() * 9500);
    const types: EventType[] = ['payment.created', 'payment.succeeded'];
    if (random() < 0.2) types.push('payment.refunded');
    types.forEach((type, step) => {
      events.push({ id: `sim_evt_${pad(events.length + 1, 4)}`, type, created: START + p * 4 + step * 3, data: { paymentId, amount } });
    });
  }

  // Each event is sent at least once; some are resent later, and send-time jitter reorders
  // events of the same payment.
  const deliveries: Delivery[] = [];
  for (const event of events) {
    const copies = random() < 0.25 ? 2 + Math.floor(random() * 3) : 1;
    for (let copy = 0; copy < copies; copy++) {
      const sentAt = event.created + Math.floor(random() * 6) + copy * (30 + Math.floor(random() * 90));
      deliveries.push({ messageId: `sim_msg_${pad(deliveries.length + 1, 4)}`, event, sentAt });
    }
  }
  deliveries.sort((a, b) => a.sentAt - b.sentAt);

  // A fixed number of each failure kind, on randomly chosen capture or refund events.
  const money = events.filter((e) => ledgerEntryFor(e));
  for (let i = money.length - 1; i > 0; i--) {
    const j = Math.floor(random() * (i + 1));
    [money[i], money[j]] = [money[j], money[i]];
  }
  const faults = new Map<string, Fault>();
  money.slice(0, FAULTS_PER_KIND).forEach((e) => faults.set(e.id, 'http-500'));
  money.slice(FAULTS_PER_KIND, 2 * FAULTS_PER_KIND).forEach((e) => faults.set(e.id, 'timeout'));
  return { seed, events, deliveries, faults };
}

// The SQS record an HTTP ingress would enqueue for one webhook delivery.
export function sqsRecord(messageId: string, event: WebhookEvent, sentAt: number, { signedAt = sentAt, secret = SIM_SECRET, receiveCount = 1 } = {}): SQSRecord {
  const raw = JSON.stringify(event);
  const body = JSON.stringify({ signature: sign(secret, signedAt, raw), body: raw });
  const sentMs = String(sentAt * 1000);
  return {
    messageId,
    receiptHandle: `simulated-${messageId}-${receiveCount}`,
    body,
    attributes: { ApproximateReceiveCount: String(receiveCount), SentTimestamp: sentMs, SenderId: 'simulated', ApproximateFirstReceiveTimestamp: sentMs },
    messageAttributes: {},
    md5OfBody: createHash('md5').update(body).digest('hex'),
    eventSource: 'aws:sqs',
    eventSourceARN: 'arn:aws:sqs:eu-west-2:000000000000:simulated-webhooks',
    awsRegion: 'eu-west-2',
  };
}

type Run = { kill: () => void; paidToPending: number };

// Wraps the handler's database to inject the stream's faults and to count paid -> pending moves.
// A timeout lets the write land, then hangs the invocation until the simulated Lambda kills it.
function instrument<T extends PaymentsDb>(db: T, faults: Map<string, Fault>, run: Run): T {
  return new Proxy(db, {
    get(target, prop) {
      if (prop === 'addLedgerEntry') {
        return async (entry: LedgerEntry) => {
          const fault = faults.get(entry.eventId);
          faults.delete(entry.eventId);
          if (fault === 'http-500') throw new Error('simulated HTTP 500 from the ledger service');
          const written = await target.addLedgerEntry(entry);
          if (fault === 'timeout') {
            run.kill();
            return new Promise(() => {});
          }
          return written;
        };
      }
      if (prop === 'savePayment') {
        return async (payment: Payment) => {
          const before = (await target.getPayment(payment.paymentId))?.status;
          const saved = await target.savePayment(payment);
          if (saved && before === 'paid' && payment.status === 'pending') run.paidToPending++;
          return saved;
        };
      }
      const value = Reflect.get(target, prop);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

// Runs the stream through one handler behind a simulated SQS queue with partial batch responses.
export async function simulate(kind: HandlerKind, stream: Stream): Promise<SimResult> {
  let clock = stream.deliveries[0]?.sentAt ?? START;
  const run: Run = { kill: () => {}, paidToPending: 0 };
  const faults = new Map(stream.faults);
  const quiet = () => {};
  let db: PaymentsDb;
  let handler: (event: SQSEvent) => Promise<SQSBatchResponse>;
  if (kind === 'naive') {
    db = instrument(new NaiveDb(), faults, run);
    handler = createNaiveHandler({ db, secret: SIM_SECRET, log: quiet });
  } else {
    const store = instrument<Store>(new MemoryStore(), faults, run);
    db = store;
    handler = createHandler({ store, secret: SIM_SECRET, now: () => clock, inProgressTtlSec: QUEUE.inProgressTtlSec, log: quiet });
  }

  const queue = stream.deliveries.map((d) => ({ ...d, visibleAt: d.sentAt, receives: 0 }));
  let deadLettered = 0;
  while (queue.length > 0) {
    const batch = queue.filter((m) => m.visibleAt <= clock).slice(0, QUEUE.batchSize);
    if (batch.length === 0) {
      clock = Math.min(...queue.map((m) => m.visibleAt));
      continue;
    }
    for (const m of batch) m.receives++;
    const killed = new Promise<'failed'>((resolve) => (run.kill = () => resolve('failed')));
    const event = { Records: batch.map((m) => sqsRecord(m.messageId, m.event, m.sentAt, { receiveCount: m.receives })) };
    const result = await Promise.race([handler(event).catch(() => 'failed' as const), killed]);
    // A thrown error or a killed invocation fails the whole batch.
    const failed = new Set(result === 'failed' ? batch.map((m) => m.messageId) : result.batchItemFailures.map((f) => f.itemIdentifier));
    for (const m of batch) {
      if (failed.has(m.messageId) && m.receives < QUEUE.maxReceives) {
        m.visibleAt = clock + QUEUE.visibilityTimeoutSec;
        continue;
      }
      if (failed.has(m.messageId)) deadLettered++;
      queue.splice(queue.indexOf(m), 1);
    }
    clock += 2;
  }

  let duplicateLedgerEntries = 0;
  const recorded = new Set<string>();
  for (const paymentId of new Set(stream.events.map((e) => e.data.paymentId))) {
    const ids = (await db.ledgerFor(paymentId)).map((e) => e.eventId);
    duplicateLedgerEntries += ids.length - new Set(ids).size;
    ids.forEach((id) => recorded.add(id));
  }
  const droppedEvents = stream.events.filter((e) => ledgerEntryFor(e) && !recorded.has(e.id)).length;
  return { handler: kind, duplicateLedgerEntries, paidToPending: run.paidToPending, droppedEvents, deadLettered };
}

export async function compare(seed: number): Promise<{ stream: Stream; results: SimResult[] }> {
  const stream = generateStream(seed);
  return { stream, results: [await simulate('naive', stream), await simulate('idempotent', stream)] };
}

export function describeStream({ events, deliveries, faults }: Stream) {
  // A delivery is late if a later-stage event of the same payment was delivered before it.
  const highest = new Map<string, number>();
  let late = 0;
  for (const { event } of deliveries) {
    const rank = RANK[STATUS_FOR[event.type]];
    if (rank < (highest.get(event.data.paymentId) ?? 0)) late++;
    else highest.set(event.data.paymentId, rank);
  }
  const count = (kind: Fault) => [...faults.values()].filter((f) => f === kind).length;
  return { payments: highest.size, events: events.length, deliveries: deliveries.length, duplicates: deliveries.length - events.length, late, http500: count('http-500'), timeouts: count('timeout') };
}
