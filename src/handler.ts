import type { SQSBatchResponse, SQSEvent, SQSRecord } from 'aws-lambda';
import { ledgerEntryFor, paymentFor, STATUS_FOR, type WebhookEvent } from './events.js';
import { verify } from './signature.js';
import type { Store } from './store.js';

// SQS message body as forwarded by the HTTP ingress: the raw webhook body and its signature header.
export interface Envelope {
  signature: string;
  body: string;
}

export type Parsed = { ok: true; event: WebhookEvent } | { ok: false; reason: string };

export function parseRecord(record: SQSRecord, secret: string): Parsed {
  try {
    const { signature, body } = JSON.parse(record.body) as Envelope;
    const receivedAt = Math.floor(Number(record.attributes.SentTimestamp) / 1000);
    const verdict = verify(secret, String(signature), String(body), receivedAt);
    if (!verdict.ok) return verdict;
    const event = JSON.parse(body) as WebhookEvent;
    if (!(event.type in STATUS_FOR)) return { ok: false, reason: `unhandled type ${event.type}` };
    return { ok: true, event };
  } catch {
    return { ok: false, reason: 'malformed' };
  }
}

export interface HandlerOptions {
  store: Store;
  secret: string;
  now?: () => number; // epoch seconds
  // Longer than the Lambda timeout (so a live attempt is not overlapped) and shorter than the
  // queue visibility timeout (so a retried message finds the claim expired).
  inProgressTtlSec?: number;
  log?: (message: string) => void;
}

// Lambda handler for an SQS event source mapping with FunctionResponseTypes ["ReportBatchItemFailures"].
export function createHandler(options: HandlerOptions) {
  const { store, secret, now = () => Math.floor(Date.now() / 1000), inProgressTtlSec = 120, log = console.warn } = options;

  async function processRecord(record: SQSRecord): Promise<void> {
    const parsed = parseRecord(record, secret);
    if (!parsed.ok) {
      // Retrying cannot fix a bad signature or a stale request, so it is acknowledged and logged.
      log(`rejected ${record.messageId}: ${parsed.reason}`);
      return;
    }
    const { event } = parsed;

    const claim = await store.claim(event.id, now(), inProgressTtlSec);
    if (claim === 'completed') return;
    if (claim === 'in-progress') throw new Error(`event ${event.id} is in progress`);

    // Both writes are conditional, so re-running them after a crash or an expired claim is safe.
    // The claim is not released on error: a crashed process could not release it either.
    const entry = ledgerEntryFor(event);
    if (entry) await store.addLedgerEntry(entry);
    await store.savePayment(paymentFor(event));
    await store.complete(event.id, now());
  }

  return async (event: SQSEvent): Promise<SQSBatchResponse> => {
    const batchItemFailures: SQSBatchResponse['batchItemFailures'] = [];
    for (const record of event.Records) {
      try {
        await processRecord(record);
      } catch (err) {
        log(`will retry ${record.messageId}: ${(err as Error).message}`);
        batchItemFailures.push({ itemIdentifier: record.messageId });
      }
    }
    return { batchItemFailures };
  };
}
