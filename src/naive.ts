import type { SQSBatchResponse, SQSEvent } from 'aws-lambda';
import { ledgerEntryFor, paymentFor, type LedgerEntry, type Payment } from './events.js';
import { parseRecord } from './handler.js';
import type { PaymentsDb } from './store.js';

// For comparison only: a common first version. It checks signatures, but has no dedupe,
// last write wins, and errors are logged and swallowed so the batch always "succeeds".
export class NaiveDb implements PaymentsDb {
  private payments = new Map<string, Payment>();
  private ledger: LedgerEntry[] = [];

  async addLedgerEntry(entry: LedgerEntry): Promise<boolean> {
    this.ledger.push({ ...entry });
    return true;
  }

  async savePayment(payment: Payment): Promise<boolean> {
    this.payments.set(payment.paymentId, { ...payment });
    return true;
  }

  async getPayment(paymentId: string): Promise<Payment | undefined> {
    const payment = this.payments.get(paymentId);
    return payment && { ...payment };
  }

  async ledgerFor(paymentId: string): Promise<LedgerEntry[]> {
    return this.ledger.filter((e) => e.paymentId === paymentId).map((e) => ({ ...e }));
  }
}

export function createNaiveHandler({ db, secret, log = console.warn }: { db: PaymentsDb; secret: string; log?: (message: string) => void }) {
  return async (event: SQSEvent): Promise<SQSBatchResponse> => {
    for (const record of event.Records) {
      try {
        const parsed = parseRecord(record, secret);
        if (!parsed.ok) continue;
        const entry = ledgerEntryFor(parsed.event);
        if (entry) await db.addLedgerEntry(entry);
        await db.savePayment(paymentFor(parsed.event));
      } catch (err) {
        log(`failed ${record.messageId}: ${(err as Error).message}`);
      }
    }
    return { batchItemFailures: [] };
  };
}
