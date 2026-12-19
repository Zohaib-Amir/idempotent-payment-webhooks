import { RANK, type LedgerEntry, type Payment } from './events.js';

// Writes and reads both handlers need. The naive handler gets an implementation without
// conditions; the idempotent one gets a Store, where every write is conditional.
export interface PaymentsDb {
  addLedgerEntry(entry: LedgerEntry): Promise<boolean>;
  savePayment(payment: Payment): Promise<boolean>;
  getPayment(paymentId: string): Promise<Payment | undefined>;
  ledgerFor(paymentId: string): Promise<LedgerEntry[]>;
}

export type Claim = 'claimed' | 'completed' | 'in-progress';

// Contract shared by MemoryStore and DynamoStore (test/store-suite.ts runs against both):
// - claim writes an IN_PROGRESS record expiring at now + ttlSec, unless a COMPLETED record or an
//   unexpired IN_PROGRESS record already exists for the event.
// - addLedgerEntry is keyed by event id and returns false if the entry already exists.
// - savePayment only moves a payment to a higher RANK and returns false otherwise.
export interface Store extends PaymentsDb {
  claim(eventId: string, now: number, ttlSec: number): Promise<Claim>;
  complete(eventId: string, now: number): Promise<void>;
}

// How long a completed dedupe record is kept. It must outlast the provider's redelivery window.
export const COMPLETED_RETENTION_SEC = 7 * 24 * 3600;

interface DedupeRecord {
  status: 'IN_PROGRESS' | 'COMPLETED';
  expiresAt: number;
}

export class MemoryStore implements Store {
  private dedupe = new Map<string, DedupeRecord>();
  private payments = new Map<string, Payment>();
  private ledger = new Map<string, LedgerEntry>();

  async claim(eventId: string, now: number, ttlSec: number): Promise<Claim> {
    const record = this.dedupe.get(eventId);
    if (record?.status === 'COMPLETED') return 'completed';
    if (record && record.expiresAt >= now) return 'in-progress';
    this.dedupe.set(eventId, { status: 'IN_PROGRESS', expiresAt: now + ttlSec });
    return 'claimed';
  }

  async complete(eventId: string, now: number): Promise<void> {
    this.dedupe.set(eventId, { status: 'COMPLETED', expiresAt: now + COMPLETED_RETENTION_SEC });
  }

  async addLedgerEntry(entry: LedgerEntry): Promise<boolean> {
    if (this.ledger.has(entry.eventId)) return false;
    this.ledger.set(entry.eventId, { ...entry });
    return true;
  }

  async savePayment(payment: Payment): Promise<boolean> {
    const current = this.payments.get(payment.paymentId);
    if (current && RANK[current.status] >= RANK[payment.status]) return false;
    this.payments.set(payment.paymentId, { ...payment });
    return true;
  }

  async getPayment(paymentId: string): Promise<Payment | undefined> {
    const payment = this.payments.get(paymentId);
    return payment && { ...payment };
  }

  async ledgerFor(paymentId: string): Promise<LedgerEntry[]> {
    return [...this.ledger.values()].filter((e) => e.paymentId === paymentId).map((e) => ({ ...e }));
  }
}
