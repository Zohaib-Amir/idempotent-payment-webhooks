import type { LedgerEntry, Payment } from './events.js';

// One payment as each side sees it: status and net amount (captures minus refunds, minor units).
export interface Row {
  paymentId: string;
  status: string;
  amount: number;
}

export type Issue = 'missing locally' | 'missing in settlement' | 'amount differs' | 'status differs';

export interface Mismatch {
  paymentId: string;
  issue: Issue;
  local?: Row;
  settlement?: Row;
}

export interface LedgerSnapshot {
  payments: Payment[];
  ledger: LedgerEntry[];
}

// Plain comma-separated values without quoting; lines starting with # are comments.
export function parseSettlementCsv(text: string): Row[] {
  const [header, ...lines] = text
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line && !line.startsWith('#'));
  const columns = (header ?? '').split(',');
  const col = (name: string) => {
    const i = columns.indexOf(name);
    if (i < 0) throw new Error(`settlement CSV has no ${name} column`);
    return i;
  };
  const [id, status, amount] = [col('payment_id'), col('status'), col('net_amount')];
  return lines.map((line) => {
    const f = line.split(',');
    return { paymentId: f[id], status: f[status], amount: Number(f[amount]) };
  });
}

export function localRows({ payments, ledger }: LedgerSnapshot): Row[] {
  const net = new Map<string, number>();
  for (const e of ledger) net.set(e.paymentId, (net.get(e.paymentId) ?? 0) + e.amount);
  return payments.map((p) => ({ paymentId: p.paymentId, status: p.status, amount: net.get(p.paymentId) ?? 0 }));
}

export function reconcile(local: Row[], settlement: Row[]): Mismatch[] {
  const unmatched = new Map(local.map((row) => [row.paymentId, row]));
  const mismatches: Mismatch[] = [];
  for (const s of settlement) {
    const l = unmatched.get(s.paymentId);
    unmatched.delete(s.paymentId);
    if (!l) {
      mismatches.push({ paymentId: s.paymentId, issue: 'missing locally', settlement: s });
      continue;
    }
    if (l.amount !== s.amount) mismatches.push({ paymentId: s.paymentId, issue: 'amount differs', local: l, settlement: s });
    if (l.status !== s.status) mismatches.push({ paymentId: s.paymentId, issue: 'status differs', local: l, settlement: s });
  }
  for (const l of unmatched.values()) mismatches.push({ paymentId: l.paymentId, issue: 'missing in settlement', local: l });
  return mismatches;
}
