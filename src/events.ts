// A generic payment webhook shape. Real providers differ in field names, event types and
// ordering guarantees; this is only what the handler and simulator need.
export type EventType = 'payment.created' | 'payment.succeeded' | 'payment.refunded';
export type PaymentStatus = 'pending' | 'paid' | 'refunded';

export interface WebhookEvent {
  id: string;
  type: EventType;
  created: number; // epoch seconds
  data: { paymentId: string; amount: number }; // amount in minor units
}

export interface Payment {
  paymentId: string;
  status: PaymentStatus;
  amount: number;
  lastEventId: string;
}

// One money movement: +amount for a capture, -amount for a refund.
export interface LedgerEntry {
  eventId: string;
  paymentId: string;
  amount: number;
}

export const STATUS_FOR: Record<EventType, PaymentStatus> = {
  'payment.created': 'pending',
  'payment.succeeded': 'paid',
  'payment.refunded': 'refunded',
};

// Payment status may only move to a higher rank.
export const RANK: Record<PaymentStatus, number> = { pending: 1, paid: 2, refunded: 3 };

export function ledgerEntryFor(event: WebhookEvent): LedgerEntry | undefined {
  const { paymentId, amount } = event.data;
  if (event.type === 'payment.succeeded') return { eventId: event.id, paymentId, amount };
  if (event.type === 'payment.refunded') return { eventId: event.id, paymentId, amount: -amount };
  return undefined;
}

export function paymentFor(event: WebhookEvent): Payment {
  const { paymentId, amount } = event.data;
  return { paymentId, status: STATUS_FOR[event.type], amount, lastEventId: event.id };
}
