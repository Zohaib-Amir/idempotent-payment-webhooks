import { createHmac, timingSafeEqual } from 'node:crypto';

// Generic scheme used by the simulation: "t=<unix seconds>,v1=<hex HMAC-SHA256 of `${t}.${body}`>".
// Real providers each have their own header format; the checks are the same idea.
function mac(secret: string, timestamp: number, body: string): string {
  return createHmac('sha256', secret).update(`${timestamp}.${body}`).digest('hex');
}

export function sign(secret: string, timestamp: number, body: string): string {
  return `t=${timestamp},v1=${mac(secret, timestamp, body)}`;
}

export type Verdict = { ok: true } | { ok: false; reason: 'malformed' | 'bad-signature' | 'stale' };

// receivedAt is when the request reached the ingress (the SQS SentTimestamp), not when the
// consumer gets to it, so a message retried from the queue does not go stale.
export function verify(secret: string, header: string, body: string, receivedAt: number, toleranceSec = 300): Verdict {
  const fields = new Map(header.split(',').map((part) => part.split('=', 2) as [string, string]));
  const timestamp = Number(fields.get('t'));
  const given = Buffer.from(fields.get('v1') ?? '', 'hex');
  if (!Number.isInteger(timestamp) || given.length === 0) return { ok: false, reason: 'malformed' };

  const expected = Buffer.from(mac(secret, timestamp, body), 'hex');
  if (given.length !== expected.length || !timingSafeEqual(given, expected)) {
    return { ok: false, reason: 'bad-signature' };
  }
  if (Math.abs(receivedAt - timestamp) > toleranceSec) return { ok: false, reason: 'stale' };
  return { ok: true };
}
