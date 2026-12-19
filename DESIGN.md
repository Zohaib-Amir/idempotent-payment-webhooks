# Design notes

Flow: provider, then an HTTPS ingress (not included) that enqueues the raw body and signature header, then an SQS standard queue, then the Lambda in `src/handler.ts`, then DynamoDB. For each record the handler:

1. Verifies the HMAC signature. The 5-minute window is checked against the SQS `SentTimestamp` (when the request reached the ingress), so a message redelivered minutes later is not rejected as stale. Bad or stale messages are acknowledged and logged, because retrying cannot fix them.
2. Claims the event id with a conditional put of `{status: IN_PROGRESS, expiresAt}`. The put succeeds only if no record exists, or if an IN_PROGRESS record has expired. If the event is already completed, the record is acknowledged. If it is in progress, the record is reported as failed and SQS redelivers it later.
3. Writes the ledger entry, keyed by event id, only if it does not exist yet.
4. Writes the payment status only if its rank is higher than the stored one (pending < paid < refunded).
5. Marks the dedupe record COMPLETED and keeps it for 7 days.

## Why event-id dedupe alone is not enough

- **Ordering.** `payment.created` and `payment.succeeded` are different events with different ids, so dedupe lets both through. If `created` is applied last, a last-write-wins update moves the payment from paid back to pending. Forward-only status prevents that; dedupe cannot.
- **Crashes.** The dedupe record and the work it protects are separate writes. If the record is marked done first and the process dies, the event is lost. If it is marked done afterwards, the retry repeats the work. So the record starts IN_PROGRESS, and every write after it is itself conditional and safe to repeat.
- **Overlap.** If a slow first attempt outlives its claim, a second attempt can run alongside it. The conditional ledger and status writes make that harmless too.

## A stuck in-progress record

If the function crashes or times out after claiming, the record stays IN_PROGRESS. Retries before `expiresAt` are reported as failed and go back to the queue. The first retry after it takes the claim over with the same conditional put.

The expiry must be longer than the function timeout and shorter than the queue visibility timeout. AWS recommends a visibility timeout of at least six times the function timeout. The simulator uses 30 s for the function, 120 s for the claim and 180 s for visibility, so the first redelivery normally finds the claim expired.

The condition compares `expiresAt` with the current time itself, because DynamoDB TTL only deletes expired items "within a few days". The handler also keeps the claim when it catches an error, since a crashed process could not release it either. Both cases are then recovered the same way. A message that keeps failing goes to the DLQ after maxReceiveCount (5).

## What reconciliation is for

Webhooks are notifications, not the record of truth. A provider can stop retrying, a bug can acknowledge a message without applying it, and a dead-lettered message can sit unreplayed. The handler cannot detect an event that never arrived. A scheduled comparison with the provider's settlement report catches what the handler cannot see:

- payments missing locally,
- different amounts, for example a capture recorded twice,
- different statuses.

`npm run reconcile` does this for sample files. In production the mismatches should raise an alert or open a repair task, not trigger an automatic overwrite.

Not covered: FIFO queues, partial refunds, currencies, provider-specific signature formats, the ingress and infrastructure code.
