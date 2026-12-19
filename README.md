# idempotent-payment-webhooks

A TypeScript AWS Lambda handler for payment webhooks delivered through SQS, where events can arrive twice, out of order, or while a dependency is failing. For each message it:

- checks an HMAC signature and a 5-minute timestamp window,
- dedupes on event id with a [DynamoDB conditional write](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.ConditionExpressions.html) (an in-progress record with an expiry, then a completed record),
- moves payment status forward only (pending, paid, refunded),
- returns only the failed message ids, using [SQS partial batch responses](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-errorhandling.html).

The payload and signature scheme are generic simulations, not any real provider's format.

## Run it

Needs Node 20.6+ and no AWS account.

```
npm ci
npm run demo -- --seed 42
npm test
npm run reconcile -- sample/settlement.csv
docker compose up -d && npm run test:ddb
docker compose down -v
```

The demo sends one seeded, simulated stream (126 deliveries, 4 injected HTTP 500s, 4 timeouts) through a simulated SQS queue, once per handler:

```
handler      duplicate ledger entries   paid -> pending   dropped events   dead-lettered
naive                              20                10                1               0
idempotent                          0                 0                0               0
```

The naive handler has no dedupe, lets the last write win and swallows errors. `npm test` asserts this result. The reconcile script lists payments missing on either side or whose amount or status differs. `test:ddb` runs the store tests against [DynamoDB Local](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.DownloadingAndRunning.html). See [DESIGN.md](DESIGN.md).

The [Powertools idempotency utility](https://docs.aws.amazon.com/powertools/typescript/latest/features/idempotency/) is not used, so the claim logic stays visible and testable in memory. Ordering and the ledger need conditional writes either way.

## Rough edges

- Not deployed; no infrastructure code. `src/lambda.ts` reads `TABLE_NAME` and `WEBHOOK_SECRET` from the environment.
- Next: a DLQ alarm, and reconciling against a provider API.
