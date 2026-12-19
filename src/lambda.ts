import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoStore } from './dynamo-store.js';
import { createHandler } from './handler.js';

// Deployable entry point (not run by the demo or tests). The event source mapping needs
// FunctionResponseTypes ["ReportBatchItemFailures"] for the returned failures to be honoured.
const { TABLE_NAME, WEBHOOK_SECRET } = process.env;
if (!TABLE_NAME || !WEBHOOK_SECRET) throw new Error('TABLE_NAME and WEBHOOK_SECRET must be set');

export const handler = createHandler({
  store: new DynamoStore(new DynamoDBClient({}), TABLE_NAME),
  secret: WEBHOOK_SECRET,
});
