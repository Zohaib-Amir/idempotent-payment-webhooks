import { after, before } from 'node:test';
import { CreateTableCommand, DeleteTableCommand, DynamoDBClient, ListTablesCommand } from '@aws-sdk/client-dynamodb';
import { DynamoStore } from '../src/dynamo-store.js';
import { storeSuite } from './store-suite.js';

// Runs against DynamoDB Local (docker compose up -d). The credentials are placeholders:
// DynamoDB Local accepts any key made of letters and digits.
const client = new DynamoDBClient({
  endpoint: process.env.DYNAMODB_ENDPOINT ?? 'http://localhost:8000',
  region: 'us-east-1',
  credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
});
const tables: string[] = [];

before(async () => {
  // The container can take a few seconds to accept connections after `docker compose up -d`.
  for (let attempt = 1; ; attempt++) {
    try {
      await client.send(new ListTablesCommand({}));
      return;
    } catch (err) {
      if (attempt === 40) throw err;
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
  }
});

after(async () => {
  for (const TableName of tables) await client.send(new DeleteTableCommand({ TableName }));
  client.destroy();
});

// A fresh table per test, with the key schema described in src/dynamo-store.ts.
storeSuite('DynamoDB Local', async () => {
  const TableName = `payments_test_${Date.now()}_${tables.length}`;
  tables.push(TableName);
  await client.send(
    new CreateTableCommand({
      TableName,
      BillingMode: 'PAY_PER_REQUEST',
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'sk', AttributeType: 'S' },
      ],
      KeySchema: [
        { AttributeName: 'pk', KeyType: 'HASH' },
        { AttributeName: 'sk', KeyType: 'RANGE' },
      ],
    }),
  );
  return new DynamoStore(client, TableName);
});
