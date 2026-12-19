import type { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient, GetCommand, PutCommand, QueryCommand, UpdateCommand, type PutCommandInput } from '@aws-sdk/lib-dynamodb';
import { RANK, type LedgerEntry, type Payment } from './events.js';
import { COMPLETED_RETENTION_SEC, type Claim, type Store } from './store.js';

// One table with string keys pk (partition) and sk (sort):
//   EVENT#<eventId>      DEDUPE             { status, expiresAt }  (expiresAt is also the TTL attribute)
//   PAYMENT#<paymentId>  STATE              { paymentId, status, rank, amount, lastEventId }
//   PAYMENT#<paymentId>  LEDGER#<eventId>   { eventId, paymentId, amount }
export class DynamoStore implements Store {
  private doc: DynamoDBDocumentClient;

  constructor(client: DynamoDBClient, private table: string) {
    this.doc = DynamoDBDocumentClient.from(client);
  }

  async claim(eventId: string, now: number, ttlSec: number): Promise<Claim> {
    const Key = { pk: `EVENT#${eventId}`, sk: 'DEDUPE' };
    const claimed = await this.putIf({
      Item: { ...Key, status: 'IN_PROGRESS', expiresAt: now + ttlSec },
      // TTL deletes expired items lazily (within days), so an expired claim is checked here
      // instead of assuming it is already gone.
      ConditionExpression: 'attribute_not_exists(pk) OR (#status = :inProgress AND expiresAt < :now)',
      ExpressionAttributeNames: { '#status': 'status' },
      ExpressionAttributeValues: { ':inProgress': 'IN_PROGRESS', ':now': now },
    });
    if (claimed) return 'claimed';
    const { Item } = await this.doc.send(new GetCommand({ TableName: this.table, Key, ConsistentRead: true }));
    return Item?.status === 'COMPLETED' ? 'completed' : 'in-progress';
  }

  async complete(eventId: string, now: number): Promise<void> {
    await this.doc.send(
      new UpdateCommand({
        TableName: this.table,
        Key: { pk: `EVENT#${eventId}`, sk: 'DEDUPE' },
        UpdateExpression: 'SET #status = :completed, expiresAt = :expiresAt',
        ExpressionAttributeNames: { '#status': 'status' },
        ExpressionAttributeValues: { ':completed': 'COMPLETED', ':expiresAt': now + COMPLETED_RETENTION_SEC },
      }),
    );
  }

  addLedgerEntry(entry: LedgerEntry): Promise<boolean> {
    return this.putIf({
      Item: { pk: `PAYMENT#${entry.paymentId}`, sk: `LEDGER#${entry.eventId}`, ...entry },
      ConditionExpression: 'attribute_not_exists(pk)',
    });
  }

  savePayment(payment: Payment): Promise<boolean> {
    const rank = RANK[payment.status];
    return this.putIf({
      Item: { pk: `PAYMENT#${payment.paymentId}`, sk: 'STATE', ...payment, rank },
      ConditionExpression: 'attribute_not_exists(pk) OR #rank < :rank',
      ExpressionAttributeNames: { '#rank': 'rank' },
      ExpressionAttributeValues: { ':rank': rank },
    });
  }

  async getPayment(paymentId: string): Promise<Payment | undefined> {
    const Key = { pk: `PAYMENT#${paymentId}`, sk: 'STATE' };
    const { Item } = await this.doc.send(new GetCommand({ TableName: this.table, Key, ConsistentRead: true }));
    return Item && { paymentId: Item.paymentId, status: Item.status, amount: Item.amount, lastEventId: Item.lastEventId };
  }

  async ledgerFor(paymentId: string): Promise<LedgerEntry[]> {
    const { Items = [] } = await this.doc.send(
      new QueryCommand({
        TableName: this.table,
        KeyConditionExpression: 'pk = :pk AND begins_with(sk, :ledger)',
        ExpressionAttributeValues: { ':pk': `PAYMENT#${paymentId}`, ':ledger': 'LEDGER#' },
        ConsistentRead: true,
      }),
    );
    return Items.map((i) => ({ eventId: i.eventId, paymentId: i.paymentId, amount: i.amount }));
  }

  // Returns false when the condition fails; that is an expected outcome, not an error.
  private async putIf(input: Omit<PutCommandInput, 'TableName'>): Promise<boolean> {
    try {
      await this.doc.send(new PutCommand({ TableName: this.table, ...input }));
      return true;
    } catch (err) {
      if ((err as Error).name === 'ConditionalCheckFailedException') return false;
      throw err;
    }
  }
}
