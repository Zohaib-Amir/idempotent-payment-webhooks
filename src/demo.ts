import { parseArgs } from 'node:util';
import { compare, describeStream, QUEUE } from './simulator.js';

const { values } = parseArgs({ options: { seed: { type: 'string', default: '42' } } });
const seed = Number(values.seed);
if (!Number.isInteger(seed)) {
  console.error('--seed must be an integer');
  process.exit(1);
}

const { stream, results } = await compare(seed);
const s = describeStream(stream);
console.log(`Seed ${seed}. Simulated stream: all events, ids, amounts and failures below are simulated.`);
console.log(`${s.events} events for ${s.payments} payments, sent as ${s.deliveries} deliveries: ${s.duplicates} duplicates, ${s.late} arriving after a later event of the same payment.`);
console.log(`Injected on the first ledger write of an event: ${s.http500} HTTP 500s, ${s.timeouts} timeouts after the write.`);
console.log(`Queue: batch size ${QUEUE.batchSize}, visibility timeout ${QUEUE.visibilityTimeoutSec}s, max receives ${QUEUE.maxReceives}.\n`);

const header = ['handler', 'duplicate ledger entries', 'paid -> pending', 'dropped events', 'dead-lettered'];
const rows = results.map((r) => [r.handler, r.duplicateLedgerEntries, r.paidToPending, r.droppedEvents, r.deadLettered].map(String));
const widths = header.map((h, i) => Math.max(h.length, ...rows.map((row) => row[i].length)));
for (const row of [header, ...rows]) {
  console.log(row.map((cell, i) => (i === 0 ? cell.padEnd(widths[i]) : cell.padStart(widths[i]))).join('   '));
}
console.log('\ndropped events: captures or refunds that never reached the ledger.');
console.log(`dead-lettered: messages still failing after ${QUEUE.maxReceives} receives.`);
