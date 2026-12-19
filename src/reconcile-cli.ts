import { readFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { localRows, parseSettlementCsv, reconcile, type LedgerSnapshot, type Row } from './reconcile.js';

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: { ledger: { type: 'string', default: 'sample/local-ledger.json' } },
});
const csvPath = positionals[0];
if (!csvPath) {
  console.error('usage: npm run reconcile -- <settlement.csv> [--ledger <local-ledger.json>]');
  process.exit(1);
}

const settlement = parseSettlementCsv(readFileSync(csvPath, 'utf8'));
const local = localRows(JSON.parse(readFileSync(values.ledger, 'utf8')) as LedgerSnapshot);
const mismatches = reconcile(local, settlement);

const show = (row?: Row) => (row ? `${row.status} ${row.amount}` : '-');
console.log(`Local ledger: ${values.ledger} (${local.length} payments)`);
console.log(`Settlement:   ${csvPath} (${settlement.length} rows)\n`);
console.log(['payment_id'.padEnd(16), 'issue'.padEnd(24), 'local'.padEnd(14), 'settlement'].join(''));
for (const m of mismatches) {
  console.log([m.paymentId.padEnd(16), m.issue.padEnd(24), show(m.local).padEnd(14), show(m.settlement)].join(''));
}
console.log(`\n${mismatches.length} mismatches.`);
