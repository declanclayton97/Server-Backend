import test from 'node:test';
import assert from 'node:assert/strict';
import { planSweep, netPaid } from './invoicedComplete.js';

const order = (id, total, acc = true, status = 4) => ({ id, orderStatus: { orderStatusId: status }, customFields: { PCF_ACCOUNTS: acc }, totalValue: { total }, invoices: [{ invoiceReference: `SI-${id}` }] });
const rec = a => ({ paymentType: 'RECEIPT', amountPaid: String(a) });
const ref = a => ({ paymentType: 'PAYMENT', amountPaid: String(a) });

test('net paid = receipts minus refunds/adjustments, auths ignored', () => {
  assert.equal(netPaid([rec(12), ref(2), { paymentType: 'AUTH', amountPaid: '50' }]), 1000);
});

test('tallies move, short and overpaid go to a person, unflagged left alone', () => {
  const pays = { 1: [rec(10)], 2: [rec(5)], 3: [rec(12)], 4: [rec(10)] };
  const plan = planSweep([order(1, '10.00'), order(2, '10.00'), order(3, '10.00'), order(4, '10.00', false), order(5, '10.00', true, 26)], id => pays[id] || []);
  assert.deepEqual(plan.move.map(r => r.orderId), [1]);
  assert.deepEqual(plan.person.map(r => [r.orderId, r.reason]), [[2, 'short £5.00'], [3, 'overpaid £2.00']]);
});
