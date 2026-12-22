import test from 'node:test';
import assert from 'node:assert/strict';
import { checkExchange, creditIdOf, goneOutInError } from './exchanges.js';

const so = (id, total, ref, o = {}) => ({ id, orderTypeCode: 'SO', reference: ref, parentOrderId: 100, parties: { billing: { contactId: 7 } }, totalValue: { total }, invoices: [{ invoiceReference: `SI-${id}` }], ...o });
const sc = (id, total, o = {}) => ({ id, orderTypeCode: 'SC', parentOrderId: 100, parties: { billing: { contactId: 7 } }, totalValue: { total }, invoices: [{ invoiceReference: `SC-${id}` }], ...o });
const rec = (orderId, a) => ({ orderId, paymentType: 'RECEIPT', amountPaid: String(a) });
const pay = (orderId, a) => ({ orderId, paymentType: 'PAYMENT', amountPaid: String(a) });
const P = rows => id => rows.filter(r => r.orderId === id);

test('SC id from either wording, or the note row', () => {
  assert.equal(creditIdOf({ reference: 'EXCHANGE ORDER CREDITED VIA SC#506791' }), 506791);
  assert.equal(creditIdOf({ reference: 'EXCHANGE ORDER COVERED BY SC#436594' }), 436594);
  assert.equal(creditIdOf({ reference: 'EXCHANGE ORDER CREDITED VIA', orderRows: { 1: { productName: 'EXCHANGE ORDER CREDITED VIA SC#55' } } }), 55);
});

test('matching credit -> allocate; settled -> complete; price difference already paid -> allocate the credit', () => {
  assert.equal(checkExchange(so(1, '79.90', 'EXCHANGE ORDER CREDITED VIA SC#2'), sc(2, '79.90'), P([])).action, 'allocate');
  assert.equal(checkExchange(so(1, '90.24', 'EXCHANGE ORDER CREDITED VIA SC#2'), sc(2, '90.24'), P([rec(1, 90.24), pay(2, 90.24)])).action, 'complete');
  const d = checkExchange(so(1, '84.99', 'EXCHANGE ORDER CREDITED VIA SC#2'), sc(2, '79.90'), P([rec(1, 5.09)]));
  assert.equal(d.action, 'allocate'); assert.equal(d.amount, 7990);
});

test('mismatches go to the check list', () => {
  const ref = 'EXCHANGE ORDER CREDITED VIA SC#2';
  assert.match(checkExchange(so(1, '84.99', ref), sc(2, '79.90'), P([])).reason, /owed £84.99 but credit has £79.90/);
  assert.match(checkExchange(so(1, '10', ref), sc(2, '10', { parties: { billing: { contactId: 8 } } }), P([])).reason, /different customer/);
  assert.match(checkExchange(so(1, '10', ref), sc(2, '10', { parentOrderId: 99 }), P([])).reason, /different original order/);
  assert.match(checkExchange(so(1, '10', ref), sc(2, '10', { invoices: [] }), P([])).reason, /not invoiced/);
  assert.match(checkExchange(so(1, '10', ref), undefined, P([])).reason, /not found/);
  assert.equal(checkExchange(so(1, '10', 'DAMAGE CLAIM CREDITED VIA SC#2'), sc(2, '10'), P([])).action, 'skip');   // not this job
});

test('gone out in error: shipped while awaiting return, or shipped exchange naming no credit', () => {
  const out = goneOutInError(
    [{ orderId: 1, orderShippingStatusId: 4 }, { orderId: 2, orderShippingStatusId: 2 }, { orderId: 5, orderShippingStatusId: 4, customerRef: 'DAMAGE CLAIM' }],
    [{ orderId: 3, orderShippingStatusId: 4, customerRef: 'EXCHANGE ORDER TO BE CREDITED' }, { orderId: 4, orderShippingStatusId: 4, customerRef: 'EXCHANGE ORDER COVERED BY SC#9' }]);
  assert.deepEqual(out.map(o => o.orderId), [1, 3]);
});
