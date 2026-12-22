import test from 'node:test';
import assert from 'node:assert/strict';
import { buildPairs, readRows } from './allocateCredit.js';

const row = (n, ref, type, out, id) => `
<input class="validMoney" type="text" name="invoices[row_${n}][${ref}][discount]" value="0.00">
<input class="validNonNegativeDec inputLarge" type="text" name="invoices[row_${n}][${ref}][payment_amount]" value="">
<input class="validMoney" type="text" name="invoices[row_${n}][${ref}][due]" value="0.00" disabled="disabled">
<input type="hidden" name="invoices[row_${n}][${ref}][payment_type]" value="${type}">
<input type="hidden" name="invoices[row_${n}][${ref}][outstanding]" id="row_${n}_outstanding" value="${out}">
<input type="hidden" name="invoices[row_${n}][${ref}][trans_id]" id="row_${n}_orderId" value="${id}">
<input type="hidden" name="invoices[row_${n}][${ref}][date]" value="2026-02-06">`;
const page = `<meta name="__fc_csrf_token" content="tok123" />` + row(1, 'SC-1', 'credit', '-79.90', 11) + row(2, 'SI-2', 'invoice', '79.90', 22) + row(3, 'SI-3', 'invoice', '10.00', 33);

test('reads rows, skips the disabled due field', () => {
  const r = readRows(page);
  assert.deepEqual(r.map(x => [x.ref, x.outstanding, x.orderId]), [['SC-1', -7990, 11], ['SI-2', 7990, 22], ['SI-3', 1000, 33]]);
  assert.ok(!r[0].fields.some(([f]) => f === 'due'));
});

test('pays only the credit and its invoice, zero total, no bank, token added', () => {
  const p = new Map(buildPairs(page, { contactId: 9, siRef: 'SI-2', scRef: 'SC-1', amount: 7990, date: '22/12/2026' }));
  assert.equal(p.get('invoices[row_1][SC-1][payment_amount]'), '79.90');
  assert.equal(p.get('invoices[row_2][SI-2][payment_amount]'), '79.90');
  assert.equal(p.get('invoices[row_3][SI-3][payment_amount]'), '');
  assert.equal(p.get('payment_total'), '0.00');
  assert.equal(p.get('bank_account'), '');
  assert.equal(p.get('action'), 'enter_payment');
  assert.equal(p.get('__fc_csrf_token'), 'tok123');
});

test('refuses when amounts are not equal and opposite, or a row is missing', () => {
  assert.throws(() => buildPairs(page, { contactId: 9, siRef: 'SI-3', scRef: 'SC-1', amount: 1000, date: 'x' }), /not ±/);
  assert.throws(() => buildPairs(page, { contactId: 9, siRef: 'SI-9', scRef: 'SC-1', amount: 7990, date: 'x' }), /no SI-9/);
});
