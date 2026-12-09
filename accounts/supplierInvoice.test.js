import test from 'node:test';
import assert from 'node:assert/strict';
import { checkAgainstPo } from './supplierInvoice.js';

// Fake LIVE Brightpearl (GET-only paths).
function fakeBp(orders, children = {}, contacts = {}) {
  return async path => {
    let m;
    if ((m = path.match(/^\/order-service\/order-search\?parentOrderId=(\d+)$/))) return { results: (children[m[1]] || []).map(id => [id]) };
    if ((m = path.match(/^\/order-service\/order\/([\d,]+)$/))) return m[1].split(',').map(id => orders[id]).filter(Boolean);
    if ((m = path.match(/^\/contact-service\/contact\/([\d,]+)$/))) return m[1].split(',').map(id => contacts[id]).filter(Boolean);
    throw new Error('unexpected ' + path);
  };
}
const po = (id, net, rows, invoiced = false, supplier = 1) => ({
  id, orderTypeCode: 'PO', totalValue: { net: String(net) }, parties: { supplier: { contactId: supplier } },
  invoices: invoiced ? [{ invoiceReference: 'OLD1' }] : [],
  orderRows: Object.fromEntries(rows.map(([sku, qty, net], i) => [i, { productSku: sku, quantity: { magnitude: String(qty) }, rowValue: { rowNet: { value: String(net) } } }])),
});
const inv = (over = {}) => ({ supplier_name: 'Chadwick Textiles', document_type: 'invoice', invoice_number: 'IG1', invoice_date: '2026-12-08', due_date: '2027-01-07', our_po_numbers: ['500100'], currency: 'GBP', net_total: 7.3, vat_total: 0, gross_total: 7.3, carriage_net: 0, lines: [{ sku: '671-40-Y-M', description: '', qty: 1, unit_net: 7.3, line_net: 7.3 }], ...over });
const contacts = { 1: { organisation: { name: 'Chadwick Textiles Ltd' } }, 2: { organisation: { name: 'Snickers' } } };

test('part-delivery: lands on the uninvoiced child PO, not the quoted original', async () => {
  const bp = fakeBp({ 500100: po(500100, 300, [['X', 10, 292.7]], true), 500101: po(500101, 7.3, [['671-40-Y-M', 1, 7.3]]) }, { 500100: [500101] }, contacts);
  const r = await checkAgainstPo(bp, inv());
  assert.equal(r.verdict, 'receive');
  assert.deepEqual(r.poIds, [500101]);
  assert.equal(r.wouldSet.taxDate, '2026-12-08');
});

test('part-invoice of a PO -> needs a person (PO must be split)', async () => {
  const bp = fakeBp({ 500100: po(500100, 63, [['AB664G8RL', 1, 21], ['AB664G8RM', 2, 42]]) }, {}, contacts);
  const r = await checkAgainstPo(bp, inv({ net_total: 42, lines: [{ sku: 'AB664G8RM', description: '', qty: 2, unit_net: 21, line_net: 42 }] }));
  assert.equal(r.verdict, 'person');
  assert.match(r.reasons[0], /^PART: .*AB664G8RL x1/);
});

test('price difference -> query with PRICE', async () => {
  const bp = fakeBp({ 500100: po(500100, 971.6, [['B1', 1, 971.6]]) }, {}, contacts);
  const r = await checkAgainstPo(bp, inv({ net_total: 991, lines: [{ sku: 'B1', description: '', qty: 1, unit_net: 991, line_net: 991 }] }));
  assert.equal(r.verdict, 'query');
  assert.match(r.reasons[0], /^PRICE: invoice net £991\.00 vs PO net £971\.60 \(\+£19\.40\)/);
  assert.equal(r.wouldSet.supplierRefSuffix, 'PRICE');
});

test('Hultafors letterhead on a Snickers PO is fine', async () => {
  const bp = fakeBp({ 500100: po(500100, 150, [['S1', 1, 150]], false, 2) }, {}, contacts);
  const r = await checkAgainstPo(bp, inv({ supplier_name: 'Hultafors Group UK Ltd.', net_total: 150, lines: [{ sku: 'S1', description: '', qty: 1, unit_net: 150, line_net: 150 }] }));
  assert.equal(r.verdict, 'receive');
});

test('everything in the family already invoiced -> needs a person', async () => {
  const bp = fakeBp({ 500100: po(500100, 7.3, [['671-40-Y-M', 1, 7.3]], true) }, {}, contacts);
  const r = await checkAgainstPo(bp, inv());
  assert.equal(r.verdict, 'person');
  assert.match(r.reasons.join(), /already invoiced/);
});

test('credit notes are not received', async () => {
  const r = await checkAgainstPo(fakeBp({}), inv({ document_type: 'credit_note' }));
  assert.equal(r.verdict, 'person');
});
