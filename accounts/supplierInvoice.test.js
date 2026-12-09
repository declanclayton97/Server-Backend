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
  assert.equal(r.plan.taxDate, '2026-12-08');
});

test('part-invoice -> receive, rest of the PO moves to a new child PO', async () => {
  const bp = fakeBp({ 500100: po(500100, 63, [['AB664G8RL', 1, 21], ['AB664G8RM', 2, 42]]) }, {}, contacts);
  const r = await checkAgainstPo(bp, inv({ net_total: 42, lines: [{ sku: 'AB664G8RM', description: '', qty: 2, unit_net: 21, line_net: 42 }] }));
  assert.equal(r.verdict, 'receive');
  assert.deepEqual(r.plan.split, [{ po: 500100, rowId: 0, sku: 'AB664G8RL', qty: 1, unit: 21, wholeRow: true }]);
  assert.deepEqual(r.plan.priceChanges, []);
});

test('part quantity on a row -> the remaining qty is split off', async () => {
  const bp = fakeBp({ 500100: po(500100, 50, [['A1', 5, 50]]) }, {}, contacts);
  const r = await checkAgainstPo(bp, inv({ net_total: 30, lines: [{ sku: 'A1', description: '', qty: 3, unit_net: 10, line_net: 30 }] }));
  assert.equal(r.verdict, 'receive');
  assert.deepEqual(r.plan.split, [{ po: 500100, rowId: 0, sku: 'A1', qty: 2, unit: 10 }]);
});

test('cheaper invoice with supplier codes -> paired by description, PO corrected, receive', async () => {
  const bp = fakeBp({ 500100: po(500100, 18.78, [['GD56-ROY-L', 1, 7.4], ['GD56-NAV-XL', 2, 11.38]]) }, {}, contacts);
  const align = async (lines, rows) => lines.map(l => rows.findIndex(r => r.sku === (l.sku === 'GD056ROYAL' ? 'GD56-ROY-L' : 'GD56-NAV-XL')));
  const r = await checkAgainstPo(bp, inv({ net_total: 16.86, lines: [
    { sku: 'GD056ROYAL', description: 'LGE ROYAL GD056', qty: 1, unit_net: 5.62, line_net: 5.62 },
    { sku: 'GD056NAVYXL', description: 'XL NAVY GD056', qty: 2, unit_net: 5.62, line_net: 11.24 },
  ] }), { align });
  assert.equal(r.verdict, 'receive');
  assert.deepEqual(r.plan.priceChanges.map(c => [c.sku, c.from, c.to]), [['GD56-ROY-L', 7.4, 5.62], ['GD56-NAV-XL', 5.69, 5.62]]);
});

test('a penny out is a difference (no tolerance)', async () => {
  const bp = fakeBp({ 500100: po(500100, 7.31, [['671-40-Y-M', 1, 7.31]]) }, {}, contacts);
  const r = await checkAgainstPo(bp, inv());
  assert.equal(r.verdict, 'receive');
  assert.deepEqual(r.plan.priceChanges.map(c => [c.from, c.to]), [[7.31, 7.3]]);
});

test('invoice line not on the PO -> needs a person', async () => {
  const bp = fakeBp({ 500100: po(500100, 20, [['A1', 1, 20]]) }, {}, contacts);
  const r = await checkAgainstPo(bp, inv({ net_total: 27.3, lines: [{ sku: 'A1', description: '', qty: 1, unit_net: 20, line_net: 20 }, { sku: 'ZZ9', description: '', qty: 1, unit_net: 7.3, line_net: 7.3 }] }));
  assert.equal(r.verdict, 'person');
  assert.match(r.reasons.join(), /ZZ9 x1 .* is not on the PO/);
});

test('price difference -> query with PRICE', async () => {
  const bp = fakeBp({ 500100: po(500100, 971.6, [['B1', 1, 971.6]]) }, {}, contacts);
  const r = await checkAgainstPo(bp, inv({ net_total: 991, lines: [{ sku: 'B1', description: '', qty: 1, unit_net: 991, line_net: 991 }] }));
  assert.equal(r.verdict, 'query');
  assert.match(r.reasons[0], /^PRICE: 1 line\(s\) invoiced dearer than the PO, \+£19\.40 in total/);
  assert.equal(r.plan.supplierRefSuffix, 'PRICE');
});

test('dearer by 25p in total -> corrected and received', async () => {
  const bp = fakeBp({ 500100: po(500100, 10, [['A1', 5, 10]]) }, {}, contacts);
  const r = await checkAgainstPo(bp, inv({ net_total: 10.25, lines: [{ sku: 'A1', description: '', qty: 5, unit_net: 2.05, line_net: 10.25 }] }));
  assert.equal(r.verdict, 'receive');
  assert.deepEqual(r.plan.priceChanges.map(c => [c.from, c.to]), [[2, 2.05]]);
});

test('dearer by 30p in total -> query', async () => {
  const bp = fakeBp({ 500100: po(500100, 10, [['A1', 5, 10]]) }, {}, contacts);
  const r = await checkAgainstPo(bp, inv({ net_total: 10.3, lines: [{ sku: 'A1', description: '', qty: 5, unit_net: 2.06, line_net: 10.3 }] }));
  assert.equal(r.verdict, 'query');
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
