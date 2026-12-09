import test from 'node:test';
import assert from 'node:assert/strict';
import { runReconciler, normalizeRef, londonIso, isRecentlyProcessed, matchPayments, importRows } from './reconciler.js';

const D = '2026-11-24';

test('normalizeRef matches the Python', () => {
  assert.equal(normalizeRef('000134108'), '134108');
  assert.equal(normalizeRef('#000134108 - DANUM'), '134108');
  assert.equal(normalizeRef('504515.0'), '504515');
  assert.equal(normalizeRef('EASTMOOR Dragons'), 'eastmoor dragons');
  assert.equal(normalizeRef(''), '');
  assert.equal(normalizeRef('0'), '0');
});

test('londonIso gives local time with offset', () => {
  assert.equal(londonIso('2026-11-24T02:14:20Z'), '2026-11-24T02:14:20+00:00');
  assert.equal(londonIso('2026-07-01T23:30:00Z'), '2026-07-02T00:30:00+01:00');
});

test('isRecentlyProcessed: ticked and seen within 7 days', () => {
  assert.equal(isRecentlyProcessed({ PCF_ACCOUNTS: true, PCF_DATESEEN: '2026-11-20' }, D), true);
  assert.equal(isRecentlyProcessed({ PCF_ACCOUNTS: true, PCF_DATESEEN: '2026-11-10' }, D), false);
  assert.equal(isRecentlyProcessed({ PCF_ACCOUNTS: true, PCF_DATESEEN: '2125-09-22' }, D), false);   // future default
  assert.equal(isRecentlyProcessed({ PCF_ACCOUNTS: false, PCF_DATESEEN: '2026-11-24' }, D), false);
  assert.equal(isRecentlyProcessed({}, D), false);
});

test('blank order numbers never match a blank BP reference', () => {
  const { matched, unmatched } = matchPayments([{ transaction_id: 't', match_key: '' }], [{ salesOrderId: 1, customerRef: '' }]);
  assert.equal(matched.length, 0); assert.equal(unmatched.length, 1);
});

test('payments import rows: report day, positive, with reference', () => {
  const { out } = importRows([
    { created_at: '2026-11-23T22:00:00+00:00', amount: '5', salesOrderId: 1 },
    { created_at: '2026-11-24T10:00:00+00:00', amount: '34.5', salesOrderId: 500002 },
    { created_at: '2026-11-24T10:00:00+00:00', amount: '-3', salesOrderId: 500003 },
  ], D, 'payments');
  assert.deepEqual(out, [{ date: D, reference: '500002', amount: '34.50' }]);
});

// ---- end to end with fake services ----
function fakes() {
  const bt = {
    sale: [
      { id: 'bt1', orderId: '000134108', amount: '34.52', createdAt: '2026-11-24T09:00:00Z', status: 'settled', paymentInstrumentType: 'credit_card', customerName: 'A One' },
      { id: 'bt2', orderId: '500100', amount: '120.00', createdAt: '2026-11-24T10:00:00Z', status: 'settled', paymentInstrumentType: 'credit_card', customerName: 'B Two' },
      { id: 'bt3', orderId: '000134999', amount: '79.98', createdAt: '2026-11-24T11:00:00Z', status: 'settled', paymentInstrumentType: 'credit_card', customerName: 'C Three' },   // unmatched
      { id: 'bt4', orderId: '000134555 2026/11/24 12:00:01', amount: '10.00', createdAt: '2026-11-24T12:00:00Z', status: 'settled', paymentInstrumentType: 'paypal_account', captureId: 'CAP4', customerName: 'D Four' },
      { id: 'bt5', orderId: '000134777', amount: '15.00', createdAt: '2026-11-24T13:00:00Z', status: 'settled', paymentInstrumentType: 'credit_card', customerName: 'A One' },
      { id: 'bt6', orderId: '000134778', amount: '15.00', createdAt: '2026-11-24T14:00:00Z', status: 'settled', paymentInstrumentType: 'credit_card', customerName: 'A One' },
      { id: 'bt7', orderId: '000134900', amount: '50.00', createdAt: '2026-11-24T15:00:00Z', status: 'settled', paymentInstrumentType: 'credit_card', customerName: 'E Five' },   // found by lookup
    ],
    refund: [
      { id: 'rf1', orderId: '131922', amount: '105.00', createdAt: '2026-11-24T16:00:00Z', status: 'settled', paymentInstrumentType: 'credit_card', customerName: 'A One' },
    ],
  };
  const pp = {
    sales: [
      { transaction_info: { transaction_id: 'PP1', invoice_id: '000134600 extra', transaction_amount: { value: '20.00' }, transaction_initiation_date: '2026-11-24T08:00:00Z', transaction_event_code: 'T0006' }, payer_info: { payer_name: { alternate_full_name: 'F Six' } } },
      { transaction_info: { transaction_id: 'PP2', invoice_id: '000134108', transaction_amount: { value: '34.52' }, transaction_initiation_date: '2026-11-24T09:00:00Z', transaction_event_code: 'T0006' }, payer_info: {} },   // dup of bt1 -> dropped
    ],
    refunds: [],
    withdrawals: [{ transaction_info: { transaction_id: 'W1', transaction_amount: { value: '-500.00' }, transaction_initiation_date: '2026-11-24T07:00:00Z' } }],
  };
  const orders = {
    500101: { id: 500101, reference: '000134108', placedOn: '2026-11-24T09:01:00+00:00', createdOn: '2026-11-24T09:01:00+00:00', totalValue: { total: '34.52' }, parties: { customer: { contactId: 7 } } },
    500100: { id: 500100, reference: '', placedOn: '2026-11-24T09:30:00+00:00', createdOn: '2026-11-24T09:30:00+00:00', parties: { customer: { contactId: 8 } } },
    500102: { id: 500102, reference: '000134555', placedOn: '2026-11-24T12:00:00+00:00', createdOn: '2026-11-24T12:00:00+00:00', parties: { customer: {} } },
    500103: { id: 500103, reference: '000134777', placedOn: '2026-11-24T13:00:00+00:00', parties: { customer: {} } },
    500104: { id: 500104, reference: '000134778', placedOn: '2026-11-24T14:00:00+00:00', parties: { customer: {} } },
    500105: { id: 500105, reference: '000134600', placedOn: '2026-11-24T08:00:00+00:00', parties: { customer: {} } },
    490000: { id: 490000, reference: '000134900', placedOn: '2026-11-01T10:00:00+00:00', parties: { customer: {} } },   // outside window
  };
  const calls = [];
  const bp = async path => {
    calls.push(path);
    if (path.startsWith('/order-service/order-search?orderTypeId=1&placedOn=')) {
      return { results: [[500100], [500101], [500102], [500103], [500104], [500105]], metaData: { columns: [{ name: 'orderId' }], morePagesAvailable: false, lastResult: 6 } };
    }
    let m;
    if ((m = path.match(/^\/order-service\/order-search\?customerRef=(.*)$/))) {
      const ref = decodeURIComponent(m[1]);
      const hit = Object.values(orders).find(o => o.reference === ref);
      return { results: hit ? [[hit.id]] : [], metaData: { columns: [{ name: 'orderId' }] } };
    }
    if ((m = path.match(/^\/order-service\/order\/(\d+)\/custom-field$/))) {
      if (m[1] === '500101') return { PCF_ACCOUNTS: true, PCF_DATESEEN: '2026-11-24' };
      if (!orders[m[1]] && m[1] !== '134999') { const e = new Error('404'); e.status = 404; throw e; }
      return {};
    }
    if ((m = path.match(/^\/order-service\/order\/([\d,]+)$/))) return m[1].split(',').map(id => orders[id]).filter(Boolean);
    if (path.startsWith('/contact-service/contact/')) return [{ contactId: 7, firstName: 'A', lastName: 'One' }];
    throw new Error('unexpected ' + path);
  };
  return { deps: { braintree: async k => bt[k], paypal: async k => pp[k], bp }, calls };
}

test('end to end: matches, anomalies, import files, read-only', async () => {
  const { deps, calls } = fakes();
  const r = await runReconciler(D, deps);
  const card = r.files[`Card_Order_Payment_Matches_${D}.csv`];
  assert.match(card, /bt1,34\.52,500101/);
  assert.match(card, /bt2,120\.00,500100/);          // order number = BP id
  assert.match(card, /bt7,50\.00,490000/);           // found by customerRef lookup
  assert.doesNotMatch(card, /rf1/);                   // refund 131922 matches no order here
  assert.match(r.files[`Card_Refunds_${D}.csv`], /rf1,-105\.00,131922/);
  assert.match(r.files[`PayPal_Order_Payment_Matches_${D}.csv`], /CAP4,10\.00,500102/);   // capture id, timestamp stripped
  assert.match(r.files[`PayPal_Order_Payment_Matches_${D}.csv`], /PP1,20\.00,500105/);
  assert.doesNotMatch(r.files[`PayPal_Order_Payment_Matches_${D}.csv`], /PP2/);           // duplicate of a Braintree sale

  const anomalies = r.files[`anomalies_${D}.csv`];
  assert.match(anomalies, /Unmatched Braintree Sale,bt3,000134999,79\.98/);
  assert.match(anomalies, /Duplicate Payment,bt5/);
  assert.match(anomalies, /Duplicate Payment,bt6/);
  assert.match(anomalies, /PayPal Bank Withdrawal,W1/);
  assert.equal(r.files[`ANOM_${D}.csv`], '2026-11-23,000134999,79.98\r\n');

  const imp = r.files[`BRAINTREE_PAYMENTS_${D}.csv`];
  assert.ok(!imp.startsWith('date'), 'import files have no header');
  assert.match(imp, /^2026-11-24,500101,34\.52\r\n/);

  const report = r.files[`brightpearl_update_report_${D}.csv`];
  assert.match(report, /500101,bt1,Skipped \(already set\)/);
  assert.match(report, /500100,bt2,Would update \(read-only\)/);

  // read-only: every BP call was a read path (the fake only answers GET-style paths)
  assert.ok(calls.length > 0);
});
