// Exchanges check (video 16 Dec, Accounts-Automation/procedures/EXCHANGES.md).
//
// Customer service raises a replacement order (ref "EXCHANGE ORDER CREDITED VIA SC#<id>")
// and a sales credit for the returned item. Accounts allocates the credit against the
// replacement invoice (zero-value: SR journal 1100 dr SC / cr SI, no bank) and moves the
// order to Accounts Complete. Daily, "making sure orders haven't gone out in error and
// they match up to a credit".
//
// Per exchange order in Invoiced and Completed:
//   SC found, is a credit, invoiced, same customer, same parent order, and what is still
//   owed on the order equals what is still unallocated on the credit ->
//     both 0      = already settled  -> Accounts Complete
//     both X > 0  = allocate X, then -> Accounts Complete
//   anything else -> check list (status left alone).
// "Gone out in error": an order in EXCH. ORDERS - AWAIT RETURN that has shipped, or a
// shipped order whose ref says it's an exchange but names no credit -> check list.

import { paced } from './pace.js';

export const STATUS = { INVOICED_COMPLETED: 4, ACCOUNTS_COMPLETE: 47, AWAIT_RETURN: 63 };
const SHIPPED = new Set([3, 4]);           // orderShippingStatusId: 3 part shipped, 4 all shipped

const pennies = v => Math.round(Number(v || 0) * 100);
const money = p => `£${(p / 100).toFixed(2)}`;
const contactOf = o => o?.parties?.billing?.contactId ?? o?.parties?.customer?.contactId;

const VIA_SC = /(?:CREDITED VIA|COVERED BY) SC#?\s*(\d+)/i;   // both wordings are used
const EXCHANGE_WORDS = /EXCHANGE|DO NOT SHIP/i;
// Damage claims are NOT this job (Dec 22 Dec: sales staff handle them, differently per supplier).
export const isDamageClaim = ref => /DAMAGE CLAIM/i.test(String(ref || ''));

// The SC id from the ref, else from the 0.00 note row staff add.
export function creditIdOf(o) {
  const m = String(o.reference || o.customerRef || '').match(VIA_SC);
  if (m) return Number(m[1]);
  for (const r of Object.values(o.orderRows || {})) {
    const n = String(r.productName || '').match(VIA_SC);
    if (n) return Number(n[1]);
  }
  return null;
}

// Money still owed on the order / still unallocated on the credit, in pennies.
export function owedOnOrder(o, pays = []) {
  let p = 0;
  for (const x of pays) if (x.paymentType === 'RECEIPT') p += pennies(x.amountPaid); else if (x.paymentType === 'PAYMENT') p -= pennies(x.amountPaid);
  return pennies(o.totalValue?.total) - p;
}
export function openOnCredit(c, pays = []) {
  let p = 0;
  for (const x of pays) if (x.paymentType === 'PAYMENT') p += pennies(x.amountPaid); else if (x.paymentType === 'RECEIPT') p -= pennies(x.amountPaid);
  return pennies(c.totalValue?.total) - p;
}

// so: exchange order; sc: the credit it names (or undefined); pays(id) -> payment rows.
export function checkExchange(so, sc, pays) {
  const row = { orderId: so.id, invoice: so.invoices?.[0]?.invoiceReference || '', creditId: creditIdOf(so), total: money(pennies(so.totalValue?.total)) };
  const ref = String(so.reference || '');
  if (isDamageClaim(ref)) return { ...row, action: 'skip', reason: 'damage claim - sales staff handle these' };
  if (!row.creditId) return { ...row, action: 'check', reason: 'no SC# on the order' };
  if (!sc) return { ...row, action: 'check', reason: `SC ${row.creditId} not found` };
  if (sc.orderTypeCode !== 'SC') return { ...row, action: 'check', reason: `${row.creditId} is not a sales credit` };
  if (!sc.invoices?.[0]?.invoiceReference) return { ...row, action: 'check', reason: `SC ${row.creditId} not invoiced yet` };
  if (contactOf(sc) !== contactOf(so)) return { ...row, action: 'check', reason: 'credit is for a different customer' };
  if (sc.parentOrderId !== so.parentOrderId) return { ...row, action: 'check', reason: `different original order (${so.parentOrderId} vs ${sc.parentOrderId})` };
  const owed = owedOnOrder(so, pays(so.id)), open = openOnCredit(sc, pays(sc.id));
  const out = { ...row, creditInvoice: sc.invoices[0].invoiceReference, owed: money(owed), creditOpen: money(open) };
  if (owed === 0 && open === 0) return { ...out, action: 'complete', reason: 'already settled' };
  if (owed === open && owed > 0) return { ...out, action: 'allocate', amount: owed, reason: pennies(so.totalValue?.total) !== owed ? `price difference already paid` : 'credit matches' };
  return { ...out, action: 'check', reason: `owed ${money(owed)} but credit has ${money(open)} open` };
}

// Orders that look like exchanges but shipped wrongly.
export function goneOutInError(awaitReturnRows, invoicedRows) {
  const out = [];
  for (const r of awaitReturnRows) if (!isDamageClaim(r.customerRef) && SHIPPED.has(Number(r.orderShippingStatusId))) out.push({ orderId: r.orderId, reason: 'shipped while EXCH. ORDERS - AWAIT RETURN', ref: r.customerRef || '' });
  for (const r of invoicedRows) {
    const ref = r.customerRef || '';
    if (!isDamageClaim(ref) && EXCHANGE_WORDS.test(ref) && !VIA_SC.test(ref) && SHIPPED.has(Number(r.orderShippingStatusId))) out.push({ orderId: r.orderId, reason: 'shipped exchange with no credit named', ref });
  }
  return out;
}

export function exchangesReport({ results, errorsOut, applied, errors = [] }) {
  const n = a => results.filter(r => r.action === a);
  const done = applied ? 'done' : 'would do';
  const lines = [`Exchanges: ${n('complete').length + n('allocate').length} match (${done}), ${n('check').length + errorsOut.length} for the check list.`];
  for (const r of n('complete')) lines.push(`  ${r.orderId} ${r.invoice} ${r.total} - already settled -> Accounts Complete`);
  for (const r of n('allocate')) lines.push(`  ${r.orderId} ${r.invoice} vs SC ${r.creditId} ${r.creditInvoice} - allocate ${money(r.amount)} (${r.reason}) -> Accounts Complete`);
  for (const r of n('check')) lines.push(`  CHECK ${r.orderId} ${r.invoice} ${r.total} - ${r.reason}`);
  for (const r of errorsOut) lines.push(`  CHECK ${r.orderId} - ${r.reason}${r.ref ? ` ("${r.ref}")` : ''}`);
  for (const e of errors) lines.push(`  ERROR ${e}`);
  return lines.join('\n');
}

// client: BP API client bound to ONE account. allocate(so, sc, amountPennies): does the
// zero-value allocation (screen job); without it 'allocate' rows are only reported.
export async function runExchanges(client, { apply = false, allocate = null } = {}) {
  const bp = paced(client);
  const inv = await bp.search(`/order-service/order-search?orderTypeId=1&orderStatusId=${STATUS.INVOICED_COMPLETED}&pageSize=500`);
  const awaiting = await bp.search(`/order-service/order-search?orderTypeId=1&orderStatusId=${STATUS.AWAIT_RETURN}&pageSize=500`);
  const cands = inv.filter(r => /CREDITED VIA|COVERED BY/i.test(r.customerRef || '') && !isDamageClaim(r.customerRef));
  const scIds = cands.map(r => (String(r.customerRef).match(VIA_SC) || [])[1]).filter(Boolean).map(Number);
  const ids = [...new Set([...cands.map(r => Number(r.orderId)), ...scIds])].sort((a, b) => a - b);
  const byId = new Map();
  for (let i = 0; i < ids.length; i += 100) for (const o of await bp.get(`/order-service/order/${ids.slice(i, i + 100).join(',')}`)) byId.set(o.id, o);
  const pays = new Map();
  for (let i = 0; i < ids.length; i += 100) {
    for (const p of await bp.search(`/accounting-service/customer-payment-search?orderId=${ids.slice(i, i + 100).join(',')}`)) {
      if (!pays.has(p.orderId)) pays.set(p.orderId, []);
      pays.get(p.orderId).push(p);
    }
  }
  const results = cands.map(r => { const so = byId.get(Number(r.orderId)); return checkExchange(so, byId.get(creditIdOf(so)), id => pays.get(id) || []); });
  const errorsOut = goneOutInError(awaiting, inv);
  const errors = [];
  if (apply) {
    for (const r of results) {
      if (r.action === 'allocate') {
        if (!allocate) { r.action = 'check'; r.reason = 'allocation not automated yet'; continue; }
        try { await allocate(byId.get(r.orderId), byId.get(r.creditId), r.amount); }
        catch (e) { errors.push(`${r.orderId}: allocate failed - ${e.message}`); r.action = 'check'; r.reason = 'allocation failed'; continue; }
      }
      if (r.action === 'complete' || r.action === 'allocate') {
        try { await bp.put(`/order-service/order/${r.orderId}/status`, { orderStatusId: STATUS.ACCOUNTS_COMPLETE }); }
        catch (e) { errors.push(`${r.orderId}: status - ${e.message}`); }
      }
    }
  }
  return { results, errorsOut, applied: apply, errors, report: exchangesReport({ results, errorsOut, applied: apply, errors }) };
}
