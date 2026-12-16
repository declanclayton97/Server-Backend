// "Invoiced & complete" sweep (video 16 Dec, procedures/PRESET_INVOICED_AND_COMPLETED.md).
//
// Staff open Sales preset 468 "Invoiced & complete" 2-3 times a day: sales orders in status
// "Invoiced and Completed" whose Accounts Complete flag (PCF_ACCOUNTS, set by the reconciler)
// is Yes. When Total = Paid on a row they move it to "Accounts Complete".
//
// Rule here: status Invoiced and Completed AND PCF_ACCOUNTS true AND paid (receipts minus
// refunds/adjustments) equals the order total to the penny -> Accounts Complete.
// Flagged but not tallying -> listed for a person, never moved. Not flagged -> left alone
// (the preset doesn't show them; exchanges at paid 0 are the EXCHANGES job).

import { paced } from './pace.js';

export const STATUS = { INVOICED_COMPLETED: 4, ACCOUNTS_COMPLETE: 47 };

const pennies = v => Math.round(Number(v || 0) * 100);
const money = p => `£${(p / 100).toFixed(2)}`;

export function netPaid(payments = []) {
  let p = 0;
  for (const x of payments) {
    if (x.paymentType === 'RECEIPT') p += pennies(x.amountPaid);
    else if (x.paymentType === 'PAYMENT') p -= pennies(x.amountPaid);
    // AUTH (card authorisations) is not money received
  }
  return p;
}

// orders: BP order objects (with customFields). paymentsFor(id) -> customer-payment rows.
export function planSweep(orders, paymentsFor) {
  const move = [], person = [];
  for (const o of orders) {
    if (Number(o.orderStatus?.orderStatusId) !== STATUS.INVOICED_COMPLETED) continue;
    if (o.customFields?.PCF_ACCOUNTS !== true) continue;
    const total = pennies(o.totalValue?.total), paid = netPaid(paymentsFor(o.id));
    const row = { orderId: o.id, invoice: o.invoices?.[0]?.invoiceReference || '', total: money(total), paid: money(paid) };
    if (total === paid) move.push(row);
    else person.push({ ...row, reason: paid < total ? `short ${money(total - paid)}` : `overpaid ${money(paid - total)}` });
  }
  return { move, person };
}

export function sweepReport({ move, person, applied = false, errors = [] }) {
  const lines = [`Invoiced & complete: ${move.length} tally -> ${applied ? 'moved to' : 'would move to'} Accounts Complete; ${person.length} for a person.`];
  for (const r of move) lines.push(`  ${applied ? 'moved' : 'move'} ${r.orderId} ${r.invoice} ${r.total}`);
  for (const r of person) lines.push(`  CHECK ${r.orderId} ${r.invoice} total ${r.total} paid ${r.paid} (${r.reason})`);
  for (const e of errors) lines.push(`  ERROR ${e}`);
  return lines.join('\n');
}

// bp: { search, get, put } bound to ONE account (the caller decides which).
export async function runSweep(client, { apply = false } = {}) {
  const bp = paced(client);   // ~40 calls/min max - never crowd the shared BP budget
  const rows = await bp.search(`/order-service/order-search?orderTypeId=1&orderStatusId=${STATUS.INVOICED_COMPLETED}&pageSize=500`);
  const ids = rows.map(r => Number(r.orderId)).sort((a, b) => a - b);   // BP rejects unordered id-sets
  const orders = [];
  for (let i = 0; i < ids.length; i += 100) {
    orders.push(...await bp.get(`/order-service/order/${ids.slice(i, i + 100).join(',')}?includeOptional=customFields`));
  }
  const flagged = orders.filter(o => o.customFields?.PCF_ACCOUNTS === true).map(o => o.id);
  const pay = new Map();
  for (const id of flagged) pay.set(id, await bp.search(`/accounting-service/customer-payment-search?orderId=${id}`));
  const plan = planSweep(orders, id => pay.get(id) || []);
  const errors = [];
  if (apply) {
    for (const r of plan.move) {
      try { await bp.put(`/order-service/order/${r.orderId}/status`, { orderStatusId: STATUS.ACCOUNTS_COMPLETE }); }
      catch (e) { errors.push(`${r.orderId}: ${e.message}`); r.failed = true; }
    }
  }
  return { ...plan, applied: apply, errors, report: sweepReport({ ...plan, move: plan.move.filter(r => !r.failed), applied: apply, errors }) };
}
