// Customer asks for a copy of an invoice -> find the order -> email BP's invoice PDF.
// Procedure: procedures/invoice_requested_from_customer.md.
// Sending goes through BP's own Email/Print screen (template_print.php), which needs a
// BP web login; until that is wired the job stops at "would send" (dry run).
import { messageText } from './email.js';

// "SI-365616" is an invoice number. People also write the order number, sometimes
// with an SI- prefix ("SI-436911"), so every candidate is tried both ways.
export function parseInvoiceRequest({ subject = '', body = '' } = {}) {
  const text = `${subject}\n${messageText(body)}`;
  const refs = [...new Set([...text.matchAll(/\b(?:SI|INV)[-\s]?(\d{5,7})\b/gi)].map(m => m[1]))];
  const bare = [...new Set([...text.matchAll(/(?<![-\w])(\d{6})(?![-\w])/g)].map(m => m[1]))].filter(n => !refs.includes(n));
  return { invoiceNumbers: refs, orderNumbers: bare };
}

async function orderForInvoiceRef(bp, ref) {
  const rows = await bp.search(`/accounting-service/journal-search?invoiceReference=SI-${ref}&pageSize=5`);
  const hit = rows.find(r => r.orderId);
  return hit ? Number(hit.orderId) : null;
}

async function loadOrder(bp, id) {
  try { const r = await bp.get(`/order-service/order/${id}`); return r && r[0]; } catch { return null; }
}

export async function resolveInvoiceRequest(bp, email) {
  const p = parseInvoiceRequest(email);
  const found = [];
  for (const n of p.invoiceNumbers) {
    const oid = await orderForInvoiceRef(bp, n);
    if (oid) found.push({ how: `invoice SI-${n}`, orderId: oid });
    else {
      // Not an invoice number - maybe an order number written with SI- in front.
      const o = await loadOrder(bp, n);
      if (o) found.push({ how: `order ${n} (written as SI-${n})`, orderId: o.id });
    }
  }
  for (const n of p.orderNumbers) {
    const o = await loadOrder(bp, n);
    if (o) found.push({ how: `order ${n}`, orderId: o.id });
  }
  const orders = [];
  for (const f of found) {
    if (orders.some(o => o.orderId === f.orderId)) continue;
    const o = await loadOrder(bp, f.orderId);
    const inv = (o && o.invoices || [])[0] || {};
    orders.push({
      ...f,
      invoiceRef: inv.invoiceReference || null,
      taxDate: inv.taxDate ? inv.taxDate.slice(0, 10) : null,
      customerContactId: o && o.parties && o.parties.customer && o.parties.customer.contactId,
      customer: o && o.parties && o.parties.customer && (o.parties.customer.companyName || 'individual customer'),
      customerEmail: o && o.parties && o.parties.customer && o.parties.customer.email || null,
      total: o && o.totalValue && o.totalValue.total,
    });
  }
  return { parsed: p, orders };
}

// sendDoc(order) -> { sent, error } emails BP's invoice PDF for one order. Injected so
// the caller decides the recipient (TEST PHASE: always our own Gmail, never the customer).
export async function runInvoiceRequest(bp, email, { execute = false, sendDoc = null } = {}) {
  const r = await resolveInvoiceRequest(bp, email);
  if (!r.orders.length) return { status: 'needs-person', reason: 'no invoice or order number found that exists in Brightpearl', ...r };
  const notInvoiced = r.orders.filter(o => !o.invoiceRef);
  if (notInvoiced.length) return { status: 'needs-person', reason: `order ${notInvoiced.map(o => o.orderId).join(', ')} has no invoice yet`, ...r };
  const wouldEmail = r.orders.map(o => ({ orderId: o.orderId, invoiceRef: o.invoiceRef }));
  if (!execute || !sendDoc) return { status: 'dry-run', wouldEmail, ...r };
  const sent = [];
  for (const o of r.orders) {
    const s = await sendDoc(o);
    sent.push({ orderId: o.orderId, invoiceRef: o.invoiceRef, ...s });
    if (!s.sent) return { status: 'needs-person', reason: `sending ${o.invoiceRef} failed: ${s.error || 'unknown'}`, sent, ...r };
  }
  return { status: 'done', reason: `emailed ${sent.map(s => s.invoiceRef).join(', ')}`, sent, ...r };
}
