// Allocate a sales credit against an exchange invoice at zero payment - the
// "Allocate payment" screen staff use (EXCHANGES.md part 3). No bank account, payment
// total 0.00: BP posts one SR journal 1100 dr SC / cr SI and marks both paid.
// Screen job (no public API does this as one journal). Test account only until Dec OKs.

import { BP_HOST } from '../bpWebSession.js';
import { transport, csrfOf } from './poReceive.js';

const ROW = /<input[^>]*name="invoices\[(row_\d+)\]\[([^\]]+)\]\[(\w+)\]"[^>]*>/g;
const ATTRS = { value: /\svalue="([^"]*)"/, disabled: /\sdisabled(?:="[^"]*")?/ };
const attr = (tag, a) => { const m = tag.match(ATTRS[a]); return m ? (m[1] ?? '') : undefined; };

export const pageUrl = contactId => `${BP_HOST}/p.php?p=accounts:allocate-payment:show-invoices&type=customer&contact-id=${contactId}&currency_id=1`;

// Rows on the page: { row, ref, outstanding (pennies), orderId }.
export function readRows(html) {
  const rows = new Map();
  for (const m of html.matchAll(ROW)) {
    const [tag, row, ref, field] = m;
    if (attr(tag, 'disabled') !== undefined) continue;   // 'due' is disabled - browsers don't send it
    const r = rows.get(row) || { row, ref, fields: [] };
    r.fields.push([field, attr(tag, 'value') ?? '']);
    if (field === 'outstanding') r.outstanding = Math.round(Number(attr(tag, 'value')) * 100);
    if (field === 'trans_id') r.orderId = Number(attr(tag, 'value'));
    rows.set(row, r);
  }
  return [...rows.values()];
}

// The form exactly as the browser sends it after Pay/unpay on the two rows.
export function buildPairs(html, { contactId, siRef, scRef, amount, date }) {
  const rows = readRows(html);
  const si = rows.find(r => r.ref === siRef), sc = rows.find(r => r.ref === scRef);
  if (!si || !sc) throw new Error(`allocation page has no ${!si ? siRef : scRef} outstanding`);
  if (si.outstanding !== amount || sc.outstanding !== -amount) throw new Error(`outstanding ${si.outstanding / 100} / ${sc.outstanding / 100} not ±${amount / 100}`);
  const pay = (amount / 100).toFixed(2);
  const pairs = [['bank_account', ''], ['date', date], ['payment_total', '0.00'], ['adjustment_code', ''], ['referenceNumber', '']];
  for (const r of rows) {
    for (const [f, v] of r.fields) {
      const val = f === 'payment_amount' ? (r === si || r === sc ? pay : '') : v;
      pairs.push([`invoices[${r.row}][${r.ref}][${f}]`, val]);
    }
  }
  pairs.push(['action', 'enter_payment'], ['customers_id', String(contactId)], ['contact_type', 'customer']);
  const token = csrfOf(html);
  if (token) pairs.push(['__fc_csrf_token', token]);
  return pairs;
}

const ukDate = d => { const x = new Date(d); return `${String(x.getDate()).padStart(2, '0')}/${String(x.getMonth() + 1).padStart(2, '0')}/${x.getFullYear()}`; };

// For runExchanges({ allocate }): so/sc are BP order objects, amount in pennies.
export function makeAllocator(client) {
  const web = transport(client);
  return async (so, sc, amount) => {
    const contactId = so.parties?.billing?.contactId ?? so.parties?.customer?.contactId;
    const url = pageUrl(contactId);
    const html = await web.get(url);
    const pairs = buildPairs(html, { contactId, siRef: so.invoices[0].invoiceReference, scRef: sc.invoices[0].invoiceReference, amount, date: ukDate(Date.now()) });
    const res = await web.post(url, pairs, { urlencoded: true });
    const body = res.html || '';
    if (/denied/i.test(res.location || '') || /scode=denied/i.test(body)) throw new Error('allocation screen denied for this login');
    if (!/Payment entered OK/i.test(body) && res.status === 200) throw new Error('BP did not confirm the payment');
    return { ref: (body.match(/Payment entered OK\s*:\s*ref\s*(\d+)/i) || [])[1] || null };
  };
}
