// Supplier invoice -> read the PDF with Claude -> check it against our purchase order.
// Procedures: procedures/RECEIVING_INVOICE.md, PRODUCTS_RECEIVED_AND_A_PRICE_CHECK_QUERY.md.
//
// TEST PHASE: the PO check reads LIVE Brightpearl (GET only) and returns a verdict -
// "receive" or "query" with reasons. Nothing is written anywhere.
import Anthropic from '@anthropic-ai/sdk';

// Invoice vs PO differences up to this much (net, GBP) still count as a match.

export const NET_TOLERANCE = 0.005;   // Dec, 9 Dec: no tolerance (half a penny = float noise only)
// Dec, 9 Dec: dearer lines are corrected and received while the total extra is within this; over = Query.
export const DEARER_ALLOWANCE = 0.25;

const INVOICE_SCHEMA = {
  type: 'object',
  additionalProperties: false,
  required: ['invoices'],
  properties: {
    invoices: {
      type: 'array',
      items: {
        type: 'object',
        additionalProperties: false,
        required: ['supplier_name', 'document_type', 'invoice_number', 'invoice_date', 'due_date', 'our_po_numbers', 'currency', 'net_total', 'vat_total', 'gross_total', 'carriage_net', 'lines'],
        properties: {
          supplier_name: { type: 'string' },
          document_type: { type: 'string', enum: ['invoice', 'credit_note', 'other'] },
          invoice_number: { type: 'string' },
          invoice_date: { type: 'string', description: 'YYYY-MM-DD' },
          due_date: { type: ['string', 'null'], description: 'YYYY-MM-DD, or null if not printed' },
          our_po_numbers: { type: 'array', items: { type: 'string' }, description: "Tuff Workwear's own purchase order numbers quoted on the invoice (labelled e.g. Customer PO No, Your Ref, Reference, Order Ref). Usually 6 digits starting 4 or 5. NOT the supplier's own order/delivery/account numbers." },
          currency: { type: 'string' },
          net_total: { type: 'number' },
          vat_total: { type: 'number' },
          gross_total: { type: 'number' },
          carriage_net: { type: 'number', description: 'Delivery / shipping / carriage charge (net), 0 if none' },
          lines: {
            type: 'array',
            items: {
              type: 'object',
              additionalProperties: false,
              required: ['sku', 'description', 'qty', 'unit_net', 'line_net'],
              properties: {
                sku: { type: 'string', description: 'Supplier product code as printed' },
                description: { type: 'string' },
                qty: { type: 'number' },
                unit_net: { type: 'number', description: 'Net unit price after any discount' },
                line_net: { type: 'number' },
              },
            },
          },
        },
      },
    },
  },
};

const PROMPT = `This PDF was emailed to Tuff Workwear Ltd (a UK workwear retailer, the customer) by one of its suppliers.
It may contain one invoice, several separate invoices, a credit note, or something else (a statement, an order acknowledgement).
Return one entry per separate invoice or credit note in the document. If it is neither, return a single entry with document_type "other" and empty lines.
Copy numbers exactly as printed. Dates as YYYY-MM-DD (UK documents print day first).
Amounts are positive numbers even on a credit note.`;

export async function extractInvoices(pdfBase64, { client = new Anthropic() } = {}) {
  const res = await client.beta.messages.create({
    model: 'claude-opus-5-5',
    max_tokens: 16000,
    betas: ['server-side-fallback-2026-07-01'],
    fallbacks: 'default',
    output_config: { effort: 'medium', format: { type: 'json_schema', schema: INVOICE_SCHEMA } },
    messages: [{
      role: 'user',
      content: [
        { type: 'document', source: { type: 'base64', media_type: 'application/pdf', data: pdfBase64 } },
        { type: 'text', text: PROMPT },
      ],
    }],
  });
  if (res.stop_reason === 'refusal') throw new Error(`invoice reader declined: ${res.stop_details && res.stop_details.category}`);
  if (res.stop_reason === 'max_tokens') throw new Error('invoice reader ran out of room (very long PDF)');
  const text = res.content.filter(b => b.type === 'text').map(b => b.text).join('');
  return JSON.parse(text).invoices;
}

// ------------------------------------------------------------------ PO check ----
const norm = s => String(s || '').toUpperCase().replace(/[^A-Z0-9]/g, '');

// Invoice letterhead -> names the PO's supplier contact may carry instead.
const SUPPLIER_ALIASES = {
  HULTAFORS: ['SNICKERS', 'SOLIDGEAR', 'TOEGUARD'],
};
const round2 = n => Math.round(n * 100) / 100;
const gbp = n => `£${Number(n).toFixed(2)}`;

// The quoted POs plus every descendant (order-search?parentOrderId=), breadth first.
export async function poFamily(bp, roots, maxDepth = 5) {
  const seen = new Map(roots.map(o => [o.id, o]));
  let frontier = roots.map(o => o.id);
  for (let depth = 0; depth < maxDepth && frontier.length; depth++) {
    const next = [];
    for (const id of frontier) {
      let r;
      try { r = await bp(`/order-service/order-search?parentOrderId=${id}`); } catch { continue; }
      for (const row of r.results || []) {
        const cid = Number(Array.isArray(row) ? row[0] : row);
        if (cid && !seen.has(cid)) { seen.set(cid, null); next.push(cid); }
      }
    }
    if (next.length) {
      const sorted = [...next].sort((a, b) => a - b);
      for (let i = 0; i < sorted.length; i += 200) {
        const os = await bp(`/order-service/order/${sorted.slice(i, i + 200).join(',')}`);
        for (const o of Array.isArray(os) ? os : Object.values(os || {})) if (o.orderTypeCode === 'PO') seen.set(o.id, o);
      }
    }
    frontier = next;
  }
  return [...seen.values()].filter(Boolean);
}

// bp(path) = GET against LIVE Brightpearl, returns `response`.
export async function checkAgainstPo(bp, inv, { tolerance = NET_TOLERANCE, align = null } = {}) {
  const reasons = [], notes = [];
  if (inv.document_type === 'credit_note') return { verdict: 'person', reasons: ['credit note - goes to the purchase-credit procedure, not receiving'] };
  if (inv.document_type !== 'invoice') return { verdict: 'person', reasons: ['not an invoice'] };

  const poIds = [...new Set((inv.our_po_numbers || []).map(s => String(s).replace(/\D/g, '')).filter(s => /^\d{5,7}$/.test(s)))];
  if (!poIds.length) return { verdict: 'person', reasons: ['no Tuff PO number on the invoice'] };

  // Suppliers quote the ORIGINAL PO, but part-deliveries live on child POs (back-order
  // splits, parentOrderId = original). Gather each quoted PO's whole family and pick the
  // uninvoiced member(s) that fit this invoice.
  const quoted = [];
  for (const id of poIds) {
    try {
      const [o] = await bp(`/order-service/order/${id}`);
      if (!o) { reasons.push(`PO ${id} not found`); continue; }
      if (o.orderTypeCode !== 'PO') { reasons.push(`${id} is not a purchase order (${o.orderTypeCode})`); continue; }
      quoted.push(o);
    } catch (e) { reasons.push(`PO ${id} could not be read (${e.status || e.message})`); }
  }
  if (!quoted.length) return { verdict: 'person', poIds, reasons };
  const family = await poFamily(bp, quoted);
  const open = family.filter(o => !(o.invoices || []).some(i => i.invoiceReference));
  const invNetTarget = round2(Number(inv.net_total || 0));
  const fits = o => Math.abs(round2(Number((o.totalValue && o.totalValue.net) || 0)) - invNetTarget) <= tolerance;
  const skus = (inv.lines || []).map(l => norm(l.sku)).filter(Boolean);
  const hasSkus = o => skus.length && skus.every(k => Object.values(o.orderRows || {}).some(r => { const s = norm(r.productSku); return s === k || s.endsWith(k) || k.endsWith(s); }));
  let pos = open.filter(o => fits(o) && hasSkus(o));
  if (!pos.length) pos = open.filter(fits);
  if (!pos.length) pos = open.filter(hasSkus);
  if (!pos.length) pos = open.length === 1 ? open : [];
  if (family.length > quoted.length) notes.push(`PO family: ${family.map(o => `${o.id}${(o.invoices || []).some(i => i.invoiceReference) ? ' (invoiced)' : ''}`).join(', ')}`);
  if (!pos.length) {
    const why = open.length ? `none of the uninvoiced POs in the family (${open.map(o => o.id).join(', ')}) match this invoice` : `every PO in the family is already invoiced (${family.map(o => `${o.id}: ${(o.invoices || []).map(i => i.invoiceReference).join('/')}`).join('; ')})`;
    return { verdict: 'person', poIds: family.map(o => o.id), reasons: [...reasons, why], notes };
  }
  if (pos.length > 1 && !pos.every(fits)) pos = [pos[0]];

  // Supplier on the PO vs supplier on the invoice (first word is enough to catch a wrong PO).
  const supplierIds = [...new Set(pos.map(o => o.parties && o.parties.supplier && o.parties.supplier.contactId).filter(Boolean))];
  let supplierNames = [];
  if (supplierIds.length) {
    try {
      const cs = await bp(`/contact-service/contact/${supplierIds.sort((a, b) => a - b).join(',')}`);
      supplierNames = (Array.isArray(cs) ? cs : Object.values(cs || {})).map(c => (c.organisation && c.organisation.name) || `${c.firstName || ''} ${c.lastName || ''}`.trim());
    } catch { /* name check is advisory */ }
  }
  const invWord = norm((inv.supplier_name || '').split(/\s+/)[0]);
  const aliases = [invWord, ...(SUPPLIER_ALIASES[invWord] || [])];
  if (supplierNames.length && invWord && !supplierNames.some(n => aliases.some(a => norm(n).includes(a) || a.includes(norm(n).slice(0, 5))))) {
    reasons.push(`supplier on invoice "${inv.supplier_name}" doesn't look like the PO supplier "${supplierNames.join(', ')}"`);
  }

  // Already received? BP fills invoices[0].invoiceReference once an invoice is received.
  const received = pos.filter(o => (o.invoices || []).some(i => i.invoiceReference));
  if (received.length) reasons.push(`already has an invoice: ${received.map(o => `${o.id} (${o.invoices.map(i => i.invoiceReference).filter(Boolean).join(', ')})`).join('; ')}`);

  // Totals: PO net (all rows, incl. any carriage row) vs invoice net. Dec, 9 Dec: NO tolerance.
  const poNet = round2(pos.reduce((s, o) => s + Number((o.totalValue && o.totalValue.net) || 0), 0));
  const invNet = round2(Number(inv.net_total || 0));
  const diff = round2(invNet - poNet);
  const poRows = pos.flatMap(o => Object.entries(o.orderRows || {}).map(([rowId, r]) => {
    const qty = Number(r.quantity && r.quantity.magnitude || 0), net = Number(r.rowValue && r.rowValue.rowNet && r.rowValue.rowNet.value || 0);
    return { po: o.id, rowId: Number(rowId), sku: r.productSku || '', name: r.productName || '', qty, net, unit: qty ? net / qty : net };
  }));

  if (Math.abs(diff) <= tolerance) {
    // Totals agree to the penny: receive as it is. Letterhead / code differences are notes.
    notes.push(`net ${gbp(invNet)} matches PO ${gbp(poNet)}`);
    for (let i = reasons.length - 1; i >= 0; i--) if (reasons[i].startsWith('supplier on invoice')) notes.push(reasons.splice(i, 1)[0]);
    return finish({ reasons, notes, pos, inv, plan: { priceChanges: [], split: [] } });
  }

  // Totals differ: pair every invoice line with its PO row, by code first, then (supplier's
  // own codes, e.g. Ralawise) by asking Claude to pair the rest.
  const pairs = new Map();   // invoice line index -> poRow
  const usedRows = new Set();
  (inv.lines || []).forEach((l, i) => {
    const k = norm(l.sku);
    const row = k && poRows.find(r => !usedRows.has(r) && (norm(r.sku) === k || norm(r.sku).endsWith(k) || k.endsWith(norm(r.sku))));
    if (row) { pairs.set(i, row); usedRows.add(row); }
  });
  const unpairedIdx = (inv.lines || []).map((_, i) => i).filter(i => !pairs.has(i));
  if (unpairedIdx.length && align) {
    const freeRows = poRows.filter(r => !usedRows.has(r));
    const map = await align(unpairedIdx.map(i => inv.lines[i]), freeRows);
    map.forEach((rowIdx, j) => {
      const row = rowIdx == null ? null : freeRows[rowIdx];
      if (row && !usedRows.has(row)) { pairs.set(unpairedIdx[j], row); usedRows.add(row); }
    });
    notes.push(`${unpairedIdx.length} line(s) paired by description (supplier's own codes)`);
  }

  const problems = [], dearer = [], priceChanges = [], split = [];
  (inv.lines || []).forEach((l, i) => {
    const row = pairs.get(i);
    if (!row) { problems.push(`${l.sku || l.description} x${l.qty} (${gbp(l.line_net)}) is not on the PO`); return; }
    const q = Number(l.qty), unit = Number(l.unit_net);
    if (q > row.qty) problems.push(`${l.sku}: ${q} invoiced but only ${row.qty} ordered`);
    if (Math.abs(unit - row.unit) > 0.005) {
      const change = { po: row.po, rowId: row.rowId, sku: row.sku, from: round2(row.unit), to: round2(unit), qty: Math.min(q, row.qty) };
      priceChanges.push(change);
      if (unit > row.unit) dearer.push(change);
    }
    if (q < row.qty) split.push({ po: row.po, rowId: row.rowId, sku: row.sku, qty: row.qty - q, unit: round2(row.unit) });
  });
  for (const row of poRows) if (!usedRows.has(row)) split.push({ po: row.po, rowId: row.rowId, sku: row.sku, qty: row.qty, unit: round2(row.unit), wholeRow: true });

  // After the changes the PO must equal the invoice exactly, or something is unexplained
  // (carriage, a surcharge, a line we couldn't pair).
  const linesNet = round2((inv.lines || []).reduce((s, l) => s + Number(l.line_net || 0), 0));
  if (!problems.length && Math.abs(linesNet - invNet) > tolerance) problems.push(`invoice lines add up to ${gbp(linesNet)} but the invoice net is ${gbp(invNet)} (carriage/surcharge ${gbp(invNet - linesNet)}?)`);

  // Dec, 9 Dec: dearer lines are corrected too while the TOTAL extra charged is within 25p;
  // anything over goes to Query.
  const dearerExtra = round2(dearer.reduce((s, c) => s + (c.to - c.from) * c.qty, 0));
  if (dearerExtra > DEARER_ALLOWANCE + 0.005) {
    reasons.push(`PRICE: ${dearer.length} line(s) invoiced dearer than the PO, +${gbp(dearerExtra)} in total (invoice net ${gbp(invNet)} vs PO net ${gbp(poNet)})`,
      ...dearer.map(c => `${c.sku}: ${gbp(c.to)} each invoiced vs ${gbp(c.from)} on PO`));
  } else if (problems.length) {
    reasons.push(...problems);
    return { verdict: 'person', poIds: pos.map(o => o.id), reasons, notes };
  } else {
    // Cheaper and/or part-invoice: correct the PO, split the rest off, then receive.
    for (let i = reasons.length - 1; i >= 0; i--) if (reasons[i].startsWith('supplier on invoice')) notes.push(reasons.splice(i, 1)[0]);
    if (priceChanges.length) {
      const saved = round2(priceChanges.reduce((s, c) => s + (c.from - c.to) * c.qty, 0));
      notes.push(`PO prices corrected to the invoice: ${saved >= 0 ? `${gbp(saved)} cheaper` : `${gbp(-saved)} dearer`} overall${dearer.length ? ` (${dearer.length} line(s) dearer by ${gbp(dearerExtra)}, within the 25p allowance)` : ''}`);
    }
    if (split.length) notes.push(`part-invoice - ${split.length} line(s) move to a new child PO`);
  }
  return finish({ reasons, notes, pos, inv, plan: { priceChanges, split } });
}

function finish({ reasons, notes, pos, inv, plan }) {
  const query = reasons.some(r => r.startsWith('PRICE'));
  return {
    verdict: query ? 'query' : reasons.length ? 'person' : 'receive',
    poIds: pos.map(o => o.id),
    reasons, notes,
    plan: query ? { status: 'Query', supplierRefSuffix: 'PRICE' }
      : { ...plan, invoiceReference: inv.invoice_number, taxDate: inv.invoice_date || null, dueDate: inv.due_date || null, attachPdf: true, receiveInvoice: true },
  };
}

// Pair invoice lines (supplier's own codes) with PO rows (our codes) by description,
// colour, size and quantity. Returns, per invoice line, the PO row index or null.
export async function alignLines(invLines, poRows, { client = new Anthropic() } = {}) {
  const schema = { type: 'object', additionalProperties: false, required: ['pairs'], properties: { pairs: { type: 'array', items: { type: 'object', additionalProperties: false, required: ['invoice_line', 'po_row'], properties: { invoice_line: { type: 'integer' }, po_row: { type: ['integer', 'null'] } } } } } };
  const text = `Pair each supplier invoice line with the purchase-order row for the same product (same style, colour and size; the codes are written differently). Each PO row can be used at most once. Use null when no row is the same product - never guess.

INVOICE LINES:
${invLines.map((l, i) => `${i}: ${l.sku} | ${l.description} | qty ${l.qty} | ${l.unit_net} each`).join('\n')}

PO ROWS:
${poRows.map((r, i) => `${i}: ${r.sku} | ${r.name} | qty ${r.qty} | ${round2(r.unit)} each`).join('\n')}`;
  const res = await client.beta.messages.create({
    model: 'claude-opus-5-5', max_tokens: 16000,
    betas: ['server-side-fallback-2026-07-01'], fallbacks: 'default',
    output_config: { effort: 'medium', format: { type: 'json_schema', schema } },
    messages: [{ role: 'user', content: text }],
  });
  if (res.stop_reason === 'refusal' || res.stop_reason === 'max_tokens') return invLines.map(() => null);
  const pairs = JSON.parse(res.content.filter(b => b.type === 'text').map(b => b.text).join('')).pairs || [];
  const out = invLines.map(() => null);
  for (const p of pairs) if (p.invoice_line >= 0 && p.invoice_line < out.length && (p.po_row == null || (p.po_row >= 0 && p.po_row < poRows.length))) out[p.invoice_line] = p.po_row;
  return out;
}

export function reportText(results) {
  const out = [];
  for (const r of results) {
    const i = r.invoice;
    out.push(`${i.supplier_name} ${i.document_type === 'invoice' ? 'invoice' : i.document_type} ${i.invoice_number} dated ${i.invoice_date} - net ${gbp(i.net_total)}, VAT ${gbp(i.vat_total)}, total ${gbp(i.gross_total)}`);
    out.push(`  PO: ${(r.check.poIds || i.our_po_numbers || []).join(', ') || 'none'}   ->   ${r.check.verdict === 'receive' ? 'WOULD RECEIVE' : r.check.verdict === 'query' ? 'WOULD SET TO QUERY' : 'NEEDS A PERSON'}`);
    for (const s of r.check.reasons || []) out.push(`  ! ${s}`);
    for (const s of r.check.notes || []) out.push(`  - ${s}`);
    const p = r.check.plan || {};
    if (r.check.verdict === 'receive') {
      for (const c of p.priceChanges || []) out.push(`  would correct PO ${c.po} ${c.sku}: ${gbp(c.from)} -> ${gbp(c.to)} each (x${c.qty})`);
      if ((p.split || []).length) out.push(`  would move to a new child PO: ${p.split.map(s => `${s.sku} x${s.qty} (${gbp(s.unit * s.qty)})`).join(', ')}`);
      out.push(`  would set: tax date ${i.invoice_date}, payment due ${i.due_date || '(supplier terms)'}, supplier invoice ${i.invoice_number}, attach PDF, receive invoice`);
    }
    out.push('');
  }
  return out.join('\n');
}
