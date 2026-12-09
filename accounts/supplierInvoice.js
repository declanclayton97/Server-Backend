// Supplier invoice -> read the PDF with Claude -> check it against our purchase order.
// Procedures: procedures/RECEIVING_INVOICE.md, PRODUCTS_RECEIVED_AND_A_PRICE_CHECK_QUERY.md.
//
// TEST PHASE: the PO check reads LIVE Brightpearl (GET only) and returns a verdict -
// "receive" or "query" with reasons. Nothing is written anywhere.
import Anthropic from '@anthropic-ai/sdk';

// Invoice vs PO differences up to this much (net, GBP) still count as a match.
// Dec to confirm the real tolerance.
export const NET_TOLERANCE = 0.50;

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
export async function checkAgainstPo(bp, inv, { tolerance = NET_TOLERANCE } = {}) {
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

  // Totals: PO net (all rows, incl. any carriage row) vs invoice net.
  const poNet = round2(pos.reduce((s, o) => s + Number((o.totalValue && o.totalValue.net) || 0), 0));
  const invNet = round2(Number(inv.net_total || 0));
  const diff = round2(invNet - poNet);
  // Lines: SKU on the PO row vs the invoice line. Some suppliers' codes match ours, some
  // (Ralawise) don't - unmatched codes only matter when the totals disagree.
  const poRows = pos.flatMap(o => Object.values(o.orderRows || {}).map(r => ({ po: o.id, sku: r.productSku || '', name: r.productName || '', qty: Number(r.quantity && r.quantity.magnitude || 0), net: Number(r.rowValue && r.rowValue.rowNet && r.rowValue.rowNet.value || 0), unit: Number(r.rowValue && r.rowValue.rowNet && r.rowValue.rowNet.value || 0) / (Number(r.quantity && r.quantity.magnitude) || 1) })));
  const lineIssues = [], used = new Set();
  let allFound = (inv.lines || []).length > 0, samePrices = true;
  for (const l of inv.lines || []) {
    const k = norm(l.sku);
    const row = k && poRows.find(r => !used.has(r) && (norm(r.sku) === k || norm(r.sku).endsWith(k) || k.endsWith(norm(r.sku))));
    if (!row) { allFound = false; lineIssues.push(`${l.sku || l.description}: code not on the PO`); continue; }
    used.add(row);
    if (Number(l.qty) !== row.qty) lineIssues.push(`${l.sku}: qty ${l.qty} invoiced vs ${row.qty} ordered`);
    if (Math.abs(Number(l.unit_net) - row.unit) > 0.01) { samePrices = false; lineIssues.push(`${l.sku}: ${gbp(l.unit_net)} each invoiced vs ${gbp(row.unit)} on PO`); }
  }

  if (Math.abs(diff) <= tolerance) {
    notes.push(`net ${gbp(invNet)} matches PO ${gbp(poNet)}${diff ? ` (within ${gbp(tolerance)})` : ''}`);
    notes.push(...lineIssues.map(s => `line: ${s}`));
    // Totals agree exactly-ish, so a letterhead/supplier-name difference is only a note.
    for (let i = reasons.length - 1; i >= 0; i--) if (reasons[i].startsWith('supplier on invoice')) notes.push(reasons.splice(i, 1)[0]);
  } else if (diff < 0 && allFound && samePrices && used.size < poRows.length) {
    // Every invoiced line is on the PO at the PO price; the PO just has more on it.
    const missing = poRows.filter(r => !used.has(r));
    reasons.push(`PART: invoice covers only part of PO ${pos.map(o => o.id).join(', ')} - not invoiced yet: ${missing.map(r => `${r.sku} x${r.qty} (${gbp(r.net)})`).join(', ')}. The PO needs splitting before this can be received.`);
  } else {
    reasons.push(`PRICE: invoice net ${gbp(invNet)} vs PO net ${gbp(poNet)} (${diff > 0 ? '+' : ''}${gbp(diff)}${diff < 0 ? ', invoice is CHEAPER' : ''})`);
    const priced = lineIssues.filter(s => !s.endsWith('code not on the PO'));
    reasons.push(...priced);
    const unmatched = lineIssues.length - priced.length;
    if (unmatched) notes.push(`${unmatched} invoice line code(s) don't match PO codes (supplier's own codes), so lines couldn't be compared one by one`);
  }

  const invoiceDate = inv.invoice_date || null;
  return {
    verdict: reasons.some(r => r.startsWith('PART')) ? 'person' : reasons.length ? 'query' : 'receive',
    poIds: pos.map(o => o.id),
    reasons, notes,
    wouldSet: reasons.length ? { status: 'Query', supplierRefSuffix: reasons.some(r => r.startsWith('PRICE')) ? 'PRICE' : null }
      : { invoiceReference: inv.invoice_number, taxDate: invoiceDate, dueDate: inv.due_date || null, attachPdf: true, receiveInvoice: true },
  };
}

export function reportText(results) {
  const out = [];
  for (const r of results) {
    const i = r.invoice;
    out.push(`${i.supplier_name} ${i.document_type === 'invoice' ? 'invoice' : i.document_type} ${i.invoice_number} dated ${i.invoice_date} - net ${gbp(i.net_total)}, VAT ${gbp(i.vat_total)}, total ${gbp(i.gross_total)}`);
    out.push(`  PO: ${(r.check.poIds || i.our_po_numbers || []).join(', ') || 'none'}   ->   ${r.check.verdict === 'receive' ? 'WOULD RECEIVE' : r.check.verdict === 'query' ? 'WOULD SET TO QUERY' : 'NEEDS A PERSON'}`);
    for (const s of r.check.reasons || []) out.push(`  ! ${s}`);
    for (const s of r.check.notes || []) out.push(`  - ${s}`);
    if (r.check.verdict === 'receive') out.push(`  would set: tax date ${i.invoice_date}, payment due ${i.due_date || '(supplier terms)'}, supplier invoice ${i.invoice_number}, attach PDF, receive invoice`);
    out.push('');
  }
  return out.join('\n');
}
