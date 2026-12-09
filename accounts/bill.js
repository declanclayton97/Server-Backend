// "Please add a bill" -> Brightpearl bank payment (journal type BP).
// Procedure: procedures/ADDING_A_BILL.md. Credits the card account, debits the
// expense nominal (net) and VAT control 2201 (VAT), exactly like the manual entry.
import { messageText, firstAmount, firstUkDate, round2 } from './email.js';

export const BILL_DEFAULTS = {
  cardNominal: '1225',      // HSBC Commercial C/C - the company card in the video
  expenseNominal: '6900',   // Other Expense
  vatNominal: '2201',
  vatRate: 0.2,
};

const KNOWN_SUPPLIERS = ['ebay', 'amazon', 'screwfix', 'toolstation', 'argos', 'currys', 'b&q', 'wickes', 'costco', 'paypal'];

export function parseBill({ subject = '', body = '', date } = {}) {
  const text = messageText(body);
  const all = `${subject}\n${text}`;
  const lower = all.toLowerCase();
  const problems = [];

  const gross = firstAmount(all);
  if (gross == null || !(gross > 0)) problems.push('no amount found');

  // Card / bank used. Only the company card is automatic for now.
  let bank = null;
  if (/\b(credit card|company card|card)\b/.test(lower)) bank = BILL_DEFAULTS.cardNominal;
  else problems.push('payment method not stated (expected e.g. "paid on credit card")');

  const supplier = KNOWN_SUPPLIERS.find(s => new RegExp(`\\b${s.replace('&', '\\&')}\\b`).test(lower)) || null;
  if (!supplier) problems.push('supplier not recognised');

  const ref = (all.match(/\border\s*(?:no\.?|number|#)?\s*[:\-]?\s*([A-Z0-9][A-Z0-9\-]{3,})/i) || [])[1] || null;

  // Item = the line that names the supplier/order, minus those words and the amount.
  const lines = text.split('\n').map(l => l.trim()).filter(Boolean)
    .filter(l => !/^please add a bill/i.test(l) && !/^paid\b/i.test(l) && !/^£?\s*[0-9.,]+\s*$/.test(l));
  let item = lines.find(l => supplier && l.toLowerCase().includes(supplier)) || lines[0] || '';
  item = item.replace(new RegExp(supplier || '^$', 'i'), '').replace(/\border\s*(no\.?|number|#)?\s*[:\-]?\s*[A-Z0-9\-]+/i, '')
    .replace(/£\s*[0-9.,]+/, '').replace(/\binc(l|luding)?\.?\s*vat\b/i, '').replace(/[-–,]+/g, ' ').replace(/\s+/g, ' ').trim();

  const noVat = /\b(no vat|zero[- ]rated|vat exempt|exempt)\b/.test(lower);
  const exVat = /\b(ex|exc|excl|excluding)\.?\s*vat\b|\+\s*vat\b/.test(lower);
  let net = null, vat = 0;
  if (gross != null) {
    if (noVat) net = gross;
    else if (exVat) { net = gross; vat = round2(gross * BILL_DEFAULTS.vatRate); }
    else { net = round2(gross / (1 + BILL_DEFAULTS.vatRate)); vat = round2(gross - net); }
  }
  const total = net == null ? null : round2(net + vat);

  const taxDate = firstUkDate(text) || (date ? new Date(date).toISOString().slice(0, 10) : null);
  if (!taxDate) problems.push('no date');

  const description = [supplier && supplier.toUpperCase(), item && item.toUpperCase(), ref].filter(Boolean).join(' / ').slice(0, 120);

  return { ok: problems.length === 0, problems, supplier, item, ref, gross, net, vat, total, taxCode: noVat ? 'T0' : 'T20', bank, taxDate, description };
}

export function billJournal(p) {
  const debits = [{ nominalCode: BILL_DEFAULTS.expenseNominal, change: { value: p.net }, taxCode: p.taxCode }];
  if (p.vat > 0) debits.push({ nominalCode: BILL_DEFAULTS.vatNominal, change: { value: p.vat }, taxCode: p.taxCode });
  return {
    description: p.description,
    journalTypeCode: 'BP',
    taxDate: p.taxDate,
    currencyId: 1,
    exchangeRate: 1,
    credits: [{ nominalCode: p.bank, change: { value: p.total }, taxCode: 'T9' }],
    debits,
  };
}

// Same description + amount + date already posted as a bank payment = duplicate.
async function findDuplicate(bp, p) {
  // journal-search has no description column and silently ignores unknown filters
  // (taxDate), so filter on journalDate + bank nominal, then read each candidate.
  const rows = await bp.search(`/accounting-service/journal-search?journalType=BP&journalDate=${p.taxDate}/${p.taxDate}&nominalCode=${p.bank}&pageSize=500`);
  const ids = [...new Set(rows.filter(r => String(r.nominalCode) === p.bank && Number(r.journalCredit) === p.total).map(r => r.journalId))];
  for (const id of ids) {
    const j = (await bp.get(`/accounting-service/journal/${id}`)).journals[0];
    if ((j.description || '').trim().toUpperCase() === p.description.toUpperCase()) return { journalId: id };
  }
  return null;
}

export async function runBill(bp, email, { execute = false } = {}) {
  const p = parseBill(email);
  if (!p.ok) return { status: 'needs-person', reason: p.problems.join('; '), parsed: p };
  const journal = billJournal(p);
  let dup = null;
  try { dup = await findDuplicate(bp, p); } catch (e) { return { status: 'error', reason: 'duplicate check failed: ' + e.message, parsed: p }; }
  if (dup) return { status: 'already-done', reason: `bank payment journal ${dup.journalId} already matches`, parsed: p };
  if (!execute) return { status: 'dry-run', wouldPost: journal, parsed: p };
  const id = await bp.post('/accounting-service/journal', journal);
  return { status: 'done', journalId: id, parsed: p };
}
