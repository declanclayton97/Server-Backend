// Payment Reconciler - server port of the Python script that ran nightly on the CCTV PC
// ("API Accounts Reconciler", emailed 03:17 from info@). Same inputs, same matching, same
// output files, plus the headerless Brightpearl import files accounts used to make by hand
// in Excel (procedures/BRAINTREE_*, PAYPAL_*, ANOMOLLIES_*).
//
// READ-ONLY (Dec, 9 Dec 2026): the original also wrote PCF_ACCOUNTS / PCF_DATESEEN on every
// matched order. This port never writes to Brightpearl - brightpearl_update_report says what
// it WOULD have set, so the two can run side by side and be compared.
//
// Deliberate differences from the Python, so the comparison can be read:
//  1. BP order-search is paged properly (firstResult). The original passed `page=`, which BP
//     ignores, so it only ever saw the first page of orders in the window.
//  2. A payment with no order number is never matched. In the original a blank key matched
//     any BP order with a blank reference and was booked against whichever came first.
//
// Pure logic + injected fetchers (deps) so it can be tested without any network.

// ---------------------------------------------------------------- helpers ----
export function normalizeRef(v) {
  if (v == null) return '';
  let ref = String(v).trim();
  if (!ref || ref.toLowerCase() === 'nan') return '';
  if (ref.endsWith('.0') && /^-?\d+$/.test(ref.slice(0, -2))) ref = ref.slice(0, -2);
  if (ref.startsWith('#')) ref = ref.slice(1);
  if (ref.includes(' - ')) ref = ref.split(' - ')[0];
  ref = ref.toLowerCase();
  const m = ref.match(/^0*(\d+)$/);
  return m && ref.length > 1 ? m[1] : ref;
}

export function cleanOrderId(v) {
  if (v == null) return '';
  const s = String(v).trim();
  return s.endsWith('.0') && /^-?\d+$/.test(s.slice(0, -2)) ? s.slice(0, -2) : s;
}

const TS_SUFFIX = /\s+\d{4}\/\d{1,2}\/\d{1,2}\s+\d{1,2}:\d{2}:\d{1,2}$/;
export const stripTimestamp = s => String(s || '').replace(TS_SUFFIX, '').trim();

const toInt = v => { const s = String(v ?? '').trim(); return /^-?\d+$/.test(s) ? parseInt(s, 10) : null; };

// ISO in Europe/London with offset, like Python's astimezone(LOCAL_TZ).isoformat().
export function londonIso(input) {
  const d = input instanceof Date ? input : new Date(input);
  if (Number.isNaN(d.getTime())) return '';
  const parts = Object.fromEntries(new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Europe/London', year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23',
  }).formatToParts(d).map(p => [p.type, p.value]));
  const local = Date.UTC(+parts.year, +parts.month - 1, +parts.day, +parts.hour, +parts.minute, +parts.second);
  const off = Math.round((local - Math.floor(d.getTime() / 1000) * 1000) / 60000);
  const sign = off < 0 ? '-' : '+';
  const hh = String(Math.floor(Math.abs(off) / 60)).padStart(2, '0'), mm = String(Math.abs(off) % 60).padStart(2, '0');
  return `${parts.year}-${parts.month}-${parts.day}T${parts.hour}:${parts.minute}:${parts.second}${sign}${hh}:${mm}`;
}

export function ukDate(d = new Date()) {
  return new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/London', year: 'numeric', month: '2-digit', day: '2-digit' }).format(d);
}

export function addDays(iso, n) {
  const d = new Date(`${iso}T00:00:00Z`); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10);
}

const utcDateOf = iso => { const d = new Date(iso); return Number.isNaN(d.getTime()) ? null : d.toISOString().slice(0, 10); };
const ownDateOf = iso => (iso ? String(iso).slice(0, 10) : null);   // date in the string's own offset
const num = v => { const n = parseFloat(String(v ?? '').replace(/,/g, '')); return Number.isFinite(n) ? n : null; };

export function toCsv(header, rows, { withHeader = true } = {}) {
  const q = v => {
    const s = v == null ? '' : String(v);
    return /[",\r\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
  };
  const lines = rows.map(r => header.map(h => q(r[h])).join(','));
  return (withHeader ? [header.join(','), ...lines] : lines).join('\r\n') + '\r\n';
}

// -------------------------------------------------- Brightpearl import files ----
// Same rules as Accounts-Automation/reconciler/import_files.py (the Excel steps).
export function importRows(rows, reportDate, rule) {
  const out = [], skipped = { other_day: 0, negative: 0, no_reference: 0, bad_amount: 0 };
  for (const r of rows) {
    const day = String(r.created_at || '').slice(0, 10);
    if (day !== reportDate) { skipped.other_day++; continue; }
    const amt = num(r.amount);
    if (amt == null) { skipped.bad_amount++; continue; }
    const ref = cleanOrderId(r.salesOrderId);
    if (rule === 'payments' && amt <= 0) { skipped.negative++; continue; }
    if (!ref) { skipped.no_reference++; continue; }
    out.push({ date: day, reference: ref, amount: amt.toFixed(2) });
  }
  return { out, skipped };
}

export function anomalyImportRows(anomalies, reportDate) {
  const day = addDays(reportDate, -1);   // what accounts types in by hand (report date - 1)
  return anomalies
    .filter(a => String(a.type || '').toLowerCase().startsWith('unmatched braintree'))
    .map(a => ({ date: day, reference: cleanOrderId(a.order_id), amount: num(a.amount) }))
    .filter(a => a.reference && a.amount != null)
    .map(a => ({ ...a, amount: a.amount.toFixed(2) }));
}

// ------------------------------------------------------------------- matching ----
// Each payment matches the first BP order whose customer reference, else whose own id,
// equals its normalised order number. Blank keys never match (difference 2 above).
export function matchPayments(payments, bpOrders) {
  const byRef = new Map(), byId = new Map();
  for (const o of bpOrders) {
    const rk = normalizeRef(o.customerRef);
    if (rk && !byRef.has(rk)) byRef.set(rk, o);
    const ik = String(o.salesOrderId);
    if (!byId.has(ik)) byId.set(ik, o);
  }
  const matched = [], unmatched = [];
  for (const p of payments) {
    const k = p.match_key;
    const o = k ? (byRef.get(k) || byId.get(k)) : null;
    if (o) matched.push({ ...p, salesOrderId: o.salesOrderId }); else unmatched.push(p);
  }
  return { matched, unmatched };
}

export function isRecentlyProcessed(fields, targetDate) {
  const hasAccounts = !!(fields && fields.PCF_ACCOUNTS);
  const seen = fields && fields.PCF_DATESEEN;
  if (!seen) return false;   // has_accounts && has_dateseen with no date = false
  const d = String(seen).split('T')[0];
  if (!/^\d{4}-\d{2}-\d{2}$/.test(d)) return hasAccounts;
  const diff = Math.round((Date.parse(`${targetDate}T00:00:00Z`) - Date.parse(`${d}T00:00:00Z`)) / 86400000);
  return diff >= 0 && hasAccounts && diff <= 7;
}

export function duplicatePayments(btSales) {
  const groups = new Map();
  for (const t of btSales) {
    const amt = num(t.amount);
    if (!t.customer_name || amt == null) continue;   // pandas groupby drops NaN keys
    const k = `${t.customer_name}\u0000${amt}`;
    if (!groups.has(k)) groups.set(k, []);
    groups.get(k).push(t);
  }
  // pandas filter keeps original row order
  const dupIds = new Set([...groups.values()].filter(g => g.length > 1).flat().map(t => t.transaction_id));
  return btSales.filter(t => dupIds.has(t.transaction_id)).map(t => ({ type: 'Duplicate Payment', transaction_id: t.transaction_id, order_id: t.order_id, amount: num(t.amount), customer_name: t.customer_name, created_at: t.created_at }));
}

// ----------------------------------------------------------------------- run ----
const PAYPAL_METHODS = new Set(['paypal_account', 'paypal_direct', 'paypal_direct_refund']);

/**
 * deps:
 *   braintree(kind, startIso, endIso) -> [{ id, orderId, amount, createdAt, status, paymentInstrumentType, captureId, customerName }]
 *        kind = 'sale' | 'refund'
 *   paypal(kind, startIso, endIso)    -> raw PayPal transaction_details (kind = 'sales'|'refunds'|'withdrawals')
 *   bp(path)                          -> BP `response` (GET only); throws { status } on HTTP error
 *   log(msg)
 */
export async function runReconciler(reportDate, deps) {
  const log = deps.log || (() => {});
  const start = `${addDays(reportDate, -1)}T00:00:00Z`;
  const end = `${addDays(reportDate, 1)}T23:59:59Z`;
  const validDates = new Set([addDays(reportDate, -1), reportDate, addDays(reportDate, 1)]);
  const stats = {};

  // --- 1. Braintree sales + refunds
  const btRow = t => {
    const method = t.paymentInstrumentType || 'Unknown';
    return {
      transaction_id: method === 'paypal_account' && t.captureId ? t.captureId : t.id,
      order_id: cleanOrderId(stripTimestamp(t.orderId)),
      amount: String(t.amount),
      created_at: londonIso(t.createdAt),
      status: t.status,
      customer_name: t.customerName || '',
      payment_method: method,
    };
  };
  const btSales = (await deps.braintree('sale', start, end)).map(btRow);
  const btRefundsAll = (await deps.braintree('refund', start, end)).map(t => {
    const r = btRow(t);
    return { ...r, amount: (-num(t.amount)).toFixed(2), salesOrderId: r.order_id };
  });
  stats.braintreeSales = btSales.length; stats.braintreeRefunds = btRefundsAll.length;

  const btPaypalRefunds = btRefundsAll.filter(r => r.payment_method === 'paypal_account');
  const cardRefunds = btRefundsAll.filter(r => r.payment_method !== 'paypal_account');

  // --- PayPal direct refunds, deduped against Braintree-PayPal refunds
  const ppRow = (tx, method, orderIdFn) => {
    const info = tx.transaction_info || {}, payer = tx.payer_info || {};
    return {
      transaction_id: info.transaction_id || '',
      order_id: cleanOrderId(orderIdFn(info.invoice_id || '')),
      amount: (info.transaction_amount || {}).value || '',
      created_at: londonIso(info.transaction_initiation_date),
      status: info.transaction_status || '',
      customer_name: (payer.payer_name || {}).alternate_full_name || '',
      payment_method: method,
    };
  };
  let ppRefunds = [];
  try {
    const btKeys = new Set(btPaypalRefunds.map(r => normalizeRef(r.order_id)));
    ppRefunds = (await deps.paypal('refunds', start, end))
      .map(tx => ppRow(tx, 'paypal_direct_refund', stripTimestamp))
      .filter(r => !btKeys.has(normalizeRef(r.order_id)))
      .map(r => ({ ...r, salesOrderId: r.order_id }));
  } catch (e) { log(`PayPal refunds failed: ${e.message}`); stats.paypalRefundsError = e.message; }
  const paypalRefunds = [...btPaypalRefunds, ...ppRefunds];
  for (const r of [...paypalRefunds, ...cardRefunds]) r.match_key = normalizeRef(r.order_id);

  // --- PayPal direct sales, deduped against Braintree sales
  let ppSalesRaw = [];
  try {
    ppSalesRaw = (await deps.paypal('sales', start, end)).map(tx => ppRow(tx, 'paypal_direct', s => (s && s.includes(' ') ? s.split(' ')[0].trim() : s)));
  } catch (e) { log(`PayPal sales failed: ${e.message}`); stats.paypalSalesError = e.message; }
  for (const t of btSales) t.match_key = normalizeRef(t.order_id);
  const btSaleKeys = new Set(btSales.map(t => t.match_key));
  const ppSales = ppSalesRaw.map(t => ({ ...t, match_key: normalizeRef(t.order_id) })).filter(t => !btSaleKeys.has(t.match_key));
  stats.paypalSales = ppSales.length; stats.paypalRefunds = paypalRefunds.length; stats.cardRefunds = cardRefunds.length;

  // --- 2. Brightpearl orders placed (else created) in the window, all pages
  const bpWindowStart = `${addDays(reportDate, -1)}T00:00:00`, bpWindowEnd = `${addDays(reportDate, 1)}T23:59:59`;
  let orderIds = [];
  for (const field of ['placedOn', 'createdOn']) {
    let first = 1;
    for (;;) {
      const r = await deps.bp(`/order-service/order-search?orderTypeId=1&${field}=${encodeURIComponent(bpWindowStart)}/${encodeURIComponent(bpWindowEnd)}&pageSize=500&firstResult=${first}`);
      const ix = r.metaData.columns.findIndex(c => c.name === 'orderId');
      for (const row of r.results || []) orderIds.push(row[ix >= 0 ? ix : 0]);
      if (!r.metaData.morePagesAvailable || !(r.results || []).length) break;
      first = r.metaData.lastResult + 1;
    }
    if (orderIds.length) { stats.bpSearchField = field; break; }
  }
  orderIds = [...new Set(orderIds.map(Number))].sort((a, b) => a - b);

  async function loadOrders(ids) {
    const out = [];
    const sorted = [...new Set(ids.map(Number))].sort((a, b) => a - b);
    for (let i = 0; i < sorted.length; i += 200) {
      const r = await deps.bp(`/order-service/order/${sorted.slice(i, i + 200).join(',')}`);
      for (const o of Array.isArray(r) ? r : Object.values(r || {})) {
        const ref = o.reference ? String(o.reference) : '';
        out.push({
          salesOrderId: o.id,
          customerRef: ref.includes(' - ') ? ref.split(' - ')[0].trim() : ref,
          bp_total_gross: o.totalValue ? o.totalValue.total : '',
          placedOn: o.placedOn || '', createdOn: o.createdOn || '',
          channelId: o.assignment && o.assignment.current ? o.assignment.current.channelId : '',
          paymentMethod: '',
          contactId: o.parties && o.parties.customer ? o.parties.customer.contactId : null,
          customerName: '',
        });
      }
    }
    return out;
  }
  async function nameContacts(orders) {
    const ids = [...new Set(orders.map(o => o.contactId).filter(Boolean))].sort((a, b) => a - b);
    const names = {};
    for (let i = 0; i < ids.length; i += 200) {
      try {
        const r = await deps.bp(`/contact-service/contact/${ids.slice(i, i + 200).join(',')}`);
        for (const c of Array.isArray(r) ? r : Object.values(r || {})) {
          const full = `${(c.firstName || '').trim()} ${(c.lastName || '').trim()}`.trim();
          names[c.contactId] = full || (c.organisation && c.organisation.name) || '';
        }
      } catch (e) { log(`contacts failed: ${e.message}`); }
    }
    for (const o of orders) o.customerName = names[o.contactId] || '';
  }

  let bpOrders = (await loadOrders(orderIds)).filter(o => validDates.has(ownDateOf(o.placedOn)) || validDates.has(ownDateOf(o.createdOn)));
  await nameContacts(bpOrders);
  stats.bpOrders = bpOrders.length;

  // --- 3. Match sales + refunds
  const salesAndRefunds = [...btSales, ...ppSales, ...paypalRefunds, ...cardRefunds];
  let { matched, unmatched } = matchPayments(salesAndRefunds, bpOrders);

  // Unmatched: look each reference up by customer reference (9-digit padded), verify it.
  const refs = [...new Set(unmatched.map(p => String(p.order_id || '').trim()).filter(Boolean))].slice(0, 500);
  const refToBp = new Map();
  for (const ref of refs) {
    const padded = /^\d+$/.test(ref) && ref.length < 9 ? ref.padStart(9, '0') : ref;
    try {
      const r = await deps.bp(`/order-service/order-search?customerRef=${encodeURIComponent(padded)}`);
      const first = (r.results || [])[0];
      if (!first) continue;
      const oid = Array.isArray(first) ? first[0] : first;
      const [o] = await deps.bp(`/order-service/order/${oid}`);
      if (o && o.reference && [normalizeRef(ref), normalizeRef(padded)].includes(normalizeRef(o.reference))) refToBp.set(normalizeRef(ref), Number(oid));
    } catch (e) { /* the original skipped lookup errors too */ }
  }
  if (refToBp.size) {
    const extra = await loadOrders([...refToBp.values()]);
    await nameContacts(extra);
    const again = matchPayments(unmatched, extra);
    matched = [...matched, ...again.matched];
    unmatched = again.unmatched;
  }
  stats.matched = matched.length; stats.unmatched = unmatched.length; stats.lookedUp = refs.length; stats.foundByLookup = refToBp.size;

  const isPaypal = p => PAYPAL_METHODS.has(p.payment_method);
  const outMatch = p => ({ created_at: p.created_at, transaction_id: p.transaction_id, amount: p.amount, salesOrderId: p.salesOrderId });
  const paypalMatches = matched.filter(isPaypal).map(outMatch);
  const cardMatches = matched.filter(p => !isPaypal(p)).map(outMatch);

  // --- Anomalies
  const anomalies = duplicatePayments(btSales);
  const unmatchedIds = new Set(unmatched.map(p => p.transaction_id));
  const cfCache = new Map();
  async function customFields(orderId) {
    if (cfCache.has(orderId)) return cfCache.get(orderId);
    let fields = {};
    try { fields = (await deps.bp(`/order-service/order/${orderId}/custom-field`)) || {}; }
    catch (e) {
      if (e.status === 404) {
        try {
          const ref = /^\d+$/.test(String(orderId)) ? String(orderId).padStart(9, '0') : String(orderId);
          const r = await deps.bp(`/order-service/order-search?customerRef=${encodeURIComponent(ref)}`);
          const first = (r.results || [])[0];
          if (first) fields = (await deps.bp(`/order-service/order/${Array.isArray(first) ? first[0] : first}/custom-field`)) || {};
        } catch { /* as original: unknown = not processed */ }
      }
    }
    cfCache.set(orderId, fields);
    return fields;
  }
  for (const [list, source] of [[btSales, 'Braintree Sale'], [ppSales, 'PayPal Sale']]) {
    for (const p of list) {
      if (!unmatchedIds.has(p.transaction_id)) continue;
      const oid = toInt(p.order_id);
      if (oid && isRecentlyProcessed(await customFields(oid), reportDate)) continue;
      const d = utcDateOf(p.created_at);
      if (!d || d < addDays(reportDate, -1) || d > reportDate) continue;
      anomalies.push({ type: `Unmatched ${source}`, transaction_id: p.transaction_id, order_id: p.order_id, amount: p.amount, customer_name: p.customer_name, created_at: p.created_at });
    }
  }
  try {
    for (const tx of await deps.paypal('withdrawals', start, end)) {
      const info = tx.transaction_info || {};
      const created = londonIso(info.transaction_initiation_date);
      if (created && created.slice(0, 10) <= reportDate) {
        anomalies.push({ type: 'PayPal Bank Withdrawal', transaction_id: info.transaction_id || '', order_id: 'N/A', amount: (info.transaction_amount || {}).value || '', customer_name: 'PayPal Withdrawal', created_at: created });
      }
    }
  } catch (e) { log(`PayPal withdrawals failed: ${e.message}`); stats.withdrawalsError = e.message; }
  stats.anomalies = anomalies.length;

  // --- 4. What the original would have written (read-only: nothing is written)
  const report = [];
  for (const m of matched) {
    const want = String(m.created_at || '').slice(0, 10);
    if (!want) { report.push({ salesOrderId: m.salesOrderId, transaction_id: m.transaction_id, status: 'Skipped', error_message: 'No created_at timestamp' }); continue; }
    const f = await customFields(m.salesOrderId);
    const already = f.PCF_DATESEEN === want && f.PCF_ACCOUNTS === true;
    report.push({ salesOrderId: m.salesOrderId, transaction_id: m.transaction_id, status: already ? 'Skipped (already set)' : 'Would update (read-only)', error_message: already ? '' : `PCF_ACCOUNTS=true, PCF_DATESEEN=${want}` });
  }

  // --- Files
  const d = reportDate;
  const txHeader = ['transaction_id', 'order_id', 'amount', 'created_at', 'status', 'customer_name', 'payment_method'];
  const fourCols = ['created_at', 'transaction_id', 'amount', 'salesOrderId'];
  const anomalyCols = ['type', 'transaction_id', 'order_id', 'amount', 'customer_name', 'created_at'];
  const files = {
    [`braintree_payments_${d}.csv`]: toCsv(txHeader, btSales),
    [`paypal_payments_${d}.csv`]: toCsv(txHeader, ppSalesRaw),
    [`brightpearl_orders_${d}.csv`]: toCsv(['salesOrderId', 'customerRef', 'customerName', 'bp_total_gross', 'placedOn', 'createdOn', 'channelId', 'paymentMethod'], bpOrders),
    [`PayPal_Order_Payment_Matches_${d}.csv`]: toCsv(fourCols, paypalMatches),
    [`Card_Order_Payment_Matches_${d}.csv`]: toCsv(fourCols, cardMatches),
    [`PayPal_Refunds_${d}.csv`]: toCsv(fourCols, paypalRefunds),
    [`Card_Refunds_${d}.csv`]: toCsv(fourCols, cardRefunds),
    [`anomalies_${d}.csv`]: toCsv(anomalyCols, anomalies),
    [`brightpearl_update_report_${d}.csv`]: toCsv(['salesOrderId', 'transaction_id', 'status', 'error_message'], report),
  };
  const imp = [
    [`BRAINTREE_PAYMENTS_${d}.csv`, '1275 Braintree', cardMatches, 'payments'],
    [`BRAINTREE_REFUNDS_${d}.csv`, '1275 Braintree', cardRefunds, 'refunds'],
    [`PAYPAL_PAYMENTS_${d}.csv`, '1245 Paypal', paypalMatches, 'payments'],
    [`PAYPAL_REFUNDS_${d}.csv`, '1245 Paypal', paypalRefunds, 'refunds'],
  ];
  const summary = [];
  for (const [name, account, rows, rule] of imp) {
    const { out, skipped } = importRows(rows, d, rule);
    files[name] = toCsv(['date', 'reference', 'amount'], out, { withHeader: false });
    const total = out.reduce((s, r) => s + Number(r.amount), 0);
    summary.push(`${name} -> ${account}: ${out.length} rows, total ${total.toFixed(2)} (skipped ${Object.entries(skipped).filter(([, v]) => v).map(([k, v]) => `${k} ${v}`).join(', ') || 'none'})`);
  }
  const anomRows = anomalyImportRows(anomalies, d);
  files[`ANOM_${d}.csv`] = toCsv(['date', 'reference', 'amount'], anomRows, { withHeader: false });
  summary.push(`ANOM_${d}.csv -> 1275 Braintree: ${anomRows.length} rows`);

  return { date: d, stats, summary, files };
}
