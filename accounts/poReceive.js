// Carry out a supplier-invoice plan (accounts/supplierInvoice.js checkAgainstPo) on a PO:
//   1. correct PO row prices to the invoice            (API: PATCH row)
//   2. move un-invoiced items to a new child PO        (API: as Tuff-WMS goodsInSplit.js)
//   3. tax date, payment due, supplier invoice ref     (order SCREEN - the API can't set them)
//   4. attach the invoice PDF                           (web upload, as bpWebSession.attachFileToOrder)
//   5. Receive invoice                                  (invoice_receive.php, the screen's pop-up)
// or, for a Query: status Query + "PRICE" on the supplier ref.
//
// TEST ACCOUNT ONLY while this is built (Dec, 9 Dec). Every step re-reads Brightpearl and the run
// stops at the first step that didn't do what it said, reporting exactly what is left.
// Receiving can't be undone in BP, so it is last and only after everything before it checked out.
import { fetchAuthed, getSession, getCookieHeader, BP_HOST } from '../bpWebSession.js';
import { readOrder, planSave, rowChanges, hasRows } from '../bpScreen.js';

export const TEST_CLIENT = 'tuffbsitc';
export const PO_STATUS = { ON_BACK_ORDER: 45, QUERY: 57, PRODUCTS_RECEIVED: 8, INVOICE_RECEIVED: 9 };
const ORDER_URL = id => `${BP_HOST}/patt-op.php?scode=invoice&oID=${encodeURIComponent(id)}`;
const money = v => Math.round(Number(v || 0) * 100) / 100;
const ukDate = iso => { const [y, m, d] = String(iso).slice(0, 10).split('-'); return `${d}/${m}/${y}`; };
const isoDay = v => String(v || '').slice(0, 10);
// Test-account login = the Order Processor user (BP_ORDER_USER/PASS) - Dec 16 Dec: right login for tuffbsitc. ('web' is not a user there; DEC_USER is Denied on accounting screens.)
const LOGIN = 'order';

// The web transport for the test account (same shape as bpScreen.webTransport).
export function transport(client) {
  return {
    host: BP_HOST, client,
    async get(url) { return (await fetchAuthed(url, { client, account: LOGIN })).html || ''; },
    // urlencoded: post as a plain HTML form (no enctype) does - the receive pop-up's form.
    async post(url, pairs, { urlencoded = false } = {}) {
      const { jar } = await getSession(client, LOGIN);
      let body;
      const headers = { Cookie: await getCookieHeader(jar, url), Origin: BP_HOST, Referer: url, 'User-Agent': UA, Accept: 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8' };
      if (urlencoded) { body = new URLSearchParams(pairs).toString(); headers['Content-Type'] = 'application/x-www-form-urlencoded'; }
      else { body = new FormData(); for (const [k, v] of pairs) body.append(k, v); }
      const res = await fetch(url, { method: 'POST', headers, body, redirect: 'manual' });
      if (![200, 302, 303].includes(res.status)) throw new Error(`${url.split('?')[0].split('/').pop()} answered ${res.status}`);
      return { status: res.status, location: res.headers.get('location'), html: await res.text() };
    },
  };
}
const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36';
export const csrfOf = html => (html.match(/name=["']__fc_csrf_token["'][^>]*content=["']([^"']+)["']/i) || html.match(/content=["']([^"']+)["'][^>]*name=["']__fc_csrf_token["']/i) || [])[1] || '';

/**
 * api: { get(path), post(path, body), patch(path, ops), del(path) } on the SAME BP account as `client`.
 * plan: from checkAgainstPo. invoice: the extracted invoice. pdf: { name, base64 } or null.
 */
export async function applyPlan({ api, client = TEST_CLIENT, poId, verdict, plan, invoice, pdf }) {
  if (client !== TEST_CLIENT) throw new Error(`test phase: refusing to write to Brightpearl account ${client}`);
  const web = transport(client);
  const steps = [];
  const done = (label, extra = {}) => steps.push({ label, ok: true, ...extra });
  const getPo = async id => (await api.get(`/order-service/order/${id}`))[0];

  try {
    let po = await getPo(poId);
    if (!po || po.orderTypeCode !== 'PO') throw new Error(`${poId} is not a purchase order`);
    if ((po.invoices || []).some(i => i.invoiceReference)) throw new Error(`PO ${poId} already has invoice ${po.invoices.map(i => i.invoiceReference).join(', ')} - not touching it`);

    // ---- Query: status + PRICE on the supplier ref, nothing else
    if (verdict === 'query') {
      const page = await readOrder(poId, { transport: web });
      const ref = page.customFields.PCF_SUPPREF || '';
      const changes = { statusId: PO_STATUS.QUERY, customFields: { PCF_SUPPREF: /\bPRICE\b/.test(ref) ? ref : `${ref} PRICE`.trim() } };
      await saveScreen(web, api, poId, page, changes, {});
      done(`PO ${poId} set to Query, supplier ref "${changes.customFields.PCF_SUPPREF}"`);
      return { ok: true, steps };
    }
    if (verdict !== 'receive') throw new Error(`verdict ${verdict} - nothing to apply`);

    // ---- 1. prices
    for (const c of plan.priceChanges || []) {
      if (c.po !== Number(poId)) throw new Error(`price change for PO ${c.po}, but applying to ${poId}`);
      const r = po.orderRows[c.rowId];
      if (!r) throw new Error(`row ${c.rowId} (${c.sku}) is not on PO ${poId}`);
      const qty = Number(r.quantity.magnitude), net = Number(r.rowValue.rowNet.value), tax = Number(r.rowValue.rowTax.value);
      const rate = net ? tax / net : 0.2;
      const newNet = money(c.to * qty), newTax = money(newNet * rate);
      await api.patch(`/order-service/order/${poId}/row/${c.rowId}`, [
        { op: 'replace', path: '/rowValue/rowNet/value', value: String(newNet) },
        { op: 'replace', path: '/rowValue/rowTax/value', value: String(newTax) },
      ]);
      po = await getPo(poId);
      const got = Number(po.orderRows[c.rowId].rowValue.rowNet.value);
      if (Math.abs(got - newNet) > 0.004) throw new Error(`${c.sku}: price change didn't stick (net ${got}, wanted ${newNet})`);
      done(`${c.sku}: ${c.from.toFixed(2)} -> ${c.to.toFixed(2)} each (row net ${newNet.toFixed(2)}, VAT ${newTax.toFixed(2)})`);
    }

    // ---- 2. split what isn't invoiced onto a new child PO (rows first, then cut the original)
    let childId = null;
    if ((plan.split || []).length) {
      // Received stock can't leave the PO (BP: "Order Row has fulfilled stock"), so check BEFORE
      // making anything: only what hasn't been booked in can move to the back order.
      // BP answers 404 "No goods in notes found" when nothing has been received yet.
      const notes = await api.get(`/warehouse-service/order/${poId}/goods-note/goods-in`).catch(e => { if (/-> 404/.test(e.message)) return {}; throw e; });
      const received = {};
      for (const n of Object.values(notes || {})) for (const g of n.goodsMoved || []) received[g.purchaseOrderRowId] = (received[g.purchaseOrderRowId] || 0) + Number(g.quantity || 0);
      const blocked = plan.split.filter(s => {
        const r = po.orderRows[s.rowId];
        return r && s.qty > Number(r.quantity.magnitude) - (received[s.rowId] || 0);
      });
      if (blocked.length) {
        throw new Error(`can't split: ${blocked.map(s => `${s.sku} (${received[s.rowId]} of ${po.orderRows[s.rowId].quantity.magnitude} already received)`).join(', ')} - received stock can't move to a back order; a person needs to decide (nothing was changed for the split)`);
      }
      const created = await api.post('/order-service/order', {
        orderTypeCode: 'PO', parentOrderId: Number(poId), reference: po.reference || '',
        parties: { supplier: { contactId: po.parties.supplier.contactId } },
        currency: { orderCurrencyCode: (po.currency && po.currency.orderCurrencyCode) || 'GBP' },
        orderStatus: { orderStatusId: PO_STATUS.ON_BACK_ORDER },
        ...(po.delivery && po.delivery.deliveryDate ? { delivery: { deliveryDate: po.delivery.deliveryDate } } : {}),
        ...(po.warehouseId ? { warehouseId: po.warehouseId } : {}),
      });
      childId = Number(Array.isArray(created) ? created[0] : created);
      done(`new child PO ${childId} (parent ${poId})`);
      for (const s of plan.split) {
        const r = po.orderRows[s.rowId];
        if (!r) throw new Error(`row ${s.rowId} (${s.sku}) is not on PO ${poId}`);
        const q = Number(r.quantity.magnitude), net = Number(r.rowValue.rowNet.value), tax = Number(r.rowValue.rowTax.value);
        await api.post(`/order-service/order/${childId}/row`, {
          productId: Number(r.productId), quantity: { magnitude: String(s.qty) },
          rowValue: { taxCode: r.rowValue.taxCode || 'T20', rowNet: { value: String(money(net / q * s.qty)) }, rowTax: { value: String(money(tax / q * s.qty)) } },
        });
        done(`${s.sku} x${s.qty} onto child PO ${childId}`);
      }
      for (const s of plan.split) {
        const r = po.orderRows[s.rowId], q = Number(r.quantity.magnitude);
        if (s.qty >= q) {
          await api.del(`/order-service/order/${poId}/row/${s.rowId}`);
          done(`removed ${s.sku} from PO ${poId}`);
        } else {
          const keep = q - s.qty, net = Number(r.rowValue.rowNet.value), tax = Number(r.rowValue.rowTax.value);
          await api.patch(`/order-service/order/${poId}/row/${s.rowId}`, [
            { op: 'replace', path: '/quantity/magnitude', value: String(keep) },
            { op: 'replace', path: '/rowValue/rowNet/value', value: String(money(net / q * keep)) },
            { op: 'replace', path: '/rowValue/rowTax/value', value: String(money(tax / q * keep)) },
          ]);
          done(`${s.sku} on PO ${poId}: ${q} -> ${keep}`);
        }
      }
      const stamp = new Date().toISOString();
      await api.post(`/order-service/order/${poId}/note`, { contactId: 0, isPublic: false, addedOn: stamp, text: `Moved items to back order <a href="patt-op.php?scode=invoice&oID=${childId}">${childId}</a> (accounts bot: part invoice ${invoice.invoice_number})` });
      await api.post(`/order-service/order/${childId}/note`, { contactId: 0, isPublic: false, addedOn: stamp, text: `Items added from ${poId} (accounts bot: not on invoice ${invoice.invoice_number})` });
      po = await getPo(poId);
    }

    // ---- the PO must now equal the invoice, to the penny, before anything else
    const poNet = money(po.totalValue.net), invNet = money(invoice.net_total);
    if (Math.abs(poNet - invNet) > 0.004) throw new Error(`after the changes PO ${poId} is ${poNet.toFixed(2)} net but the invoice is ${invNet.toFixed(2)} - stopping before receiving`);
    done(`PO ${poId} now ${poNet.toFixed(2)} net = invoice`);

    // ---- 3. tax date, payment due, supplier invoice ref (screen save, rows' VAT protected)
    const page = await readOrder(poId, { transport: web });
    const extra = { date: ukDate(invoice.invoice_date) };
    if (invoice.due_date) extra.date_due = ukDate(invoice.due_date);
    await saveScreen(web, api, poId, page, { customFields: { PCF_SUPINVRF: invoice.invoice_number } }, extra);
    po = await getPo(poId);
    const inv0 = (po.invoices || [])[0] || {};
    if (isoDay(inv0.taxDate) !== invoice.invoice_date) throw new Error(`tax date didn't save (${isoDay(inv0.taxDate)}, wanted ${invoice.invoice_date})`);
    if (invoice.due_date && isoDay(inv0.dueDate) !== invoice.due_date) throw new Error(`payment due didn't save (${isoDay(inv0.dueDate)}, wanted ${invoice.due_date})`);
    done(`tax date ${invoice.invoice_date}, payment due ${invoice.due_date || '(unchanged)'}, supplier invoice ref ${invoice.invoice_number}`);

    // ---- 4. attach the PDF
    if (pdf && pdf.base64) {
      await attachPdf(web, poId, pdf);
      done(`attached ${pdf.name}`);
    }

    // ---- 5. Receive invoice (can't be undone)
    const recvUrl = `${BP_HOST}/invoice_receive.php?oID=${encodeURIComponent(poId)}`;
    const form = await web.get(recvUrl);
    if (!/name="orders_invoice_num"/.test(form)) throw new Error('the Receive invoice pop-up has changed (no orders_invoice_num) - not receiving');
    const pairs = [['oID', String(poId)], ['orders_invoice_num', invoice.invoice_number]];
    // Mirror the pop-up's own defaults for the two price-list boxes (as staff leave them).
    if (/name="update_products_prices"[^>]*checked/i.test(form)) pairs.push(['update_products_prices', '1']);
    if (/name="update_base_prices"[^>]*checked/i.test(form)) pairs.push(['update_base_prices', '1']);
    const token = csrfOf(form);
    if (token) pairs.push(['__fc_csrf_token', token]);
    pairs.push(['Submit', 'Receive Invoice']);
    const posted = await web.post(recvUrl, pairs, { urlencoded: true });
    po = await getPo(poId);
    const ref = ((po.invoices || [])[0] || {}).invoiceReference;
    if (ref !== invoice.invoice_number) {
      const text = String(posted.html || '').replace(/<script[\s\S]*?<\/script>/gi, ' ').replace(/<style[\s\S]*?<\/style>/gi, ' ').replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ');
      const msg = (text.match(/(error|warning|cannot|can't|must|invalid|please)[^.]{0,200}/i) || [])[0] || text.slice(0, 300);
      throw new Error(`Receive invoice didn't take (invoice ref now "${ref || ''}"; BP answered ${posted.status}${posted.location ? ` -> ${posted.location}` : ''}: ${msg.trim()}; sent ${pairs.map(p => p[0]).join(',')})`);
    }
    done(`invoice ${invoice.invoice_number} received on PO ${poId} (status ${po.orderStatus && po.orderStatus.name})`);
    return { ok: true, steps, childId };
  } catch (e) {
    steps.push({ label: `STOPPED: ${e.message}`, ok: false });
    return { ok: false, steps, error: e.message };
  }
}

// Save the order screen: named changes (status / custom fields via bpScreen.planSave, which puts every
// row's VAT back from the API) plus plain header fields (date, date_due). Rows must read back unchanged.
async function saveScreen(web, api, poId, page, changes, extraFields) {
  const apiBefore = hasRows(page) ? (await api.get(`/order-service/order/${poId}`))[0] : null;
  const { pairs } = planSave(page, changes, { apiOrder: apiBefore });
  for (const [k, v] of Object.entries(extraFields)) {
    const at = pairs.findIndex(p => p[0] === k);
    if (at < 0) throw new Error(`field ${k} is not on the order screen - BP has changed it, not saving`);
    pairs[at][1] = v;
  }
  await web.post(ORDER_URL(poId), pairs);
  if (apiBefore) {
    const changed = rowChanges(apiBefore, (await api.get(`/order-service/order/${poId}`))[0]);
    if (changed.length) throw new Error(`ROWS CHANGED BY THE SCREEN SAVE on PO ${poId}: ${JSON.stringify(changed)} - check it in Brightpearl`);
  }
}

async function attachPdf(web, poId, pdf) {
  const page = await web.get(ORDER_URL(poId));
  const token = csrfOf(page);
  const { jar } = await getSession(web.client, LOGIN);
  const form = new FormData();
  form.append('MAX_FILE_SIZE', '20971520');
  form.append('userfile', new Blob([Buffer.from(pdf.base64, 'base64')], { type: 'application/pdf' }), pdf.name || 'invoice.pdf');
  form.append('e_name', 'orders_id');
  form.append('e_val', String(poId));
  form.append('Submit', 'Upload');
  form.append('__fc_csrf_token', token);
  const url = `${BP_HOST}/iframe_attach_file.php?&e_name=orders_id&e_val=${encodeURIComponent(poId)}&filePosted=1`;
  const res = await fetch(url, { method: 'POST', headers: { Cookie: await getCookieHeader(jar, url), Referer: `${BP_HOST}/iframe_attach_file.php?e_name=orders_id&e_val=${encodeURIComponent(poId)}` }, body: form, redirect: 'manual' });
  const html = await res.text();
  if (!(res.ok && /<title>File store<\/title>/i.test(html))) throw new Error(`PDF upload failed (${res.status})`);
}
