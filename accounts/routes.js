// Accounts automation - inbound emails from the Gmail watcher (Apps Script on the
// shared proofing Gmail account, Accounts-Automation/gmail/accounts-watch.gs).
//
// TEST PHASE: every Brightpearl call here goes to the TEST account (tuffbsitc) and
// every email goes to our own Gmail. Nothing reaches live Brightpearl or a customer.
//
// POST /api/accounts/inbound?secret=...   body: { type, gmailId, from, date, subject, body, attachments }
// GET  /api/accounts/probe-template?secret=...&orderId=&tpl=   dry-run of BP's Email/Print form
import { runBill } from './bill.js';
import { runInvoiceRequest } from './invoiceRequest.js';
import { emailOrderDocument, fetchAuthed, invalidateSession, BP_HOST } from '../bpWebSession.js';
import { runAndStore, startReconcilerSchedule, getRun, liveBp } from './reconcilerService.js';
import { extractInvoices, checkAgainstPo, reportText, alignLines } from './supplierInvoice.js';
import { ukDate, addDays } from './reconciler.js';
import { applyPlan } from './poReceive.js';

const TEST_ACCOUNT = 'tuffbsitc';
// TEST PHASE recipient = the watcher's own mailbox, sent by the Apps Script as
// `watcherMailbox` (Session.getEffectiveUser()). Never the requester.
const recipientFor = email => String(email.watcherMailbox || '').trim();
// BP document template for a sales invoice in the Email/Print screen. Probed on tuffbsitc
// 9 Dec: 3 order update, 4 order confirmation, 5 "TuffShop Invoice", 6 credit note, 7 PO.
const SALES_INVOICE_TEMPLATE_ID = 5;

function testBp() {
  const account = process.env.BP_TEST_ACCOUNT || TEST_ACCOUNT;
  if (account !== TEST_ACCOUNT) throw new Error(`accounts automation is test-only; BP_TEST_ACCOUNT is "${account}"`);
  const base = `https://${process.env.BP_TEST_DATACENTER || 'euw1'}.brightpearlconnect.com/public-api/${account}`;
  const headers = { 'brightpearl-app-ref': process.env.BP_TEST_APP_REF, 'brightpearl-account-token': process.env.BP_TEST_TOKEN, 'Content-Type': 'application/json' };
  const sleep = ms => new Promise(r => setTimeout(r, ms));
  async function call(method, p, body, attempt = 0) {
    const res = await fetch(base + p, { method, headers, body: body == null ? undefined : JSON.stringify(body) });
    if ((res.status === 429 || res.status === 503) && attempt < 6) { await sleep(2500); return call(method, p, body, attempt + 1); }
    const text = await res.text();
    let json; try { json = JSON.parse(text); } catch { json = null; }
    if (!res.ok) throw new Error(`BP ${method} ${p} -> ${res.status}: ${json && json.errors ? json.errors.map(e => e.message).join('; ') : text.slice(0, 200)}`);
    return json ? json.response : text;
  }
  async function search(p) {
    const r = await call('GET', p);
    const cols = r.metaData.columns.map(c => c.name);
    return r.results.map(row => Object.fromEntries(cols.map((c, i) => [c, row[i]])));
  }
  return { account, get: p => call('GET', p), post: (p, b) => call('POST', p, b), patch: (p, b) => call('PATCH', p, b), del: p => call('DELETE', p), search };
}

// Probes: ?as=web logs in as the BP_WEB_EMAIL user (what poReceive uses); default = the test login.
const LOGIN_AS = req => (['web', 'order'].includes(req.query.as) ? req.query.as : null);
function authorised(req) {
  const secret = process.env.ACCOUNTS_INBOUND_SECRET;
  return !!secret && (req.query.secret || '') === secret;
}

export function registerAccountsRoutes(app, { getPool } = {}) {
  // ---- Payment Reconciler (READ-ONLY port of the CCTV PC script) ----
  // Nightly run PAUSED (Dec, 11 Dec 2026): proven against the CCTV PC's 9 Dec report, parked
  // until the accounts jobs go live. On-demand POST /api/accounts/reconciler/run still works.
  // To resume: if (getPool) startReconcilerSchedule(getPool);
  void startReconcilerSchedule;

  // Latest (or ?date=) run with its files, for the Gmail watcher to mail to itself.
  app.get('/api/accounts/reconciler/run', async (req, res) => {
    if (!authorised(req)) return res.status(403).json({ error: 'forbidden' });
    const pool = getPool && getPool();
    if (!pool) return res.status(503).json({ error: 'no database' });
    try {
      const run = await getRun(pool, req.query.date ? String(req.query.date).slice(0, 10) : null);
      if (!run) return res.json({ status: 'none' });
      if (req.query.files !== '1') delete run.files;
      res.json(run);
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // Start a run now (async). ?date=YYYY-MM-DD, default yesterday (UK).
  app.post('/api/accounts/reconciler/run', async (req, res) => {
    if (!authorised(req)) return res.status(403).json({ error: 'forbidden' });
    const pool = getPool && getPool();
    if (!pool) return res.status(503).json({ error: 'no database' });
    const date = /^\d{4}-\d{2}-\d{2}$/.test(String(req.query.date || '')) ? String(req.query.date) : addDays(ukDate(), -1);
    runAndStore(pool, date);
    res.json({ started: true, date });
  });

  app.post('/api/accounts/inbound', async (req, res) => {
    if (!authorised(req)) return res.status(403).json({ error: 'forbidden' });
    const email = req.body || {};
    const started = Date.now();
    try {
      const bp = testBp();
      let result;
      if (email.type === 'bill') {
        result = await runBill(bp, email, { execute: true });
      } else if (email.type === 'invoice-request') {
        const to = recipientFor(email);
        result = await runInvoiceRequest(bp, email, {
          execute: !!to,
          sendDoc: o => emailOrderDocument(o.orderId, {
            contactId: o.customerContactId,
            to,
            subject: `TEST - Invoice ${o.invoiceRef} (order ${o.orderId})`,
            message: `TEST PHASE - this would have gone to the requester.\n\nPlease find attached invoice ${o.invoiceRef}.`,
            templateTypeId: SALES_INVOICE_TEMPLATE_ID,
            send: true,
            client: TEST_ACCOUNT,
          }),
        });
      } else if (email.type === 'supplier-invoice') {
        // TEST PHASE: read the PDF(s), check against the LIVE PO (read-only), report only.
        const pdfs = (email.attachments || []).filter(a => /pdf/i.test(a.type || '') || /\.pdf$/i.test(a.name || ''));
        if (!pdfs.length) {
          result = { status: 'needs-person', reason: 'no PDF attached' };
        } else {
          const live = liveBp();
          const results = [];
          for (const a of pdfs) {
            for (const invoice of await extractInvoices(a.base64)) {
              results.push({ file: a.name, invoice, check: await checkAgainstPo(live, invoice, { align: (l, r) => alignLines(l, r) }) });
            }
          }
          const counts = results.reduce((c, r) => ((c[r.check.verdict] = (c[r.check.verdict] || 0) + 1), c), {});
          result = {
            status: 'dry-run',
            reason: Object.entries(counts).map(([k, v]) => `${v} ${k}`).join(', '),
            report: reportText(results),
            results,
          };
        }
      } else {
        result = { status: 'needs-person', reason: `no automation for type "${email.type}" yet` };
      }
      console.log(`[accounts] ${email.type} ${email.gmailId || ''} -> ${result.status}${result.reason ? ': ' + result.reason : ''} (${Date.now() - started}ms)`);
      res.json(result);
    } catch (e) {
      console.error(`[accounts] ${email.type} ${email.gmailId || ''} failed: ${e.message}`);
      res.json({ status: 'error', reason: e.message });
    }
  });

  // TEST ACCOUNT: check an invoice against a tuffbsitc PO and carry the plan out there.
  // body: { invoice (extracted shape) | pdf: { name, base64 } , apply: true|false }
  // Without apply it only returns the check. Never touches live.
  app.post('/api/accounts/supplier-invoice/test-apply', async (req, res) => {
    if (!authorised(req)) return res.status(403).json({ error: 'forbidden' });
    try {
      const bp = testBp();
      const body = req.body || {};
      const invoices = body.invoice ? [body.invoice] : body.pdf ? await extractInvoices(body.pdf.base64) : [];
      if (!invoices.length) return res.status(400).json({ error: 'invoice or pdf required' });
      const out = [];
      for (const invoice of invoices) {
        const check = await checkAgainstPo(p => bp.get(p), invoice, { align: (l, r) => alignLines(l, r) });
        const result = { invoice, check };
        if (body.apply && ['receive', 'query'].includes(check.verdict) && (check.poIds || []).length === 1) {
          result.applied = await applyPlan({ api: bp, poId: check.poIds[0], verdict: check.verdict, plan: check.plan, invoice, pdf: body.pdf || null });
        }
        out.push(result);
      }
      console.log(`[accounts] test-apply: ${out.map(r => `${r.invoice.invoice_number} ${r.check.verdict}${r.applied ? (r.applied.ok ? ' applied' : ' STOPPED') : ''}`).join('; ')}`);
      res.json({ report: reportText(out), results: out });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // TEST ACCOUNT ONLY: post a form to a BP web page and show the raw answer (status, redirect,
  // text). For working out screens. body: { path, pairs: [[k,v]...], tokenFrom: '/page' (adds its csrf) }
  app.post('/api/accounts/probe-post', async (req, res) => {
    if (!authorised(req)) return res.status(403).json({ error: 'forbidden' });
    try {
      const { path, pairs = [], tokenFrom, urlencoded = true } = req.body || {};
      if (!String(path || '').startsWith('/')) return res.status(400).json({ error: 'path must start with /' });
      const all = pairs.map(p => [String(p[0]), String(p[1])]);
      if (tokenFrom) {
        const page = (await fetchAuthed(`${BP_HOST}${tokenFrom}`, { client: TEST_ACCOUNT, account: LOGIN_AS(req) })).html || '';
        const t = (page.match(/name=["']__fc_csrf_token["'][^>]*content=["']([^"']+)["']/i) || page.match(/content=["']([^"']+)["'][^>]*name=["']__fc_csrf_token["']/i) || [])[1];
        if (t) all.push(['__fc_csrf_token', t]);
      }
      const { getSession, getCookieHeader } = await import('../bpWebSession.js');
      const { jar } = await getSession(TEST_ACCOUNT, LOGIN_AS(req));
      const url = `${BP_HOST}${path}`;
      const headers = { Cookie: await getCookieHeader(jar, url), Origin: BP_HOST, Referer: url, 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36' };
      let body;
      if (urlencoded) { body = new URLSearchParams(all).toString(); headers['Content-Type'] = 'application/x-www-form-urlencoded'; }
      else { body = new FormData(); for (const [k, v] of all) body.append(k, v); }
      const r = await fetch(url, { method: 'POST', headers, body, redirect: 'manual' });
      const html = await r.text();
      const text = html.replace(/<script[\s\S]*?<\/script>/gi, ' ').replace(/<style[\s\S]*?<\/style>/gi, ' ').replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ');
      res.json({ status: r.status, location: r.headers.get('location'), sent: all.map(p => p[0]), length: html.length, text: text.slice(0, 1500) });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // READ-ONLY: a slice of a Brightpearl web page on the TEST account (GET), for working out
  // the screens the accounts jobs will drive. ?path=/invoice_receive.php?oID=1&from=<regex>&len=4000
  app.get('/api/accounts/probe-page', async (req, res) => {
    if (!authorised(req)) return res.status(403).json({ error: 'forbidden' });
    try {
      const path = String(req.query.path || '/');
      if (req.query.fresh) invalidateSession(TEST_ACCOUNT, LOGIN_AS(req));   // ?fresh=1: log in again (picks up permission changes)
      if (!path.startsWith('/')) return res.status(400).json({ error: 'path must start with /' });
      const r = await fetchAuthed(`${BP_HOST}${path}`, { client: TEST_ACCOUNT, account: LOGIN_AS(req), method: 'GET' });
      const html = r.html || '';
      const at = req.query.offset ? Number(req.query.offset) : req.query.from ? html.toLowerCase().indexOf(String(req.query.from).toLowerCase()) : 0;   // plain text only - a regex here froze the server 16 Dec   // ?offset=N reads from a position
      const len = Math.min(Number(req.query.len) || 4000, 20000);
      res.json({ status: r.status, length: html.length, at, slice: at < 0 ? null : html.slice(at, at + len) });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // Dry-run only (send:false): shows the form BP renders for a template, so the right
  // sales-invoice template id can be confirmed before anything is sent.
  app.get('/api/accounts/probe-template', async (req, res) => {
    if (!authorised(req)) return res.status(403).json({ error: 'forbidden' });
    try {
      const bp = testBp();
      const o = (await bp.get(`/order-service/order/${Number(req.query.orderId)}`))[0];
      const r = await emailOrderDocument(o.id, { contactId: o.parties.customer.contactId, to: 'probe-only', templateTypeId: Number(req.query.tpl || SALES_INVOICE_TEMPLATE_ID), send: false, client: TEST_ACCOUNT });
      res.json({ orderId: o.id, tpl: Number(req.query.tpl || SALES_INVOICE_TEMPLATE_ID), defSubject: r.parsed.defSubject, defMessage: r.parsed.defMessagePreview, formPresent: r.parsed.formPresent, tokenFound: r.parsed.tokenFound });
    } catch (e) {
      res.status(500).json({ error: e.message });
    }
  });
}
