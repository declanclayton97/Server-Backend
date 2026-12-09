// Runs the Payment Reconciler (accounts/reconciler.js) nightly on Server-Backend and keeps
// each night's files in Postgres for the Gmail watcher to collect.
//
// READ-ONLY: the Brightpearl fetcher below only ever issues GET against the LIVE account.
// Braintree + PayPal keys come from env (BRAINTREE_MERCHANT_ID / _PUBLIC_KEY / _PRIVATE_KEY,
// PAYPAL_CLIENT_ID / PAYPAL_SECRET); until they are set a run records "not configured".
import braintree from 'braintree';
import { runReconciler, ukDate, addDays } from './reconciler.js';

const RUN_AFTER_UK = '03:15';   // the CCTV PC's run landed ~03:17
const sleep = ms => new Promise(r => setTimeout(r, ms));

function ukHHMM(d = new Date()) {
  return new Intl.DateTimeFormat('en-GB', { timeZone: 'Europe/London', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' }).format(d);
}

// ------------------------------------------------------------ live fetchers ----
export function liveBp() {
  const account = process.env.BRIGHTPEARL_ACCOUNT_ID, dc = process.env.BRIGHTPEARL_DATACENTER || 'euw1';
  const headers = { 'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF, 'brightpearl-account-token': process.env.BRIGHTPEARL_API_TOKEN, Accept: 'application/json' };
  if (!account || !headers['brightpearl-app-ref'] || !headers['brightpearl-account-token']) throw new Error('live Brightpearl credentials not configured');
  const base = `https://${dc}.brightpearlconnect.com/public-api/${account}`;
  return async function get(path, attempt = 0) {
    // GET only - this job must never write to live Brightpearl.
    const res = await fetch(base + path, { method: 'GET', headers });
    const remaining = parseInt(res.headers.get('brightpearl-requests-remaining') || '200', 10);
    const nextPeriod = parseInt(res.headers.get('brightpearl-next-throttle-period') || '0', 10);
    if ((res.status === 429 || res.status === 503) && attempt < 6) { await sleep(Math.min(nextPeriod || 5000, 60000) + 500); return get(path, attempt + 1); }
    // Leave most of the shared ~200/min to the other services: slow right down when low.
    await sleep(remaining < 40 ? Math.min(nextPeriod || 5000, 60000) : 250);
    const text = await res.text();
    if (!res.ok) { const e = new Error(`BP GET ${path} -> ${res.status} ${text.slice(0, 160)}`); e.status = res.status; throw e; }
    return JSON.parse(text).response;
  };
}

function braintreeFetcher() {
  const { BRAINTREE_MERCHANT_ID: merchantId, BRAINTREE_PUBLIC_KEY: publicKey, BRAINTREE_PRIVATE_KEY: privateKey } = process.env;
  if (!merchantId || !publicKey || !privateKey) throw new Error('Braintree keys not configured (BRAINTREE_MERCHANT_ID / BRAINTREE_PUBLIC_KEY / BRAINTREE_PRIVATE_KEY)');
  const gateway = new braintree.BraintreeGateway({ environment: braintree.Environment.Production, merchantId, publicKey, privateKey });
  const T = braintree.Transaction;
  return (kind, startIso, endIso) => new Promise((resolve, reject) => {
    const out = [];
    const stream = gateway.transaction.search(s => {
      s.createdAt().between(new Date(startIso), new Date(endIso));
      s.type().is(kind === 'refund' ? T.Type.Credit : T.Type.Sale);
      if (kind === 'refund') s.refund().is(true);
      s.status().in([T.Status.Settled, T.Status.SubmittedForSettlement]);
    });
    stream.on('data', t => out.push({
      id: t.id, orderId: t.orderId || '', amount: t.amount, createdAt: t.createdAt, status: t.status,
      paymentInstrumentType: t.paymentInstrumentType,
      captureId: t.paypalAccount && t.paypalAccount.captureId,
      customerName: [t.customer && t.customer.firstName, t.customer && t.customer.lastName].filter(Boolean).join(' '),
    }));
    stream.on('end', () => resolve(out));
    stream.on('error', reject);
  });
}

function paypalFetcher() {
  const { PAYPAL_CLIENT_ID: id, PAYPAL_SECRET: secret } = process.env;
  if (!id || !secret) throw new Error('PayPal keys not configured (PAYPAL_CLIENT_ID / PAYPAL_SECRET)');
  const base = 'https://api.paypal.com';
  let token = null;
  async function getToken() {
    if (token) return token;
    const r = await fetch(`${base}/v1/oauth2/token`, { method: 'POST', headers: { Authorization: 'Basic ' + Buffer.from(`${id}:${secret}`).toString('base64'), 'Content-Type': 'application/x-www-form-urlencoded' }, body: 'grant_type=client_credentials' });
    if (!r.ok) throw new Error(`PayPal token ${r.status}`);
    token = (await r.json()).access_token;
    return token;
  }
  const PREFIX = { sales: 'T00', refunds: 'T11', withdrawals: 'T04' };
  return async (kind, startIso, endIso) => {
    const all = [];
    for (let page = 1; page <= 100; page++) {
      const q = new URLSearchParams({ start_date: startIso, end_date: endIso, fields: 'all', page_size: '500', page: String(page) });
      const r = await fetch(`${base}/v1/reporting/transactions?${q}`, { headers: { Authorization: `Bearer ${await getToken()}`, 'Content-Type': 'application/json' } });
      if (!r.ok) throw new Error(`PayPal transactions ${r.status}: ${(await r.text()).slice(0, 200)}`);
      const js = await r.json();
      const txs = js.transaction_details || [];
      if (!txs.length) break;
      all.push(...txs.filter(t => String((t.transaction_info || {}).transaction_event_code || '').startsWith(PREFIX[kind])));
      if (js.total_pages && page >= js.total_pages) break;
    }
    return all;
  };
}

// ------------------------------------------------------------------ storage ----
async function ensureTable(pool) {
  await pool.query(`CREATE TABLE IF NOT EXISTS accounts_reconciler_runs (
    report_date date PRIMARY KEY,
    status text NOT NULL,
    attempts int NOT NULL DEFAULT 0,
    started_at timestamptz, finished_at timestamptz,
    stats jsonb, summary jsonb, files jsonb, error text)`);
}

const running = new Set();

export async function runAndStore(pool, reportDate, { log = console.log } = {}) {
  if (running.has(reportDate)) return { status: 'already running' };
  running.add(reportDate);
  await ensureTable(pool);
  await pool.query(`INSERT INTO accounts_reconciler_runs (report_date, status, attempts, started_at) VALUES ($1, 'running', 1, now())
    ON CONFLICT (report_date) DO UPDATE SET status='running', attempts=accounts_reconciler_runs.attempts+1, started_at=now(), error=NULL`, [reportDate]);
  try {
    const result = await runReconciler(reportDate, {
      braintree: braintreeFetcher(), paypal: paypalFetcher(), bp: liveBp(),
      log: m => log(`[reconciler ${reportDate}] ${m}`),
    });
    await pool.query(`UPDATE accounts_reconciler_runs SET status='done', finished_at=now(), stats=$2, summary=$3, files=$4 WHERE report_date=$1`,
      [reportDate, JSON.stringify(result.stats), JSON.stringify(result.summary), JSON.stringify(result.files)]);
    log(`[reconciler ${reportDate}] done: ${JSON.stringify(result.stats)}`);
    return { status: 'done', stats: result.stats };
  } catch (e) {
    await pool.query(`UPDATE accounts_reconciler_runs SET status='error', finished_at=now(), error=$2 WHERE report_date=$1`, [reportDate, e.message]);
    console.error(`[reconciler ${reportDate}] failed: ${e.message}`);
    return { status: 'error', error: e.message };
  } finally {
    running.delete(reportDate);
  }
}

// Nightly: after 03:15 UK, reconcile yesterday once (retry an error up to 3 times, 30 min apart).
export function startReconcilerSchedule(getPool) {
  const tick = async () => {
    try {
      const pool = getPool();
      if (!pool || ukHHMM() < RUN_AFTER_UK) return;
      const reportDate = addDays(ukDate(), -1);
      await ensureTable(pool);
      const { rows } = await pool.query(`SELECT status, attempts, finished_at FROM accounts_reconciler_runs WHERE report_date=$1`, [reportDate]);
      const r = rows[0];
      const retry = r && r.status === 'error' && r.attempts < 3 && Date.now() - new Date(r.finished_at).getTime() > 30 * 60 * 1000;
      if (!r || retry) runAndStore(pool, reportDate);
    } catch (e) { console.error(`[reconciler] schedule tick failed: ${e.message}`); }
  };
  setTimeout(tick, 60 * 1000);
  setInterval(tick, 5 * 60 * 1000);
}

export async function getRun(pool, reportDate) {
  await ensureTable(pool);
  const q = reportDate
    ? await pool.query(`SELECT * FROM accounts_reconciler_runs WHERE report_date=$1`, [reportDate])
    : await pool.query(`SELECT * FROM accounts_reconciler_runs ORDER BY report_date DESC LIMIT 1`);
  const r = q.rows[0];
  if (!r) return null;
  return { date: r.report_date instanceof Date ? r.report_date.toISOString().slice(0, 10) : String(r.report_date).slice(0, 10), status: r.status, attempts: r.attempts, startedAt: r.started_at, finishedAt: r.finished_at, stats: r.stats, summary: r.summary, error: r.error, files: r.files };
}
