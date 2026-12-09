// SFTP HTTPS Proxy for Codesandbox React mockup workflow
import './bpMeter.js';   // first: counts every Brightpearl call for /bp-usage
import express from "express";
import SFTPClient from "ssh2-sftp-client";
import dotenv from "dotenv";
import { Readable } from "stream";
import DocuSignService from './docusignService.js';
import cors from 'cors';
import docusign from 'docusign-esign';
import fs from 'fs';
import crypto from 'crypto';
import path from 'path';
import { fileURLToPath } from 'url';
import pkg from 'pg';
import { PDFDocument, rgb, degrees } from 'pdf-lib';
import nodemailer from 'nodemailer';
import { listStates, customerStateForBpStatus } from './orderPipelineMapper.js';
import { VARIABLE_SCHEMA, renderTemplate } from './orderPipelineRenderer.js';
import { deriveVariables, firstName as deriveFirstName, pickCustomerName } from './orderPipelineVariables.js';
import { checkReviewEligibility } from './orderPipelineEligibility.js';
import { SIGNATURE_HTML, SIGNATURE_TEXT } from './emailSignature.js';
import { attachFileToOrder as bpAttachFileToOrder, login as bpWebLogin, invalidateSession as bpWebInvalidate, fetchAuthed as bpWebFetch, exportCookies as bpWebExportCookies, updateOrderReference as bpUpdateOrderReference, lockedValidateOrder as bpLockedValidateOrder, orderAjaxPost as bpOrderAjaxPost, BP_HOST as BP_WEB_HOST } from './bpWebSession.js';
import * as purchasingAuto from './purchasingAuto.js';
import * as purchasingSchedule from './purchasingSchedule.js';
import { bpFetchThrottled as bpFetchThrottledBase } from './bpThrottle.js';
import { convertDesignToPng } from './wilcomClient.js';
import {
  QUOTE_CHASE_CONFIG, QUOTE_ACTIONS, QUOTE_CANCEL_REASONS,
  buildRefreshEmail,
  decideAction, groupQuotesForChase, quotesToAdvance, setBankHolidays,
  buildChaseEmail, buildResponseEmail, buildHandoverEmail, buildBpNote,
} from './quoteChase.js';
import { registerHubAuthRoutes } from './hubAuthRoutes.js';
import { registerSalesHubRoutes } from './salesHubRoutes.js';
import { inboxUnreadDeep, flaggedMessages, unreadMessages } from './graphMail.js';
import { registerReturnsRoutes } from './returnsRoutes.js';
import { registerAccountsRoutes } from './accounts/routes.js';
import { registerPickingSheet } from './pickingSheet.js';
import { registerSaleAlerts, saleAlertsOptOut } from './saleAlerts.js';
import { registerCallReport } from './callReport.js';
import { registerTravelexPo } from './travelexPo.js';
import { registerShiptheoryExport } from './shiptheoryExport.js';
import { registerBpUsage } from './bpUsage.js';
import { registerOrderRules } from './orderRules.js';
import { overdueProofs } from './proofOverdue.js';
import { bpSafeText } from './bpText.js';
import { generateJigEps, tileVectorEps, placementsFromTemplate, isVectorEps, buildGangSheetEps, parseEps, epsSizeMm } from './jigEps.js';
import { nestPrints } from './gangNest.js';
import { printJobsFromRows, extractLogoUrls, extractPrintedGarments } from './printLines.js';
import Anthropic from '@anthropic-ai/sdk';
import { spawn } from 'child_process';
const { Pool } = pkg;

// Get directory name for ES modules
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

dotenv.config();

// Initialize PostgreSQL connection (for production) with fallback to JSON (for local dev)
const useDatabase = !!process.env.DATABASE_URL;
let pool;

if (useDatabase) {
  pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: process.env.DATABASE_URL?.includes('localhost') ? false : {
      rejectUnauthorized: false
    },
    keepAlive: true,               // keep sockets warm so Render doesn't drop idle ones
    // 10s, not 30. Render's network reaps idle sockets on its own schedule, and every socket it
    // reaps before we do surfaces as an "idle client error" below. Closing ours sooner means we
    // usually win that race, so the churn largely stops being visible. Reconnecting costs a few ms
    // against a database answering in ~100ms, which is a trade worth making for a quiet log.
    idleTimeoutMillis: 10000,
    connectionTimeoutMillis: 10000,
    max: 10,
  });
  // CRITICAL: without an 'error' listener, a pooled connection dying in the
  // background (Render idle timeout, DB restart, network blip) is emitted as an
  // uncaught exception and crashes the process. This handler lets the pool quietly
  // discard the dead client and carry on — the next query gets a fresh connection.
  //
  // It logs a RATE, not a line per event. "Connection terminated unexpectedly" is the normal
  // consequence of Render reaping an idle socket, so one line per occurrence reads like a fault
  // that is spreading when nothing is wrong at all — queries keep succeeding, because the pool
  // hands out a fresh connection. Reporting "Nth in the last 5 min" makes the ordinary background
  // churn compact and, more usefully, makes a real problem legible: a jump from a handful an hour
  // to hundreds is a signal, and one line per event hides exactly that.
  let poolErrs = 0, poolWindowStart = Date.now(), poolLastLogged = 0;
  pool.on('error', (err) => {
    const now = Date.now();
    if (now - poolWindowStart > 5 * 60 * 1000) { poolErrs = 0; poolWindowStart = now; poolLastLogged = 0; }
    poolErrs++;
    // First in the window, then at most once a minute — enough to see a storm, not enough to be one.
    if (poolErrs === 1 || now - poolLastLogged > 60 * 1000) {
      poolLastLogged = now;
      console.warn(`[pg pool] dropped an idle connection and recovered (${poolErrs} in the last ${Math.max(1, Math.round((now - poolWindowStart) / 60000))} min; queries unaffected):`, err?.message || err);
    }
  });
  console.log('📊 Using PostgreSQL database for DocuSign logs');
} else {
  console.log('📝 Using JSON file storage for DocuSign logs (local development)');
}

const app = express();
const PORT = process.env.PORT || 3000;

// Targeted safety net: only swallow EPIPE/ECONNRESET on writes, which
// just means a client (or upstream proxy) disconnected mid-response.
// Anything else still crashes so genuine bugs stay visible. Without
// this, a single mid-flight client abort can take the whole server
// down on Render.
process.on('uncaughtException', (err) => {
  if (err && (err.code === 'EPIPE' || err.code === 'ECONNRESET') && err.syscall === 'write') {
    console.warn(`[uncaught] swallowed ${err.code} on socket write — client disconnected`);
    return;
  }
  // A background Postgres connection dropping is recoverable — the pool discards
  // the dead client and reconnects on the next query. Don't crash over it.
  if (err && /Connection terminated unexpectedly|terminating connection|Client has encountered a connection error/i.test(err.message || '')) {
    console.warn('[uncaught] swallowed DB connection drop — pool will reconnect:', err.message);
    return;
  }
  console.error('[uncaught] FATAL:', err);
  // Let Node take down the process — Render will restart cleanly.
  process.exit(1);
});

// CORS MUST be registered before any body parser. If express.json runs
// first and throws (e.g. payload too large, malformed JSON, memory
// pressure), the error response goes out without CORS headers and the
// browser reports it as a CORS failure — masking the real cause.
app.use(cors({
  origin: true,
  credentials: true,
}));
// Stash the raw request body so the WhatsApp webhook can verify Meta's
// X-Hub-Signature-256 HMAC (which is computed over the exact bytes sent).
app.use(express.json({
  limit: '50mb',
  verify: (req, _res, buf) => { req.rawBody = buf; },
}));
app.use(express.urlencoded({ limit: '50mb', extended: true }));
app.use(express.raw({ limit: '50mb', type: 'application/octet-stream' }));

// The customer returns page is published on its own hostname (returns.tuffshop.co.uk,
// a Render custom domain). On that host ONLY the returns page and its two public API
// routes answer; everything else this service does stays unreachable from there.
app.use((req, res, next) => {
  const host = String(req.headers.host || '').toLowerCase();
  if (!/^returns\./.test(host)) return next();
  if (req.path === '/' ) return res.redirect(302, '/returns');
  if (req.path === '/returns' || req.path === '/returns/' || req.path === '/api/returns/lookup'
      || req.path === '/api/returns/submit' || req.path === '/favicon.ico') return next();
  return res.status(404).send('Not found');
});

// Static email assets (logo, social icons) referenced from chase-email HTML.
// Served from https://<host>/email-assets/imageXXX.png
app.use('/email-assets', express.static(path.join(__dirname, 'email-assets'), {
  maxAge: '7d',
  immutable: true,
}));

// Brightpearl configuration
const BRIGHTPEARL_DATACENTER = process.env.BRIGHTPEARL_DATACENTER || 'use1';
const BRIGHTPEARL_ACCOUNT_ID = process.env.BRIGHTPEARL_ACCOUNT_ID;
const BRIGHTPEARL_API_TOKEN = process.env.BRIGHTPEARL_API_TOKEN;


// CORS middleware
app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS, PUT, DELETE");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Requested-With");
  res.setHeader("Access-Control-Max-Age", "86400"); // 24 hours
  if (req.method === "OPTIONS") {
    return res.sendStatus(200);
  }
  next();
});

// Home route
app.get("/", (req, res) => {
  res.send("SFTP Proxy for Mockup Sheets is running");
});

// Convert a Wilcom .EMB embroidery file to a transparent TrueView PNG.
// Body: { embBase64: string, dpi?: number (96-300), inputExt?: string }
// Returns: { png: <base64>, widthMm, heightMm, numColours, numStitches }
app.post("/api/emb-to-png", async (req, res) => {
  try {
    const { embBase64, dpi, inputExt } = req.body || {};
    if (!embBase64 || typeof embBase64 !== "string") {
      return res.status(400).json({ error: 'Missing "embBase64" (base64-encoded design file)' });
    }
    const buf = Buffer.from(embBase64, "base64");
    if (!buf.length) return res.status(400).json({ error: "embBase64 did not decode to any bytes" });

    const { png, widthMm, heightMm, designInfo } = await convertDesignToPng(buf, {
      dpi: Number(dpi) || 300,
      inputExt: inputExt || "EMB",
    });

    res.json({
      png: png.toString("base64"),
      widthMm,
      heightMm,
      numColours: designInfo.num_colours ?? null,
      numStitches: designInfo.num_stitches ?? null,
    });
  } catch (err) {
    console.error("[emb-to-png] failed:", err.message);
    const isAuth = /WILCOM_USERNAME|login failed|MFA|new password/i.test(err.message);
    res.status(isAuth ? 502 : 500).json({ error: err.message });
  }
});

// SFTP image route
app.get("/image", async (req, res) => {
  const productCode = req.query.code;
  if (!productCode) {
    return res.status(400).send('Missing "code" query parameter');
  }
  
  const filePath = `/LOW_RES_JPG/${productCode}.jpg`;
  const sftp = new SFTPClient();
  
  try {
    await sftp.connect({
      host: "prodinfrargftp.blob.core.windows.net",
      port: process.env.SFTP_PORT || 22,
      username: "prodinfrargftp.internal.prodimage",
      password: process.env.SFTP_PASSWORD,
    });
    
    const streamOrBuffer = await sftp.get(filePath);
    res.setHeader("Content-Type", "image/jpeg");
    // Product images are keyed by product code and effectively static — let the browser/CDN
    // cache them so the same image isn't re-fetched from SFTP + re-served on every render.
    // This is the single biggest bandwidth saver (was: no cache header → re-transferred always).
    res.setHeader("Cache-Control", "public, max-age=604800");   // 7 days

    if (streamOrBuffer.pipe) {
      streamOrBuffer.pipe(res);
      streamOrBuffer.on("end", async () => {
        await sftp.end();
      });
    } else {
      res.end(streamOrBuffer);
      await sftp.end();
    }
  } catch (error) {
    console.error("Error fetching image from SFTP:", error.message);
    if (!res.headersSent) {
      res.status(500).send("Error fetching image from SFTP.");
    }
    try {
      await sftp.end();
    } catch {}
  }
});

// Helly Hansen returns a 26829-byte placeholder image (HTTP 200) for missing
// product/colour combinations. Treat that as a 404 so frontend probing moves on.
const HH_PLACEHOLDER_BYTES = 26829;

// Image proxy route
app.get("/fetch-image", async (req, res) => {
  const imageUrl = req.query.url;
  if (!imageUrl) {
    return res.status(400).send('Missing "url" query parameter');
  }

  try {
    const response = await fetch(imageUrl);
    if (!response.ok) throw new Error(`Failed to fetch ${imageUrl}`);

    if (imageUrl.includes("hhworkwear.com")) {
      const len = parseInt(response.headers.get("content-length") || "0", 10);
      if (len === HH_PLACEHOLDER_BYTES) {
        return res.status(404).send("HH placeholder image — treated as missing");
      }
    }

    const contentType = response.headers.get("content-type") || "image/jpeg";
    res.setHeader("Content-Type", contentType);
    
    const reader = response.body.getReader();
    const stream = new Readable({
      async read() {
        try {
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            this.push(value);
          }
          this.push(null);
        } catch (err) {
          this.destroy(err);
        }
      },
    });
    stream.pipe(res);
  } catch (error) {
    console.error(`Error proxying image from ${imageUrl}:`, error.message);
    res.status(500).send(`Error proxying image: ${error.message}`);
  }
});

app.get("/api/brightpearl/order/:orderId/custom-fields", async (req, res) => {
  try {
    const { orderId } = req.params;
    console.log('Fetching Brightpearl custom fields for order:', orderId);

    if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
      return res.status(500).json({ error: 'Brightpearl credentials not configured' });
    }

    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
      ? 'https://euw1.brightpearlconnect.com'
      : 'https://use1.brightpearlconnect.com';

    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/custom-field`;
    console.log('Fetching custom fields from:', url);

    const response = await fetch(url, {
      method: 'GET',
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json'
      }
    });

    const responseText = await response.text();

    if (!response.ok) {
      console.error('Brightpearl custom fields response:', responseText);
      return res.status(response.status).json({
        error: responseText
      });
    }

    const data = JSON.parse(responseText);
    res.json(data);
  } catch (error) {
    console.error('Custom fields fetch error:', error);
    res.status(500).json({ error: error.message });
  }
});

app.get("/api/brightpearl/order/:orderId", async (req, res) => {
  try {
    const { orderId } = req.params;
    console.log('Fetching Brightpearl order:', orderId);
    
    if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
      return res.status(500).json({ error: 'Brightpearl credentials not configured' });
    }
    
    // Use the correct Brightpearl Connect URL format
    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1' 
      ? 'https://euw1.brightpearlconnect.com'
      : 'https://use1.brightpearlconnect.com';
    
    // Correct path structure as confirmed by Brightpearl support
    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}`;
    console.log('Using correct URL:', url);
    
    const response = await fetch(url, {
      method: 'GET',
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json'
      }
    });
    
    const responseText = await response.text();
    
    if (!response.ok) {
      console.error('Brightpearl response:', responseText);
      return res.status(response.status).json({ 
        error: responseText 
      });
    }
    
    const data = JSON.parse(responseText);
    res.json(data);
  } catch (error) {
    console.error('Order fetch error:', error);
    res.status(500).json({ error: error.message });
  }
});

// Also update the product endpoint
app.get("/api/brightpearl/product/:productId", async (req, res) => {
  try {
    const { productId } = req.params;
    
    if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
      return res.status(500).json({ error: 'Brightpearl credentials not configured' });
    }
    
    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1' 
      ? 'https://euw1.brightpearlconnect.com'
      : 'https://use1.brightpearlconnect.com';
    
    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/product-service/product/${productId}`;
    
    const response = await fetch(url, {
      method: 'GET',
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json'
      }
    });
    
    if (!response.ok) {
      const errorText = await response.text();
      console.error('Product API error:', errorText);
      return res.status(response.status).json({ 
        error: errorText 
      });
    }
    
    const data = await response.json();
    res.json(data);
  } catch (error) {
    console.error('Product fetch error:', error);
    res.status(500).json({ error: error.message });
  }
});

app.get("/api/brightpearl/order/:orderId/availability", async (req, res) => {
  try {
    const { orderId } = req.params;
    
    if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
      return res.status(500).json({ error: 'Brightpearl credentials not configured' });
    }
    
    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1' 
      ? 'https://euw1.brightpearlconnect.com'
      : 'https://use1.brightpearlconnect.com';
    
    // Get product availability/allocation
    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/warehouse-service/product-availability`;
    
    const response = await fetch(url, {
      method: 'GET',
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json'
      }
    });
    
    const responseText = await response.text();
    
    if (!response.ok) {
      console.error('Brightpearl response:', responseText);
      return res.status(response.status).json({ 
        error: responseText 
      });
    }
    
    const data = JSON.parse(responseText);
    res.json(data);
  } catch (error) {
    console.error('Availability fetch error:', error);
    res.status(500).json({ error: error.message });
  }
});

app.get('/api/brightpearl/proof-required', async (req, res) => {
  try {
    if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
      return res.status(500).json({ error: 'Brightpearl credentials not configured' });
    }

    const proofRequiredStatusId = '34';
    
    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1' 
      ? 'https://euw1.brightpearlconnect.com'
      : 'https://use1.brightpearlconnect.com';
    
    // Search for orders with the specific status
    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?orderStatusId=${proofRequiredStatusId}&pageSize=50&firstResult=1`;
    
    const response = await fetch(url, {
      method: 'GET',
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json'
      }
    });
    
    if (!response.ok) {
      const errorText = await response.text();
      console.error('Order search error:', errorText);
      return res.status(response.status).json({ error: errorText });
    }
    
    const data = await response.json();

    // Urgent mock ups (PCF_URGENTMO = Yes) join the list whatever their status, until a proof
    // has been sent for them since they were flagged (Dec, 21 Oct 2026).
    let urgentIds = [];
    let urgentMockupIds = new Set();
    if (pool) {
      try {
        const u = await pool.query(`
          SELECT um.order_id FROM urgent_mockups um
           WHERE NOT EXISTS (SELECT 1 FROM approval_sessions s
                              WHERE s.order_number = um.order_id::text AND s.created_at > um.flagged_at)`);
        urgentIds = u.rows.map((r) => Number(r.order_id));
        urgentMockupIds = new Set(urgentIds);
      } catch (e) {
        console.error('[proof-required] urgent mock-up lookup failed:', e.message);
      }
    }

    // Flagged emails in the proof-gate mailboxes that quote an order number become proof to-dos
    // (Dec, 21 Oct 2026): Harry flags "needs a proof" in Outlook and it shows here until he clears
    // the flag or a proof is sent for that order after the email arrived.
    const emailByOrder = new Map();
    for (const box of Object.values(PROOF_GATE_MAILBOXES)) {
      try {
        for (const m of await flaggedMessages(box)) {
          const hit = /\b(?:SO\s*-?\s*)?([45]\d{5})\b/i.exec(`${m.subject} ${m.preview}`);
          if (!hit) continue;
          const id = Number(hit[1]);
          if (!emailByOrder.has(id)) emailByOrder.set(id, { subject: m.subject, from: m.from, receivedAt: m.receivedAt, webLink: m.webLink });
        }
      } catch (e) {
        console.error('[proof-required] flagged emails for', box, 'failed:', e.message);
      }
    }
    if (pool && emailByOrder.size) {
      try {
        const done = await pool.query(
          `SELECT order_number, MAX(created_at) AS last FROM approval_sessions WHERE order_number = ANY($1::text[]) GROUP BY order_number`,
          [[...emailByOrder.keys()].map(String)]);
        for (const r of done.rows) {
          const e = emailByOrder.get(Number(r.order_number));
          if (e && new Date(r.last) > new Date(e.receivedAt)) emailByOrder.delete(Number(r.order_number));
        }
      } catch (e) {
        console.error('[proof-required] email to-do session check failed:', e.message);
      }
    }
    for (const id of emailByOrder.keys()) if (!urgentIds.includes(id)) urgentIds.push(id);

    // Check if we have results
    if (!data.response || !data.response.results || data.response.results.length === 0) {
      data.response = { ...(data.response || {}), results: [] };
    }
    
    // The results array contains order IDs in a specific format
    // We need to extract just the order IDs (first column of each result)
    let orderIds = [];
    
    // If results is an array of arrays (each order as an array of fields)
    if (data.response.results.length === 0) {
      orderIds = [];
    } else if (Array.isArray(data.response.results[0])) {
      orderIds = data.response.results.map(row => row[0]); // First element is usually the order ID
    } 
    // If results is just an array of order IDs
    else if (typeof data.response.results[0] === 'number' || typeof data.response.results[0] === 'string') {
      orderIds = data.response.results;
    }
    // Handle the case where it might be returning full records
    else {
      console.log('Unexpected result format, attempting to extract IDs');
      // Try to extract IDs from the comma-separated string if that's what we got
      const resultString = data.response.results.toString();
      const parts = resultString.split(',');
      // Take every nth element that looks like an order ID
      orderIds = parts.filter((part, index) => {
        return index % 20 === 0 && /^\d+$/.test(part.trim());
      }).map(id => id.trim());
    }
    
    console.log('Extracted order IDs:', orderIds);
    
    if (orderIds.length === 0 && urgentIds.length === 0) {
      return res.json([]);
    }
    
    // Over 36 hours in Proof Required, weekends and bank holidays aside: urgent, and Harry's
    // screens lock to these until each has had a proof sent (Dec, 12 Nov 2026).
    let overdueByOrder = new Map();
    try {
      overdueByOrder = await overdueProofs({
        pool,
        orderIds,
        getNotes: async (id) => {
          const r = await bpFetchThrottled(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${id}/note`, {
            headers: { 'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF, 'brightpearl-account-token': BRIGHTPEARL_API_TOKEN },
          }, { label: 'proof-overdue-notes' });
          if (!r.ok) throw new Error(`notes ${r.status}`);
          return (await r.json()).response || [];
        },
      });
    } catch (e) {
      console.error('[proof-required] overdue check failed:', e.message);
    }

    // Now fetch the details for these orders (every status-34 order, up to the search's 50;
    // it used to stop at 10, which could hide an overdue one). Urgent ones are always included.
    // Brightpearl 400s an id list that isn't ascending.
    const urgentSet = new Set(urgentIds.filter((id) => !emailByOrder.has(id) || urgentMockupIds.has(id)));
    for (const [id, o] of overdueByOrder) if (o.overdue) urgentSet.add(id);
    const limitedOrderIds = [...new Set([...urgentIds, ...orderIds.map(Number)])].sort((a, b) => a - b);
    const orderRange = limitedOrderIds.join(',');
    const detailsUrl = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderRange}`;
    
    console.log('Fetching order details from:', detailsUrl);
    
    const detailsResponse = await fetch(detailsUrl, {
      method: 'GET',
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json'
      }
    });
    
    if (!detailsResponse.ok) {
      const errorText = await detailsResponse.text();
      console.error('Order details error:', errorText);
      return res.status(detailsResponse.status).json({ error: errorText });
    }
    
    const detailsData = await detailsResponse.json();
    
    // Transform the data to match what your frontend expects
    const orders = detailsData.response.map(order => ({
      orderId: order.id,
      orderReference: order.reference,
      customerName: order.parties?.customer?.contactName || 
                    order.parties?.delivery?.addressFullName || 
                    order.parties?.customer?.addressFullName ||
                    'Unknown',
      placedOn: order.placedOn,
      deliveryDate: order.delivery?.deliveryDate || null,
      urgent: urgentSet.has(Number(order.id)),
      email: emailByOrder.get(Number(order.id)) || null,
      overdue: !!overdueByOrder.get(Number(order.id))?.overdue,
      onProofSince: overdueByOrder.get(Number(order.id))?.since || null,
      onProofHours: overdueByOrder.get(Number(order.id))?.hours ?? null,
    }));
    orders.sort((a, b) => (Number(b.urgent) * 2 + Number(!!b.email)) - (Number(a.urgent) * 2 + Number(!!a.email)));
    
    res.json(orders);
  } catch (error) {
    console.error('Error fetching proof required orders:', error);
    res.status(500).json({ error: error.message });
  }
});

// Helper: does a custom-field value count as "Yes"?
function isBadgeYes(value) {
  if (value === true) return true;
  if (typeof value === 'number') return value === 1;
  if (typeof value === 'string') {
    const v = value.trim().toLowerCase();
    return v === 'yes' || v === 'y' || v === 'true' || v === '1';
  }
  return false;
}

// Name Badges: list orders in channel 22 where custom field PCF_BADGE = "Yes"
// ?debug=1                    → raw diagnostic output (existing search + verify)
// ?debugOrder=<orderId>       → inspect one specific order's custom-fields + channel
// ?probe=1                    → try multiple filter syntaxes, report which Brightpearl honors
app.get('/api/brightpearl/name-badges', async (req, res) => {
  try {
    const debug = req.query.debug === '1';
    const debugOrder = req.query.debugOrder;
    const probe = req.query.probe === '1';

    if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
      return res.status(500).json({ error: 'Brightpearl credentials not configured' });
    }

    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
      ? 'https://euw1.brightpearlconnect.com'
      : 'https://use1.brightpearlconnect.com';

    const headers = {
      'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
      'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
      'Content-Type': 'application/json'
    };

    // ?probeContact=<orderId> — test contactId-based filtering: pull contactId
    // from a known order, then count how many other orders share it. If that
    // contactId covers all Travelex (or Asda) orders, contactId becomes the
    // selective filter we need.
    if (req.query.probeContact) {
      const seedOrderId = req.query.probeContact;
      const out = { seedOrderId };

      // Get the seed order's contactId + customer info
      const r1 = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${seedOrderId}`, { method: 'GET', headers });
      const order = (await r1.json()).response?.[0];
      const contactId =
        order?.parties?.customer?.contactId ||
        order?.parties?.customer?.id ||
        order?.contactId;
      out.seedOrderContactId = contactId;
      out.seedOrderCustomer = {
        companyName: order?.parties?.customer?.companyName,
        contactName: order?.parties?.customer?.contactName,
        email: order?.parties?.customer?.email,
        addressFullName: order?.parties?.customer?.addressFullName,
      };
      out.seedOrderChannelId = order?.assignment?.current?.channelId;
      await new Promise((r) => setTimeout(r, 500));

      // Count orders that share the same contactId (newest first if possible)
      if (contactId) {
        const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?contactId=${contactId}&pageSize=20&firstResult=1`;
        out.searchUrl = url;
        const r2 = await fetch(url, { method: 'GET', headers });
        const data = await r2.json().catch(() => null);
        out.searchStatus = r2.status;
        out.totalOrdersForContact = data?.response?.metaData?.resultsAvailable;
        const rows = data?.response?.results || [];
        out.first20OrderIds = Array.isArray(rows[0]) ? rows.map(x => x[0]) : rows;
      }

      return res.json({ probeContact: true, ...out });
    }

    // Probe mode: dump search metadata + try alternate channel filter syntaxes,
    // and fetch a returned order directly to confirm its actual channel.
    if (probe) {
      const out = {};

      // 1) Get the search metadata — tells us every column Brightpearl exposes,
      //    including which operators each column supports for filtering.
      const metaUrl = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?pageSize=1&firstResult=1`;
      try {
        const r = await fetch(metaUrl, { method: 'GET', headers });
        const body = await r.json().catch(() => null);
        out.metaData = body?.response?.metaData || null;
      } catch (err) {
        out.metaDataError = err.message;
      }
      await new Promise((r) => setTimeout(r, 600));

      // 2) Fetch order 100086 directly — what does it ACTUALLY say its channel is?
      //    If channelId !== 22, the prior filter was being ignored.
      try {
        const r = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/100086`, { method: 'GET', headers });
        const body = await r.json().catch(() => null);
        const order = body?.response?.[0];
        out.order100086 = {
          status: r.status,
          orderId: order?.id,
          reference: order?.reference,
          channelId: order?.assignment?.current?.channelId,
          orderStatusId: order?.orderStatusId,
          placedOn: order?.placedOn,
        };
      } catch (err) {
        out.order100086Error = err.message;
      }
      await new Promise((r) => setTimeout(r, 600));

      // 3) Try alternate channel-related filter syntaxes
      const channelVariants = [
        { label: 'channelId=22',          qs: 'channelId=22' },
        { label: 'salesChannelId=22',     qs: 'salesChannelId=22' },
        { label: 'channelTypeId=22',      qs: 'channelTypeId=22' },
        { label: 'siteCode=22',           qs: 'siteCode=22' },
        { label: 'orderStatusId=34 (control)', qs: 'orderStatusId=34' },
      ];
      const variantResults = [];
      for (const v of channelVariants) {
        const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?${v.qs}&pageSize=5&firstResult=1`;
        try {
          const r = await fetch(url, { method: 'GET', headers });
          const body = await r.json().catch(() => null);
          const rows = body?.response?.results || [];
          const ids = Array.isArray(rows[0]) ? rows.map(x => x[0]) : rows;
          variantResults.push({
            label: v.label,
            status: r.status,
            resultCount: rows.length,
            firstFiveIds: ids.slice(0, 5),
            errorBody: r.ok ? undefined : body,
          });
        } catch (err) {
          variantResults.push({ label: v.label, error: err.message });
        }
        await new Promise((r) => setTimeout(r, 600));
      }
      out.channelFilterVariants = variantResults;

      return res.json({ probe: true, ...out });
    }

    // Inspect one specific order — bypasses search/pagination entirely
    if (debugOrder) {
      const cfUrl = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${debugOrder}/custom-field`;
      const orderUrl = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${debugOrder}`;
      const [cfResp, orderResp] = await Promise.all([
        fetch(cfUrl, { method: 'GET', headers }),
        fetch(orderUrl, { method: 'GET', headers }),
      ]);
      const cfText = await cfResp.text();
      let cfParsed;
      try { cfParsed = JSON.parse(cfText); } catch { cfParsed = cfText; }
      const orderData = await orderResp.json().catch(() => null);
      const order = orderData?.response?.[0];
      const fields = cfParsed?.response || cfParsed || {};
      return res.json({
        orderId: debugOrder,
        customFieldStatus: cfResp.status,
        customFieldKeys: typeof fields === 'object' ? Object.keys(fields) : null,
        rawCustomFieldResponse: cfParsed,
        orderChannelId: order?.assignment?.current?.channelId,
        orderReference: order?.reference,
        pcfBadgeValue: fields?.PCF_BADGE,
        pcfBadgePassesYesCheck: isBadgeYes(fields?.PCF_BADGE),
      });
    }

    // Filter by Brightpearl department — confirmed via the user's admin report
    // URL (department_id[]=22) and metaData (departmentId is filterable). All
    // Asda/Travelex badge orders sit in department 22, regardless of which
    // contactId the order is on, so this avoids maintaining a contact list.
    const departmentId = req.query.departmentId || process.env.BADGE_DEPARTMENT_ID || '22';

    // Narrow further by updatedOn=last30days. Flipping PCF_BADGE refreshes
    // the order's updatedOn, so any currently-flagged order is in the window.
    const days = Math.min(parseInt(req.query.days, 10) || 30, 90);
    const fromIso = new Date(Date.now() - days * 24 * 60 * 60 * 1000).toISOString();
    const updatedFilter = encodeURIComponent(`${fromIso}/`);

    const searchUrl = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?departmentId=${departmentId}&updatedOn=${updatedFilter}&pageSize=500&firstResult=1`;
    const searchUrls = [searchUrl];

    const searchResp = await fetch(searchUrl, { method: 'GET', headers });
    if (!searchResp.ok) {
      const errorText = await searchResp.text();
      console.error('Name badges order-search error:', errorText);
      if (searchResp.status === 503 || searchResp.status === 429) {
        return res.status(searchResp.status).json({ error: 'Brightpearl rate limit hit — please wait 30 seconds before refreshing.' });
      }
      return res.status(searchResp.status).json({ error: errorText });
    }

    const searchData = await searchResp.json();
    const rows = searchData.response?.results || [];
    const allOrderIds = rows.length === 0
      ? []
      : Array.isArray(rows[0]) ? rows.map((r) => r[0]) : rows;

    if (allOrderIds.length === 0) {
      if (debug) return res.json({ debug: true, searchUrls, departmentId, windowDays: days, ordersInDepartment: 0 });
      return res.json([]);
    }

    // Bulk-fetch order details in batches of 50, custom fields included (includeOptional=customFields),
    // so PCF_BADGE comes with the customer info. It used to be one /custom-field call per order, all at
    // once - ~33 BP calls in a burst on every load of this tab (/bp-usage, 2 Nov).
    const detailMap = new Map();
    const sortedIds = [...new Set(allOrderIds.map(Number))].sort((a, b) => a - b);   // BP 400s on unordered id-sets
    for (let i = 0; i < sortedIds.length; i += 50) {
      const batch = sortedIds.slice(i, i + 50);
      const detailUrl = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${batch.join(',')}?includeOptional=customFields`;
      const r = await fetch(detailUrl, { method: 'GET', headers });
      if (!r.ok) { console.error(`PCF_BADGE order read failed (${r.status}) for ${batch.length} orders`); continue; }
      const data = await r.json();
      for (const order of (data.response || [])) {
        detailMap.set(order.id, order);
      }
    }

    const matches = [];
    const debugSamples = [];
    for (const [orderId, order] of detailMap) {
      const fields = order.customFields || {};
      if (debug && debugSamples.length < 5) {
        debugSamples.push({ orderId, badgeValue: fields.PCF_BADGE });
      }
      if (isBadgeYes(fields.PCF_BADGE)) matches.push(orderId);
    }

    if (debug) {
      return res.json({
        debug: true,
        departmentId,
        windowDays: days,
        searchUrls,
        ordersInDepartment: allOrderIds.length,
        sampleBadgeValues: debugSamples,
        matchedOrderIds: matches,
      });
    }

    if (matches.length === 0) {
      return res.json([]);
    }

    const orders = matches
      .map((id) => detailMap.get(id))
      .filter(Boolean)
      .map((order) => ({
        orderId: order.id,
        orderReference: order.reference,
        customerName: order.parties?.customer?.companyName ||
                      order.parties?.customer?.contactName ||
                      order.parties?.delivery?.addressFullName ||
                      order.parties?.customer?.addressFullName ||
                      'Unknown',
        placedOn: order.placedOn,
        deliveryDate: order.delivery?.deliveryDate || null,
      }));

    res.json(orders);
  } catch (error) {
    console.error('Error fetching name badge orders:', error);
    res.status(500).json({ error: error.message });
  }
});

// Update a custom field on a Brightpearl sales order.
// Frontend sends a simple object: { "PCF_BADGE": "No" }
// Brightpearl expects JSON Patch format: [{"op":"replace","path":"/PCF_BADGE","value":"No"}]
app.patch('/api/brightpearl/order/:orderId/custom-fields', async (req, res) => {
  try {
    const { orderId } = req.params;

    if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
      return res.status(500).json({ error: 'Brightpearl credentials not configured' });
    }

    if (!req.body || typeof req.body !== 'object' || Array.isArray(req.body)) {
      return res.status(400).json({ error: 'Body must be an object of { PCF_CODE: value }' });
    }

    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
      ? 'https://euw1.brightpearlconnect.com'
      : 'https://use1.brightpearlconnect.com';

    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/custom-field`;

    // Convert flat { PCF_CODE: value } object to JSON Patch operations
    const operations = Object.entries(req.body).map(([key, value]) => ({
      op: 'replace',
      path: `/${key}`,
      value,
    }));

    const response = await fetch(url, {
      method: 'PATCH',
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json'
      },
      body: JSON.stringify(operations)
    });

    if (!response.ok) {
      const errorText = await response.text();
      console.error(`Custom field update failed for order ${orderId}:`, errorText);
      console.error('Sent body:', JSON.stringify(operations));
      return res.status(response.status).json({ error: errorText, sentOperations: operations });
    }

    res.json({ success: true });
  } catch (error) {
    console.error('Custom field update error:', error);
    res.status(500).json({ error: error.message });
  }
});

// ===========================================================================
// URGENT JOBS — backed by Postgres `urgent_orders`. Background poller scans
// recently-updated Brightpearl orders for the PCF_URGENT custom field (a
// date) and keeps the table in sync. Frontend reads the table directly.
// ===========================================================================

// Brightpearl order detail puts the current status at order.orderStatus
// as an object (not at order.orderStatusId or assignment.current.orderStatusId).
// Try every shape we've seen so the code is robust if BP changes endpoints.
function getOrderStatusId(order) {
  if (!order) return null;
  return (
    order.orderStatus?.orderStatusId ??
    order.orderStatus?.id ??
    order.assignment?.current?.orderStatusId ??
    order.orderStatusId ??
    null
  );
}

// Hard-coded staff name map — extracted from Brightpearl admin report URLs.
// Add new staff here as one line; takes precedence over any contact lookup.
const KNOWN_STAFF_NAMES = {
  4: 'Tim Banks',
  445: 'Robert Lodge',
  6433: 'Keith Taylor',
  49220: 'Ryan Wilson',
  56618: 'Abigail Birtwhistle',
  59339: 'Helen Jackson',
  82710: 'Jack Ellis-Haynes',
  124562: 'Dan Ford',
  137062: 'Laura Jackson',
};

// In-memory cache for any IDs not in the hard-coded map (looked up via API)
const staffNameCache = new Map();

async function resolveStaffName(contactId) {
  if (!contactId) return null;
  if (KNOWN_STAFF_NAMES[contactId]) return KNOWN_STAFF_NAMES[contactId];
  if (staffNameCache.has(contactId)) return staffNameCache.get(contactId);
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return null;
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  try {
    const r = await fetch(
      `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/contact-service/contact/${contactId}`,
      { method: 'GET', headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json',
      }}
    );
    if (!r.ok) {
      staffNameCache.set(contactId, null); // negative-cache so we don't retry
      return null;
    }
    const data = await r.json();
    const c = data?.response?.[0];
    const name = [c?.firstName, c?.lastName].filter(Boolean).join(' ').trim() || null;
    staffNameCache.set(contactId, name);
    return name;
  } catch {
    return null;
  }
}

// Inspect order rows to detect EMBROIDERY / PRINT / BOTH / null.
// Checks SKU prefixes (OPEM-/OPPR-), the row's productName, and every value
// in the row's productOptions object — Brightpearl often stores decoration
// info as "Print Position: Left Breast Embroidery" inside productOptions
// rather than on the SKU itself.
function detectDecorationType(order) {
  const rows = order?.orderRows;
  if (!rows) return null;
  const rowList = Array.isArray(rows) ? rows : Object.values(rows);
  let hasEmb = false;
  let hasPrint = false;
  for (const row of rowList) {
    const sku = (row.productSku || '').toUpperCase();
    const name = (row.productName || '').toLowerCase();
    const optionValues = row.productOptions
      ? Object.values(row.productOptions).map((v) => String(v ?? '').toLowerCase())
      : [];
    const optionsBlob = optionValues.join(' | ');

    if (sku.startsWith('OPEM-') || /\bemb(roider|\b)/.test(name) || /\bemb(roider|\b)/.test(optionsBlob)) {
      hasEmb = true;
    }
    if (sku.startsWith('OPPR-') || /\bprint/.test(name) || /\bprint/.test(optionsBlob)) {
      hasPrint = true;
    }
  }
  if (hasEmb && hasPrint) return 'BOTH';
  if (hasEmb) return 'EMBROIDERY';
  if (hasPrint) return 'PRINT';
  return null;
}

// Extract YYYY-MM-DD without ever going through a Date object — avoids any
// timezone shift when BP returns "2026-04-28T00:00:00+01:00" style values.
function extractIsoDate(value) {
  if (value == null || value === '') return null;
  if (typeof value === 'string') {
    const m = value.match(/^(\d{4})-(\d{2})-(\d{2})/);
    if (m) return `${m[1]}-${m[2]}-${m[3]}`;
  }
  // Last-resort fallback for non-string inputs (Date, number) — use UTC components
  const d = value instanceof Date ? value : new Date(value);
  if (isNaN(d)) return null;
  return `${d.getUTCFullYear()}-${String(d.getUTCMonth() + 1).padStart(2, '0')}-${String(d.getUTCDate()).padStart(2, '0')}`;
}

// Kept for any other callers that need a Date instance
function parseDateLike(value) {
  if (!value) return null;
  if (value instanceof Date) return isNaN(value) ? null : value;
  const d = new Date(value);
  return isNaN(d) ? null : d;
}

async function initializeUrgentOrdersTable() {
  if (!useDatabase) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS urgent_orders (
        order_id BIGINT PRIMARY KEY,
        order_reference TEXT,
        urgent_by_date DATE,
        is_asap BOOLEAN NOT NULL DEFAULT FALSE,
        customer_name TEXT,
        business_name TEXT,
        decoration_type TEXT,
        order_total NUMERIC(12, 2),
        created_by_id INTEGER,
        created_by_name TEXT,
        placed_on TIMESTAMPTZ,
        last_checked_at TIMESTAMPTZ DEFAULT NOW()
      );
      CREATE INDEX IF NOT EXISTS idx_urgent_orders_date ON urgent_orders(urgent_by_date);
    `);
    // Add is_asap column to existing tables (migration for old deploys)
    await pool.query(`
      ALTER TABLE urgent_orders
      ADD COLUMN IF NOT EXISTS is_asap BOOLEAN NOT NULL DEFAULT FALSE
    `);
    // Source: 'flag' (user set PCF_URGENT/PCF_ASAP) vs 'stale' (auto-detected
    // by being in status 24/25 with no activity for >14 days)
    await pool.query(`
      ALTER TABLE urgent_orders
      ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'flag'
    `);
    await pool.query(`
      ALTER TABLE urgent_orders
      ADD COLUMN IF NOT EXISTS stale_status_id INTEGER
    `);
    await pool.query(`
      ALTER TABLE urgent_orders
      ADD COLUMN IF NOT EXISTS stale_days INTEGER
    `);
    // Orders flagged PCF_URGENTMO = Yes ("urgent mock up", Dec 21 Oct 2026). Filled by the
    // same 5-min scan; the proof-required list shows them until a proof is sent after flagging.
    await pool.query(`
      CREATE TABLE IF NOT EXISTS urgent_mockups (
        order_id BIGINT PRIMARY KEY,
        flagged_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);
    // Approval workflow: new orders default to 'pending' until Mike (or any
    // approver) signs them off. Backfill — pre-existing rows on first deploy
    // were trusted, so they become 'approved'. After this column exists, the
    // default flips to 'pending' for all subsequent inserts.
    await pool.query(`
      ALTER TABLE urgent_orders
      ADD COLUMN IF NOT EXISTS approval_status TEXT
    `);
    await pool.query(`
      UPDATE urgent_orders SET approval_status = 'approved' WHERE approval_status IS NULL
    `);
    await pool.query(`
      ALTER TABLE urgent_orders ALTER COLUMN approval_status SET DEFAULT 'pending'
    `);
    await pool.query(`
      ALTER TABLE urgent_orders ALTER COLUMN approval_status SET NOT NULL
    `);
    await pool.query(`
      ALTER TABLE urgent_orders ADD COLUMN IF NOT EXISTS approved_by TEXT
    `);
    await pool.query(`
      ALTER TABLE urgent_orders ADD COLUMN IF NOT EXISTS approved_at TIMESTAMPTZ
    `);
    // Notification tracking — set when Mike has been emailed about a pending
    // order so the digest doesn't re-send the same items.
    await pool.query(`
      ALTER TABLE urgent_orders ADD COLUMN IF NOT EXISTS mike_notified_at TIMESTAMPTZ
    `);
    console.log('✅ urgent_orders table initialized');
  } catch (err) {
    console.error('❌ Error initializing urgent_orders table:', err.message);
  }
}

// Lock so concurrent scans (e.g. periodic poll firing while a manual rescan
// is mid-flight) don't double-hit Brightpearl's rate limit.
let urgentPollInFlight = false;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Global Brightpearl polling lock + circuit breaker — shared by every
// background scanner (urgent + stale). User-driven endpoints (Mark Complete,
// Force Add, Inspect) still go through normally, but the heavyweight pollers
// serialize against each other and back off after a rate-limit hit.
let bpPollLockHeld = false;
let bpRateLimitedUntil = 0;
let bpPollLockOwner = null;        // label of whatever is holding the lock
let bpPollLockAcquiredAt = 0;       // ms timestamp when lock was acquired

// Live progress for the currently-running scan, surfaced in /status so the
// frontend can render a progress bar while the user waits.
let bpPollProgress = null;
function startPollProgress(label, total) {
  bpPollProgress = { label, total, processed: 0, startedAt: Date.now() };
}
function tickPollProgress(by = 1) {
  if (bpPollProgress) bpPollProgress.processed += by;
}
function endPollProgress() {
  bpPollProgress = null;
}
async function acquireBpPollLock(label, { waitMs = 0 } = {}) {
  const deadline = Date.now() + waitMs;
  while (true) {
    if (Date.now() < bpRateLimitedUntil) {
      console.log(`[bp-lock/${label}] skipped — circuit breaker open`);
      return false;
    }
    if (!bpPollLockHeld) {
      bpPollLockHeld = true;
      bpPollLockOwner = label;
      bpPollLockAcquiredAt = Date.now();
      return true;
    }
    if (Date.now() >= deadline) {
      console.log(`[bp-lock/${label}] timed out waiting for lock (held by ${bpPollLockOwner} for ${Math.round((Date.now() - bpPollLockAcquiredAt) / 1000)}s)`);
      return false;
    }
    await sleep(2000);
  }
}
function releaseBpPollLock() {
  bpPollLockHeld = false;
  bpPollLockOwner = null;
  bpPollLockAcquiredAt = 0;
}
function tripBpCircuitBreaker(seconds = 120) {
  bpRateLimitedUntil = Date.now() + seconds * 1000;
  console.warn(`[bp-lock] circuit breaker tripped — pausing all background polls for ${seconds}s`);
}

// Scan one batch of recently-updated orders, syncing PCF_URGENT into the table
async function pollUrgentOrders({ sinceMs, label = 'incremental', refreshAllCached = false } = {}) {
  if (!useDatabase || !BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return;
  if (urgentPollInFlight) {
    console.log(`[urgent-poll/${label}] skipped — another scan is in progress`);
    return;
  }
  if (!(await acquireBpPollLock(`urgent/${label}`))) return;
  urgentPollInFlight = true;
  try {
    return await pollUrgentOrdersInner({ sinceMs, label, refreshAllCached });
  } finally {
    urgentPollInFlight = false;
    releaseBpPollLock();
  }
}

async function pollUrgentOrdersInner({ sinceMs, label, refreshAllCached = false } = {}) {

  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
    'Content-Type': 'application/json',
  };

  // Default: orders updated in the last 15 minutes (poller runs every 5)
  const fromMs = sinceMs ?? Date.now() - 15 * 60 * 1000;
  const fromIso = new Date(fromMs).toISOString();
  const updatedFilter = encodeURIComponent(`${fromIso}/`);

  // BP sometimes returns fewer rows than the requested pageSize. Paginate by
  // incrementing firstResult by the ACTUAL row count and stop only when an
  // empty page comes back. Hard cap at 500 pages purely as a runaway guard.
  // orderTypeId=1 limits to sales orders (excludes POs / credit notes / etc).
  // Additionally filter createdOn to exclude ancient orders that BP's
  // background processes occasionally touch — urgent flags are only ever
  // set on recent orders anyway.
  const createdSinceDays = parseInt(process.env.URGENT_CREATED_SINCE_DAYS, 10) || 365;
  const createdSinceIso = new Date(Date.now() - createdSinceDays * 24 * 60 * 60 * 1000).toISOString();
  const createdFilter = encodeURIComponent(`${createdSinceIso}/`);

  const orderIds = [];
  let firstResult = 1;
  startPollProgress(`urgent/${label}/searching`, 0); // visible during pagination phase
  for (let page = 0; page < 500; page++) {
    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?orderTypeId=1&updatedOn=${updatedFilter}&createdOn=${createdFilter}&pageSize=500&firstResult=${firstResult}`;
    const r = await fetch(url, { method: 'GET', headers });
    if (!r.ok) {
      console.error(`[urgent-poll/${label}] order-search failed:`, r.status);
      return;
    }
    const data = await r.json();
    const rows = data.response?.results || [];
    if (rows.length === 0) break;
    const ids = Array.isArray(rows[0]) ? rows.map((row) => row[0]) : rows;
    orderIds.push(...ids);
    firstResult += rows.length; // advance by what BP actually returned
  }
  console.log(`[urgent-poll/${label}] order-search returned ${orderIds.length} order IDs across the window`);

  // Always merge in currently-cached order IDs that need re-checking. This is
  // what makes manual Re-scan self-correcting: existing entries with wrong
  // dates (or stale data) get re-fetched even if their updatedOn is outside
  // the search window. For the every-5-min poll we only refresh cache entries
  // older than 1 hour to keep load light; manual rescan refreshes them all.
  try {
    const cachedQuery = refreshAllCached
      ? 'SELECT order_id FROM urgent_orders'
      : "SELECT order_id FROM urgent_orders WHERE last_checked_at < NOW() - INTERVAL '1 hour'";
    const cachedResult = await pool.query(cachedQuery);
    const cachedIds = cachedResult.rows.map((r) => Number(r.order_id));
    for (const id of cachedIds) {
      if (!orderIds.includes(id)) orderIds.push(id);
    }
    if (cachedIds.length > 0) {
      console.log(`[urgent-poll/${label}] including ${cachedIds.length} cached order(s) for re-check`);
    }
  } catch (err) {
    console.error(`[urgent-poll/${label}] cached-id query failed:`, err.message);
  }

  if (orderIds.length === 0) {
    endPollProgress();
    return;
  }

  // Replace the "searching" progress bar with the actual "processing" total
  startPollProgress(`urgent/${label}`, orderIds.length);
  let added = 0;
  let removed = 0;
  let consecutiveRateLimits = 0;
  // Process serially with spacing to stay under Brightpearl's rate limit
  // (BP allows ~25 req/sec on the public API; we do at most ~6/sec)
  for (const orderId of orderIds) {
    tickPollProgress();
    await sleep(250); // ~4 requests/sec — conservative since BP budget is shared

    try {
      const cfResp = await fetch(
        `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/custom-field`,
        { method: 'GET', headers }
      );
      if (cfResp.status === 503 || cfResp.status === 429) {
        consecutiveRateLimits++;
        if (consecutiveRateLimits >= 3) {
          tripBpCircuitBreaker(120);
          console.error(`[urgent-poll/${label}] aborting after 3 rate-limit responses; circuit breaker tripped`);
          break;
        }
        const wait = consecutiveRateLimits * 3000;
        console.warn(`[urgent-poll/${label}] rate limited on ${orderId}, sleeping ${wait}ms`);
        await sleep(wait);
        continue;
      }
      consecutiveRateLimits = 0;
      if (!cfResp.ok) continue;
      const cfData = await cfResp.json();
      const fields = cfData.response || cfData || {};
      const urgentByDateStr = extractIsoDate(fields.PCF_URGENT);
      const isAsap = isBadgeYes(fields.PCF_ASAP); // reuse the same yes/true/1 matcher

      // Urgent mock up flag rides on the custom fields already fetched - no extra BP call.
      try {
        if (isBadgeYes(fields.PCF_URGENTMO)) {
          await pool.query('INSERT INTO urgent_mockups (order_id) VALUES ($1) ON CONFLICT (order_id) DO NOTHING', [orderId]);
        } else {
          await pool.query('DELETE FROM urgent_mockups WHERE order_id = $1', [orderId]);
        }
      } catch (e) {
        console.error(`[urgent-poll/${label}] urgent mock-up flag on ${orderId}:`, e.message);
      }

      if (!urgentByDateStr && !isAsap) {
        // Neither urgent nor ASAP — drop from cache if present
        const del = await pool.query('DELETE FROM urgent_orders WHERE order_id = $1', [orderId]);
        if (del.rowCount > 0) removed++;
        continue;
      }

      // Urgent or ASAP — fetch order details and upsert
      await sleep(150);
      const orderResp = await fetch(
        `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}`,
        { method: 'GET', headers }
      );
      if (orderResp.status === 503 || orderResp.status === 429) {
        console.warn(`[urgent-poll/${label}] rate limited on order ${orderId} details, sleeping 5s`);
        await sleep(5000);
        continue;
      }
      if (!orderResp.ok) continue;
      const orderData = await orderResp.json();
      const order = orderData.response?.[0];
      if (!order) continue;

      const customer = order.parties?.customer || {};
      const customerName = customer.contactName || customer.addressFullName || null;
      const businessName = customer.companyName || null;
      const orderTotal = parseFloat(order.totalValue?.total ?? order.total ?? 0) || null;
      const createdById = order.createdById || order.createdBy?.contactId || null;
      const createdByName = await resolveStaffName(createdById);
      const decorationType = detectDecorationType(order);
      const placedOn = order.placedOn ? new Date(order.placedOn) : null;
      const urgentByDate = urgentByDateStr;

      await pool.query(`
        INSERT INTO urgent_orders (
          order_id, order_reference, urgent_by_date, is_asap, customer_name, business_name,
          decoration_type, order_total, created_by_id, created_by_name, placed_on,
          source, stale_status_id, stale_days, last_checked_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 'flag', NULL, NULL, NOW())
        ON CONFLICT (order_id) DO UPDATE SET
          order_reference = EXCLUDED.order_reference,
          urgent_by_date = EXCLUDED.urgent_by_date,
          is_asap = EXCLUDED.is_asap,
          customer_name = EXCLUDED.customer_name,
          business_name = EXCLUDED.business_name,
          decoration_type = EXCLUDED.decoration_type,
          order_total = EXCLUDED.order_total,
          created_by_id = EXCLUDED.created_by_id,
          created_by_name = EXCLUDED.created_by_name,
          placed_on = EXCLUDED.placed_on,
          source = 'flag',
          stale_status_id = NULL,
          stale_days = NULL,
          last_checked_at = NOW()
      `, [
        orderId, order.reference, urgentByDate, isAsap, customerName, businessName,
        decorationType, orderTotal, createdById, createdByName, placedOn,
      ]);
      added++;
    } catch (err) {
      console.error(`[urgent-poll/${label}] error on order ${orderId}:`, err.message);
    }
  }

  console.log(`[urgent-poll/${label}] scanned ${orderIds.length}, added/updated ${added}, removed ${removed}`);
  endPollProgress();
  // Email Mike if any pending orders are waiting (cooldown enforced inside).
  maybeNotifyMike().catch((err) => console.error('[mike-notify] error:', err.message));
}

// ---------------------------------------------------------------------------
// Urgent mock-up watcher (PCF_URGENTMO = Yes, Dec 21 Oct 2026). Its own light loop rather
// than the urgent scan above, which can be switched off (URGENT_POLL_ENABLED) and does far more
// per order. Every 3 min: one order-search for orders updated since the last pass, then the
// orders' custom fields read 100 at a time (GET order/{id-set}?includeOptional=customFields) -
// a pass is usually 2 calls. It used to read each order's custom-field on its own (~23 calls a
// minute all day, the steadiest BP user on /bp-usage, 2 Nov). Rate-limited -> stop and retry the
// same window next pass (cursor not moved).
// ---------------------------------------------------------------------------
let urgentMockupSince = Date.now() - 30 * 60 * 1000;
let urgentMockupInFlight = false;

async function syncUrgentMockupFlag(orderId, headers, baseUrl) {
  const r = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/custom-field`, { method: 'GET', headers });
  if (r.status === 429 || r.status === 503) return 'limited';
  if (!r.ok) return 'skip';
  const j = await r.json().catch(() => ({}));
  const fields = j.response || j || {};
  if (isBadgeYes(fields.PCF_URGENTMO)) {
    await pool.query('INSERT INTO urgent_mockups (order_id) VALUES ($1) ON CONFLICT (order_id) DO NOTHING', [orderId]);
    return 'yes';
  }
  await pool.query('DELETE FROM urgent_mockups WHERE order_id = $1', [orderId]);
  return 'no';
}

async function pollUrgentMockups() {
  if (!useDatabase || !BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return;
  if (urgentMockupInFlight || Date.now() < bpRateLimitedUntil) return;
  urgentMockupInFlight = true;
  const startedAt = Date.now();
  try {
    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1' ? 'https://euw1.brightpearlconnect.com' : 'https://use1.brightpearlconnect.com';
    const headers = { 'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF, 'brightpearl-account-token': BRIGHTPEARL_API_TOKEN, 'Content-Type': 'application/json' };
    const from = encodeURIComponent(`${new Date(urgentMockupSince - 2 * 60 * 1000).toISOString()}/`);
    const ids = [];
    for (let first = 1, page = 0; page < 10; page++) {
      const r = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?orderTypeId=1&updatedOn=${from}&columns=orderId&pageSize=500&firstResult=${first}`, { method: 'GET', headers });
      if (r.status === 429 || r.status === 503) return;
      if (!r.ok) { console.error('[urgent-mockups] order-search', r.status); return; }
      const rows = (await r.json()).response?.results || [];
      if (!rows.length) break;
      ids.push(...rows.map((x) => (Array.isArray(x) ? x[0] : x)));
      first += rows.length;
    }
    let yes = 0;
    const sorted = [...new Set(ids.map(Number))].sort((a, b) => a - b);   // BP 400s on unordered id-sets
    for (let i = 0; i < sorted.length; i += 100) {
      if (i) await sleep(1000);
      const r = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${sorted.slice(i, i + 100).join(',')}?includeOptional=customFields`, { method: 'GET', headers });
      if (r.status === 429 || r.status === 503) { console.warn('[urgent-mockups] rate limited - retrying this window next pass'); return; }
      if (!r.ok) { console.error('[urgent-mockups] order read', r.status); return; }
      const on = [], off = [];
      for (const o of (await r.json()).response || []) (isBadgeYes(o.customFields?.PCF_URGENTMO) ? on : off).push(o.id);
      if (on.length) await pool.query('INSERT INTO urgent_mockups (order_id) SELECT unnest($1::bigint[]) ON CONFLICT (order_id) DO NOTHING', [on]);
      if (off.length) await pool.query('DELETE FROM urgent_mockups WHERE order_id = ANY($1::bigint[])', [off]);
      yes += on.length;
    }
    urgentMockupSince = startedAt;
    if (ids.length) console.log(`[urgent-mockups] checked ${ids.length} updated order(s), ${yes} flagged`);
  } catch (e) {
    console.error('[urgent-mockups] pass failed:', e.message);
  } finally {
    urgentMockupInFlight = false;
  }
}
setTimeout(() => {
  pollUrgentMockups();
  setInterval(pollUrgentMockups, 3 * 60 * 1000);
}, 60 * 1000);

// POST /api/urgent-mockups/check/:orderId - read one order's PCF_URGENTMO now (one BP call).
app.post('/api/urgent-mockups/check/:orderId', async (req, res) => {
  const id = Number(req.params.orderId);
  if (!Number.isInteger(id) || id <= 0) return res.status(400).json({ error: 'bad order id' });
  if (!useDatabase) return res.status(503).json({ error: 'Database disabled' });
  try {
    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1' ? 'https://euw1.brightpearlconnect.com' : 'https://use1.brightpearlconnect.com';
    const headers = { 'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF, 'brightpearl-account-token': BRIGHTPEARL_API_TOKEN, 'Content-Type': 'application/json' };
    res.json({ orderId: id, result: await syncUrgentMockupFlag(id, headers, baseUrl) });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// ---------------------------------------------------------------------------
// Stale-order poller — auto-flags orders sitting in production statuses for
// too long. Configurable via env:
//   BADGE_STALE_STATUS_IDS = comma-separated, default "24,25" (Embroidery, Print)
//   BADGE_STALE_DAYS       = integer, default 14
// Runs every 30 minutes. Orders that match are added with source='stale';
// orders that no longer match are removed (unless the row has been promoted
// to source='flag' by a user setting PCF_URGENT/PCF_ASAP, which always wins).
// ---------------------------------------------------------------------------
let stalePollInFlight = false;

async function pollStaleOrders({ waitForLockMs = 0 } = {}) {
  if (!useDatabase || !BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return;
  if (stalePollInFlight) {
    console.log('[stale-poll] skipped — another stale scan is in progress');
    return;
  }
  if (!(await acquireBpPollLock('stale', { waitMs: waitForLockMs }))) return;
  stalePollInFlight = true;
  try {
    return await pollStaleOrdersInner();
  } finally {
    stalePollInFlight = false;
    releaseBpPollLock();
  }
}

async function pollStaleOrdersInner() {
  const statusIds = (process.env.BADGE_STALE_STATUS_IDS || '24,25')
    .split(',').map((s) => parseInt(s.trim(), 10)).filter((n) => Number.isFinite(n));
  const staleDays = Math.max(1, parseInt(process.env.BADGE_STALE_DAYS, 10) || 14);

  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
    'Content-Type': 'application/json',
  };

  // Cutoff: any order whose updatedOn is BEFORE this date is "stale" if also
  // sitting in one of the watched statuses
  const cutoff = new Date(Date.now() - staleDays * 24 * 60 * 60 * 1000);
  const cutoffIso = cutoff.toISOString();
  const updatedFilter = encodeURIComponent(`2010-01-01T00:00:00Z/${cutoffIso}`);

  startPollProgress('stale/searching', 0);
  const candidatesByStatus = new Map(); // statusId → [orderId, ...]
  for (const statusId of statusIds) {
    const ids = [];
    let firstResult = 1;
    for (let page = 0; page < 500; page++) {
      const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?orderTypeId=1&orderStatusId=${statusId}&updatedOn=${updatedFilter}&pageSize=500&firstResult=${firstResult}`;
      const r = await fetch(url, { method: 'GET', headers });
      if (!r.ok) {
        console.error(`[stale-poll] order-search status=${statusId} failed:`, r.status);
        return;
      }
      const data = await r.json();
      const rows = data.response?.results || [];
      if (rows.length === 0) break;
      const pageIds = Array.isArray(rows[0]) ? rows.map((row) => row[0]) : rows;
      ids.push(...pageIds);
      firstResult += rows.length;
    }
    candidatesByStatus.set(statusId, ids);
  }

  // All currently-stale order IDs across watched statuses
  const allStaleIds = new Set();
  for (const ids of candidatesByStatus.values()) {
    for (const id of ids) allStaleIds.add(Number(id));
  }

  // Drop any source='stale' rows whose order is no longer stale
  const existingStale = await pool.query(
    `SELECT order_id FROM urgent_orders WHERE source = 'stale'`
  );
  const toRemove = existingStale.rows
    .map((r) => Number(r.order_id))
    .filter((id) => !allStaleIds.has(id));
  if (toRemove.length > 0) {
    await pool.query(
      `DELETE FROM urgent_orders WHERE source = 'stale' AND order_id = ANY($1::bigint[])`,
      [toRemove]
    );
    console.log(`[stale-poll] removed ${toRemove.length} no-longer-stale row(s)`);
  }

  // Add / refresh stale rows. Bulk-fetch details (50 per call) for the candidates.
  let added = 0;
  let skipped = 0;
  const allIdsArr = Array.from(allStaleIds);
  startPollProgress('stale', allIdsArr.length);
  // BP requires comma-separated IDs in path to be ascending (CMNC-008)
  allIdsArr.sort((a, b) => a - b);
  for (let i = 0; i < allIdsArr.length; i += 50) {
    const batch = allIdsArr.slice(i, i + 50);
    const r = await fetch(
      `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${batch.join(',')}`,
      { method: 'GET', headers }
    );
    if (!r.ok) {
      if (r.status === 503 || r.status === 429) {
        tripBpCircuitBreaker(120);
        console.warn(`[stale-poll] rate limited — tripping circuit breaker for 2 min`);
        return; // bail; next scheduled cycle will resume
      }
      const errBody = await r.text().catch(() => '');
      console.error(
        `[stale-poll] batch fetch failed: ${r.status} — batch=${JSON.stringify(batch)} body=${errBody.slice(0, 500)}`
      );
      continue;
    }
    const data = await r.json();
    for (const order of (data.response || [])) {
      tickPollProgress();
      try {
        const customer = order.parties?.customer || {};
        const customerName = customer.contactName || customer.addressFullName || null;
        const businessName = customer.companyName || null;
        const orderTotal = parseFloat(order.totalValue?.total ?? order.total ?? 0) || null;
        const createdById = order.createdById || order.createdBy?.contactId || null;
        const createdByName = await resolveStaffName(createdById);
        const decorationType = detectDecorationType(order);
        const placedOn = order.placedOn ? new Date(order.placedOn) : null;
        const updatedOn = order.updatedOn ? new Date(order.updatedOn) : null;
        const days = updatedOn
          ? Math.floor((Date.now() - updatedOn.getTime()) / (24 * 60 * 60 * 1000))
          : staleDays;
        const orderStatusId = getOrderStatusId(order);

        // INSERT ... ON CONFLICT DO NOTHING — never overwrites a 'flag' row.
        // For source='stale' rows we still want to refresh display fields, so
        // we do a follow-up UPDATE that only fires for stale rows.
        const ins = await pool.query(
          `INSERT INTO urgent_orders (
            order_id, order_reference, urgent_by_date, is_asap, customer_name,
            business_name, decoration_type, order_total, created_by_id,
            created_by_name, placed_on, source, stale_status_id, stale_days,
            last_checked_at
          ) VALUES ($1, $2, NULL, TRUE, $3, $4, $5, $6, $7, $8, $9, 'stale', $10, $11, NOW())
          ON CONFLICT (order_id) DO NOTHING`,
          [
            order.id, order.reference, customerName, businessName, decorationType,
            orderTotal, createdById, createdByName, placedOn, orderStatusId, days,
          ]
        );
        if (ins.rowCount > 0) {
          added++;
        } else {
          // Row already exists. Refresh stats only if it's still source='stale'.
          await pool.query(
            `UPDATE urgent_orders
              SET stale_status_id = $2, stale_days = $3, last_checked_at = NOW()
              WHERE order_id = $1 AND source = 'stale'`,
            [order.id, orderStatusId, days]
          );
          skipped++;
        }
      } catch (err) {
        console.error(`[stale-poll] error on order ${order.id}:`, err.message);
      }
    }
  }

  console.log(`[stale-poll] stale orders found: ${allIdsArr.length}, added new: ${added}, refreshed/skipped: ${skipped}, removed: ${toRemove.length}`);
  endPollProgress();
}

// Force-release the global BP poll lock. Use only if a scan has clearly
// wedged (lock has been held for many minutes with no progress).
app.post('/api/urgent-orders/release-lock', (req, res) => {
  const heldFor = bpPollLockHeld ? Math.round((Date.now() - bpPollLockAcquiredAt) / 1000) : 0;
  const owner = bpPollLockOwner;
  bpPollLockHeld = false;
  bpPollLockOwner = null;
  bpPollLockAcquiredAt = 0;
  urgentPollInFlight = false;
  stalePollInFlight = false;
  console.warn(`[bp-lock] force-released after ${heldFor}s (was held by ${owner})`);
  res.json({ released: true, wasHeldBy: owner, wasHeldForSeconds: heldFor });
});
app.get('/api/urgent-orders/release-lock', (req, res) => {
  const heldFor = bpPollLockHeld ? Math.round((Date.now() - bpPollLockAcquiredAt) / 1000) : 0;
  const owner = bpPollLockOwner;
  bpPollLockHeld = false;
  bpPollLockOwner = null;
  bpPollLockAcquiredAt = 0;
  urgentPollInFlight = false;
  stalePollInFlight = false;
  console.warn(`[bp-lock] force-released after ${heldFor}s (was held by ${owner})`);
  res.json({ released: true, wasHeldBy: owner, wasHeldForSeconds: heldFor });
});

// Test the search query the poller uses, so we can see exactly what BP
// returns. ?orderTypeId=N&days=N to vary, defaults match the production poller.
app.get('/api/urgent-orders/test-search', async (req, res) => {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    return res.status(500).json({ error: 'Brightpearl credentials not configured' });
  }
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
    'Content-Type': 'application/json',
  };
  const days = parseInt(req.query.days, 10) || 30;
  const orderTypeId = req.query.orderTypeId != null ? req.query.orderTypeId : '1';
  const useTypeFilter = orderTypeId !== 'none';
  const createdSinceDays = req.query.createdSinceDays != null
    ? parseInt(req.query.createdSinceDays, 10)
    : 365;
  const useCreatedFilter = req.query.createdSinceDays !== 'none' && createdSinceDays > 0;
  const fromIso = new Date(Date.now() - days * 24 * 60 * 60 * 1000).toISOString();
  const updatedFilter = encodeURIComponent(`${fromIso}/`);
  const typeQs = useTypeFilter ? `orderTypeId=${orderTypeId}&` : '';
  const createdQs = useCreatedFilter
    ? `createdOn=${encodeURIComponent(`${new Date(Date.now() - createdSinceDays * 24 * 60 * 60 * 1000).toISOString()}/`)}&`
    : '';
  const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?${typeQs}${createdQs}updatedOn=${updatedFilter}&pageSize=5&firstResult=1`;

  try {
    const r = await fetch(url, { method: 'GET', headers });
    const body = await r.text();
    let json;
    try { json = JSON.parse(body); } catch { json = null; }
    res.json({
      requestUrl: url,
      status: r.status,
      resultsAvailable: json?.response?.metaData?.resultsAvailable ?? null,
      resultsReturned: json?.response?.metaData?.resultsReturned ?? null,
      firstFiveResults: (json?.response?.results || []).slice(0, 5),
      rawError: r.ok ? null : body,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Probe BP for order-email endpoints — tries common candidate URLs with empty
// bodies. 404 means the endpoint doesn't exist; 400 / 405 / 422 means the
// path is valid but the body's wrong (which is fine, we're just mapping).
app.get('/api/bp-email-probe', async (req, res) => {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    return res.status(500).json({ error: 'Brightpearl credentials not configured' });
  }
  const orderId = req.query.orderId || '442282'; // default to a known order
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
    'Content-Type': 'application/json',
  };

  const candidates = [
    { path: `/order-service/order/${orderId}/email`,             method: 'POST', body: {} },
    { path: `/order-service/order/${orderId}/send-email`,        method: 'POST', body: {} },
    { path: `/order-service/order/${orderId}/notification`,      method: 'POST', body: {} },
    { path: `/order-service/order/${orderId}/document`,          method: 'POST', body: {} },
    { path: `/order-service/order/${orderId}/document-email`,    method: 'POST', body: {} },
    { path: `/communication-service/notification`,               method: 'POST', body: {} },
    { path: `/communication-service/email`,                      method: 'POST', body: {} },
    { path: `/messaging-service/message`,                        method: 'POST', body: {} },
    { path: `/workflow-service/email`,                           method: 'POST', body: {} },
    { path: `/workflow-service/document/63/send`,                method: 'POST', body: { orderId: parseInt(orderId, 10) } },
    { path: `/document-service/document/63/email`,               method: 'POST', body: { orderId: parseInt(orderId, 10) } },
    { path: `/contact-service/contact-search`,                   method: 'GET',  body: null }, // sanity check (we know this works)
  ];

  const results = [];
  for (const c of candidates) {
    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}${c.path}`;
    try {
      const init = { method: c.method, headers };
      if (c.body !== null) init.body = JSON.stringify(c.body);
      const r = await fetch(url, init);
      const text = await r.text();
      // Cap snippet to 200 chars so order-list responses don't flood the output
      const snippet = text.length > 200 ? `${text.slice(0, 200)}…` : text;
      results.push({
        method: c.method,
        path: c.path,
        status: r.status,
        verdict:
          r.status === 404 ? 'PATH NOT FOUND'
          : r.status === 405 ? 'METHOD NOT ALLOWED (path exists)'
          : r.status === 401 ? 'AUTH ISSUE'
          : r.status === 400 || r.status === 422 ? 'PATH EXISTS — bad body shape (good sign)'
          : r.status === 200 || r.status === 201 || r.status === 204 ? 'SUCCESS — be careful, may have actually fired'
          : `OTHER (${r.status})`,
        responseSnippet: snippet,
        responseLength: text.length,
      });
    } catch (err) {
      results.push({ method: c.method, path: c.path, error: err.message });
    }
    await new Promise((r) => setTimeout(r, 1500)); // generous spacing — keeps total well under BP per-minute budget even if other pollers are active
  }
  res.json({ orderId, candidates: results });
});

// Status endpoint — see what the pollers are doing right now
app.get('/api/urgent-orders/status', async (req, res) => {
  try {
    const counts = useDatabase
      ? await pool.query(`
          SELECT source, COUNT(*)::int AS n
          FROM urgent_orders
          GROUP BY source
        `).then((r) => {
          const out = { flag: 0, stale: 0 };
          for (const row of r.rows) out[row.source] = row.n;
          return out;
        })
      : null;
    res.json({
      bpPollLockHeld,
      bpPollLockOwner,
      bpPollLockHeldForSeconds: bpPollLockHeld
        ? Math.round((Date.now() - bpPollLockAcquiredAt) / 1000)
        : 0,
      urgentPollInFlight,
      stalePollInFlight,
      bpRateLimitedUntil: bpRateLimitedUntil
        ? new Date(bpRateLimitedUntil).toISOString()
        : null,
      circuitBreakerOpen: Date.now() < bpRateLimitedUntil,
      circuitBreakerSecondsRemaining: Math.max(0, Math.ceil((bpRateLimitedUntil - Date.now()) / 1000)),
      pollProgress: bpPollProgress
        ? {
            label: bpPollProgress.label,
            processed: bpPollProgress.processed,
            total: bpPollProgress.total,
            percent: bpPollProgress.total
              ? Math.round((bpPollProgress.processed / bpPollProgress.total) * 100)
              : 0,
            elapsedSeconds: Math.round((Date.now() - bpPollProgress.startedAt) / 1000),
          }
        : null,
      cacheCounts: counts,
      thresholds: {
        watchedStatusIds: (process.env.BADGE_STALE_STATUS_IDS || '24,25').split(',').map((s) => s.trim()),
        staleDays: parseInt(process.env.BADGE_STALE_DAYS, 10) || 14,
      },
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Manual stale-rescan trigger + diagnostics
const staleRescanHandler = async (req, res) => {
  if (stalePollInFlight) {
    return res.status(409).json({ error: 'A stale scan is already running — wait a minute.' });
  }
  // Wait up to 5 min for the global BP lock if the urgent poller is busy
  pollStaleOrders({ waitForLockMs: 5 * 60 * 1000 })
    .catch((err) => console.error('Manual stale rescan failed:', err.message));
  res.json({
    accepted: true,
    note: bpPollLockHeld
      ? 'Urgent poll currently in flight — stale scan will start as soon as it finishes (up to 5 min wait).'
      : 'Stale scan started.',
  });
};
app.post('/api/urgent-orders/stale-rescan', staleRescanHandler);
app.get('/api/urgent-orders/stale-rescan', staleRescanHandler);

// Inspect why a specific order does or doesn't qualify as stale
app.get('/api/urgent-orders/stale-check/:orderId', async (req, res) => {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    return res.status(500).json({ error: 'Brightpearl credentials not configured' });
  }
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
    'Content-Type': 'application/json',
  };
  try {
    const r = await fetch(
      `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${req.params.orderId}`,
      { method: 'GET', headers }
    );
    if (!r.ok) return res.status(r.status).json({ error: await r.text() });
    const order = (await r.json()).response?.[0];
    if (!order) return res.status(404).json({ error: 'order not found' });

    const statusIds = (process.env.BADGE_STALE_STATUS_IDS || '24,25')
      .split(',').map((s) => parseInt(s.trim(), 10));
    const staleDays = Math.max(1, parseInt(process.env.BADGE_STALE_DAYS, 10) || 14);
    const updatedOn = order.updatedOn ? new Date(order.updatedOn) : null;
    const daysSinceUpdate = updatedOn
      ? Math.floor((Date.now() - updatedOn.getTime()) / (24 * 60 * 60 * 1000))
      : null;
    const cutoffDate = new Date(Date.now() - staleDays * 24 * 60 * 60 * 1000);

    const orderStatusId = getOrderStatusId(order);
    const inWatchedStatus = statusIds.includes(orderStatusId);
    const oldEnough = updatedOn && updatedOn.getTime() < cutoffDate.getTime();
    const wouldQualify = inWatchedStatus && oldEnough;

    res.json({
      orderId: order.id,
      reference: order.reference,
      orderStatusId: orderStatusId ?? null,
      orderStatusObject: order.orderStatus ?? null,
      orderTopLevelKeys: Object.keys(order || {}),
      assignmentCurrentKeys: order?.assignment?.current
        ? Object.keys(order.assignment.current)
        : null,
      updatedOn: order.updatedOn,
      placedOn: order.placedOn,
      daysSinceUpdate,
      thresholds: { watchedStatusIds: statusIds, staleDays, cutoffDate: cutoffDate.toISOString() },
      checks: { inWatchedStatus, oldEnough },
      wouldQualifyAsStale: wouldQualify,
      currentlyInUrgentCache: useDatabase
        ? (await pool.query('SELECT source FROM urgent_orders WHERE order_id = $1', [order.id])).rows[0]?.source || null
        : null,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Read endpoint — frontend reads from Postgres directly, no Brightpearl call.
// Default returns only 'approved' rows (so standard / view-only users never
// see un-approved jobs). Pass ?include=pending to also see rows awaiting Mike.
app.get('/api/urgent-orders', async (req, res) => {
  if (!useDatabase) return res.json([]);
  try {
    const includePending = req.query.include === 'pending' || req.query.include === 'all';
    const where = includePending
      ? `WHERE approval_status IN ('pending', 'approved')`
      : `WHERE approval_status = 'approved'`;
    const result = await pool.query(`
      SELECT order_id, order_reference, urgent_by_date, is_asap, customer_name, business_name,
             decoration_type, order_total, created_by_id, created_by_name, placed_on,
             source, stale_status_id, stale_days, last_checked_at,
             approval_status, approved_by, approved_at
      FROM urgent_orders
      ${where}
      ORDER BY is_asap DESC, urgent_by_date ASC NULLS LAST, order_id ASC
    `);
    const orders = result.rows.map((r) => ({
      orderId: Number(r.order_id),
      orderReference: r.order_reference,
      urgentByDate: extractIsoDate(r.urgent_by_date),
      isAsap: !!r.is_asap,
      customerName: r.customer_name,
      businessName: r.business_name,
      decorationType: r.decoration_type,
      orderTotal: r.order_total ? Number(r.order_total) : null,
      createdById: r.created_by_id,
      createdByName: r.created_by_name,
      placedOn: r.placed_on,
      source: r.source || 'flag',
      staleStatusId: r.stale_status_id,
      staleDays: r.stale_days,
      lastCheckedAt: r.last_checked_at,
      approvalStatus: r.approval_status || 'approved',
      approvedBy: r.approved_by,
      approvedAt: r.approved_at,
    }));
    res.json(orders);
  } catch (err) {
    console.error('Error reading urgent_orders:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Inspect one order's raw row data + what the detector decides.
// Use this to debug why decorationType comes back null for a specific order.
app.get('/api/urgent-orders/inspect/:orderId', async (req, res) => {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    return res.status(500).json({ error: 'Brightpearl credentials not configured' });
  }
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
    'Content-Type': 'application/json',
  };
  try {
    const orderResp = await fetch(
      `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${req.params.orderId}`,
      { method: 'GET', headers }
    );
    if (!orderResp.ok) {
      return res.status(orderResp.status).json({ error: await orderResp.text() });
    }
    const orderData = await orderResp.json();
    const order = orderData?.response?.[0];
    if (!order) return res.status(404).json({ error: 'order not found' });

    const rows = order.orderRows;
    const rowList = Array.isArray(rows) ? rows : Object.values(rows || {});
    const rowSummaries = rowList.map((row) => ({
      productSku: row.productSku,
      productName: row.productName,
      productOptions: row.productOptions,
      quantityMagnitude: row.quantity?.magnitude,
    }));

    const cfResp = await fetch(
      `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${req.params.orderId}/custom-field`,
      { method: 'GET', headers }
    );
    const cfData = cfResp.ok ? await cfResp.json() : null;

    res.json({
      orderId: order.id,
      orderReference: order.reference,
      channelId: order?.assignment?.current?.channelId,
      orderStatusId: order.orderStatusId,
      detectedDecorationType: detectDecorationType(order),
      rows: rowSummaries,
      customFields: cfData?.response || cfData,
      pcfUrgent: cfData?.response?.PCF_URGENT,
      pcfAsap: cfData?.response?.PCF_ASAP,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// DTF Print Queue — orders flagged PCF_PRINTSNE ("Prints Needed") + their print
// lines (position/qty), to feed the gang-sheet builder. Custom fields aren't
// searchable in BP order-search, so we scan recent sales orders and check the
// flag in batches.
// ============================================================
const PRINTS_NEEDED_PCF = process.env.PRINTS_NEEDED_PCF || 'PCF_PRINTSNE';
const TUFF_SPORTSWEAR_CHANNEL_ID = Number(process.env.TUFF_SPORTSWEAR_CHANNEL_ID || 18);
const sleepMs = (ms) => new Promise((r) => setTimeout(r, ms));

// Garment-colour → which LOGO variant to print. Dark garments need the WHITE
// logo; light/hi-vis garments need the BLACK logo. Unknown colours return null
// so the operator is prompted to classify them (saved in colour_variants).
const DARK_COLOUR_KW = ['black', 'navy', 'bottle', 'forest', 'racing green', 'charcoal', 'maroon', 'burgundy', 'purple', 'royal', 'brown', 'olive', 'slate', 'graphite', 'anthracite', 'dark'];
const LIGHT_COLOUR_KW = ['white', 'hi vis', 'hi-vis', 'hivis', 'high vis', 'yellow', 'orange', 'natural', 'ivory', 'cream', 'sky', 'heather', 'grey', 'gray', 'silver', 'beige', 'sand', 'lime', 'pink', 'light'];
const colourOverrides = new Map(); // normalised colour -> isDark (true/false)
// Normalise a colour for matching: lowercase, strip ()[] and collapse spaces, so
// "(Steel Grey)" and "Steel Grey" classify the same.
const normColour = (c) => String(c || '').toLowerCase().replace(/[()[\]]/g, '').replace(/\s+/g, ' ').trim();

function classifyGarmentLogo(colour) {
  const lc = normColour(colour);
  if (!lc) return null;
  if (colourOverrides.has(lc)) return colourOverrides.get(lc) ? 'white' : 'black';
  if (DARK_COLOUR_KW.some((k) => lc.includes(k))) return 'white';
  if (LIGHT_COLOUR_KW.some((k) => lc.includes(k))) return 'black';
  return null; // unknown → prompt operator
}

async function loadColourOverrides() {
  if (!pool) return;
  try {
    const r = await pool.query('SELECT colour, is_dark FROM colour_variants');
    colourOverrides.clear();
    for (const row of r.rows) colourOverrides.set(normColour(row.colour), row.is_dark);
  } catch (e) { console.error('[print-queue] loadColourOverrides:', e.message); }
}
function bpBase() {
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
    'Content-Type': 'application/json',
  };
  return { baseUrl, headers };
}
// Run async fn over items, `size` concurrently at a time, with an optional pause between batches.
async function mapPool(items, size, fn, gapMs = 0) {
  const out = [];
  for (let i = 0; i < items.length; i += size) {
    if (i && gapMs) await sleepMs(gapMs);
    out.push(...await Promise.all(items.slice(i, i + size).map(fn)));
  }
  return out;
}
const orderToQueueItem = (o) => {
  const prints = printJobsFromRows(o.orderRows);
  if (!prints.length) return null;
  const cust = o.parties?.customer || {};
  const channelId = o.assignment?.current?.channelId ?? null;
  return {
    orderId: o.id,
    reference: o.reference,
    // companyName for trade; addressFullName (person) for individuals/website.
    customer: cust.companyName || cust.addressFullName || cust.contactName || null,
    contactName: cust.addressFullName || cust.contactName || null,
    channelId,
    // Sportswear orders: the logo per print line is in its description (logoDetail),
    // not the customer's OneDrive file.
    sportswear: channelId === TUFF_SPORTSWEAR_CHANNEL_ID,
    logoUrls: extractLogoUrls(o.orderRows), // website orders embed the artwork URL
    // Printed-garment colour breakdown + which logo variant each colour needs.
    garments: extractPrintedGarments(o.orderRows).map((g) => ({ ...g, logo: classifyGarmentLogo(g.colour) })),
    prints,
    totalPrints: prints.reduce((a, p) => a + p.qty, 0),
  };
};

// Custom fields for a set of order IDs. Tries BP's id-set batch; if the account
// returns a flat map (batch unsupported) it falls back to per-order. Returns
// { [orderId]: { PCF_...: value } }.
async function bpCustomFieldsForIds(ids, baseUrl, headers) {
  if (!ids.length) return {};
  try {
    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${ids.join(',')}/custom-field`;
    const r = await fetch(url, { headers });
    if (r.ok) {
      const resp = (await r.json().catch(() => null))?.response || {};
      const keys = Object.keys(resp);
      const keyedById = keys.length > 0 && keys.every((k) => /^\d+$/.test(k));
      if (keyedById) return resp;                       // batch worked
      if (ids.length === 1) return { [ids[0]]: resp };  // single order
      // multi-id but flat map → batch not supported; fall through to per-order
    }
  } catch { /* fall through */ }
  // per-order, 6 concurrent (id-set batch isn't supported on this account)
  const pairs = await mapPool(ids, 6, async (id) => {
    try {
      const rr = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${id}/custom-field`, { headers });
      return [id, rr.ok ? ((await rr.json().catch(() => null))?.response || {}) : {}];
    } catch { return [id, {}]; }
  });
  return Object.fromEntries(pairs);
}

// Persistent queue table — kept live by the BP webhook (per-order), with the
// scan only as an occasional reconcile backstop.
async function initializePrintQueueTable() {
  if (!pool) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS print_queue (
        order_id BIGINT PRIMARY KEY,
        reference TEXT,
        customer TEXT,
        contact_name TEXT,
        channel_id BIGINT,
        logo_urls JSONB NOT NULL DEFAULT '[]'::jsonb,
        garments JSONB NOT NULL DEFAULT '[]'::jsonb,
        prints JSONB NOT NULL DEFAULT '[]'::jsonb,
        total_prints INTEGER NOT NULL DEFAULT 0,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
      ALTER TABLE print_queue ADD COLUMN IF NOT EXISTS contact_name TEXT;
      ALTER TABLE print_queue ADD COLUMN IF NOT EXISTS channel_id BIGINT;
      ALTER TABLE print_queue ADD COLUMN IF NOT EXISTS logo_urls JSONB NOT NULL DEFAULT '[]'::jsonb;
      ALTER TABLE print_queue ADD COLUMN IF NOT EXISTS garments JSONB NOT NULL DEFAULT '[]'::jsonb;
      CREATE TABLE IF NOT EXISTS colour_variants (
        colour TEXT PRIMARY KEY,
        is_dark BOOLEAN NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
    `);
    await loadColourOverrides();
  } catch (err) {
    console.error('[print-queue] table init failed:', err.message);
  }
}

// Upsert one queue item (shared by the filter refresh, scan, and webhook).
async function upsertPrintQueueRow(item) {
  await pool.query(
    `INSERT INTO print_queue (order_id, reference, customer, contact_name, channel_id, logo_urls, garments, prints, total_prints, updated_at)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9, NOW())
     ON CONFLICT (order_id) DO UPDATE SET
       reference = EXCLUDED.reference, customer = EXCLUDED.customer, contact_name = EXCLUDED.contact_name,
       channel_id = EXCLUDED.channel_id, logo_urls = EXCLUDED.logo_urls, garments = EXCLUDED.garments,
       prints = EXCLUDED.prints, total_prints = EXCLUDED.total_prints, updated_at = NOW()`,
    [item.orderId, item.reference, item.customer, item.contactName || null, item.channelId ?? null,
     JSON.stringify(item.logoUrls || []), JSON.stringify(item.garments || []), JSON.stringify(item.prints), item.totalPrints]
  );
}

// Re-evaluate ONE order: if flagged (PCF_PRINTSNE) and it has print lines, upsert
// it into print_queue; otherwise remove it. This is what the webhook calls.
async function evaluatePrintOrder(orderId) {
  if (!pool) return { orderId, error: 'no db' };
  const { baseUrl, headers } = bpBase();
  const cf = await bpCustomFieldsForIds([orderId], baseUrl, headers);
  const flagged = isBadgeYes(cf[orderId]?.[PRINTS_NEEDED_PCF]);
  if (!flagged) {
    await pool.query('DELETE FROM print_queue WHERE order_id = $1', [orderId]);
    return { orderId, flagged: false, removed: true };
  }
  const od = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}`, { headers });
  const o = (await od.json().catch(() => null))?.response?.[0];
  const item = o ? orderToQueueItem(o) : null;
  if (!item) {
    await pool.query('DELETE FROM print_queue WHERE order_id = $1', [orderId]);
    return { orderId, flagged: true, noPrints: true, removed: true };
  }
  await upsertPrintQueueRow(item);
  return { orderId, flagged: true, upserted: true, item };
}

// Background reconcile cache state (the scan is the backstop, not the primary).
let printQueueCache = { generatedAt: null, refreshing: false, error: null, scanned: 0, flagged: 0, jobs: 0, queue: [], tookMs: null, days: null };

async function refreshPrintQueue({ days = 21, maxOrders = 10000 } = {}) {
  if (printQueueCache.refreshing) return printQueueCache;
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) { printQueueCache.error = 'no BP creds'; return printQueueCache; }
  printQueueCache = { ...printQueueCache, refreshing: true };
  const started = Date.now();
  try {
    const { baseUrl, headers } = bpBase();
    const searchBase = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?orderTypeId=1`;
    const fromIso = new Date(Date.now() - days * 24 * 60 * 60 * 1000).toISOString();
    const updatedFilter = encodeURIComponent(`${fromIso}/`);

    // 1) Collect ALL order IDs updated in the window (a flagged order can have
    // any orderId — it's recently UPDATED, not necessarily recently created —
    // so we scan the whole window, not a newest-by-id subset).
    const ids = [];
    let total = 0;
    let firstResult = 1;
    while (ids.length < maxOrders) {
      const r = await fetch(`${searchBase}&updatedOn=${updatedFilter}&pageSize=500&firstResult=${firstResult}`, { headers });
      if (!r.ok) break;
      const d = await r.json().catch(() => null);
      const results = d?.response?.results || [];
      total = d?.response?.metaData?.resultsAvailable || total;
      results.forEach((row) => ids.push(Number(Array.isArray(row) ? row[0] : row)));
      if (results.length < 500) break;
      firstResult += 500;
      await sleepMs(80);
    }
    const scanIds = [...new Set(ids)].slice(0, maxOrders);

    // 2) check the Prints Needed flag (per-order, concurrent inside batches)
    const flaggedIds = [];
    for (let i = 0; i < scanIds.length; i += 60) {
      const batch = scanIds.slice(i, i + 60);
      const cf = await bpCustomFieldsForIds(batch, baseUrl, headers);
      for (const oid of batch) if (isBadgeYes(cf[oid]?.[PRINTS_NEEDED_PCF])) flaggedIds.push(oid);
    }

    // 3) details for flagged orders → parse print lines. Fetch per-order (the
    // single GET reliably includes orderRows; the id-set batch GET does not).
    const items = await mapPool(flaggedIds, 6, async (id) => {
      try {
        const r = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${id}`, { headers });
        const o = (await r.json().catch(() => null))?.response?.[0];
        return o ? orderToQueueItem(o) : null;
      } catch { return null; }
    });
    const queue = items.filter(Boolean).sort((a, b) => String(a.customer || '').localeCompare(String(b.customer || '')));

    // Sync the table: upsert the flagged-with-prints orders, and drop any rows
    // in the scanned window that are no longer flagged (caught an unflag the
    // webhook may have missed).
    if (pool) {
      for (const it of queue) await upsertPrintQueueRow(it);
      const keepIds = queue.map((q) => q.orderId);
      await pool.query(
        'DELETE FROM print_queue WHERE order_id = ANY($1::bigint[]) AND NOT (order_id = ANY($2::bigint[]))',
        [scanIds, keepIds.length ? keepIds : [-1]]
      );
    }

    printQueueCache = {
      generatedAt: new Date().toISOString(), refreshing: false, error: null,
      windowTotal: total, scanned: scanIds.length, flagged: flaggedIds.length, jobs: queue.length, queue,
      tookMs: Date.now() - started, days,
    };
  } catch (err) {
    console.error('[print-queue] refresh failed:', err.message);
    printQueueCache = { ...printQueueCache, refreshing: false, error: err.message };
  }
  return printQueueCache;
}

// Orders the filter refresh has already read: id -> { order, fetchedAt }. The 10-minute
// refresh used to re-GET every order on the filter (~150 BP calls in under a minute,
// 30 Oct /bp-usage); now it re-reads only orders that are new, changed in BP since the
// last check, or held longer than PRINT_ORDER_MAX_AGE_MS, and rebuilds the queue from
// this cache - so a colour change still re-renders everything without calling BP.
const printOrderCache = new Map();
const PRINT_ORDER_MAX_AGE_MS = 6 * 60 * 60 * 1000;
let printChangesCheckedAt = 0;   // BP updatedOn has been checked up to here (ms)

// Ids of orders BP says changed since `sinceMs` (null when the search fails).
async function ordersUpdatedSince(sinceMs, baseUrl, headers) {
  const from = new Date(sinceMs - 2 * 60 * 1000).toISOString();   // overlap the last check a little
  const ids = new Set();
  for (let first = 1; first < 20000; first += 500) {
    const r = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?updatedOn=${encodeURIComponent(`${from}/`)}&columns=orderId&pageSize=500&firstResult=${first}`, { headers });
    if (!r.ok) return null;
    const rows = (await r.json().catch(() => null))?.response?.results;
    if (!Array.isArray(rows)) return null;
    for (const row of rows) ids.add(Number(Array.isArray(row) ? row[0] : row));
    if (rows.length < 500) break;
  }
  return ids;
}

// PRIMARY refresh: read the operator's curated "Prints Needed" saved report via
// the fileuploader@ web session, then sync the table to exactly those orders.
// Cheap (~one report fetch + one search + a GET per new/changed order) — no scanning.
async function refreshPrintQueueFromFilter() {
  if (printQueueCache.refreshing) return printQueueCache;
  if (!pool) { printQueueCache.error = 'no db'; return printQueueCache; }
  printQueueCache = { ...printQueueCache, refreshing: true };
  const started = Date.now();
  try {
    const { baseUrl, headers } = bpBase();
    const { status, html } = await bpWebFetch(PRINTS_REPORT_URL);
    if (status !== 200 || /name=["']email_address["']/i.test(html)) {
      throw new Error(`filter fetch failed (status ${status}${/email_address/i.test(html) ? ', got login page' : ''})`);
    }
    const ids = [...new Set([...html.matchAll(/oID=(\d+)/gi)].map((m) => Number(m[1])))];

    // Which do we need to read? Anything not cached or stale, plus anything BP changed.
    const checkStarted = Date.now();
    const changed = printChangesCheckedAt ? await ordersUpdatedSince(printChangesCheckedAt, baseUrl, headers) : null;
    if (changed) printChangesCheckedAt = checkStarted;
    const toFetch = ids.filter((id) => {
      const c = printOrderCache.get(id);
      return !c || Date.now() - c.fetchedAt > PRINT_ORDER_MAX_AGE_MS || (changed && changed.has(id));
    });
    // Without a change list (first run, or the search failed) every cached order counts
    // as possibly changed, so read them all once and start checking from now.
    if (!changed) { toFetch.length = 0; toFetch.push(...ids); }

    // 50 orders per BP call (GET order/{id-set}): a full read after a restart is ~3 calls, not ~150
    // (one GET per order made 126 calls at 14:34 on 2 Nov, after a deploy emptied this cache).
    const fetchIds = [...new Set(toFetch)].sort((a, b) => a - b);   // BP 400s on unordered id-sets
    for (let i = 0; i < fetchIds.length; i += 50) {
      if (i) await sleepMs(1000);
      try {
        const r = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${fetchIds.slice(i, i + 50).join(',')}`, { headers });
        for (const o of (await r.json().catch(() => null))?.response || []) printOrderCache.set(Number(o.id), { order: o, fetchedAt: Date.now() });
      } catch { /* keep the cached copies, if any */ }
    }
    if (!changed && toFetch.length) printChangesCheckedAt = checkStarted;
    for (const id of printOrderCache.keys()) if (!ids.includes(id)) printOrderCache.delete(id);

    const items = ids.map((id) => {
      const c = printOrderCache.get(id);
      return c ? orderToQueueItem(c.order) : null;
    });
    const queue = items.filter(Boolean).sort((a, b) => String(a.customer || '').localeCompare(String(b.customer || '')));

    // Sync the table to exactly the filter result.
    for (const it of queue) await upsertPrintQueueRow(it);
    const keepIds = queue.map((q) => q.orderId);
    await pool.query('DELETE FROM print_queue WHERE NOT (order_id = ANY($1::bigint[]))', [keepIds.length ? keepIds : [-1]]);

    printQueueCache = {
      generatedAt: new Date().toISOString(), refreshing: false, error: null, source: 'filter',
      filterOrders: ids.length, fetched: toFetch.length, jobs: queue.length, queue, tookMs: Date.now() - started,
    };
  } catch (err) {
    console.error('[print-queue] filter refresh failed:', err.message);
    printQueueCache = { ...printQueueCache, refreshing: false, error: err.message };
  }
  return printQueueCache;
}

// Serve the cached queue instantly. ?orderId=NNN is a live single-order test.
app.get('/api/print-queue', async (req, res) => {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    return res.status(500).json({ error: 'Brightpearl credentials not configured' });
  }
  // ?count=N → just the order count in an N-day updatedOn window (diagnostic).
  if (req.query.count) {
    const { baseUrl, headers } = bpBase();
    const d = Math.min(parseInt(req.query.count, 10) || 30, 365);
    const fromIso = new Date(Date.now() - d * 24 * 60 * 60 * 1000).toISOString();
    const r = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?orderTypeId=1&updatedOn=${encodeURIComponent(`${fromIso}/`)}&pageSize=1&firstResult=1`, { headers });
    const total = (await r.json().catch(() => null))?.response?.metaData?.resultsAvailable ?? null;
    return res.json({ days: d, ordersUpdatedInWindow: total });
  }
  if (req.query.orderId) {
    const { baseUrl, headers } = bpBase();
    const id = req.query.orderId;
    const cf = await bpCustomFieldsForIds([id], baseUrl, headers);
    const od = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${id}`, { headers });
    const order = (await od.json().catch(() => null))?.response?.[0];
    return res.json({ orderId: id, printsNeeded: isBadgeYes(cf[id]?.[PRINTS_NEEDED_PCF]), pcfValue: cf[id]?.[PRINTS_NEEDED_PCF] ?? null, item: order ? orderToQueueItem(order) : null });
  }
  // Normal path: read the live queue from the table (kept current by the
  // webhook + reconcile). No scanning on request.
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query('SELECT order_id, reference, customer, contact_name, channel_id, logo_urls, garments, prints, total_prints, updated_at FROM print_queue ORDER BY customer NULLS LAST, order_id');
    const queue = r.rows.map((row) => ({
      orderId: Number(row.order_id), reference: row.reference, customer: row.customer,
      contactName: row.contact_name, channelId: row.channel_id != null ? Number(row.channel_id) : null,
      sportswear: row.channel_id != null && Number(row.channel_id) === TUFF_SPORTSWEAR_CHANNEL_ID,
      logoUrls: row.logo_urls, garments: row.garments || [], prints: row.prints, totalPrints: row.total_prints, updatedAt: row.updated_at,
    }));
    res.json({
      source: 'table', jobs: queue.length, queue,
      reconcile: { generatedAt: printQueueCache.generatedAt, refreshing: printQueueCache.refreshing, scanned: printQueueCache.scanned, error: printQueueCache.error },
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Trigger a refresh; returns immediately. Default reads the saved filter;
// ?scan=1 forces the heavy full-window scan fallback.
app.post('/api/print-queue/refresh', (req, res) => {
  if (printQueueCache.refreshing) return res.json({ started: false, refreshing: true });
  if (req.query.scan === '1' || req.body?.scan) {
    const days = Math.min(parseInt(req.body?.days, 10) || 21, 365);
    refreshPrintQueue({ days }).catch(() => {});
    return res.json({ started: true, mode: 'scan' });
  }
  refreshPrintQueueFromFilter().catch(() => {});
  res.json({ started: true, mode: 'filter' });
});

// Classify an unknown garment colour as dark (→ white logo) or light (→ black
// logo). Saves it, reloads the map, and re-runs the filter so the queue updates.
app.post('/api/print-queue/colours', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  const { colour, isDark } = req.body || {};
  if (!colour || typeof isDark !== 'boolean') return res.status(400).json({ error: 'colour + isDark (boolean) required' });
  try {
    await pool.query(
      `INSERT INTO colour_variants (colour, is_dark, updated_at) VALUES ($1,$2,NOW())
       ON CONFLICT (colour) DO UPDATE SET is_dark = EXCLUDED.is_dark, updated_at = NOW()`,
      [colour.trim(), isDark]
    );
    await loadColourOverrides();
    refreshPrintQueueFromFilter().catch(() => {});
    res.json({ success: true, colour: colour.trim(), isDark });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/api/print-queue/colours', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query('SELECT colour, is_dark FROM colour_variants ORDER BY colour');
    res.json({ overrides: r.rows });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Identify the company/brand in a customer-uploaded logo image (website orders
// with no company name to match a file on). Uses Claude vision to read the text
// in the logo. Results are cached by image URL so the same logo is never billed
// twice. Costs a fraction of a penny per new logo; only called for jobs that
// have nothing else to match on. Requires ANTHROPIC_API_KEY on the backend.
const LOGO_IDENT_PROMPT =
  'This is a company logo a customer uploaded for printing. Reply with ONLY the ' +
  'company or brand name as written in the logo (read the text). If the logo has ' +
  'no readable company/brand name, reply with exactly: UNKNOWN. No quotes, no ' +
  'punctuation, no extra words — just the name or UNKNOWN.';
const SUPPORTED_IMG = ['image/jpeg', 'image/png', 'image/gif', 'image/webp'];

async function ensureLogoIdentTable() {
  await pool.query(`CREATE TABLE IF NOT EXISTS logo_ident (
    url_hash TEXT PRIMARY KEY, url TEXT, name TEXT, created_at TIMESTAMPTZ DEFAULT NOW())`);
}

app.post('/api/identify-logo', async (req, res) => {
  const imageUrl = req.body?.imageUrl;
  if (!imageUrl || typeof imageUrl !== 'string') return res.status(400).json({ error: 'imageUrl required' });
  if (!process.env.ANTHROPIC_API_KEY) return res.status(501).json({ error: 'ANTHROPIC_API_KEY not configured on the backend' });
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    await ensureLogoIdentTable();
    const key = crypto.createHash('md5').update(imageUrl).digest('hex');
    const hit = await pool.query('SELECT name FROM logo_ident WHERE url_hash = $1', [key]);
    if (hit.rows[0]) return res.json({ name: hit.rows[0].name || '', cached: true });

    const ir = await fetch(imageUrl);
    if (!ir.ok) return res.status(502).json({ error: `could not fetch image (${ir.status})` });
    const ct = (ir.headers.get('content-type') || '').split(';')[0].trim().toLowerCase();
    if (!SUPPORTED_IMG.includes(ct)) return res.status(415).json({ error: `unsupported image type${ct ? ` (${ct})` : ''}` });
    const b64 = Buffer.from(await ir.arrayBuffer()).toString('base64');

    const client = new Anthropic();
    const msg = await client.messages.create({
      model: 'claude-haiku-4-5',
      max_tokens: 60,
      messages: [{
        role: 'user',
        content: [
          { type: 'image', source: { type: 'base64', media_type: ct, data: b64 } },
          { type: 'text', text: LOGO_IDENT_PROMPT },
        ],
      }],
    });
    let name = (msg.content?.find((b) => b.type === 'text')?.text || '').trim();
    if (!name || /^unknown$/i.test(name)) name = '';
    await pool.query(
      `INSERT INTO logo_ident (url_hash, url, name, created_at) VALUES ($1,$2,$3,NOW())
       ON CONFLICT (url_hash) DO UPDATE SET name = EXCLUDED.name`,
      [key, imageUrl, name]
    );
    res.json({ name });
  } catch (e) {
    console.error('[identify-logo] failed:', e.message);
    res.status(500).json({ error: e.message });
  }
});

// Mark a job as printed: clear PCF_PRINTSNE in Brightpearl (so it leaves the
// filter) and remove it from the queue table.
app.post('/api/print-queue/mark-printed', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return res.status(500).json({ error: 'Brightpearl credentials not configured' });
  const orderId = req.body?.orderId;
  if (!orderId) return res.status(400).json({ error: 'orderId required' });
  try {
    const { baseUrl, headers } = bpBase();
    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/custom-field`;
    const r = await fetch(url, {
      method: 'PATCH', headers,
      body: JSON.stringify([{ op: 'replace', path: `/${PRINTS_NEEDED_PCF}`, value: false }]),
    });
    if (!r.ok) { const t = await r.text(); return res.status(r.status).json({ error: `Brightpearl update failed: ${t.slice(0, 300)}` }); }
    await pool.query('DELETE FROM print_queue WHERE order_id = $1', [orderId]);
    res.json({ success: true, orderId });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Build DTF gang sheets from uploaded artwork + quantities. Each item is one
// EPS (base64) with a qty; we nest all copies onto 570mm-wide sheets (full
// width, no edge margin) and return the sheet EPS(s).
app.post('/api/print-queue/build', async (req, res) => {
  const { items, sheetWmm = 570, maxSheetLmm = 1200, gapMm = 5, marginMm = 0 } = req.body || {};
  if (!Array.isArray(items) || !items.length) return res.status(400).json({ error: 'items required' });
  try {
    const parsed = items.map((it) => {
      try {
        const buf = Buffer.from(it.epsBase64 || '', 'base64');
        const { text, bbox } = parseEps(buf);
        if (!bbox) return null;
        const { wmm, hmm } = epsSizeMm(bbox);
        return { text, bbox, wmm, hmm, qty: Math.max(0, Math.round(Number(it.qty) || 0)), label: it.label || '' };
      } catch { return null; }
    }).filter(Boolean);
    if (!parsed.length) return res.status(400).json({ error: 'no valid EPS items' });

    const nestItems = [];
    parsed.forEach((p, pi) => { for (let i = 0; i < p.qty; i++) nestItems.push({ id: `${pi}-${i}`, wmm: p.wmm, hmm: p.hmm, allowRotate: true, _p: pi }); });
    if (!nestItems.length) return res.status(400).json({ error: 'no prints (all quantities 0)' });

    const { sheets, oversized } = nestPrints({ items: nestItems, sheetWmm, maxSheetLmm, gapMm, marginMm });
    const out = sheets.map((sh, si) => {
      const placements = sh.placements.map((pl) => {
        const p = parsed[pl.item._p];
        return { text: p.text, bbox: p.bbox, xmm: pl.xmm, ymm: pl.ymm, scale: 1, rotation: pl.rotated ? 90 : 0 };
      });
      const eps = buildGangSheetEps({ pageWmm: sheetWmm, pageHmm: sh.lengthMm, placements });
      return { sheet: si + 1, lengthMm: Math.round(sh.lengthMm), efficiencyPct: Math.round(sh.efficiency * 100), prints: sh.placements.length, epsBase64: eps.toString('base64') };
    });
    res.json({ sheets: out, sheetWmm, totalPrints: nestItems.length, oversized: oversized.map((o) => parsed[o._p]?.label || o.id) });
  } catch (e) {
    console.error('[print-queue] build failed:', e.message);
    res.status(500).json({ error: e.message });
  }
});

// Diagnostic: test the BP web-session login (used for proof/EMB/colour-sheet
// uploads). Echoes which account it's using + the exact login result/error.
app.get('/api/bp-web/login-test', async (req, res) => {
  const info = { email: process.env.BP_WEB_EMAIL || null, client: process.env.BP_WEB_CLIENT_ID || 'tuffworkwear', host: process.env.BP_WEB_HOST || 'https://euw1.brightpearlapp.com' };
  try {
    bpWebInvalidate();
    const s = await bpWebLogin();
    const cookies = await s.jar.getCookieString(info.host);
    res.json({ ok: true, ...info, cookieNames: cookies.split('; ').map((c) => c.split('=')[0]).filter(Boolean) });
  } catch (err) {
    res.json({ ok: false, ...info, error: err.message });
  }
});

// Diagnostic: fetch the BP "Prints Needed" saved report via the fileuploader@
// web session and surface its structure + candidate order ids, so we can write
// the parser. ?url= overrides the default report.
const PRINTS_REPORT_URL = process.env.PRINTS_REPORT_URL || 'https://euw1.brightpearlapp.com/report.php?report_type=sales&preset_id=422';
app.get('/api/print-queue/filter-debug', async (req, res) => {
  try {
    const url = req.query.url || PRINTS_REPORT_URL;
    const { status, html, finalUrl } = await bpWebFetch(url);
    const uniq = (re) => [...new Set([...html.matchAll(re)].map((m) => m[1]))];
    const oIDs = uniq(/oID=(\d+)/gi);
    const ordersId = uniq(/orders?[_-]?id["'=\/:\s]+(\d+)/gi);
    const ordNum = uniq(/order(?:Number|_number|num)["'=:\s]+(\d+)/gi);
    res.json({
      status, finalUrl, htmlLength: html.length,
      looksLikeLogin: /name=["']email_address["']/i.test(html),
      oIDcount: oIDs.length, oIDsample: oIDs.slice(0, 30),
      ordersIdSample: ordersId.slice(0, 30),
      ordNumSample: ordNum.slice(0, 30),
      htmlHead: html.slice(0, 2000),
    });
  } catch (err) {
    res.json({ error: err.message });
  }
});

// BP webhook receiver: BP calls this when an order changes (set up a BP
// automation: when PCF_PRINTSNE changes → call this URL with the order id).
// Accepts the id from ?orderId=, body.id/orderId/resourceId, or an array of
// such events. Re-evaluates each order → upsert/remove in print_queue. Always
// 200 so BP doesn't retry-storm on our errors.
app.all('/api/print-queue/webhook', async (req, res) => {
  try {
    // Optional shared-secret: if PRINT_QUEUE_WEBHOOK_TOKEN is set, require it.
    const want = process.env.PRINT_QUEUE_WEBHOOK_TOKEN;
    if (want && req.query.token !== want) return res.status(401).json({ ok: false, error: 'bad token' });
    const body = req.body;
    const ids = new Set();
    const pick = (o) => { const v = o?.id ?? o?.orderId ?? o?.resourceId ?? o?.resourceKey; if (v != null && /^\d+$/.test(String(v))) ids.add(String(v)); };
    if (req.query.orderId) String(req.query.orderId).split(',').forEach((v) => /^\d+$/.test(v.trim()) && ids.add(v.trim()));
    if (Array.isArray(body)) body.forEach(pick);
    else if (body && typeof body === 'object') { pick(body); if (Array.isArray(body.events)) body.events.forEach(pick); }
    const idList = [...ids];
    if (!idList.length) return res.json({ ok: true, processed: 0, note: 'no order id found in webhook' });
    const results = await mapPool(idList, 4, (id) => evaluatePrintOrder(id).catch((e) => ({ orderId: id, error: e.message })));
    res.json({ ok: true, processed: idList.length, results });
  } catch (err) {
    console.error('[print-queue] webhook error:', err.message);
    res.json({ ok: false, error: err.message });
  }
});

// Force-process a single order: fetches its custom fields + details and
// upserts/deletes its row in urgent_orders. Useful for "I set PCF_ASAP but
// the page didn't pick it up" cases — bypasses the time-window search.
// Both GET and POST so it's trivially testable from a browser address bar
const checkOrderHandler = async (req, res) => {
  const orderId = req.params.orderId;
  if (!useDatabase) return res.status(500).json({ error: 'Database disabled' });
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    return res.status(500).json({ error: 'Brightpearl credentials not configured' });
  }
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
    'Content-Type': 'application/json',
  };

  // Retry helper — survives transient 503/429 by waiting and trying again
  const fetchWithRetry = async (url, attempt = 0) => {
    const r = await fetch(url, { method: 'GET', headers });
    if ((r.status === 503 || r.status === 429) && attempt < 3) {
      const wait = (attempt + 1) * 3000; // 3s, 6s, 9s
      console.warn(`[urgent/check] ${r.status} on ${url}, retry ${attempt + 1} in ${wait}ms`);
      await sleep(wait);
      return fetchWithRetry(url, attempt + 1);
    }
    return r;
  };

  try {
    // 1. Custom fields
    const cfResp = await fetchWithRetry(
      `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/custom-field`
    );
    if (!cfResp.ok) {
      return res.status(cfResp.status).json({ error: 'cf-fetch-failed', detail: await cfResp.text() });
    }
    const cfData = await cfResp.json();
    const fields = cfData.response || cfData || {};
    const urgentByDateStr = extractIsoDate(fields.PCF_URGENT);
    const isAsap = isBadgeYes(fields.PCF_ASAP);

    if (!urgentByDateStr && !isAsap) {
      const del = await pool.query('DELETE FROM urgent_orders WHERE order_id = $1', [orderId]);
      return res.json({
        action: del.rowCount > 0 ? 'removed' : 'skipped',
        reason: 'neither PCF_URGENT nor PCF_ASAP is set',
        rawPcfUrgent: fields.PCF_URGENT,
        rawPcfAsap: fields.PCF_ASAP,
      });
    }

    // 2. Order details
    const orderResp = await fetchWithRetry(
      `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}`
    );
    if (!orderResp.ok) {
      return res.status(orderResp.status).json({ error: 'order-fetch-failed', detail: await orderResp.text() });
    }
    const orderData = await orderResp.json();
    const order = orderData.response?.[0];
    if (!order) return res.status(404).json({ error: 'order not found in detail response' });

    const customer = order.parties?.customer || {};
    const customerName = customer.contactName || customer.addressFullName || null;
    const businessName = customer.companyName || null;
    const orderTotal = parseFloat(order.totalValue?.total ?? order.total ?? 0) || null;
    const createdById = order.createdById || order.createdBy?.contactId || null;
    const createdByName = await resolveStaffName(createdById);
    const decorationType = detectDecorationType(order);
    const placedOn = order.placedOn ? new Date(order.placedOn) : null;

    // 3. Upsert
    await pool.query(`
      INSERT INTO urgent_orders (
        order_id, order_reference, urgent_by_date, is_asap, customer_name, business_name,
        decoration_type, order_total, created_by_id, created_by_name, placed_on,
        source, stale_status_id, stale_days, last_checked_at
      ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 'flag', NULL, NULL, NOW())
      ON CONFLICT (order_id) DO UPDATE SET
        order_reference = EXCLUDED.order_reference,
        urgent_by_date = EXCLUDED.urgent_by_date,
        is_asap = EXCLUDED.is_asap,
        customer_name = EXCLUDED.customer_name,
        business_name = EXCLUDED.business_name,
        decoration_type = EXCLUDED.decoration_type,
        order_total = EXCLUDED.order_total,
        created_by_id = EXCLUDED.created_by_id,
        created_by_name = EXCLUDED.created_by_name,
        placed_on = EXCLUDED.placed_on,
        source = 'flag',
        stale_status_id = NULL,
        stale_days = NULL,
        last_checked_at = NOW()
    `, [
      orderId, order.reference, urgentByDateStr, isAsap, customerName, businessName,
      decorationType, orderTotal, createdById, createdByName, placedOn,
    ]);

    res.json({
      action: 'upserted',
      stored: {
        orderId,
        urgentByDate: urgentByDateStr,
        isAsap,
        decorationType,
        customerName,
        businessName,
        orderTotal,
        createdByName,
      },
      rawPcfUrgent: fields.PCF_URGENT,
      rawPcfAsap: fields.PCF_ASAP,
    });
  } catch (err) {
    console.error(`[urgent/check] error for ${orderId}:`, err.message);
    res.status(500).json({ error: err.message, stack: err.stack });
  }
};
app.post('/api/urgent-orders/check/:orderId', checkOrderHandler);
app.get('/api/urgent-orders/check/:orderId', checkOrderHandler);

// Mark an urgent order complete: clears PCF_URGENT in Brightpearl and
// removes the row from the local cache. Sales can also clear the field
// directly in Brightpearl — the next poll cycle will catch that too.
app.post('/api/urgent-orders/complete/:orderId', async (req, res) => {
  const { orderId } = req.params;
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    return res.status(500).json({ error: 'Brightpearl credentials not configured' });
  }
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/custom-field`;

  // Try JSON Patch "remove" first; if Brightpearl rejects, fall back to "replace" with null
  const tryPatch = async (operations) =>
    fetch(url, {
      method: 'PATCH',
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(operations),
    });

  try {
    // Stale orders have no PCF to clear — they're auto-detected, not user-flagged.
    // The only way to resolve a stale order is to actually progress it in BP.
    if (useDatabase) {
      const existing = await pool.query(
        'SELECT source FROM urgent_orders WHERE order_id = $1',
        [orderId]
      );
      if (existing.rows[0]?.source === 'stale') {
        return res.status(400).json({
          error: 'This order is auto-flagged as stale. Move it to a different status in Brightpearl to clear it.',
        });
      }
    }

    // Fetch current custom fields so we only patch fields that actually exist
    // — JSON Patch "remove" / "replace" both fail with CMNC-038 if the path
    // is not present (and Brightpearl orders don't carry every PCF unless
    // they've been set at least once).
    const cfResp = await fetch(
      `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/custom-field`,
      { method: 'GET', headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json',
      }}
    );
    const cfData = cfResp.ok ? await cfResp.json() : null;
    const fields = cfData?.response || {};

    const operations = [];
    if (fields.PCF_URGENT != null && fields.PCF_URGENT !== '') {
      operations.push({ op: 'remove', path: '/PCF_URGENT' });
    }
    if (fields.PCF_ASAP === true || fields.PCF_ASAP === 'true' || fields.PCF_ASAP === 1) {
      operations.push({ op: 'replace', path: '/PCF_ASAP', value: false });
    }

    if (operations.length > 0) {
      let r = await tryPatch(operations);
      if (!r.ok) {
        const errText = await r.text();
        // Last-ditch fallback — convert any "remove" to "replace with null"
        const fallback = operations.map((op) =>
          op.op === 'remove' ? { op: 'replace', path: op.path, value: null } : op
        );
        console.warn(`[urgent/complete] first patch rejected for ${orderId} — retrying with replace-null. Error:`, errText);
        r = await tryPatch(fallback);
      }
      if (!r.ok) {
        const errorText = await r.text();
        console.error(`[urgent/complete] patch failed for ${orderId}:`, errorText);
        return res.status(r.status).json({ error: errorText });
      }
    }

    // Drop from local cache so the queue updates immediately
    if (useDatabase) {
      await pool.query('DELETE FROM urgent_orders WHERE order_id = $1', [orderId]);
    }
    res.json({ success: true, clearedOps: operations });
  } catch (err) {
    console.error('[urgent/complete] error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Approval workflow ---------------------------------------------------------
// Approve a pending order — flips approval_status to 'approved' so it shows
// up on the standard / view-only boards. ?approvedBy=Name optional.
app.post('/api/urgent-orders/approve/:orderId', async (req, res) => {
  if (!useDatabase) return res.status(500).json({ error: 'Database unavailable' });
  try {
    const orderId = parseInt(req.params.orderId, 10);
    const approvedBy = (req.body?.approvedBy || req.query.approvedBy || 'Mike').slice(0, 64);
    const r = await pool.query(`
      UPDATE urgent_orders
      SET approval_status = 'approved', approved_by = $2, approved_at = NOW()
      WHERE order_id = $1
      RETURNING order_id, approval_status
    `, [orderId, approvedBy]);
    if (r.rowCount === 0) return res.status(404).json({ error: 'Order not found in cache' });
    res.json({ success: true, approvalStatus: r.rows[0].approval_status });
  } catch (err) {
    console.error('[urgent/approve] error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Reject a pending order — clears the urgent flag in Brightpearl (so the
// poller doesn't immediately re-add it) and removes the row. The card on
// Mike's board shows the createdByName so he knows who to email manually
// for a new date.
app.post('/api/urgent-orders/reject/:orderId', async (req, res) => {
  const { orderId } = req.params;
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    return res.status(500).json({ error: 'Brightpearl credentials not configured' });
  }
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
    'Content-Type': 'application/json',
  };
  try {
    let isStale = false;
    if (useDatabase) {
      const existing = await pool.query(
        'SELECT source FROM urgent_orders WHERE order_id = $1',
        [orderId]
      );
      isStale = existing.rows[0]?.source === 'stale';
    }

    // Stale orders have no PCF flag to clear — they're auto-detected by the
    // stale poller. Rejecting one just dismisses it from the cache; the next
    // stale-poll cycle will re-add it if it's still genuinely stale.
    if (!isStale) {
      const cfResp = await fetch(
        `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/custom-field`,
        { method: 'GET', headers }
      );
      const cfData = cfResp.ok ? await cfResp.json() : null;
      const fields = cfData?.response || {};

      const operations = [];
      if (fields.PCF_URGENT != null && fields.PCF_URGENT !== '') {
        operations.push({ op: 'remove', path: '/PCF_URGENT' });
      }
      if (fields.PCF_ASAP === true || fields.PCF_ASAP === 'true' || fields.PCF_ASAP === 1) {
        operations.push({ op: 'replace', path: '/PCF_ASAP', value: false });
      }
      if (operations.length > 0) {
        const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/custom-field`;
        let r = await fetch(url, { method: 'PATCH', headers, body: JSON.stringify(operations) });
        if (!r.ok) {
          // Some BP accounts reject 'remove' — retry with replace-null
          const fallback = operations.map((op) =>
            op.op === 'remove' ? { op: 'replace', path: op.path, value: null } : op
          );
          r = await fetch(url, { method: 'PATCH', headers, body: JSON.stringify(fallback) });
        }
        if (!r.ok) {
          const errText = await r.text();
          console.error(`[urgent/reject] patch failed for ${orderId}:`, errText);
          return res.status(r.status).json({ error: errText });
        }
      }
    }

    // Remove from cache. Mike will manually email the createdBy person to get
    // a new date — the order will reappear on next poll if BP gets re-flagged.
    if (useDatabase) {
      await pool.query('DELETE FROM urgent_orders WHERE order_id = $1', [orderId]);
    }
    res.json({ success: true, wasStale: isStale });
  } catch (err) {
    console.error('[urgent/reject] error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Mike approval-digest emailer ----------------------------------------------
// Sends a single email listing all pending orders that haven't been notified
// about yet. Called after each urgent-poll cycle.
const MIKE_NOTIFY_EMAIL = process.env.MIKE_NOTIFY_EMAIL || 'michael.hodgkins@tuffshop.co.uk';
const MIKE_NOTIFY_COOLDOWN_MS = 15 * 60 * 1000;
let lastMikeNotifyAt = 0;

async function maybeNotifyMike() {
  if (!useDatabase) return;
  if (!process.env.SMTP_PASS) return; // SMTP not configured, silently skip
  const now = Date.now();
  if (now - lastMikeNotifyAt < MIKE_NOTIFY_COOLDOWN_MS) return;

  try {
    const pending = await pool.query(`
      SELECT order_id, order_reference, urgent_by_date, is_asap, customer_name, business_name, created_by_name
      FROM urgent_orders
      WHERE approval_status = 'pending' AND mike_notified_at IS NULL
      ORDER BY is_asap DESC, urgent_by_date ASC NULLS LAST, order_id ASC
    `);
    if (pending.rows.length === 0) return;

    const rows = pending.rows;
    const subject = `Urgent Jobs: ${rows.length} order${rows.length === 1 ? '' : 's'} need approval`;
    const lines = rows.map((r) => {
      const ref = r.order_reference || `#${r.order_id}`;
      const due = r.is_asap
        ? 'ASAP'
        : (r.urgent_by_date ? new Date(r.urgent_by_date).toLocaleDateString('en-GB') : 'No date');
      const who = r.created_by_name || 'Unknown';
      const cust = r.business_name || r.customer_name || '';
      return `• ${ref} — ${due} — ${cust} — flagged by ${who}`;
    });
    const text = `${rows.length} urgent order${rows.length === 1 ? '' : 's'} awaiting approval:\n\n${lines.join('\n')}\n\nApprove at: https://urgent-jobs.onrender.com/?User=Mike`;

    const htmlList = rows.map((r) => {
      const ref = r.order_reference || `#${r.order_id}`;
      const due = r.is_asap
        ? '<strong style="color:#c62828">ASAP</strong>'
        : (r.urgent_by_date ? new Date(r.urgent_by_date).toLocaleDateString('en-GB') : 'No date');
      const who = r.created_by_name || 'Unknown';
      const cust = r.business_name || r.customer_name || '';
      return `<li><strong>${ref}</strong> — ${due} — ${cust} — flagged by ${who}</li>`;
    }).join('');
    const html = `
      <p>${rows.length} urgent order${rows.length === 1 ? '' : 's'} need your approval:</p>
      <ul>${htmlList}</ul>
      <p><a href="https://urgent-jobs.onrender.com/?User=Mike">Open the approval board</a></p>
    `;

    const transporter = nodemailer.createTransport({
      host: process.env.SMTP_SERVER || 'mail-eu.smtp2go.com',
      port: parseInt(process.env.SMTP_PORT || '2525'),
      secure: false,
      auth: {
        user: process.env.SMTP_USERNAME || 'tuffshop.co.uk',
        pass: process.env.SMTP_PASS,
      },
    });
    await transporter.sendMail({
      from: '"Tuff Workwear" <noreply@tuffshop.co.uk>',
      to: MIKE_NOTIFY_EMAIL,
      subject,
      text,
      html,
    });

    await pool.query(
      `UPDATE urgent_orders SET mike_notified_at = NOW() WHERE order_id = ANY($1::bigint[])`,
      [rows.map((r) => Number(r.order_id))]
    );
    lastMikeNotifyAt = now;
    console.log(`[mike-notify] sent digest of ${rows.length} pending order(s) to ${MIKE_NOTIFY_EMAIL}`);
  } catch (err) {
    console.error('[mike-notify] failed:', err.message);
  }
}

// Manual re-scan trigger — useful for "force refresh" buttons / debugging.
// ?days=N expands the lookback window (default 1 day).
app.post('/api/urgent-orders/rescan', async (req, res) => {
  if (urgentPollInFlight) {
    return res.status(409).json({ error: 'A scan is already in progress — try again in a minute.' });
  }
  if (Date.now() < bpRateLimitedUntil) {
    const seconds = Math.ceil((bpRateLimitedUntil - Date.now()) / 1000);
    return res.status(503).json({
      error: `Brightpearl rate-limit cooldown active — pollers paused for ${seconds} more seconds. Try again then.`,
      circuitBreakerSecondsRemaining: seconds,
    });
  }
  if (bpPollLockHeld) {
    return res.status(409).json({
      error: `Another Brightpearl scan is already running (${bpPollLockOwner}). Wait for it to finish.`,
      heldBy: bpPollLockOwner,
      heldForSeconds: Math.round((Date.now() - bpPollLockAcquiredAt) / 1000),
    });
  }
  const days = Math.min(parseInt(req.query.days, 10) || 1, 30);
  const sinceMs = Date.now() - days * 24 * 60 * 60 * 1000;
  pollUrgentOrders({ sinceMs, label: `manual-${days}d`, refreshAllCached: true })
    .catch((err) => console.error('Manual rescan failed:', err.message));
  res.json({ accepted: true, days });
});

// Kill-switch: set URGENT_POLL_ENABLED=false on Render to stop the urgent
// scanner (no boot seed, no 5-min interval). STALE_POLL_ENABLED=false does the
// same for the 30-min stale scan; they are separate because the stale pass is
// the more expensive of the two and is usually the one worth parking first.
// Both poll Brightpearl on a timer, so this is how you stop burning BP quota
// without a code change — flip the var in Render and restart, flip it back to
// resume. The table init still runs either way, so every user-driven endpoint
// (Mark Complete, the manual rescan) keeps working while the timers are off.
// Same pattern and same reason as ORDER_PIPELINE_ENABLED below.
function isUrgentPollEnabled() {
  return String(process.env.URGENT_POLL_ENABLED ?? 'true').toLowerCase() !== 'false';
}
function isStalePollEnabled() {
  return String(process.env.STALE_POLL_ENABLED ?? 'true').toLowerCase() !== 'false';
}

// Boot the urgent orders system
(async () => {
  await initializeUrgentOrdersTable();
  if (!isUrgentPollEnabled() && !isStalePollEnabled()) {
    console.log('⏸️  Urgent AND stale pollers DISABLED (URGENT_POLL_ENABLED=false, STALE_POLL_ENABLED=false). No background BP scans will run.');
    return;
  }
  if (useDatabase && BRIGHTPEARL_API_TOKEN) {
    // Adaptive seed window: scan only the gap since we last polled. Keeps
    // frequent redeploys cheap (seconds, not minutes) while still falling
    // back to a full 7-day catch-up after long downtime or first-ever boot.
    const sevenDaysMs = 7 * 24 * 60 * 60 * 1000;
    let sinceMs = Date.now() - sevenDaysMs;
    let seedLabel = 'initial-seed';
    try {
      const r = await pool.query('SELECT MAX(last_checked_at) AS t FROM urgent_orders');
      const lastCheck = r.rows[0]?.t;
      if (lastCheck) {
        // 15 min slack to overlap with the incremental poll window
        const gapStart = new Date(lastCheck).getTime() - 15 * 60 * 1000;
        if (gapStart > sinceMs) {
          sinceMs = gapStart;
          const gapMin = Math.round((Date.now() - gapStart) / 60000);
          seedLabel = `gap-seed-${gapMin}m`;
        }
      }
    } catch (err) {
      console.warn('[urgent-poll] could not determine last check, doing full 7-day seed:', err.message);
    }
    if (isUrgentPollEnabled()) {
      console.log(`[urgent-poll] boot seed window: ${new Date(sinceMs).toISOString()} → now (${seedLabel})`);
      pollUrgentOrders({ sinceMs, label: seedLabel })
        .catch((err) => console.error('Initial urgent seed failed:', err.message));
      // Recurring poll every 5 minutes — covers any update in the last 15 min window
      setInterval(() => {
        pollUrgentOrders().catch((err) => console.error('Urgent poll failed:', err.message));
      }, 5 * 60 * 1000);
      console.log('✅ Urgent orders poller scheduled (every 5 min)');
    } else {
      console.log('⏸️  Urgent orders poller DISABLED via URGENT_POLL_ENABLED=false — no boot seed, no 5-min scan. Existing rows stay put and the manual rescan still works.');
    }

    // Stale-orders poller every 30 minutes — staggered 90 sec after the
    // urgent seed scan so they don't compete for BP rate budget at boot
    if (isStalePollEnabled()) {
      setTimeout(() => {
        pollStaleOrders().catch((err) => console.error('Initial stale poll failed:', err.message));
      }, 90 * 1000);
      setInterval(() => {
        pollStaleOrders().catch((err) => console.error('Stale poll failed:', err.message));
      }, 30 * 60 * 1000);
      console.log('✅ Stale orders poller scheduled (every 30 min, first run +90s)');
    } else {
      console.log('⏸️  Stale orders poller DISABLED via STALE_POLL_ENABLED=false — no 30-min scan.');
    }
  }
})();

// ===========================================================================
// PROOF CHASE — auto-emails customers whose proof has been sent and not
// responded to for >3 days. Built standalone, defaults to DRY-RUN (no real
// emails fired) until env var PROOF_CHASE_DRY_RUN=false is set.
//
// Config (Render env):
//   PROOF_CHASE_STATUS_IDS  — comma-separated orderStatusIds of "Proof Sent"
//                             statuses (e.g. "35,92" — find via the
//                             /api/proof-chase/find-statuses endpoint)
//   PROOF_CHASE_DAYS        — business days in status before chasing
//                             (default 3, weekends excluded — no sends Sat/Sun)
//   PROOF_CHASE_DRY_RUN     — "false" to actually send (default "true")
//   PROOF_CHASE_SENDER      — From: address (default noreply@tuffshop.co.uk)
// ===========================================================================

// Count Mon–Fri day boundaries crossed between two timestamps. Used so
// PROOF_CHASE_DAYS reflects working days, not calendar days — a proof
// sent Friday afternoon shouldn't trigger a chase Monday morning.
function businessDaysBetween(start, end) {
  const dayMs = 24 * 60 * 60 * 1000;
  const startDay = Math.floor(start.getTime() / dayMs);
  const endDay = Math.floor(end.getTime() / dayMs);
  let count = 0;
  for (let d = startDay + 1; d <= endDay; d++) {
    const dow = new Date(d * dayMs).getUTCDay();
    if (dow !== 0 && dow !== 6) count++;
  }
  return count;
}

async function initializeProofChaseTable() {
  if (!useDatabase) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS proof_chase_log (
        order_id BIGINT PRIMARY KEY,
        first_seen_in_proof_status_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        chase_sent_at TIMESTAMPTZ,
        chase_sent_to TEXT,
        chase_dry_run BOOLEAN,
        last_status_id INTEGER,
        last_checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
      CREATE INDEX IF NOT EXISTS idx_proof_chase_first_seen ON proof_chase_log(first_seen_in_proof_status_at);
    `);
    console.log('✅ proof_chase_log table initialized');
  } catch (err) {
    console.error('❌ Error initializing proof_chase_log table:', err.message);
  }
}

// Build the chase email body. Quicknote text + customer/order merge.
// Signature constants moved to emailSignature.js so the order tracking
// pipeline can reuse the same block. Aliases below keep the existing
// proof-chase references intact without touching that module.
const PROOF_CHASE_SIGNATURE_TEXT = SIGNATURE_TEXT;
const PROOF_CHASE_SIGNATURE_HTML = SIGNATURE_HTML;

function buildProofChaseEmail(order) {
  const customer = order.parties?.customer || {};
  const fullName = customer.contactName || customer.addressFullName || '';
  const firstName = (fullName.split(/\s+/)[0] || '').trim();
  const subject = `Following up on your proofs — SO${order.id}`;
  const greeting = firstName ? `Hi ${firstName},` : `Hi,`;

  const text = `${greeting}

Did you get the mock ups through all ok and is this something you still require?

We send proofs on both WhatsApp and Email so if you can check both of those if possible.

Sometimes our e-mails do go into spam folders so if you can please have a check in there too for the mock up email it would be much appreciated.

If you no longer require this, it is not an issue just please let us know.

Thank you

${PROOF_CHASE_SIGNATURE_TEXT}`;

  // Light HTML version — same wording, basic formatting.
  const html = `<div style="font-family:Arial,Helvetica,sans-serif;font-size:14px;line-height:1.5;color:#222;">
<p>${greeting}</p>
<p>Did you get the mock ups through all ok and is this something you still require?</p>
<p>We send proofs on both WhatsApp and Email so if you can check both of those if possible.</p>
<p>Sometimes our e-mails do go into spam folders so if you can please have a check in there too for the mock up email it would be much appreciated.</p>
<p>If you no longer require this, it is not an issue just please let us know.</p>
<p>Thank you</p>
${PROOF_CHASE_SIGNATURE_HTML}
</div>`;

  return { subject, text, html };
}

// Operator → email map. Used in two places:
//   (a) routing approval-result emails to the operator who created the
//       proof (existing flow at /api/approval-sessions/:id/respond).
//   (b) setting the From address when an operator manually sends a proof
//       via the new /api/proof/send-email endpoint.
// Configurable via OPERATOR_EMAIL_MAP env var (JSON) to add operators
// without a deploy.
const DEFAULT_OPERATOR_EMAIL_MAP = {
  "Dec": "dec@tuffshop.co.uk",
  "Harry": "harry.b@tuffshop.co.uk",
};
function loadOperatorEmailMap() {
  let map = { ...DEFAULT_OPERATOR_EMAIL_MAP };
  if (process.env.OPERATOR_EMAIL_MAP) {
    try {
      const parsed = JSON.parse(process.env.OPERATOR_EMAIL_MAP);
      if (parsed && typeof parsed === 'object') map = { ...map, ...parsed };
    } catch (err) {
      console.warn('[operator-email-map] OPERATOR_EMAIL_MAP env not valid JSON:', err.message);
    }
  }
  return map;
}
const OPERATOR_EMAIL_MAP = loadOperatorEmailMap();
function operatorEmailFor(operator) {
  return OPERATOR_EMAIL_MAP[operator] || OPERATOR_EMAIL_MAP['Dec'] || 'dec@tuffshop.co.uk';
}

// Wrapper so call sites read the same as before and the module stays testable
// without a live Brightpearl. See bpThrottle.js for why 503 is not a failure.
const bpFetchThrottled = (url, init, opts = {}) => bpFetchThrottledBase(url, init, { sleepImpl: sleep, ...opts });

async function postBpOrderNote(orderId, noteText) {
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/note`;
  const r = await bpFetchThrottled(url, {
    method: 'POST',
    headers: {
      'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
      'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      contactId: 0, // 0 = system note
      // Plain ASCII: Brightpearl's screens garble anything else (see bpText.js).
      text: bpSafeText(noteText),
      addedOn: new Date().toISOString(),
    }),
  }, { label: 'bp-note' });
  if (!r.ok) {
    const err = await r.text();
    console.error(`[proof-chase] BP note post failed for ${orderId}: ${r.status} ${err}`);
    return false;
  }
  return true;
}

// Status IDs configurable so they can be changed without a deploy if BP
// is reconfigured. Defaults match the operator's current setup:
//   34 = Proof Required (set when sales books a proof)
//   35 = Proof Sent     (transition target once we've sent the proof)
const BP_STATUS_PROOF_REQUIRED = parseInt(process.env.BP_STATUS_PROOF_REQUIRED || '34', 10);
const BP_STATUS_PROOF_SENT = parseInt(process.env.BP_STATUS_PROOF_SENT || '35', 10);

// Conditional status transition: only flips an order from "Proof Required"
// to "Proof Sent" — if it's already in a later state (sent, approved, in
// production, etc.) we leave it alone. Safe to call on any order; will
// no-op when not in the source status. Fires a BP system note alongside
// the transition so the audit trail shows what triggered it.
// Lookup a Brightpearl product by SKU. Returns the product ID or null
// if not found / lookup failed.
async function bpLookupProductBySku(sku) {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID || !sku) return null;
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/product-service/product-search?SKU=${encodeURIComponent(sku)}&pageSize=1`;
  try {
    const r = await fetch(url, {
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
      },
    });
    if (!r.ok) {
      console.warn(`[bp-product-lookup] SKU ${sku} → HTTP ${r.status}`);
      return null;
    }
    const data = await r.json();
    const results = data.response?.results || [];
    if (results.length === 0) {
      console.warn(`[bp-product-lookup] no product for SKU ${sku}`);
      return null;
    }
    // BP returns results as positional arrays. The metadata describes
    // which column is which. Find productId by column name.
    const fields = data.response?.metaData?.resultDescription || data.response?.metaData?.columns || [];
    let idx = 0;
    for (let i = 0; i < fields.length; i++) {
      const fname = (fields[i]?.name || fields[i] || '').toString().toLowerCase();
      if (fname === 'productid' || fname === 'id') { idx = i; break; }
    }
    return Number(results[0][idx]);
  } catch (err) {
    console.warn(`[bp-product-lookup] SKU ${sku} error: ${err.message}`);
    return null;
  }
}

// Add a row to an existing BP sales order. rowNetExVat is the ex-VAT
// line total (qty * unit price after discount). Tax computed at 20%
// VAT to match the customer-facing presentation.
async function bpAddOrderRow(orderId, productId, quantity, rowNetExVat, productName) {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return { ok: false, reason: 'no-creds' };
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/row`;
  const tax = rowNetExVat * 0.20;
  // taxCode MUST be inside rowValue — at top level BP ignores it and
  // returns ORDC-040 "you have not supplied a tax code".
  // Optional productName overrides the row's displayed name (still linked to
  // productId for stock) — used to suffix promo lines with "+ PRINTED LOGO".
  const body = {
    productId,
    ...(productName ? { productName } : {}),
    quantity: { magnitude: quantity },
    rowValue: {
      taxCode: process.env.BRIGHTPEARL_DEFAULT_TAX_CODE || 'T1',
      rowNet: { currency: 'GBP', value: rowNetExVat.toFixed(2) },
      rowTax: { currency: 'GBP', value: tax.toFixed(2) },
    },
  };
  try {
    const r = await fetch(url, {
      method: 'POST',
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(body),
    });
    if (!r.ok) {
      const errBody = await r.text();
      console.error(`[bp-add-row] order ${orderId} product ${productId} → ${r.status}: ${errBody.slice(0, 300)}`);
      return { ok: false, status: r.status, body: errBody };
    }
    return { ok: true };
  } catch (err) {
    console.error(`[bp-add-row] order ${orderId} product ${productId} error: ${err.message}`);
    return { ok: false, error: err.message };
  }
}

async function transitionBpStatusProofRequiredToSent(orderId, noteText = 'Proof sent') {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    console.warn('[bp-status] BP creds missing; cannot transition');
    return { ok: false, reason: 'no-creds' };
  }
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
    'Content-Type': 'application/json',
  };

  // The proof has ALREADY gone to the customer by the time this runs, and the
  // operator has already been told it sent. So a failure here must never leave
  // Brightpearl silent: if the status cannot be read or moved, the note is what
  // stops somebody sending the same proof again. Post it on every exit path.
  const noteOnly = async (why) => {
    const posted = await postBpOrderNote(orderId, noteText).catch(() => false);
    console.error(
      `[bp-status] order ${orderId} NOT moved to ${BP_STATUS_PROOF_SENT} (${why}) — ` +
      (posted ? 'note posted, set the status by hand' : 'AND THE NOTE FAILED TOO — nothing recorded in BP')
    );
    return posted;
  };

  // Probe current status. BP shapes the response slightly differently
  // depending on endpoint version — try both common locations.
  let currentStatusId = null;
  try {
    const getRes = await bpFetchThrottled(
      `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}`,
      { headers },
      { label: 'bp-status' }
    );
    if (!getRes.ok) {
      console.warn(`[bp-status] GET order ${orderId} returned ${getRes.status}`);
      return { ok: false, reason: 'get-failed', status: getRes.status, notePosted: await noteOnly(`GET ${getRes.status}`) };
    }
    const data = await getRes.json();
    const order = Array.isArray(data.response) ? data.response[0] : data.response;
    currentStatusId = order?.orderStatus?.orderStatusId ?? order?.orderStatusId ?? null;
  } catch (err) {
    console.error(`[bp-status] GET order ${orderId} error:`, err.message);
    return { ok: false, reason: 'get-error', error: err.message, notePosted: await noteOnly(`GET threw: ${err.message}`) };
  }

  if (currentStatusId !== BP_STATUS_PROOF_REQUIRED) {
    // Status isn't "Proof Required" — don't transition, but still post
    // the note so there's an audit trail of the send in BP regardless
    // of where the order is in its lifecycle.
    console.log(`[bp-status] order ${orderId} currently status ${currentStatusId}, not ${BP_STATUS_PROOF_REQUIRED} — skipping transition, still posting note`);
    try {
      await postBpOrderNote(orderId, noteText);
    } catch (err) {
      console.error(`[bp-status] note post failed for ${orderId}:`, err.message);
    }
    return { ok: true, skipped: true, currentStatusId, notePosted: true };
  }

  try {
    const putRes = await bpFetchThrottled(
      `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/status`,
      {
        method: 'PUT',
        headers,
        body: JSON.stringify({
          orderStatusId: BP_STATUS_PROOF_SENT,
          orderNote: { text: noteText, isPublic: false },
        }),
      },
      { label: 'bp-status' }
    );
    if (!putRes.ok) {
      const errBody = await putRes.text();
      console.error(`[bp-status] PUT ${orderId} status returned ${putRes.status}: ${errBody.slice(0, 300)}`);
      // The note rides along INSIDE the PUT body, so a failed PUT posted no note
      // either. Post it separately rather than leaving the send unrecorded.
      return { ok: false, reason: 'put-failed', status: putRes.status, body: errBody, notePosted: await noteOnly(`PUT ${putRes.status}`) };
    }
    console.log(`[bp-status] order ${orderId} transitioned ${BP_STATUS_PROOF_REQUIRED} → ${BP_STATUS_PROOF_SENT}`);
    return { ok: true, transitioned: true };
  } catch (err) {
    console.error(`[bp-status] PUT ${orderId} status error:`, err.message);
    return { ok: false, reason: 'put-error', error: err.message, notePosted: await noteOnly(`PUT threw: ${err.message}`) };
  }
}

async function sendProofChaseEmail(order, dryRun) {
  const customer = order.parties?.customer || {};
  const recipient = customer.email;
  if (!recipient) {
    console.warn(`[proof-chase] no customer email on order ${order.id}, skipping`);
    return { skipped: true, reason: 'no email' };
  }

  const { subject, text, html } = buildProofChaseEmail(order);
  const sender = process.env.PROOF_CHASE_SENDER || 'noreply@tuffshop.co.uk';

  if (dryRun) {
    console.log(`[proof-chase] DRY RUN — would send to ${recipient} for order ${order.reference || order.id}`);
    console.log(`[proof-chase] DRY RUN — subject: ${subject}`);
    console.log(`[proof-chase] DRY RUN — body:\n${text}`);
    return { dryRun: true, recipient, subject };
  }

  if (!process.env.SMTP_PASS) {
    console.error('[proof-chase] SMTP_PASS not configured, cannot send');
    return { skipped: true, reason: 'smtp not configured' };
  }
  const transporter = nodemailer.createTransport({
    host: process.env.SMTP_SERVER || 'mail-eu.smtp2go.com',
    port: parseInt(process.env.SMTP_PORT || '2525'),
    secure: false,
    auth: {
      user: process.env.SMTP_USERNAME || 'tuffshop.co.uk',
      pass: process.env.SMTP_PASS,
    },
  });
  await transporter.sendMail({
    from: `"Tuff Workwear" <${sender}>`,
    to: recipient,
    subject,
    text,
    html,
  });
  await postBpOrderNote(
    order.id,
    `Proof Chased - Email sent to ${recipient} on ${new Date().toLocaleString('en-GB')}`
  );
  return { sent: true, recipient, subject };
}

async function pollProofChase({ daysOverride } = {}) {
  if (!useDatabase || !BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return;
  const statusIdsRaw = (process.env.PROOF_CHASE_STATUS_IDS || '').trim();
  if (!statusIdsRaw) {
    console.log('[proof-chase] PROOF_CHASE_STATUS_IDS not set — poller idle');
    return;
  }
  const statusIds = statusIdsRaw.split(',').map((s) => parseInt(s.trim(), 10)).filter(Boolean);
  const days = daysOverride != null
    ? Math.max(0, parseInt(daysOverride, 10) || 0)
    : (parseInt(process.env.PROOF_CHASE_DAYS, 10) || 3);
  const dryRun = process.env.PROOF_CHASE_DRY_RUN !== 'false';

  if (!(await acquireBpPollLock('proof-chase', { waitMs: 5 * 60 * 1000 }))) return;
  try {
    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
      ? 'https://euw1.brightpearlconnect.com'
      : 'https://use1.brightpearlconnect.com';
    const headers = {
      'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
      'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
      'Content-Type': 'application/json',
    };

    const seenInThisCycle = new Set();

    for (const statusId of statusIds) {
      let firstResult = 1;
      for (let page = 0; page < 20; page++) {
        const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?orderStatusId=${statusId}&pageSize=500&firstResult=${firstResult}`;
        await sleep(500);
        const r = await fetch(url, { method: 'GET', headers });
        if (!r.ok) {
          if (r.status === 503 || r.status === 429) {
            tripBpCircuitBreaker(120);
            console.warn(`[proof-chase] rate limited — bailing this cycle`);
            return;
          }
          console.error(`[proof-chase] order-search failed for status ${statusId}: ${r.status}`);
          break;
        }
        const data = await r.json();
        const rows = data.response?.results || [];
        if (rows.length === 0) break;
        for (const row of rows) {
          const id = Array.isArray(row) ? row[0] : row;
          seenInThisCycle.add(Number(id));

          // For NEW orders only, fetch the order detail to get a real
          // updatedOn (BP's default order-search response doesn't include
          // it). For orders we've already seen, just refresh status/check.
          const existing = await pool.query(
            'SELECT 1 FROM proof_chase_log WHERE order_id = $1',
            [id]
          );
          if (existing.rowCount === 0) {
            let firstSeen = new Date().toISOString();
            try {
              await sleep(250);
              const detailResp = await fetch(
                `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${id}`,
                { method: 'GET', headers }
              );
              if (detailResp.ok) {
                const detail = (await detailResp.json()).response?.[0];
                const updatedOn = detail?.updatedOn || detail?.placedOn;
                if (updatedOn) firstSeen = new Date(updatedOn).toISOString();
              }
            } catch (err) {
              console.warn(`[proof-chase] could not fetch detail for ${id}: ${err.message}`);
            }
            await pool.query(`
              INSERT INTO proof_chase_log (order_id, first_seen_in_proof_status_at, last_status_id, last_checked_at)
              VALUES ($1, $2, $3, NOW())
              ON CONFLICT (order_id) DO UPDATE SET
                last_status_id = EXCLUDED.last_status_id,
                last_checked_at = NOW()
            `, [id, firstSeen, statusId]);
          } else {
            await pool.query(`
              UPDATE proof_chase_log
              SET last_status_id = $2, last_checked_at = NOW()
              WHERE order_id = $1
            `, [id, statusId]);
          }
        }
        firstResult += rows.length;
      }
    }

    // Don't fire chase emails on weekends — customers reading "your proof's
    // been waiting 3 days" on a Saturday looks bad, and they can't act on it
    // until Monday anyway. The order-search above still runs so first_seen
    // gets recorded for anything that lands in proof status over the weekend.
    const todayDow = new Date().getUTCDay();
    if (todayDow === 0 || todayDow === 6) {
      console.log('[proof-chase] weekend — skipping send phase, will resume Monday');
      return;
    }

    // Find orders ready to chase: been in proof status >N calendar days and
    // not yet chased. Calendar-days is a loose prefilter — we re-check using
    // business-days in JS below so weekends don't count toward the threshold.
    const ready = await pool.query(`
      SELECT order_id, first_seen_in_proof_status_at
      FROM proof_chase_log
      WHERE chase_sent_at IS NULL
        AND first_seen_in_proof_status_at < NOW() - ($1 || ' days')::interval
        AND last_checked_at >= NOW() - INTERVAL '15 minutes'
    `, [days]);

    const nowDate = new Date();
    const dueRows = ready.rows.filter((row) => {
      const firstSeen = new Date(row.first_seen_in_proof_status_at);
      return businessDaysBetween(firstSeen, nowDate) >= days;
    });

    console.log(`[proof-chase] ${ready.rows.length} candidate(s), ${dueRows.length} ready to chase after business-day filter (dryRun=${dryRun})`);

    for (const row of dueRows) {
      const orderId = Number(row.order_id);
      try {
        await sleep(500);
        const orderResp = await fetch(
          `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}`,
          { method: 'GET', headers }
        );
        if (!orderResp.ok) {
          console.error(`[proof-chase] order detail fetch failed for ${orderId}: ${orderResp.status}`);
          continue;
        }
        const order = (await orderResp.json()).response?.[0];
        if (!order) continue;

        const result = await sendProofChaseEmail(order, dryRun);
        if (result.sent || result.dryRun) {
          await pool.query(`
            UPDATE proof_chase_log
            SET chase_sent_at = NOW(), chase_sent_to = $2, chase_dry_run = $3
            WHERE order_id = $1
          `, [orderId, result.recipient || null, !!result.dryRun]);
        }
      } catch (err) {
        console.error(`[proof-chase] error processing order ${orderId}: ${err.message}`);
      }
    }

    // Cleanup: orders no longer in any proof-sent status (they advanced or
    // got cancelled). Drop them from the log so a future re-entry restarts
    // the 3-day clock cleanly.
    const cleanup = await pool.query(
      `DELETE FROM proof_chase_log WHERE last_checked_at < NOW() - INTERVAL '1 hour'`
    );
    if (cleanup.rowCount > 0) {
      console.log(`[proof-chase] cleaned up ${cleanup.rowCount} stale row(s)`);
    }
  } finally {
    releaseBpPollLock();
  }
}

// Discover status IDs by name — helps the user find what to put in PROOF_CHASE_STATUS_IDS
app.get('/api/proof-chase/find-statuses', async (req, res) => {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    return res.status(500).json({ error: 'Brightpearl credentials not configured' });
  }
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  try {
    const r = await fetch(
      `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-status`,
      { method: 'GET', headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json',
      }}
    );
    if (!r.ok) return res.status(r.status).json({ error: await r.text() });
    const data = await r.json();
    const all = data.response || [];
    const filter = (req.query.q || 'proof').toLowerCase();
    const matching = all.filter((s) => (s.name || '').toLowerCase().includes(filter));
    // BP's order-status response varies in field name — try every shape we've seen
    const idOf = (s) => s.id ?? s.orderStatusId ?? s.statusId ?? s.code ?? null;
    res.json({
      filter,
      matching: matching.map((s) => ({ id: idOf(s), name: s.name, raw: s })),
      total: all.length,
      sampleRawShape: all[0] ? Object.keys(all[0]) : null,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Status / counts
app.get('/api/proof-chase/status', async (req, res) => {
  if (!useDatabase) return res.json({ enabled: false });
  try {
    const cfg = {
      statusIdsConfigured: !!process.env.PROOF_CHASE_STATUS_IDS,
      days: parseInt(process.env.PROOF_CHASE_DAYS, 10) || 3,
      dryRun: process.env.PROOF_CHASE_DRY_RUN !== 'false',
      sender: process.env.PROOF_CHASE_SENDER || 'noreply@tuffshop.co.uk',
    };
    const counts = await pool.query(`
      SELECT
        COUNT(*) FILTER (WHERE chase_sent_at IS NULL) AS pending,
        COUNT(*) FILTER (WHERE chase_sent_at IS NOT NULL AND chase_dry_run = true) AS dry_run_logged,
        COUNT(*) FILTER (WHERE chase_sent_at IS NOT NULL AND chase_dry_run = false) AS sent_for_real
      FROM proof_chase_log
    `);
    const recent = await pool.query(`
      SELECT order_id, first_seen_in_proof_status_at, chase_sent_at, chase_sent_to, chase_dry_run, last_status_id
      FROM proof_chase_log
      ORDER BY COALESCE(chase_sent_at, first_seen_in_proof_status_at) DESC
      LIMIT 20
    `);
    res.json({
      config: cfg,
      counts: counts.rows[0],
      recent: recent.rows,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Preview what would be sent for a specific order — safe, no actual send
app.get('/api/proof-chase/preview/:orderId', async (req, res) => {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    return res.status(500).json({ error: 'Brightpearl credentials not configured' });
  }
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  try {
    const r = await fetch(
      `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${req.params.orderId}`,
      { method: 'GET', headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json',
      }}
    );
    if (!r.ok) return res.status(r.status).json({ error: await r.text() });
    const order = (await r.json()).response?.[0];
    if (!order) return res.status(404).json({ error: 'order not found' });
    const customer = order.parties?.customer || {};
    const { subject, text, html } = buildProofChaseEmail(order);
    res.json({
      orderId: order.id,
      orderReference: order.reference,
      currentOrderStatusId: order.orderStatus?.orderStatusId,
      currentOrderStatusName: order.orderStatus?.name,
      recipient: customer.email || null,
      recipientName: customer.contactName || customer.addressFullName || null,
      subject,
      bodyText: text,
      bodyHtml: html,
      wouldSend: !!customer.email,
      reasonNotSent: customer.email ? null : 'no customer email on order',
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Manual trigger for the next poll cycle (useful for testing without waiting 30 min).
// ?days=N overrides PROOF_CHASE_DAYS for this run only — set 0 to chase every
// order currently in proof-sent status, regardless of how long it's been there.
const proofChaseRunHandler = async (req, res) => {
  if (bpPollLockHeld) {
    return res.status(409).json({ error: `Another scan is in progress (${bpPollLockOwner})` });
  }
  const daysOverride = req.query.days;
  pollProofChase({ daysOverride }).catch((err) => console.error('Manual proof-chase run failed:', err.message));
  res.json({ accepted: true, daysOverride: daysOverride ?? null });
};
app.post('/api/proof-chase/run-now', proofChaseRunHandler);
app.get('/api/proof-chase/run-now', proofChaseRunHandler);

// One-shot: re-seed first_seen_in_proof_status_at by fetching the order detail
// from BP for every row in proof_chase_log. Useful after a deploy where the
// previous seed used the wrong source for the timestamp. Preserves chase_sent_at.
const proofChaseReseedHandler = async (req, res) => {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    return res.status(500).json({ error: 'Brightpearl credentials not configured' });
  }
  if (bpPollLockHeld) {
    return res.status(409).json({ error: `Another scan is in progress (${bpPollLockOwner})` });
  }
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
    'Content-Type': 'application/json',
  };
  if (!(await acquireBpPollLock('proof-chase-reseed'))) {
    return res.status(409).json({ error: 'could not acquire BP lock' });
  }
  // Optional: also clear any DRY-RUN chase_sent_at marks so the orders
  // re-qualify on the next run. Useful when re-testing after a bad seed.
  const clearDryRunChase = req.query.clearDryRunChase === '1' || req.query.clearDryRunChase === 'true';
  res.json({ accepted: true, clearDryRunChase });
  (async () => {
    try {
      if (clearDryRunChase) {
        const cleared = await pool.query(
          `UPDATE proof_chase_log
           SET chase_sent_at = NULL, chase_sent_to = NULL, chase_dry_run = NULL
           WHERE chase_dry_run = true`
        );
        console.log(`[proof-chase-reseed] cleared ${cleared.rowCount} dry-run chase marks`);
      }
      const rows = await pool.query('SELECT order_id FROM proof_chase_log');
      let updated = 0;
      for (const row of rows.rows) {
        try {
          await sleep(300);
          const r = await fetch(
            `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${row.order_id}`,
            { method: 'GET', headers }
          );
          if (!r.ok) continue;
          const order = (await r.json()).response?.[0];
          const updatedOn = order?.updatedOn || order?.placedOn;
          if (!updatedOn) continue;
          await pool.query(
            `UPDATE proof_chase_log SET first_seen_in_proof_status_at = $2 WHERE order_id = $1`,
            [row.order_id, new Date(updatedOn).toISOString()]
          );
          updated++;
        } catch (err) {
          console.warn(`[proof-chase-reseed] error on ${row.order_id}: ${err.message}`);
        }
      }
      console.log(`[proof-chase-reseed] updated ${updated} of ${rows.rows.length} rows`);
    } finally {
      releaseBpPollLock();
    }
  })();
};
app.post('/api/proof-chase/reseed', proofChaseReseedHandler);
app.get('/api/proof-chase/reseed', proofChaseReseedHandler);

// Send a real test email to an arbitrary address using the chase template,
// bypassing dry-run and the >N-days filter. Useful for previewing what
// customers will see. Defaults `to` to dec@tuffshop.co.uk.
//   ?to=<email>      destination address (default dec@tuffshop.co.uk)
//   ?orderId=<id>    optional — if given, uses real order data; otherwise
//                    sends a synthetic test order
const proofChaseTestSendHandler = async (req, res) => {
  const to = (req.query.to || 'dec@tuffshop.co.uk').toString();
  const orderId = req.query.orderId ? parseInt(req.query.orderId, 10) : null;

  if (!process.env.SMTP_PASS) {
    return res.status(500).json({ error: 'SMTP_PASS not configured on backend' });
  }

  let order;
  if (orderId && BRIGHTPEARL_API_TOKEN && BRIGHTPEARL_ACCOUNT_ID) {
    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
      ? 'https://euw1.brightpearlconnect.com'
      : 'https://use1.brightpearlconnect.com';
    try {
      const r = await fetch(
        `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}`,
        {
          headers: {
            'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
            'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
          },
        }
      );
      if (r.ok) order = (await r.json()).response?.[0];
    } catch (err) {
      console.warn(`[proof-chase-test] failed to fetch order ${orderId}: ${err.message}`);
    }
  }
  if (!order) {
    order = {
      id: 999999,
      reference: 'TEST-EMAIL-PREVIEW',
      parties: { customer: { contactName: 'Test Recipient', email: to } },
    };
  }

  const { subject, text, html } = buildProofChaseEmail(order);
  const sender = process.env.PROOF_CHASE_SENDER || 'noreply@tuffshop.co.uk';
  try {
    const transporter = nodemailer.createTransport({
      host: process.env.SMTP_SERVER || 'mail-eu.smtp2go.com',
      port: parseInt(process.env.SMTP_PORT || '2525'),
      secure: false,
      auth: {
        user: process.env.SMTP_USERNAME || 'tuffshop.co.uk',
        pass: process.env.SMTP_PASS,
      },
    });
    await transporter.sendMail({
      from: `"Tuff Workwear" <${sender}>`,
      to,
      subject: `[TEST] ${subject}`,
      text,
      html,
    });
    res.json({ sent: true, to, subject: `[TEST] ${subject}`, basedOnOrderId: order.id });
  } catch (err) {
    console.error('[proof-chase-test] send failed:', err.message);
    res.status(500).json({ error: err.message });
  }
};
app.get('/api/proof-chase/send-test', proofChaseTestSendHandler);
app.post('/api/proof-chase/send-test', proofChaseTestSendHandler);

// Boot the proof-chase system
(async () => {
  await initializeProofChaseTable();
  if (useDatabase && BRIGHTPEARL_API_TOKEN) {
    // Stagger initial run 3 minutes after boot so other pollers settle first
    setTimeout(() => {
      pollProofChase().catch((err) => console.error('Initial proof-chase run failed:', err.message));
    }, 3 * 60 * 1000);
    // Periodic every 30 minutes
    setInterval(() => {
      pollProofChase().catch((err) => console.error('Proof-chase poll failed:', err.message));
    }, 30 * 60 * 1000);
    console.log('✅ Proof-chase poller scheduled (every 30 min, first run +3min). Dry-run defaults ON.');
  }
})();

// ── Order tracking email pipeline ─────────────────────────────────
// Customer-facing transactional emails across the lifecycle of an online
// order (departmentId=17). Phase 1: schema + status mapper only — no
// poller, no sends. See Order-Tracking-Pipeline/SPEC.md.
//
// Two tables:
//   order_email_log         — per-order send history, the idempotency guard
//                             that stops the same state firing twice.
//   order_pipeline_templates — admin-editable subject/body per customer
//                             state. Seeded with placeholders on first boot.
async function initializeOrderPipelineTables() {
  if (!useDatabase) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS order_email_log (
        order_id BIGINT PRIMARY KEY,
        last_customer_state TEXT,
        emails_sent JSONB NOT NULL DEFAULT '[]'::jsonb,
        last_checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
      CREATE INDEX IF NOT EXISTS idx_order_email_log_checked
        ON order_email_log(last_checked_at);
      -- Per-order skip list — admin-managed via the "Skip these states"
      -- panel. The poller short-circuits on any state in this array so an
      -- order can be excluded from any subset of pipeline emails (typical
      -- use: skip collected + delivered for an order we know went badly).
      ALTER TABLE order_email_log
        ADD COLUMN IF NOT EXISTS excluded_states JSONB NOT NULL DEFAULT '[]'::jsonb;
      -- Mirror of emails_sent but for dry-run mode. While dry-run is on we
      -- deliberately don't touch emails_sent (so flipping live starts with
      -- a clean slate), but without dry_run_states the poller would re-log
      -- the same "would-send" decision every 5 minutes for as long as the
      -- order is in the updatedOn window. Resetting this column safely
      -- re-runs dry-run testing.
      ALTER TABLE order_email_log
        ADD COLUMN IF NOT EXISTS dry_run_states JSONB NOT NULL DEFAULT '[]'::jsonb;

      CREATE TABLE IF NOT EXISTS order_pipeline_templates (
        state TEXT PRIMARY KEY,
        subject TEXT NOT NULL,
        body_html TEXT NOT NULL,
        enabled BOOLEAN NOT NULL DEFAULT TRUE,
        updated_by TEXT,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );

      -- sender_email is per-template so states that invite replies (e.g.
      -- the back-order delay email, where a customer may want to ask for
      -- a substitute or cancel) come from a monitored inbox, while the
      -- informational states come from an unmonitored ordertracking@
      -- address. Editable in the admin panel — these are only defaults.
      ALTER TABLE order_pipeline_templates
        ADD COLUMN IF NOT EXISTS sender_email TEXT NOT NULL
        DEFAULT 'ordertracking@tuffshop.co.uk';

      -- Per-event activity log for the poller. Server stdout would clog
      -- under 5-10k orders/day; querying this table from the admin panel
      -- gives operators a paginated, filterable view of every decision
      -- the poller made (dry_run / sent / skipped / error).
      CREATE TABLE IF NOT EXISTS order_pipeline_send_log (
        id BIGSERIAL PRIMARY KEY,
        order_id BIGINT NOT NULL,
        state TEXT NOT NULL,
        status TEXT NOT NULL,
        recipient TEXT,
        sender TEXT,
        subject TEXT,
        error_message TEXT,
        bp_status_name TEXT,
        prev_state TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
      CREATE INDEX IF NOT EXISTS idx_op_send_log_created_at
        ON order_pipeline_send_log(created_at DESC);
      CREATE INDEX IF NOT EXISTS idx_op_send_log_order_id
        ON order_pipeline_send_log(order_id);
      CREATE INDEX IF NOT EXISTS idx_op_send_log_status
        ON order_pipeline_send_log(status);

      -- Singleton holding the timestamp of the last successful poll.
      -- The poller uses this for the adaptive window — on next run it
      -- scans NOW() - max(15min, gap-since-last-poll), capped at 7 days
      -- so the first ever poll doesn't try to backfill years of orders.
      CREATE TABLE IF NOT EXISTS order_pipeline_poll_state (
        id INT PRIMARY KEY DEFAULT 1,
        last_polled_at TIMESTAMPTZ,
        last_poll_count INT,
        last_poll_duration_ms INT,
        last_poll_error TEXT,
        CHECK (id = 1)
      );
      INSERT INTO order_pipeline_poll_state (id) VALUES (1) ON CONFLICT DO NOTHING;
    `);

    // First-deploy backfill for the back-order template — only flips the
    // sender if the row is still on the column default (i.e. nobody has
    // edited via the admin panel yet). Safe to run on every boot.
    await pool.query(`
      UPDATE order_pipeline_templates
      SET sender_email = 'sales@tuffshop.co.uk', updated_at = NOW()
      WHERE state = 'back_order' AND sender_email = 'ordertracking@tuffshop.co.uk'
    `);

    // Seed placeholder templates on first boot. Uses ON CONFLICT DO NOTHING
    // so existing rows are never overwritten — once the user edits a
    // template in the admin panel, redeploys leave their version alone.
    //
    // Variables locked for v1 (admin panel must document these for users):
    //   {{customerName}}        — full name
    //   {{customerFirstName}}   — first name only (for greetings)
    //   {{orderNumber}}         — BP order ref / PO number
    //   {{orderId}}             — numeric BP id (for support reference)
    //   {{orderDate}}           — placed-on date, formatted DD MMM YYYY
    //   {{collectionAddress}}   — for ready-for-collection emails
    //   {{trackingNumber}}      — for shipped emails
    //   {{carrierName}}         — for shipped emails (FedEx / Royal Mail / DPD)
    //   {{trackingUrl}}         — carrier tracking page link
    //   {{reviewUrl}}           — for collected / delivered review emails
    //   {{shopName}}            — constant: Tuff Workwear
    //   {{supportEmail}}        — constant: sales@tuffshop.co.uk
    // Reusable footer fragments so the "monitored vs unmonitored sender"
    // language stays consistent across templates without copy-pasting.
    const noReplyFooter =
      "<p style=\"color:#888;font-size:12px;margin-top:24px;\">" +
      "This email comes from an unmonitored address — please don't reply. " +
      "If you need help, email <a href=\"mailto:{{supportEmail}}\">{{supportEmail}}</a>." +
      "</p>";
    const replyOkFooter =
      "<p style=\"color:#888;font-size:12px;margin-top:24px;\">" +
      "You can reply to this email and we'll get back to you, or email " +
      "<a href=\"mailto:{{supportEmail}}\">{{supportEmail}}</a>." +
      "</p>";

    // Every template ends with {{signature}} — the renderer expands it to
    // the shared branded HTML signature (logo, socials, legal disclaimer).
    // Same block proof-chase emails use, so customers see consistent
    // branding across every Tuff Workwear email.
    const seeds = [
      // [state, sender_email, subject, body_html]
      ['stock_ordered', 'ordertracking@tuffshop.co.uk',
        "We've ordered the stock for your order {{orderNumber}}",
        "<p>Hi {{customerFirstName}},</p>" +
        "<p>Just a quick update — we've placed the order with our supplier for the items on your order <strong>{{orderNumber}}</strong>. " +
        "As soon as they arrive with us we'll start preparing your order and email you again.</p>" +
        "<p>Thanks,<br/>{{shopName}}</p>" + noReplyFooter + "{{signature}}"],
      ['in_production', 'ordertracking@tuffshop.co.uk',
        "Your order {{orderNumber}} is being prepared",
        "<p>Hi {{customerFirstName}},</p>" +
        "<p>Good news — we've started work on your order <strong>{{orderNumber}}</strong>. " +
        "We'll let you know as soon as it's ready.</p>" +
        "<p>Thanks,<br/>{{shopName}}</p>" + noReplyFooter + "{{signature}}"],
      ['back_order', 'sales@tuffshop.co.uk',
        "There's a delay with your order {{orderNumber}}",
        "<p>Hi {{customerFirstName}},</p>" +
        "<p>We wanted to let you know about a delay with your order <strong>{{orderNumber}}</strong> — our supplier has the stock on back order. " +
        "We'll keep you updated and let you know as soon as it lands with us.</p>" +
        "<p>If you'd rather not wait, just reply to this email and we'll sort it for you.</p>" +
        "<p>Thanks for your patience,<br/>{{shopName}}</p>" + replyOkFooter + "{{signature}}"],
      ['ready_for_collection', 'ordertracking@tuffshop.co.uk',
        "Your order {{orderNumber}} is ready to collect",
        "<p>Hi {{customerFirstName}},</p>" +
        "<p>Your order <strong>{{orderNumber}}</strong> is all ready for you to collect from:</p>" +
        "<p>{{collectionAddress}}</p>" +
        "<p>We're open Monday–Friday 9–5. See you soon!</p>" +
        "<p>Thanks,<br/>{{shopName}}</p>" + noReplyFooter + "{{signature}}"],
      ['shipped', 'ordertracking@tuffshop.co.uk',
        "Your order {{orderNumber}} is on its way",
        "<p>Hi {{customerFirstName}},</p>" +
        "<p>Your order <strong>{{orderNumber}}</strong> has been shipped with {{carrierName}}.</p>" +
        "<p>Tracking number: <strong>{{trackingNumber}}</strong></p>" +
        "{{trackingButton}}" +
        "<p>Thanks,<br/>{{shopName}}</p>" + noReplyFooter + "{{signature}}"],
      ['collected', 'ordertracking@tuffshop.co.uk',
        "Thanks for picking up your order, {{customerFirstName}}",
        "<p>Hi {{customerFirstName}},</p>" +
        "<p>Just wanted to say thanks for collecting your order <strong>{{orderNumber}}</strong>. " +
        "If you have a moment, we'd hugely appreciate a quick review:</p>" +
        "<p><a href=\"{{reviewUrl}}\">Leave a review</a></p>" +
        "<p>Thanks,<br/>{{shopName}}</p>" + noReplyFooter + "{{signature}}"],
      ['delivered', 'ordertracking@tuffshop.co.uk',
        "How was your order, {{customerFirstName}}?",
        "<p>Hi {{customerFirstName}},</p>" +
        "<p>We hope your order <strong>{{orderNumber}}</strong> arrived safely and you're happy with it. " +
        "If you have a moment, we'd really appreciate a quick review:</p>" +
        "<p><a href=\"{{reviewUrl}}\">Leave a review</a></p>" +
        "<p>Thanks,<br/>{{shopName}}</p>" + noReplyFooter + "{{signature}}"],
    ];

    for (const [state, sender, subject, body] of seeds) {
      await pool.query(
        `INSERT INTO order_pipeline_templates (state, subject, body_html, sender_email, enabled, updated_by)
         VALUES ($1, $2, $3, $4, TRUE, 'system-seed')
         ON CONFLICT (state) DO NOTHING`,
        [state, subject, body, sender]
      );
    }

    // Refresh never-edited templates so wording improvements (e.g. the
    // monitored-vs-unmonitored sender footers) propagate to existing
    // deploys. We only touch rows still tagged `updated_by = 'system-seed'`
    // — once anyone saves via the admin panel, updated_by changes and we
    // leave their version alone.
    for (const [state, sender, subject, body] of seeds) {
      await pool.query(
        `UPDATE order_pipeline_templates
         SET subject = $1, body_html = $2, sender_email = $3, updated_at = NOW()
         WHERE state = $4 AND updated_by = 'system-seed'`,
        [subject, body, sender, state]
      );
    }

    // The "Stock Ordered" email caused more confusion than it solved
    // ("oh, you don't have it yet?" panic from customers who'd expected
    // it to ship). Disabled by default; an admin can re-enable via the
    // panel if they want it back. Only touches rows still tagged
    // updated_by='system-seed' AND currently enabled — won't override an
    // admin who has explicitly switched it back on.
    await pool.query(`
      UPDATE order_pipeline_templates
      SET enabled = FALSE, updated_at = NOW()
      WHERE state = 'stock_ordered'
        AND updated_by = 'system-seed'
        AND enabled = TRUE
    `);

    console.log('✅ order_email_log + order_pipeline_templates initialized');
  } catch (err) {
    console.error('❌ Error initializing order pipeline tables:', err.message);
  }
}

// whatsapp_messages — every inbound/outbound WhatsApp message for the
// proof number, plus delivery status. Conversations are derived by
// grouping on peer_number (the customer's E.164-without-plus number).
// raw keeps the full Graph webhook payload for debugging / future media.
async function initializeWhatsAppTables() {
  if (!useDatabase) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS whatsapp_messages (
        id BIGSERIAL PRIMARY KEY,
        wa_message_id TEXT,
        direction TEXT NOT NULL,            -- 'in' | 'out'
        peer_number TEXT NOT NULL,          -- the customer's number
        body TEXT,
        msg_type TEXT NOT NULL DEFAULT 'text',
        status TEXT,                        -- sent|delivered|read|failed (out)
        order_number TEXT,
        read_at TIMESTAMPTZ,                -- when staff read an inbound msg
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        raw JSONB
      );
      CREATE INDEX IF NOT EXISTS idx_wa_messages_peer
        ON whatsapp_messages(peer_number, created_at);
      CREATE INDEX IF NOT EXISTS idx_wa_messages_wamid
        ON whatsapp_messages(wa_message_id);
      -- Dismissing a conversation stamps every current row for that peer.
      -- A new inbound message (dismissed_at NULL) makes it resurface.
      ALTER TABLE whatsapp_messages
        ADD COLUMN IF NOT EXISTS dismissed_at TIMESTAMPTZ;
      -- Graph media id for image/document/video/audio/sticker messages, so the
      -- chat can fetch the media on demand via the proxy (no media stored).
      ALTER TABLE whatsapp_messages
        ADD COLUMN IF NOT EXISTS media_id TEXT;
      -- Which staff member sent an outbound message (operator identity from the
      -- app's ?user= param). Null for automated sends (auto-reply, cross-sell).
      ALTER TABLE whatsapp_messages
        ADD COLUMN IF NOT EXISTS sent_by TEXT;
      -- Which of OUR numbers the message belongs to: 'proof' (the original
      -- proofing number) or 'sales' (WHATSAPP_SALES_PHONE_NUMBER_ID). Both
      -- numbers live in one WhatsApp Business Account, so Meta delivers every
      -- inbound message for both to the same webhook; the channel is how the
      -- two inboxes are kept apart. Rows from before the column existed were
      -- all proof traffic, hence the default.
      ALTER TABLE whatsapp_messages
        ADD COLUMN IF NOT EXISTS channel TEXT NOT NULL DEFAULT 'proof';
      CREATE INDEX IF NOT EXISTS idx_wa_messages_channel_peer
        ON whatsapp_messages(channel, peer_number, created_at);
    `);
    // Back-fill media_id for media rows received before the column existed —
    // the id was always kept in the raw webhook payload. Idempotent (only
    // touches rows still missing it). Media older than ~30d may have expired
    // on Meta's side, but the id costs nothing to store and recent ones load.
    await pool.query(`
      UPDATE whatsapp_messages
         SET media_id = COALESCE(
               raw->'message'->'image'->>'id',
               raw->'message'->'document'->>'id',
               raw->'message'->'video'->>'id',
               raw->'message'->'audio'->>'id',
               raw->'message'->'sticker'->>'id')
       WHERE media_id IS NULL
         AND msg_type IN ('image','document','video','audio','sticker')
         AND raw IS NOT NULL
    `);
    console.log('✅ whatsapp_messages initialized');
  } catch (err) {
    console.error('❌ Error initializing whatsapp_messages table:', err.message);
  }
}

// bp_order_attachments — supplementary files (scanned thread-colour sheet,
// embroidery digitised file) staged client-side at mockup creation and
// pushed to the Brightpearl order along with the signed PDF when the
// operator clicks "Attach to BP". Rows are deleted after a successful
// upload to BP — this table is temporary staging, not an archive.
async function initializeBpOrderAttachments() {
  if (!useDatabase) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS bp_order_attachments (
        id SERIAL PRIMARY KEY,
        bp_order_id VARCHAR(50) NOT NULL,
        kind VARCHAR(50) NOT NULL,           -- 'scanned_sheet' | 'embroidery_file'
        filename VARCHAR(255) NOT NULL,
        mime_type VARCHAR(100),
        data BYTEA NOT NULL,
        uploaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
      CREATE INDEX IF NOT EXISTS idx_bp_order_attachments_order
        ON bp_order_attachments(bp_order_id);
      -- Old single-row-per-kind constraint replaced with filename-aware
      -- dedup so orders can stage multiple emb files (different positions,
      -- per-employee personalised names, etc.). scanned_sheet is still
      -- enforced as single via the POST handler (DELETE-before-INSERT).
      DROP INDEX IF EXISTS uniq_bp_order_attachments_kind;
      CREATE UNIQUE INDEX IF NOT EXISTS uniq_bp_order_attachments_kind_file
        ON bp_order_attachments(bp_order_id, kind, filename);
    `);
    console.log('✅ bp_order_attachments initialized');
  } catch (err) {
    console.error('❌ Error initializing bp_order_attachments table:', err.message);
  }
}

// fitness_inc_colour_additions — operator-added catalogue colours for
// Fitness Inc products. Merged at runtime with the hardcoded
// FITNESS_INC_PRODUCTS array so admins can add colours without a code
// change. front_url/back_url are optional — null means fall back to the
// product's _default placeholder in fitnessIncProductImages.json.
async function initializeFitnessIncColourAdditions() {
  if (!useDatabase) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS fitness_inc_colour_additions (
        id SERIAL PRIMARY KEY,
        product_id VARCHAR(50) NOT NULL,
        colour_name VARCHAR(100) NOT NULL,
        front_url TEXT,
        back_url TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        created_by VARCHAR(100)
      );
      CREATE UNIQUE INDEX IF NOT EXISTS uniq_fitness_inc_colour_addition
        ON fitness_inc_colour_additions(product_id, colour_name);

      -- Whole operator-added products (added via the admin UI, no code change).
      -- Merged with the hardcoded catalogue at runtime. images is a JSON map
      -- { "<colour>": { "front": url, "back": url } }.
      CREATE TABLE IF NOT EXISTS fitness_inc_product_additions (
        id SERIAL PRIMARY KEY,
        product_id VARCHAR(60) NOT NULL UNIQUE,
        name TEXT NOT NULL,
        code VARCHAR(60) NOT NULL,
        colours JSONB NOT NULL DEFAULT '[]'::jsonb,
        positions JSONB NOT NULL DEFAULT '[]'::jsonb,
        one_size BOOLEAN NOT NULL DEFAULT FALSE,
        images JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        created_by VARCHAR(100)
      );
    `);
    console.log('✅ fitness_inc_colour_additions initialized');
  } catch (err) {
    console.error('❌ Error initializing fitness_inc_colour_additions:', err.message);
  }
}

// promo_offer_items — the configurable set of promotional items shown
// on the proof-approval page as a time-limited up-sell. Operator-edited
// via the admin UI (no code deploy needed to add/remove items or change
// prices). promo_offer_uptake records each customer submission so we
// can track conversion + audit what was actually requested.
async function initializePromoOfferTables() {
  if (!useDatabase) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS promo_offer_items (
        id SERIAL PRIMARY KEY,
        name TEXT NOT NULL,
        image_url TEXT,
        regular_price NUMERIC(10,2) NOT NULL,
        deal_price NUMERIC(10,2) NOT NULL,
        deal_window_minutes INT NOT NULL DEFAULT 10,
        sort_order INT NOT NULL DEFAULT 0,
        enabled BOOLEAN NOT NULL DEFAULT TRUE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
      -- Added later: min qty + logo zone definition (x/y/width/height as
      -- percentages of image + rotation in degrees).
      ALTER TABLE promo_offer_items ADD COLUMN IF NOT EXISTS min_qty INT NOT NULL DEFAULT 1;
      ALTER TABLE promo_offer_items ADD COLUMN IF NOT EXISTS logo_zone JSONB;
      -- Which logo variant this item should render: 'dark' for mugs/pens
      -- /coasters (need a dark logo to be visible on light items), 'light'
      -- for notepads, 'auto' (default) falls back to the primary logo.
      ALTER TABLE promo_offer_items ADD COLUMN IF NOT EXISTS logo_variant VARCHAR(10) NOT NULL DEFAULT 'auto';
      -- Brightpearl SKU — if set, the item is auto-added as an order row
      -- to the customer's BP order on successful up-sell submit.
      ALTER TABLE promo_offer_items ADD COLUMN IF NOT EXISTS bp_sku VARCHAR(100);
      CREATE TABLE IF NOT EXISTS promo_offer_uptake (
        id SERIAL PRIMARY KEY,
        approval_session_id UUID REFERENCES approval_sessions(id) ON DELETE SET NULL,
        order_number VARCHAR(50),
        customer_name VARCHAR(255),
        items JSONB NOT NULL,
        submitted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        customer_ip TEXT
      );
      CREATE INDEX IF NOT EXISTS idx_promo_offer_uptake_session
        ON promo_offer_uptake(approval_session_id);
    `);
    console.log('✅ promo_offer tables initialized');
  } catch (err) {
    console.error('❌ Error initializing promo_offer tables:', err.message);
  }
}

// WhatsApp post-approval cross-sell. crosssell_rules maps what a customer
// ordered (by product code / prefix / brand) to a matching companion item;
// crosssell_sends logs each message so the inbound "Yes, add it" reply can be
// matched back to the offer and auto-added to the BP order.
async function initializeCrossSellTables() {
  if (!useDatabase) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS crosssell_rules (
        id SERIAL PRIMARY KEY,
        source_match_type VARCHAR(20) NOT NULL DEFAULT 'code_prefix',
        source_match_value TEXT,
        ordered_label TEXT,
        companion_sku VARCHAR(100),
        companion_name TEXT NOT NULL,
        companion_image_url TEXT,
        match_colour BOOLEAN NOT NULL DEFAULT TRUE,
        logo_variant VARCHAR(10) NOT NULL DEFAULT 'auto',
        logo_zone JSONB,
        priority INT NOT NULL DEFAULT 0,
        enabled BOOLEAN NOT NULL DEFAULT TRUE,
        origin VARCHAR(10) NOT NULL DEFAULT 'manual',
        approved BOOLEAN NOT NULL DEFAULT TRUE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
      -- Brand + garment-type keyed matching (the chosen model): a rule matches
      -- an ordered line by brand + garment type and offers a companion product.
      -- companion_product_code drives the image grab (brand-specific resolver);
      -- companion_sku drives the Brightpearl add (falls back to the code).
      ALTER TABLE crosssell_rules ALTER COLUMN source_match_value DROP NOT NULL;
      ALTER TABLE crosssell_rules ALTER COLUMN companion_sku DROP NOT NULL;
      ALTER TABLE crosssell_rules ADD COLUMN IF NOT EXISTS source_brand TEXT;
      ALTER TABLE crosssell_rules ADD COLUMN IF NOT EXISTS source_garment_type TEXT;
      ALTER TABLE crosssell_rules ADD COLUMN IF NOT EXISTS companion_product_code TEXT;
      -- Optional indicative price shown as a "from £X each" badge on the mockup.
      ALTER TABLE crosssell_rules ADD COLUMN IF NOT EXISTS price_each NUMERIC(10,2);
      CREATE INDEX IF NOT EXISTS idx_crosssell_rules_brand_garment
        ON crosssell_rules(source_brand, source_garment_type);

      CREATE TABLE IF NOT EXISTS crosssell_sends (
        id SERIAL PRIMARY KEY,
        approval_session_id UUID REFERENCES approval_sessions(id) ON DELETE SET NULL,
        order_number VARCHAR(50),
        customer_phone VARCHAR(32),
        rule_id INT REFERENCES crosssell_rules(id) ON DELETE SET NULL,
        companion_sku VARCHAR(100),
        companion_name TEXT,
        mockup_url TEXT,
        wa_message_id TEXT,
        sent_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        response VARCHAR(10),
        responded_at TIMESTAMPTZ,
        bp_added BOOLEAN NOT NULL DEFAULT FALSE,
        bp_order_row_id BIGINT
      );
      CREATE INDEX IF NOT EXISTS idx_crosssell_sends_phone
        ON crosssell_sends(customer_phone, sent_at);
      -- After a YES, the customer's size/colour/qty follow-up is captured here;
      -- the sales notification is held until then so it's ONE complete email.
      ALTER TABLE crosssell_sends ADD COLUMN IF NOT EXISTS details_text TEXT;
      ALTER TABLE crosssell_sends ADD COLUMN IF NOT EXISTS details_at TIMESTAMPTZ;
      -- When the sales notification was sent (combined email, or the safety-net
      -- "said yes, no details yet" email). Stops duplicate / repeated emails.
      ALTER TABLE crosssell_sends ADD COLUMN IF NOT EXISTS notified_at TIMESTAMPTZ;
      -- Mark all pre-existing answered rows as already-notified so the new
      -- safety-net sweep can't fire for stale rows from before this flow existed.
      UPDATE crosssell_sends SET notified_at = COALESCE(responded_at, sent_at, NOW())
        WHERE notified_at IS NULL AND response IS NOT NULL
          AND responded_at < NOW() - INTERVAL '6 hours';
    `);
    console.log('✅ crosssell tables initialized');
  } catch (err) {
    console.error('❌ Error initializing crosssell tables:', err.message);
  }
}

// Promo-item production jig templates: page size (mm) + logo placement(s) per
// item, used to generate print-ready EPS. Validated specs below are the
// defaults; the admin can fine-tune. Seeded with DO NOTHING so re-deploys don't
// clobber edits; the reset-defaults endpoint re-applies these exactly.
const JIG_DEFAULTS = [
  // Notepad: A5, logo fits a 100×100mm box centred.
  { item_key: 'notepad', label: 'Notepad (A5)', page_w_mm: 148, page_h_mm: 210, vector_required: false,
    placements: [{ xmm: 24, ymm: 55, wmm: 100, hmm: 100, rotation: 0 }], grid: null },
  // Coaster: logo fits a 60×60mm box centred inside the 90mm circle.
  { item_key: 'coaster', label: 'Coaster (90mm circle)', page_w_mm: 90, page_h_mm: 90, vector_required: false,
    placements: [{ xmm: 15, ymm: 15, wmm: 60, hmm: 60, rotation: 0 }], grid: null },
  // Mug: 80×200 sheet, two 65×65 boxes rotated 90°, centred across the 80mm
  // width, 3mm from the top edge and 3mm from the bottom edge.
  { item_key: 'mug', label: 'Mug (80×200 sublimation)', page_w_mm: 80, page_h_mm: 200, vector_required: false,
    placements: [{ xmm: 7.5, ymm: 132, wmm: 65, hmm: 65, rotation: 90 }, { xmm: 7.5, ymm: 3, wmm: 65, hmm: 65, rotation: 90 }], grid: null },
  // Pen jig: 710×510 bed, 72-up. Two interleaved facings per column computed
  // from a single bottom-right anchor (validated against the real jig). VECTOR.
  { item_key: 'pen', label: 'Pen jig (72-up)', page_w_mm: 710, page_h_mm: 510, vector_required: true,
    placements: null, grid: {
      kind: 'pen', cols: 4, perColumn: 9, colGapMm: 188.918, vGapMm: 58.0207,
      boxWmm: 69.019, boxHmm: 12.085, anchorXmm: 584.85, anchorYmm: 0.733,
      leftDxMm: 37.2, leftDyMm: 28.911, rightRotation: 0, leftRotation: 180,
    } },
  // Banner: 1000×500mm, logo as large as possible centred inside a 50mm border
  // (box 900×400 → the logo fits keeping aspect). Border adjustable in the Jig
  // Templates admin. Takes a raster image OR a vector .eps.
  { item_key: 'banner', label: 'Banner (1000×500mm)', page_w_mm: 1000, page_h_mm: 500, vector_required: false,
    placements: [{ xmm: 50, ymm: 50, wmm: 900, hmm: 400, rotation: 0 }], grid: null },
];

async function upsertJigDefaults(overwrite) {
  const conflict = overwrite
    ? `ON CONFLICT (item_key) DO UPDATE SET label=EXCLUDED.label, page_w_mm=EXCLUDED.page_w_mm,
         page_h_mm=EXCLUDED.page_h_mm, placements=EXCLUDED.placements, grid=EXCLUDED.grid,
         vector_required=EXCLUDED.vector_required, updated_at=NOW()`
    : `ON CONFLICT (item_key) DO NOTHING`;
  for (const d of JIG_DEFAULTS) {
    await pool.query(
      `INSERT INTO jig_templates (item_key, label, page_w_mm, page_h_mm, placements, grid, vector_required)
       VALUES ($1,$2,$3,$4,$5,$6,$7) ${conflict}`,
      [d.item_key, d.label, d.page_w_mm, d.page_h_mm,
       d.placements ? JSON.stringify(d.placements) : null,
       d.grid ? JSON.stringify(d.grid) : null, d.vector_required]
    );
  }
}

async function initializeJigTemplates() {
  if (!useDatabase) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS jig_templates (
        id SERIAL PRIMARY KEY,
        item_key TEXT UNIQUE NOT NULL,
        label TEXT NOT NULL,
        page_w_mm NUMERIC(8,2) NOT NULL,
        page_h_mm NUMERIC(8,2) NOT NULL,
        placements JSONB,
        grid JSONB,
        vector_required BOOLEAN NOT NULL DEFAULT FALSE,
        enabled BOOLEAN NOT NULL DEFAULT TRUE,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
    `);
    await upsertJigDefaults(false);
    console.log('✅ jig_templates initialized');
  } catch (err) {
    console.error('❌ Error initializing jig_templates:', err.message);
  }
}

// Kill-switch: set ORDER_PIPELINE_ENABLED=false on Render to fully stop the
// order-pipeline poller (no boot run, no interval, manual trigger 503s).
// Even in dry-run mode the poller hits Brightpearl, so this is the way to
// stop burning BP quota while the pipeline is parked.
function isOrderPipelineEnabled() {
  return String(process.env.ORDER_PIPELINE_ENABLED ?? 'true').toLowerCase() !== 'false';
}

(async () => {
  await initializeOrderPipelineTables();
  await initializeWhatsAppTables();
  await initializeBpOrderAttachments();
  await initializeFitnessIncColourAdditions();
  await initializePromoOfferTables();
  await initializeCrossSellTables();
  await initializeJigTemplates();
  await initializePrintQueueTable();
  if (!isOrderPipelineEnabled()) {
    console.log('⏸️  Order-pipeline poller DISABLED via ORDER_PIPELINE_ENABLED=false. No polls will run.');
    return;
  }
  if (useDatabase && BRIGHTPEARL_API_TOKEN) {
    // Stagger initial run 4 min after boot so the urgent/stale/proof-chase
    // pollers settle first and we don't elbow them at the BP rate limit.
    setTimeout(() => {
      pollOrderTrackingPipeline({ label: 'boot' })
        .catch((err) => console.error('Initial order-pipeline run failed:', err.message));
    }, 4 * 60 * 1000);
    setInterval(() => {
      pollOrderTrackingPipeline()
        .catch((err) => console.error('Order-pipeline poll failed:', err.message));
    }, ORDER_PIPELINE_POLL_INTERVAL_MS);
    console.log(`✅ Order-pipeline poller scheduled (every ${ORDER_PIPELINE_POLL_INTERVAL_MS / 60000} min, first run +4min). Mode: ${isDryRun() ? 'DRY-RUN' : 'LIVE'}.`);
  }
})();

// ── Order pipeline: admin / inspect endpoints ─────────────────────
// Read-only for the admin panel + a single test-send. No poller endpoints
// here yet — that's Phase 3. None of these touch real customer emails.

// Helper: fetch a BP order detail + its notes in parallel. Returns
// { order, notes } in the shapes orderPipelineVariables.js expects.
async function fetchBpOrderForPipeline(orderId) {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    throw new Error('Brightpearl credentials not configured on this backend');
  }
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
  };

  const [orderRes, notesRes] = await Promise.all([
    fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}`, { headers }),
    fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/note`, { headers }),
  ]);

  if (!orderRes.ok) {
    const t = await orderRes.text().catch(() => '');
    throw new Error(`Failed to fetch BP order ${orderId}: ${orderRes.status} ${t.slice(0, 200)}`);
  }
  const orderJson = await orderRes.json();
  const order = (orderJson.response || [])[0];
  if (!order) throw new Error(`BP order ${orderId} not found`);

  let notes = [];
  if (notesRes.ok) {
    const notesJson = await notesRes.json().catch(() => ({ response: [] }));
    notes = notesJson.response || [];
  }
  return { order, notes };
}

// GET /api/order-pipeline/states — for the admin panel sidebar + variable
// reference card. Static data, doesn't touch the DB.
app.get('/api/order-pipeline/states', (req, res) => {
  res.json({
    states: listStates(),
    variables: VARIABLE_SCHEMA,
  });
});

// GET /api/order-pipeline/templates — return all 7 stored templates.
app.get('/api/order-pipeline/templates', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'DATABASE_URL not configured' });
  try {
    const r = await pool.query(
      `SELECT state, subject, body_html, sender_email, enabled, updated_by, updated_at
       FROM order_pipeline_templates
       ORDER BY state`
    );
    res.json({ templates: r.rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// PUT /api/order-pipeline/templates/:state — update subject / body /
// sender_email / enabled. Any field omitted from the body preserves its
// existing value so the UI can save partial edits.
app.put('/api/order-pipeline/templates/:state', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'DATABASE_URL not configured' });
  const { state } = req.params;
  const { subject, body_html, sender_email, enabled, updatedBy } = req.body || {};
  if (typeof subject !== 'string' || typeof body_html !== 'string') {
    return res.status(400).json({ error: 'subject and body_html are required strings' });
  }
  if (sender_email !== undefined && sender_email !== null) {
    if (typeof sender_email !== 'string' || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(sender_email)) {
      return res.status(400).json({ error: 'sender_email must be a valid email address' });
    }
  }
  const known = listStates().some((s) => s.id === state);
  if (!known) return res.status(400).json({ error: `unknown state '${state}'` });
  try {
    const r = await pool.query(
      `UPDATE order_pipeline_templates
       SET subject = $1,
           body_html = $2,
           sender_email = COALESCE($3, sender_email),
           enabled = COALESCE($4, enabled),
           updated_by = $5,
           updated_at = NOW()
       WHERE state = $6
       RETURNING state, subject, body_html, sender_email, enabled, updated_by, updated_at`,
      [
        subject,
        body_html,
        typeof sender_email === 'string' ? sender_email : null,
        typeof enabled === 'boolean' ? enabled : null,
        updatedBy || null,
        state,
      ]
    );
    if (r.rowCount === 0) return res.status(404).json({ error: `template '${state}' not seeded` });
    res.json({ template: r.rows[0] });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// GET /api/order-pipeline/preview?orderId=X&state=Y — renders the stored
// template against a real BP order. Returns rendered subject/body + the
// resolved variables (for the side panel) + diagnostics (missing/unknown
// placeholders so the admin can spot typos before saving).
app.get('/api/order-pipeline/preview', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'DATABASE_URL not configured' });
  const { orderId, state } = req.query;
  if (!orderId || !state) {
    return res.status(400).json({ error: 'orderId and state query params required' });
  }
  try {
    const tplRes = await pool.query(
      'SELECT state, subject, body_html, sender_email, enabled FROM order_pipeline_templates WHERE state = $1',
      [state]
    );
    if (tplRes.rowCount === 0) {
      return res.status(404).json({ error: `template for state '${state}' not found` });
    }
    const template = tplRes.rows[0];
    const { order, notes } = await fetchBpOrderForPipeline(orderId);
    const variables = deriveVariables(order, { notes });
    const rendered = renderTemplate(template, variables);
    res.json({
      state: template.state,
      enabled: template.enabled,
      sender_email: template.sender_email,
      subject: rendered.subject,
      body_html: rendered.body_html,
      variables,
      diagnostics: rendered.diagnostics,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// POST /api/order-pipeline/test-send — same as preview, but actually emails
// the result to the requester (NOT the customer). Subject is prefixed with
// [TEST] and a yellow info banner is injected at the top of the body so
// recipients are never confused about whether it's the real thing.
app.post('/api/order-pipeline/test-send', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'DATABASE_URL not configured' });
  const { state, orderId, recipientEmail, requestedBy } = req.body || {};
  if (!state || !orderId || !recipientEmail) {
    return res.status(400).json({ error: 'state, orderId and recipientEmail required' });
  }
  if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(recipientEmail)) {
    return res.status(400).json({ error: 'recipientEmail looks invalid' });
  }
  try {
    const tplRes = await pool.query(
      'SELECT state, subject, body_html, sender_email FROM order_pipeline_templates WHERE state = $1',
      [state]
    );
    if (tplRes.rowCount === 0) {
      return res.status(404).json({ error: `template for state '${state}' not found` });
    }
    const template = tplRes.rows[0];
    const { order, notes } = await fetchBpOrderForPipeline(orderId);
    const variables = deriveVariables(order, { notes });
    const rendered = renderTemplate(template, variables);

    if (!process.env.SMTP_PASS) {
      return res.status(503).json({ error: 'SMTP_PASS not configured on backend' });
    }
    const sender = template.sender_email || 'ordertracking@tuffshop.co.uk';
    const transporter = nodemailer.createTransport({
      host: process.env.SMTP_SERVER || 'mail-eu.smtp2go.com',
      port: parseInt(process.env.SMTP_PORT || '2525', 10),
      secure: false,
      auth: {
        user: process.env.SMTP_USERNAME || 'tuffshop.co.uk',
        pass: process.env.SMTP_PASS,
      },
    });
    const testBanner = `<div style="background:#fff8d6;border:1px solid #f0c419;padding:10px 14px;margin:0 0 16px;font-family:Arial,sans-serif;font-size:12px;color:#7a5b00;">
<strong>[TEST EMAIL]</strong> Rendered for state <code>${state}</code> against BP order <strong>#${orderId}</strong>.
Sender: <code>${sender}</code>. Triggered by ${requestedBy || 'unknown'}. The customer would have received the content below.
</div>`;
    await transporter.sendMail({
      from: `${variables.shopName} <${sender}>`,
      to: recipientEmail,
      subject: `[TEST] ${rendered.subject}`,
      html: testBanner + rendered.body_html,
    });
    res.json({
      sent: true,
      sender,
      recipient: recipientEmail,
      subject: rendered.subject,
      diagnostics: rendered.diagnostics,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// GET /api/order-pipeline/inspect/:orderId — what (if anything) we've
// emailed for this order. Drives the "is this customer up to date?"
// section of the admin panel.
app.get('/api/order-pipeline/inspect/:orderId', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'DATABASE_URL not configured' });
  try {
    const r = await pool.query(
      `SELECT order_id, last_customer_state, emails_sent, excluded_states,
              dry_run_states, last_checked_at
       FROM order_email_log
       WHERE order_id = $1`,
      [req.params.orderId]
    );
    if (r.rowCount === 0) {
      return res.json({ orderId: req.params.orderId, found: false, log: null });
    }
    res.json({ orderId: req.params.orderId, found: true, log: r.rows[0] });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// POST /api/order-pipeline/reset-dry-run
// Body: { orderId? }  (omit for all orders)
// Clears dry_run_states so the dry-run loop will re-log decisions next
// poll. Useful after editing a template — lets you see fresh "would
// send" entries with the new copy. Doesn't touch emails_sent or
// excluded_states, so live-mode behaviour is unaffected.
app.post('/api/order-pipeline/reset-dry-run', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'DATABASE_URL not configured' });
  const { orderId } = req.body || {};
  try {
    const q = orderId
      ? await pool.query(
          `UPDATE order_email_log SET dry_run_states = '[]'::jsonb WHERE order_id = $1`,
          [Number(orderId)]
        )
      : await pool.query(
          `UPDATE order_email_log SET dry_run_states = '[]'::jsonb WHERE dry_run_states <> '[]'::jsonb`
        );
    res.json({ ok: true, rowsAffected: q.rowCount, scope: orderId ? `order ${orderId}` : 'all orders' });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// POST /api/order-pipeline/exclude-state
// Body: { orderId, state, action: 'add' | 'remove', by? }
// Manages the per-order skip list. Idempotent — adding a state that's
// already excluded does nothing; removing a state that isn't excluded
// does nothing.
app.post('/api/order-pipeline/exclude-state', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'DATABASE_URL not configured' });
  const { orderId, state, action, by } = req.body || {};
  if (!orderId || !state || !['add', 'remove'].includes(action)) {
    return res.status(400).json({ error: 'orderId, state and action ("add"|"remove") required' });
  }
  if (!listStates().some((s) => s.id === state)) {
    return res.status(400).json({ error: `unknown state '${state}'` });
  }
  try {
    if (action === 'add') {
      // Ensure the row exists first, then add the state to the JSONB array
      // if it isn't already in there. The CASE NOT-IN guard makes the
      // operation idempotent.
      await pool.query(
        `INSERT INTO order_email_log (order_id, excluded_states, last_checked_at)
         VALUES ($1, $2::jsonb, NOW())
         ON CONFLICT (order_id) DO UPDATE SET
           excluded_states = CASE
             WHEN order_email_log.excluded_states @> $2::jsonb
               THEN order_email_log.excluded_states
             ELSE order_email_log.excluded_states || $2::jsonb
           END,
           last_checked_at = NOW()`,
        [Number(orderId), JSON.stringify([state])]
      );
    } else {
      // Remove via jsonb_array_elements + filter
      await pool.query(
        `UPDATE order_email_log
         SET excluded_states = COALESCE(
           (SELECT jsonb_agg(elem) FROM jsonb_array_elements(excluded_states) elem WHERE elem <> $2::jsonb),
           '[]'::jsonb
         ),
         last_checked_at = NOW()
         WHERE order_id = $1`,
        [Number(orderId), JSON.stringify(state)]
      );
    }
    await writeActivityLog({
      orderId: Number(orderId), state, status: 'skipped',
      errorMessage: `manual ${action === 'add' ? 'EXCLUDE' : 'INCLUDE'} from skip list by ${by || 'admin'}`,
    });
    const r = await pool.query(
      `SELECT excluded_states FROM order_email_log WHERE order_id = $1`,
      [Number(orderId)]
    );
    res.json({ ok: true, excluded_states: r.rows[0]?.excluded_states || [] });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ── Order tracking pipeline POLLER ────────────────────────────────
// Scans BP for online-channel orders that have moved status in the last
// 15 min (or the gap since our last successful poll, whichever is wider)
// and decides whether each one is due a customer email. In dry-run mode
// (default) every "would-send" is written to order_pipeline_send_log
// with status='dry_run' and no SMTP traffic is generated. Activity log
// is the source of truth for what the system would do — server stdout
// only carries a one-line summary per poll cycle.

const ORDER_PIPELINE_POLL_INTERVAL_MS = 5 * 60 * 1000;          // 5 min
const ORDER_PIPELINE_WINDOW_MIN_MS = 15 * 60 * 1000;            // 15 min
const ORDER_PIPELINE_WINDOW_MAX_MS = 7 * 24 * 60 * 60 * 1000;   // 7 days cap
const ORDER_PIPELINE_BP_SPACING_MS = 250;                       // per-order pause
const ORDER_PIPELINE_DEPARTMENT_ID = parseInt(process.env.ORDER_PIPELINE_DEPARTMENT_ID || '17', 10);
// Default-on dry-run — must set ORDER_PIPELINE_DRY_RUN=false to flip live.
function isDryRun() {
  const v = String(process.env.ORDER_PIPELINE_DRY_RUN ?? 'true').toLowerCase();
  return v !== 'false' && v !== '0' && v !== 'no';
}

let orderPipelinePollInFlight = false;

async function writeActivityLog(entry) {
  if (!useDatabase) return;
  try {
    await pool.query(
      `INSERT INTO order_pipeline_send_log
       (order_id, state, status, recipient, sender, subject, error_message, bp_status_name, prev_state, created_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())`,
      [
        Number(entry.orderId) || 0,
        entry.state || '',
        entry.status,
        entry.recipient || null,
        entry.sender || null,
        entry.subject || null,
        entry.errorMessage || null,
        entry.bpStatusName || null,
        entry.prevState || null,
      ]
    );
  } catch (err) {
    console.error('[order-pipeline] failed to write activity log:', err.message);
  }
}

async function fetchOrderNotesSafe(orderId) {
  try {
    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
      ? 'https://euw1.brightpearlconnect.com'
      : 'https://use1.brightpearlconnect.com';
    const r = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}/note`, {
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
      },
    });
    if (!r.ok) return [];
    const data = await r.json().catch(() => ({ response: [] }));
    return data.response || [];
  } catch {
    return [];
  }
}

// Decide + log what should happen for a single BP order detail. Mutates
// order_email_log (last_customer_state + last_checked_at). Only writes
// emails_sent in real-send mode — leaving it empty during dry-run keeps
// the de-dup guard a clean slate for when the switch flips live.
async function processOrderForPipeline(order) {
  const orderId = order?.id;
  if (!orderId) return { decision: 'no-id' };
  const bpStatusName = order.orderStatus?.name || '';

  const logRes = await pool.query(
    `SELECT last_customer_state, emails_sent, excluded_states, dry_run_states
     FROM order_email_log WHERE order_id = $1`,
    [orderId]
  );
  const prevLog = logRes.rows[0];
  const prevState = prevLog?.last_customer_state || null;
  const emailsSent = Array.isArray(prevLog?.emails_sent) ? prevLog.emails_sent : [];
  const excludedStates = Array.isArray(prevLog?.excluded_states) ? prevLog.excluded_states : [];
  const dryRunStates = Array.isArray(prevLog?.dry_run_states) ? prevLog.dry_run_states : [];

  const currentState = customerStateForBpStatus(bpStatusName, prevState);

  // Touch last_checked_at regardless of outcome so the inspect view shows
  // we've seen this order recently.
  const touchSql = (state) => state
    ? `INSERT INTO order_email_log (order_id, last_customer_state, last_checked_at)
       VALUES ($1, $2, NOW())
       ON CONFLICT (order_id) DO UPDATE SET
         last_customer_state = EXCLUDED.last_customer_state,
         last_checked_at = NOW()`
    : `INSERT INTO order_email_log (order_id, last_checked_at)
       VALUES ($1, NOW())
       ON CONFLICT (order_id) DO UPDATE SET last_checked_at = NOW()`;

  if (!currentState) {
    // Status doesn't trigger any email (internal / proof flow / pick-stage).
    await pool.query(touchSql(null), [orderId]);
    return { decision: 'no-state', bpStatusName };
  }

  if (emailsSent.some((e) => e && e.state === currentState)) {
    // Already emailed this state for this order — guard against re-fires.
    await pool.query(touchSql(currentState), [orderId, currentState]);
    return { decision: 'already-emailed', state: currentState };
  }

  // Look up the template for this state
  const tplRes = await pool.query(
    `SELECT subject, body_html, sender_email, enabled FROM order_pipeline_templates WHERE state = $1`,
    [currentState]
  );
  const template = tplRes.rows[0];
  if (!template) {
    await pool.query(touchSql(currentState), [orderId, currentState]);
    await writeActivityLog({
      orderId, state: currentState, status: 'error',
      errorMessage: `no template seeded for state '${currentState}'`,
      bpStatusName, prevState,
    });
    return { decision: 'no-template' };
  }
  if (!template.enabled) {
    await pool.query(touchSql(currentState), [orderId, currentState]);
    await writeActivityLog({
      orderId, state: currentState, status: 'skipped',
      errorMessage: 'template disabled in admin panel',
      bpStatusName, prevState,
      sender: template.sender_email,
    });
    return { decision: 'template-disabled' };
  }

  // Per-order skip list — populated via the admin panel for orders we know
  // shouldn't receive a particular email (e.g. a botched experience that
  // we don't want to ask for a review on).
  if (excludedStates.includes(currentState)) {
    await pool.query(touchSql(currentState), [orderId, currentState]);
    await writeActivityLog({
      orderId, state: currentState, status: 'skipped',
      errorMessage: 'state in per-order skip list (excluded_states)',
      bpStatusName, prevState,
      sender: template.sender_email,
    });
    return { decision: 'excluded' };
  }

  // Review-request gating — only for the collected / delivered states.
  // Plain orders need to be out the door same or next working day; logo
  // orders get 14 calendar days. Anything slower than that, skip the
  // review email — a bad review from a frustrated customer costs more
  // than the missed opportunity.
  if (currentState === 'collected' || currentState === 'delivered') {
    const eligibility = checkReviewEligibility(order, order.updatedOn || new Date().toISOString());
    if (!eligibility.eligible) {
      await pool.query(touchSql(currentState), [orderId, currentState]);
      await writeActivityLog({
        orderId, state: currentState, status: 'skipped',
        errorMessage: `review skipped — ${eligibility.reason}`,
        bpStatusName, prevState,
        sender: template.sender_email,
      });
      return { decision: 'review-ineligible', reason: eligibility.reason };
    }
  }

  // Build the variables (notes only needed for shipped emails but cheap to
  // always fetch and it keeps the dry-run preview accurate).
  const notes = await fetchOrderNotesSafe(orderId);
  const variables = deriveVariables(order, { notes });
  const rendered = renderTemplate(
    { subject: template.subject, body_html: template.body_html },
    variables
  );
  const recipient = order.parties?.customer?.email || '';
  const sender = template.sender_email;

  if (!recipient) {
    await pool.query(touchSql(currentState), [orderId, currentState]);
    await writeActivityLog({
      orderId, state: currentState, status: 'skipped',
      errorMessage: 'no customer email on order',
      bpStatusName, prevState,
      sender, subject: rendered.subject,
    });
    return { decision: 'no-email' };
  }

  if (isDryRun()) {
    // If we've already logged a dry-run decision for this (order, state)
    // pair, don't re-log it on subsequent polls. Updates last_checked_at
    // so the inspect view still shows we've seen it.
    if (dryRunStates.includes(currentState)) {
      await pool.query(touchSql(currentState), [orderId, currentState]);
      return { decision: 'dry_run_already_logged', state: currentState };
    }
    // First time we've decided this combo. Update last_customer_state so
    // the Invoiced/Completed disambiguation keeps working, and append the
    // state to dry_run_states so we don't re-log next poll. emails_sent
    // stays untouched — flipping out of dry-run starts with a clean slate.
    await pool.query(
      `INSERT INTO order_email_log (order_id, last_customer_state, dry_run_states, last_checked_at)
       VALUES ($1, $2, $3::jsonb, NOW())
       ON CONFLICT (order_id) DO UPDATE SET
         last_customer_state = EXCLUDED.last_customer_state,
         dry_run_states = order_email_log.dry_run_states || EXCLUDED.dry_run_states,
         last_checked_at = NOW()`,
      [orderId, currentState, JSON.stringify([currentState])]
    );
    await writeActivityLog({
      orderId, state: currentState, status: 'dry_run',
      recipient, sender, subject: rendered.subject,
      bpStatusName, prevState,
    });
    return { decision: 'dry_run', state: currentState, recipient };
  }

  // Real send path — currently locked off behind ORDER_PIPELINE_DRY_RUN.
  // Will be enabled in Phase 4 after the dry-run logs have been audited.
  await writeActivityLog({
    orderId, state: currentState, status: 'error',
    errorMessage: 'real-send path not yet implemented (Phase 4)',
    recipient, sender, subject: rendered.subject,
    bpStatusName, prevState,
  });
  return { decision: 'real-send-not-implemented' };
}

async function pollOrderTrackingPipeline({ sinceMs, label = 'incremental' } = {}) {
  if (!useDatabase || !BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return;
  if (orderPipelinePollInFlight) {
    console.log(`[order-pipeline/${label}] skipped — another scan is in progress`);
    return { skipped: 'in-flight' };
  }
  if (!(await acquireBpPollLock(`order-pipeline/${label}`, { waitMs: 60 * 1000 }))) {
    return { skipped: 'bp-lock' };
  }
  orderPipelinePollInFlight = true;
  const start = Date.now();
  try {
    return await pollOrderTrackingPipelineInner({ sinceMs, label });
  } catch (err) {
    console.error(`[order-pipeline/${label}] uncaught:`, err.message);
    try {
      await pool.query(
        `UPDATE order_pipeline_poll_state SET last_poll_error = $1, last_poll_duration_ms = $2 WHERE id = 1`,
        [err.message?.slice(0, 500) || 'unknown', Date.now() - start]
      );
    } catch {}
    return { error: err.message };
  } finally {
    orderPipelinePollInFlight = false;
    releaseBpPollLock();
  }
}

async function pollOrderTrackingPipelineInner({ sinceMs, label }) {
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
  };

  // Adaptive window — if we polled successfully recently, scan the gap
  // since then (plus a 1-minute overlap for safety). Otherwise fall
  // back to the 15-min default. Capped at 7 days so a long outage
  // doesn't trigger a year-long historical scan.
  let fromMs = sinceMs;
  if (fromMs === undefined) {
    try {
      const r = await pool.query(`SELECT last_polled_at FROM order_pipeline_poll_state WHERE id = 1`);
      const last = r.rows[0]?.last_polled_at;
      if (last) {
        const gap = Date.now() - new Date(last).getTime() + 60 * 1000;
        fromMs = Date.now() - Math.min(ORDER_PIPELINE_WINDOW_MAX_MS, Math.max(ORDER_PIPELINE_WINDOW_MIN_MS, gap));
      } else {
        fromMs = Date.now() - ORDER_PIPELINE_WINDOW_MIN_MS;
      }
    } catch {
      fromMs = Date.now() - ORDER_PIPELINE_WINDOW_MIN_MS;
    }
  }
  const fromIso = new Date(fromMs).toISOString();
  const updatedFilter = encodeURIComponent(`${fromIso}/`);
  const start = Date.now();

  // Paginate order-search until BP returns an empty page. Filter by
  // departmentId so we only get online-channel orders.
  const orderIds = [];
  let firstResult = 1;
  for (let page = 0; page < 100; page++) {
    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?orderTypeId=1&departmentId=${ORDER_PIPELINE_DEPARTMENT_ID}&updatedOn=${updatedFilter}&pageSize=500&firstResult=${firstResult}`;
    const r = await fetch(url, { method: 'GET', headers });
    if (!r.ok) {
      if (r.status === 503 || r.status === 429) tripBpCircuitBreaker(120);
      throw new Error(`order-search ${r.status}`);
    }
    const data = await r.json();
    const rows = data.response?.results || [];
    if (rows.length === 0) break;
    const ids = Array.isArray(rows[0]) ? rows.map((row) => row[0]) : rows;
    orderIds.push(...ids);
    firstResult += rows.length;
  }

  if (orderIds.length === 0) {
    await pool.query(
      `UPDATE order_pipeline_poll_state
       SET last_polled_at = NOW(), last_poll_count = 0,
           last_poll_duration_ms = $1, last_poll_error = NULL
       WHERE id = 1`,
      [Date.now() - start]
    );
    console.log(`[order-pipeline/${label}] window from=${fromIso}, 0 orders updated`);
    return { processed: 0, errors: 0, fromIso };
  }

  // Fetch details in BP-supported batches of up to ~100 IDs.
  let processed = 0;
  let errors = 0;
  const BATCH = 100;
  for (let i = 0; i < orderIds.length; i += BATCH) {
    const range = orderIds.slice(i, i + BATCH).join(',');
    const r = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${range}`, {
      method: 'GET', headers,
    });
    if (!r.ok) {
      if (r.status === 503 || r.status === 429) tripBpCircuitBreaker(120);
      throw new Error(`order-detail batch ${r.status}`);
    }
    const data = await r.json();
    const orders = data.response || [];
    for (const order of orders) {
      try {
        await processOrderForPipeline(order);
        processed++;
      } catch (err) {
        errors++;
        await writeActivityLog({
          orderId: order?.id || 0, state: '', status: 'error',
          errorMessage: err.message,
          bpStatusName: order?.orderStatus?.name,
        });
      }
      await sleep(ORDER_PIPELINE_BP_SPACING_MS);
    }
  }

  await pool.query(
    `UPDATE order_pipeline_poll_state
     SET last_polled_at = NOW(), last_poll_count = $1,
         last_poll_duration_ms = $2, last_poll_error = NULL
     WHERE id = 1`,
    [processed, Date.now() - start]
  );
  console.log(`[order-pipeline/${label}] processed ${processed}/${orderIds.length} updated orders (${errors} errors) in ${Math.round((Date.now() - start) / 1000)}s. mode=${isDryRun() ? 'dry-run' : 'LIVE'}`);
  return { processed, errors, fromIso, total: orderIds.length };
}

// GET /api/order-pipeline/poll-status — last poll meta + dry-run flag
app.get('/api/order-pipeline/poll-status', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'DATABASE_URL not configured' });
  try {
    const r = await pool.query(`SELECT last_polled_at, last_poll_count, last_poll_duration_ms, last_poll_error FROM order_pipeline_poll_state WHERE id = 1`);
    res.json({
      ...(r.rows[0] || {}),
      dryRun: isDryRun(),
      inFlight: orderPipelinePollInFlight,
      pollIntervalMs: ORDER_PIPELINE_POLL_INTERVAL_MS,
      windowMinMs: ORDER_PIPELINE_WINDOW_MIN_MS,
      departmentId: ORDER_PIPELINE_DEPARTMENT_ID,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// GET /api/order-pipeline/activity — paginated activity log
// Skipped events are excluded from the default view (they'd dominate the
// table once the eligibility / skip-list rules are in play). Pass
// ?status=skipped explicitly to see them.
app.get('/api/order-pipeline/activity', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'DATABASE_URL not configured' });
  const limit = Math.min(parseInt(req.query.limit, 10) || 100, 500);
  const offset = Math.max(parseInt(req.query.offset, 10) || 0, 0);
  const status = req.query.status; // optional filter: dry_run / sent / skipped / error
  const orderId = req.query.orderId; // optional filter
  const conditions = [];
  const params = [];
  if (status) {
    conditions.push(`status = $${params.length + 1}`);
    params.push(status);
  } else {
    // Default view hides skipped — most of those are routine (template
    // disabled, eligibility rule fired, manual exclude) and would bury
    // the dry_run / sent / error rows the operator actually cares about.
    conditions.push(`status <> 'skipped'`);
  }
  if (orderId) { conditions.push(`order_id = $${params.length + 1}`); params.push(Number(orderId)); }
  const where = conditions.length ? `WHERE ${conditions.join(' AND ')}` : '';
  try {
    const r = await pool.query(
      `SELECT id, order_id, state, status, recipient, sender, subject,
              error_message, bp_status_name, prev_state, created_at
       FROM order_pipeline_send_log
       ${where}
       ORDER BY created_at DESC
       LIMIT ${limit} OFFSET ${offset}`,
      params
    );
    const countRes = await pool.query(
      `SELECT COUNT(*)::int AS c FROM order_pipeline_send_log ${where}`,
      params
    );
    res.json({
      events: r.rows,
      total: countRes.rows[0].c,
      limit, offset,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// POST /api/order-pipeline/poll/run — manual trigger
// Body: { windowMins?: number } — optional wider window for audit runs
app.post('/api/order-pipeline/poll/run', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'DATABASE_URL not configured' });
  if (!isOrderPipelineEnabled()) {
    return res.status(503).json({ error: 'order pipeline disabled (ORDER_PIPELINE_ENABLED=false)' });
  }
  if (orderPipelinePollInFlight) {
    return res.status(409).json({ error: 'poll already in flight' });
  }
  const windowMins = Math.min(Math.max(parseInt(req.body?.windowMins, 10) || 0, 0), 60 * 24 * 7);
  const sinceMs = windowMins > 0 ? Date.now() - windowMins * 60 * 1000 : undefined;
  // Fire and forget — return immediately, results land in the activity log
  pollOrderTrackingPipeline({ sinceMs, label: `manual-${windowMins || 'auto'}` })
    .catch((err) => console.error('Manual order-pipeline run failed:', err.message));
  res.json({ accepted: true, windowMins: windowMins || 'auto', dryRun: isDryRun() });
});

const docuSignService = new DocuSignService();

// DocuSign logging functionality
const DOCUSIGN_LOG_FILE = path.join(__dirname, 'docusign-logs.json');

// Initialize database table if using PostgreSQL
async function initializeDatabase() {
  if (!useDatabase) return;

  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS docusign_logs (
        id SERIAL PRIMARY KEY,
        timestamp TIMESTAMPTZ NOT NULL,
        envelope_id VARCHAR(255) NOT NULL,
        status VARCHAR(50),
        recipient_email VARCHAR(255),
        recipient_name VARCHAR(255),
        signature_count INTEGER,
        pdf_size_bytes BIGINT,
        user_agent TEXT,
        ip_address VARCHAR(100),
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
      CREATE INDEX IF NOT EXISTS idx_docusign_logs_timestamp ON docusign_logs(timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_docusign_logs_envelope_id ON docusign_logs(envelope_id);
    `);
    console.log('✅ DocuSign logs table initialized');
  } catch (error) {
    console.error('❌ Error initializing database:', error.message);
  }
}

// Initialize log file if it doesn't exist (for JSON fallback)
function initializeLogFile() {
  if (!fs.existsSync(DOCUSIGN_LOG_FILE)) {
    fs.writeFileSync(DOCUSIGN_LOG_FILE, JSON.stringify({ logs: [] }, null, 2));
    console.log('📝 Created DocuSign log file:', DOCUSIGN_LOG_FILE);
  }
}

// Log a DocuSign send (supports both PostgreSQL and JSON)
async function logDocuSignSend(logEntry) {
  try {
    if (useDatabase) {
      // Use PostgreSQL
      await pool.query(
        `INSERT INTO docusign_logs
         (timestamp, envelope_id, status, recipient_email, recipient_name, signature_count, pdf_size_bytes, user_agent, ip_address)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
        [
          logEntry.timestamp,
          logEntry.envelopeId,
          logEntry.status,
          logEntry.recipientEmail,
          logEntry.recipientName,
          logEntry.signatureCount,
          logEntry.pdfSizeBytes,
          logEntry.userAgent,
          logEntry.ipAddress
        ]
      );
      console.log('✅ Logged DocuSign send to database:', logEntry.envelopeId);
    } else {
      // Use JSON file
      initializeLogFile();
      const data = JSON.parse(fs.readFileSync(DOCUSIGN_LOG_FILE, 'utf-8'));
      data.logs.unshift(logEntry);

      // Keep only the last 1000 entries
      if (data.logs.length > 1000) {
        data.logs = data.logs.slice(0, 1000);
      }

      fs.writeFileSync(DOCUSIGN_LOG_FILE, JSON.stringify(data, null, 2));
      console.log('✅ Logged DocuSign send to file:', logEntry.envelopeId);
    }
  } catch (error) {
    console.error('❌ Error logging DocuSign send:', error.message);
  }
}

// Get DocuSign logs endpoint (supports both PostgreSQL and JSON)
app.get('/api/docusign-logs', async (req, res) => {
  try {
    const { startDate, endDate, limit = 50 } = req.query;

    if (useDatabase) {
      // Use PostgreSQL
      let query = 'SELECT * FROM docusign_logs WHERE 1=1';
      const params = [];
      let paramIndex = 1;

      if (startDate) {
        query += ` AND timestamp >= $${paramIndex}`;
        params.push(startDate);
        paramIndex++;
      }

      if (endDate) {
        query += ` AND timestamp <= $${paramIndex}`;
        params.push(endDate);
        paramIndex++;
      }

      query += ' ORDER BY timestamp DESC';
      query += ` LIMIT $${paramIndex}`;
      params.push(parseInt(limit));

      const result = await pool.query(query, params);
      const countResult = await pool.query('SELECT COUNT(*) FROM docusign_logs');

      // Transform database results to match frontend format
      const logs = result.rows.map(row => ({
        timestamp: row.timestamp,
        envelopeId: row.envelope_id,
        status: row.status,
        recipientEmail: row.recipient_email,
        recipientName: row.recipient_name,
        signatureCount: row.signature_count,
        pdfSizeBytes: row.pdf_size_bytes,
        userAgent: row.user_agent,
        ipAddress: row.ip_address
      }));

      res.json({
        success: true,
        total: parseInt(countResult.rows[0].count),
        returned: logs.length,
        logs: logs
      });
    } else {
      // Use JSON file
      initializeLogFile();
      const data = JSON.parse(fs.readFileSync(DOCUSIGN_LOG_FILE, 'utf-8'));
      let logs = data.logs;

      if (startDate) {
        logs = logs.filter(log => new Date(log.timestamp) >= new Date(startDate));
      }

      if (endDate) {
        logs = logs.filter(log => new Date(log.timestamp) <= new Date(endDate));
      }

      logs = logs.slice(0, parseInt(limit));

      res.json({
        success: true,
        total: data.logs.length,
        returned: logs.length,
        logs: logs
      });
    }
  } catch (error) {
    console.error('Error reading DocuSign logs:', error);
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

// Initialize database on startup
initializeDatabase();

app.get('/check-limits', (req, res) => {
  res.json({ 
    message: 'Server is configured',
    limits: '50mb'
  });
});

// Main DocuSign endpoint
app.post('/send-to-docusign', async (req, res) => {
  console.log('📥 DocuSign endpoint hit! Version: 2025-01-17-v4-CORRECT-REPO');
  console.log('  - Request body exists:', !!req.body);
  console.log('  - Request body keys:', req.body ? Object.keys(req.body) : 'NO BODY');

  try {
    // Support both logoPositions (old) and signaturePositions (new frontend)
    const { pdfBase64, recipientEmail, recipientName, signaturePositions, logoPositions } = req.body;

    console.log('📋 Received data:');
    console.log('  - recipientEmail:', recipientEmail);
    console.log('  - recipientName:', recipientName);
    console.log('  - pdfBase64 length:', pdfBase64?.length);
    console.log('  - signaturePositions:', signaturePositions);
    console.log('  - logoPositions (legacy):', logoPositions);

    if (!pdfBase64 || !recipientEmail || !recipientName) {
      return res.status(400).json({
        success: false,
        error: 'Missing required fields: pdfBase64, recipientEmail, recipientName'
      });
    }

    // Use signaturePositions if available, otherwise fall back to logoPositions
    const positions = signaturePositions || logoPositions;

    if (!positions || !Array.isArray(positions)) {
      return res.status(400).json({
        success: false,
        error: 'signaturePositions must be an array'
      });
    }

    const pdfBytes = Buffer.from(pdfBase64, 'base64');

    const formattedPositions = positions.map(pos => ({
      page: pos.page || 1,
      x: pos.x || 100,
      y: pos.y || 100
    }));
    
    const result = await docuSignService.createEnvelopeWithSignatureFields(
      pdfBytes,
      recipientEmail,
      recipientName,
      formattedPositions
    );

    // Log the DocuSign send
    const logEntry = {
      timestamp: new Date().toISOString(),
      envelopeId: result.envelopeId,
      status: result.status,
      recipientEmail,
      recipientName,
      signatureCount: formattedPositions.length,
      pdfSizeBytes: pdfBytes.length,
      userAgent: req.headers['user-agent'] || 'unknown',
      ipAddress: req.ip || req.connection.remoteAddress || 'unknown'
    };

    logDocuSignSend(logEntry);

    res.json({
      success: true,
      envelopeId: result.envelopeId,
      status: result.status
    });
  } catch (error) {
    console.error('DocuSign error:', error);
    res.status(500).json({ 
      success: false,
      error: error.message 
    });
  }
});

// Search contacts by company name
app.get("/api/brightpearl/contact-search", async (req, res) => {
  try {
    const { company } = req.query;
    if (!company) return res.status(400).json({ error: "company query param required" });

    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
      ? 'https://euw1.brightpearlconnect.com'
      : 'https://use1.brightpearlconnect.com';

    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/contact-service/contact-search?companyName=${encodeURIComponent(company)}&pageSize=50`;

    const response = await fetch(url, {
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json'
      }
    });

    const data = await response.json();
    res.json({ success: true, results: data?.response?.results || [], columns: data?.response?.metaData?.columns });
  } catch (error) {
    console.error("Contact search error:", error);
    res.status(500).json({ error: error.message });
  }
});

// Search orders by customer contact ID
app.get("/api/brightpearl/orders-by-contact/:contactId", async (req, res) => {
  try {
    const { contactId } = req.params;
    const { fromDate, toDate } = req.query;
    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
      ? 'https://euw1.brightpearlconnect.com'
      : 'https://use1.brightpearlconnect.com';

    // Build placedOn filter (Brightpearl format: "fromDate/toDate" or just "fromDate/")
    let placedOnFilter = "";
    if (fromDate || toDate) {
      placedOnFilter = `&placedOn=${fromDate || ""}/${toDate || ""}`;
    }
    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order-search?contactId=${contactId}&pageSize=200&firstResult=1${placedOnFilter}`;

    const response = await fetch(url, {
      method: 'GET',
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json'
      }
    });

    if (!response.ok) {
      return res.status(response.status).json({ error: `Brightpearl returned ${response.status}` });
    }

    const data = await response.json();
    const orderIds = data?.response?.results?.map(r => r[0]) || [];

    if (orderIds.length === 0) {
      return res.json({ success: true, orders: [] });
    }

    // Fetch order details in batches
    const batchSize = 20;
    const allOrders = [];

    for (let i = 0; i < orderIds.length; i += batchSize) {
      const batch = orderIds.slice(i, i + batchSize);
      const orderRange = batch.join(',');
      const detailsUrl = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderRange}`;

      const detailsResponse = await fetch(detailsUrl, {
        headers: {
          'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
          'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
          'Content-Type': 'application/json'
        }
      });

      if (detailsResponse.ok) {
        const detailsData = await detailsResponse.json();
        const orders = detailsData?.response || [];
        allOrders.push(...(Array.isArray(orders) ? orders : [orders]));
      }
    }

    res.json({ success: true, orders: allOrders, totalFound: orderIds.length });
  } catch (error) {
    console.error("Orders by contact error:", error);
    res.status(500).json({ error: error.message });
  }
});

// ============================================================
// Customer Mockup Configs (logo placements for customer portal)
// ============================================================

async function initMockupConfigsDB() {
  if (!pool) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS customer_mockup_configs (
        id SERIAL PRIMARY KEY,
        customer VARCHAR(50) NOT NULL,
        product_code VARCHAR(20) NOT NULL,
        colour VARCHAR(100) NOT NULL,
        position VARCHAR(50) NOT NULL,
        logo_id VARCHAR(50) NOT NULL,
        side VARCHAR(10) DEFAULT 'front',
        placement JSONB NOT NULL,
        created_at TIMESTAMP DEFAULT NOW(),
        updated_at TIMESTAMP DEFAULT NOW(),
        UNIQUE(customer, product_code, colour, position, logo_id, side)
      );
    `);
    console.log("✅ Mockup configs table ready");
  } catch (err) {
    console.error("❌ Mockup configs DB init error:", err.message);
  }
}

initMockupConfigsDB();

// Save or update a placement config
app.put("/api/mockup-configs", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const { customer, productCode, colour, position, logoId, side, placement } = req.body;
    if (!customer || !productCode || !colour || !position || !logoId || !placement) {
      return res.status(400).json({ error: "Missing required fields" });
    }

    const result = await pool.query(`
      INSERT INTO customer_mockup_configs (customer, product_code, colour, position, logo_id, side, placement)
      VALUES ($1, $2, $3, $4, $5, $6, $7)
      ON CONFLICT (customer, product_code, colour, position, logo_id, side)
      DO UPDATE SET placement = $7, updated_at = NOW()
      RETURNING id
    `, [customer, productCode, colour, position, logoId, side || 'front', JSON.stringify(placement)]);

    res.json({ success: true, id: result.rows[0].id });
  } catch (err) {
    console.error("Save mockup config error:", err);
    res.status(500).json({ error: err.message });
  }
});

// Get all configs for a customer
app.get("/api/mockup-configs/:customer", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const { customer } = req.params;
    const { productCode, colour } = req.query;

    let query = `SELECT * FROM customer_mockup_configs WHERE customer = $1`;
    const params = [customer];

    if (productCode) {
      params.push(productCode);
      query += ` AND product_code = $${params.length}`;
    }
    if (colour) {
      params.push(colour);
      query += ` AND colour = $${params.length}`;
    }

    query += ` ORDER BY product_code, colour, position`;
    const result = await pool.query(query, params);

    res.json({ success: true, configs: result.rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Delete a config
app.delete("/api/mockup-configs/:id", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    await pool.query(`DELETE FROM customer_mockup_configs WHERE id = $1`, [req.params.id]);
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// Customer Order Portal
// ============================================================

async function initCustomerOrdersDB() {
  if (!pool) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS customer_orders (
        id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        customer_name VARCHAR(255),
        contact_name VARCHAR(255),
        order_data JSONB NOT NULL,
        notes TEXT,
        status VARCHAR(20) DEFAULT 'new',
        created_at TIMESTAMP DEFAULT NOW()
      );
    `);
    console.log("✅ Customer orders table ready");
  } catch (err) {
    console.error("❌ Customer orders DB init error:", err.message);
  }
}

initCustomerOrdersDB();

app.post("/api/customer-orders", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const { customer, contactName, items, notes } = req.body;
    const result = await pool.query(
      `INSERT INTO customer_orders (customer_name, contact_name, order_data, notes)
       VALUES ($1, $2, $3, $4) RETURNING id, created_at`,
      [customer || null, contactName || null, JSON.stringify({ items: items || [] }), notes || null]
    );
    res.json({ success: true, orderId: result.rows[0].id });
  } catch (err) {
    console.error("Customer order error:", err);
    res.status(500).json({ error: err.message });
  }
});

// Send order confirmation — summary email with PDF attached
app.post("/api/customer-orders/send-confirmation", async (req, res) => {
  if (!process.env.SMTP_PASS) return res.json({ success: false, error: "SMTP not configured" });
  try {
    const { pdfBase64, customer, contactName, items, notes } = req.body;
    if (!pdfBase64) return res.status(400).json({ error: "pdfBase64 required" });

    const transporter = nodemailer.createTransport({
      host: process.env.SMTP_SERVER || "mail-eu.smtp2go.com",
      port: parseInt(process.env.SMTP_PORT || "2525"),
      secure: false,
      auth: {
        user: process.env.SMTP_USERNAME || "tuffshop.co.uk",
        pass: process.env.SMTP_PASS,
      },
    });

    const itemRows = (items || []).map((item) => {
      const sizes = (item.sizes || []).filter((s) => s.qty > 0).map((s) => `${s.qty}x ${s.size}`).join(", ");
      const logos = (item.logos || []).map((l) => `${l.position}: ${l.logo}`).join(" | ");
      let customHtml = "";
      if (item.isCustom && item.customLogos) {
        const entries = Object.entries(item.customLogos);
        const logoLines = entries.map(([pos, cl]) => {
          const cmyk = cl.tintCmyk ? `C${cl.tintCmyk.c} M${cl.tintCmyk.m} Y${cl.tintCmyk.y} K${cl.tintCmyk.k}` : null;
          const ink = cl.tintHex
            ? `<br><span style="font-size:11px">Ink: <span style="display:inline-block;width:10px;height:10px;background:${cl.tintHex};border:1px solid #ccc;vertical-align:middle"></span> <code>${cl.tintHex}</code>${cmyk ? ` &nbsp;|&nbsp; CMYK <strong>${cmyk}</strong>` : ""}</span>`
            : "";
          return `<div style="margin-top:4px"><strong>${pos}:</strong> ${cl.logoName}${ink}</div>`;
        }).join("");
        const frontImg = item.customPreviews && item.customPreviews.front
          ? `<img src="${item.customPreviews.front}" alt="front" width="100" style="width:100px;max-width:100px;height:auto;margin:4px 4px 0 0;border:1px solid #e0e0e0;border-radius:4px"/>`
          : "";
        const backImg = item.customPreviews && item.customPreviews.back
          ? `<img src="${item.customPreviews.back}" alt="back" width="100" style="width:100px;max-width:100px;height:auto;margin:4px 0 0 0;border:1px solid #e0e0e0;border-radius:4px"/>`
          : "";
        customHtml = `
          <div style="margin-top:6px;padding:6px 8px;background:#fffbe6;border-left:3px solid #F3D014;font-size:12px">
            <strong style="color:#000">CUSTOM</strong>
            ${logoLines}
            ${(frontImg || backImg) ? `<div style="margin-top:4px">${frontImg}${backImg}</div>` : ""}
          </div>`;
      }
      return `<tr>
        <td style="padding:8px;border-bottom:1px solid #eee"><strong>${item.product}</strong><br><span style="color:#888">${item.colour}</span>${customHtml}</td>
        <td style="padding:8px;border-bottom:1px solid #eee;vertical-align:top">${sizes}</td>
        <td style="padding:8px;border-bottom:1px solid #eee;font-size:12px;vertical-align:top">${logos || "None"}</td>
      </tr>`;
    }).join("");

    const totalQty = (items || []).reduce((s, item) =>
      s + (item.sizes || []).reduce((a, sz) => a + (sz.qty || 0), 0), 0
    );

    const filename = `Fitness-Inc-Order-Confirmation-${new Date().toLocaleDateString("en-GB").replace(/\//g, "-")}.pdf`;

    await transporter.sendMail({
      from: `"Fitness Inc Orders" <${process.env.SENDER_EMAIL || "fitnessincorders@tuffshop.co.uk"}>`,
      to: process.env.RECIPIENT_EMAILS || "bob@tuffshop.co.uk",
      subject: `Fitness Inc Order - ${contactName || customer || "Unknown"} - ${totalQty} items`,
      html: `
        <div style="font-family:Arial,sans-serif;max-width:600px;margin:0 auto">
          <div style="background:#000;color:#fff;padding:16px 20px;border-bottom:3px solid #F3D014">
            <h2 style="margin:0;font-size:18px">New Fitness Inc Order</h2>
          </div>
          <div style="padding:20px">
            <p><strong>Customer:</strong> ${customer || "Fitness Inc"}</p>
            <p><strong>Contact:</strong> ${contactName || "N/A"}</p>
            <p><strong>Total Items:</strong> ${totalQty}</p>
            ${notes ? `<p><strong>Notes:</strong> ${notes}</p>` : ""}
            <table style="width:100%;border-collapse:collapse;margin-top:16px">
              <thead><tr style="background:#f5f5f5">
                <th style="padding:8px;text-align:left">Product</th>
                <th style="padding:8px;text-align:left">Sizes</th>
                <th style="padding:8px;text-align:left">Logos</th>
              </tr></thead>
              <tbody>${itemRows}</tbody>
            </table>
            <p style="color:#888;font-size:12px;margin-top:20px">
              Submitted: ${new Date().toLocaleString("en-GB", { timeZone: "Europe/London" })}
            </p>
            <p style="color:#888;font-size:12px">Order confirmation PDF attached.</p>
          </div>
        </div>
      `,
      attachments: [{ filename, content: Buffer.from(pdfBase64, "base64"), contentType: "application/pdf" }],
    });

    console.log("Order confirmation email sent with PDF");
    res.json({ success: true });
  } catch (err) {
    console.error("Failed to email confirmation:", err.message);
    res.status(500).json({ error: err.message });
  }
});

app.get("/api/customer-orders", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const result = await pool.query(
      `SELECT id, customer_name, contact_name, order_data, notes, status, created_at
       FROM customer_orders ORDER BY created_at DESC LIMIT 50`
    );
    res.json({ success: true, orders: result.rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// DELETE all customer orders (admin)
app.delete("/api/customer-orders", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const result = await pool.query("DELETE FROM customer_orders RETURNING id");
    res.json({ success: true, deleted: result.rowCount });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// PATCH order status
app.patch("/api/customer-orders/:orderId/status", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const { orderId } = req.params;
    const { status } = req.body;
    if (!status) return res.status(400).json({ success: false, error: "status required" });
    const result = await pool.query(
      `UPDATE customer_orders SET status = $1 WHERE id = $2
       RETURNING id, status, customer_name, contact_name, order_data, notes, created_at`,
      [status, orderId]
    );
    if (result.rowCount === 0) return res.status(404).json({ success: false, error: "Order not found" });

    const row = result.rows[0];
    res.json({ success: true, id: row.id, status: row.status });

    // Fire-and-forget: notify Fitness Inc when a REQUEST (notes-only, no items)
    // is marked complete. Regular product orders are intentionally excluded.
    if (status === "completed") {
      const items = row.order_data?.items || [];
      const isFitnessInc = (row.customer_name || "").toLowerCase().includes("fitness inc");
      const isRequest = items.length === 0 && !!row.notes;
      if (isFitnessInc && isRequest && process.env.SMTP_PASS) {
        const to = process.env.FITNESS_INC_NOTIFY_EMAIL || "info@fitnessincleeds.co.uk";
        const requestText = String(row.notes).replace(/^REQUEST:\s*/i, "").replace(/^LOCATION REQUEST:\s*/i, "");
        const submitted = new Date(row.created_at).toLocaleString("en-GB", { timeZone: "Europe/London" });
        try {
          const transporter = nodemailer.createTransport({
            host: process.env.SMTP_SERVER || "mail-eu.smtp2go.com",
            port: parseInt(process.env.SMTP_PORT || "2525"),
            secure: false,
            auth: { user: process.env.SMTP_USERNAME || "tuffshop.co.uk", pass: process.env.SMTP_PASS },
          });
          await transporter.sendMail({
            from: `"Fitness Inc Orders" <${process.env.SENDER_EMAIL || "fitnessincorders@tuffshop.co.uk"}>`,
            to,
            subject: "Your Fitness Inc request has been completed",
            text: `Hi ${row.contact_name || "Fitness Inc"},

Your request has been completed.

Original request: ${requestText}
Submitted: ${submitted}

If you have any questions just reply to this email.

Thanks,
Tuffshop`,
            html: `
              <div style="font-family:Arial,sans-serif;max-width:600px;margin:0 auto">
                <div style="background:#000;color:#fff;padding:16px 20px;border-bottom:3px solid #F3D014">
                  <h2 style="margin:0;font-size:18px">Request Completed</h2>
                </div>
                <div style="padding:20px;color:#222">
                  <p>Hi ${row.contact_name || "Fitness Inc"},</p>
                  <p>Your request has been completed.</p>
                  <p style="margin:16px 0;padding:12px;background:#fffbe6;border-left:3px solid #F3D014">
                    <strong>Original request:</strong><br>${requestText.replace(/\n/g, "<br>")}
                  </p>
                  <p style="color:#888;font-size:12px">Submitted: ${submitted}</p>
                  <p>If you have any questions just reply to this email.</p>
                  <p>Thanks,<br>Tuffshop</p>
                </div>
              </div>`,
          });
          console.log(`[fitness-inc] request-complete email sent to ${to} for order ${row.id}`);
        } catch (mailErr) {
          console.error(`[fitness-inc] failed to send request-complete email for order ${row.id}:`, mailErr.message);
        }
      }
    }
  } catch (err) {
    console.error("Failed to update order status:", err);
    res.status(500).json({ success: false, error: err.message });
  }
});

// ============================================================
// Fitness Inc — operator-added catalogue colours
// ============================================================
// Lets admins add new colours to existing FI products without a code
// change. Merged into the hardcoded catalogue at runtime by a frontend
// hook (useFitnessIncCatalogue).

// GET all additions — frontend merges into FITNESS_INC_PRODUCTS at runtime.
app.get('/api/fitness-inc/colour-additions', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query(
      `SELECT id, product_id, colour_name, front_url, back_url, created_at, created_by
         FROM fitness_inc_colour_additions
        ORDER BY product_id, colour_name`
    );
    res.json({ additions: r.rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// POST a new colour addition. Body: { productId, colourName, frontUrl?, backUrl?, createdBy? }
// Upserts on (product_id, colour_name) so editing a colour's URLs just re-posts.
app.post('/api/fitness-inc/colour-additions', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const { productId, colourName, frontUrl, backUrl, createdBy } = req.body || {};
    if (!productId || !colourName) {
      return res.status(400).json({ error: 'productId and colourName are required' });
    }
    const r = await pool.query(
      `INSERT INTO fitness_inc_colour_additions (product_id, colour_name, front_url, back_url, created_by)
       VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (product_id, colour_name)
       DO UPDATE SET front_url = EXCLUDED.front_url,
                     back_url = EXCLUDED.back_url,
                     created_by = COALESCE(EXCLUDED.created_by, fitness_inc_colour_additions.created_by)
       RETURNING id, product_id, colour_name, front_url, back_url, created_at, created_by`,
      [String(productId), String(colourName).trim(), frontUrl || null, backUrl || null, createdBy || null]
    );
    res.json({ success: true, addition: r.rows[0] });
  } catch (err) {
    console.error('[fitness-inc-colours] add failed:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// DELETE one — for removing colours added in error.
app.delete('/api/fitness-inc/colour-additions/:id', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query(
      `DELETE FROM fitness_inc_colour_additions WHERE id = $1`,
      [req.params.id]
    );
    res.json({ success: true, deleted: r.rowCount });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Whole operator-added products. The frontend merges these into the catalogue.
app.get('/api/fitness-inc/products', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query(
      `SELECT id, product_id, name, code, colours, positions, one_size, images, created_at, created_by
         FROM fitness_inc_product_additions ORDER BY created_at DESC`
    );
    res.json({ products: r.rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// POST a new/edited product. Body: { code, name, colours[], positions[],
// oneSize?, images{colour:{front,back}}, productId?, createdBy? }.
// Upserts on product_id (defaults to a slug of the code) so re-saving edits.
app.post('/api/fitness-inc/products', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const { code, name, colours, positions, oneSize, images, productId, createdBy } = req.body || {};
    if (!code?.trim() || !name?.trim()) return res.status(400).json({ error: 'code and name are required' });
    const colArr = Array.isArray(colours) ? colours.map((c) => String(c).trim()).filter(Boolean) : [];
    const posArr = Array.isArray(positions) ? positions.map((p) => String(p).trim()).filter(Boolean) : [];
    if (colArr.length === 0) return res.status(400).json({ error: 'at least one colour is required' });
    if (posArr.length === 0) return res.status(400).json({ error: 'at least one position is required' });
    const pid = (productId || code).toString().toLowerCase().replace(/[^a-z0-9]/g, '') || `p${Date.now()}`;
    const r = await pool.query(
      `INSERT INTO fitness_inc_product_additions (product_id, name, code, colours, positions, one_size, images, created_by)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
       ON CONFLICT (product_id) DO UPDATE SET
         name=EXCLUDED.name, code=EXCLUDED.code, colours=EXCLUDED.colours,
         positions=EXCLUDED.positions, one_size=EXCLUDED.one_size, images=EXCLUDED.images
       RETURNING id, product_id, name, code, colours, positions, one_size, images, created_at, created_by`,
      [pid, name.trim(), code.trim(), JSON.stringify(colArr), JSON.stringify(posArr),
       oneSize === true, JSON.stringify(images && typeof images === 'object' ? images : {}), createdBy || null]
    );
    res.json({ success: true, product: r.rows[0] });
  } catch (err) {
    console.error('[fitness-inc-products] save failed:', err.message);
    res.status(500).json({ error: err.message });
  }
});

app.delete('/api/fitness-inc/products/:id', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query(`DELETE FROM fitness_inc_product_additions WHERE id = $1`, [req.params.id]);
    res.json({ success: true, deleted: r.rowCount });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// Promo offer — up-sell on the proof-approval page
// ============================================================
// Operator configures a set of promo items + dual pricing. Customer
// sees them on the approval page right after approving and can add
// items at the deal price within a short window. Submission emails
// sales@tuffshop.co.uk + attaches a PDF summary to the BP order.

// Master switch: customer-facing promo offer is OFF by default until
// PROMO_OFFER_ENABLED=true is set on Render. `?preview=1` on the
// request bypasses the gate so the team can test the customer flow
// while real customers see nothing.
function isPromoOfferEnabled() {
  return String(process.env.PROMO_OFFER_ENABLED ?? 'false').toLowerCase() === 'true';
}

// Public: get the active offer items. Returns only enabled rows.
// Gated by PROMO_OFFER_ENABLED env var; preview=1 bypasses the gate.
app.get('/api/promo-offer-items', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  const previewBypass = req.query.preview === '1' || req.query.preview === 'true';
  if (!isPromoOfferEnabled() && !previewBypass) {
    return res.json({ items: [], gated: true });
  }
  try {
    const r = await pool.query(
      `SELECT id, name, image_url, regular_price, deal_price, deal_window_minutes, sort_order, min_qty, logo_zone, logo_variant, bp_sku
         FROM promo_offer_items
        WHERE enabled = TRUE
        ORDER BY sort_order, id`
    );
    res.json({ items: r.rows, preview: previewBypass });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Admin: list everything including disabled.
app.get('/api/promo-offer-items/admin', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query(
      `SELECT id, name, image_url, regular_price, deal_price, deal_window_minutes, sort_order, enabled, created_at, min_qty, logo_zone, logo_variant, bp_sku
         FROM promo_offer_items
        ORDER BY sort_order, id`
    );
    res.json({ items: r.rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Admin: create or update by id.
app.post('/api/promo-offer-items', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const { id, name, imageUrl, regularPrice, dealPrice, dealWindowMinutes, sortOrder, enabled, minQty, logoZone, logoVariant, bpSku } = req.body || {};
    if (!name) return res.status(400).json({ error: 'name required' });
    if (regularPrice == null || dealPrice == null) return res.status(400).json({ error: 'regularPrice and dealPrice required' });
    const minQtyClean = Math.max(1, parseInt(minQty, 10) || 1);
    const logoZoneJson = logoZone ? JSON.stringify(logoZone) : null;
    const variantClean = ['dark', 'light', 'auto'].includes(logoVariant) ? logoVariant : 'auto';
    const skuClean = bpSku?.trim() || null;
    if (id) {
      const r = await pool.query(
        `UPDATE promo_offer_items
            SET name = $1, image_url = $2, regular_price = $3, deal_price = $4,
                deal_window_minutes = $5, sort_order = $6, enabled = $7,
                min_qty = $8, logo_zone = $9, logo_variant = $10, bp_sku = $11
          WHERE id = $12
          RETURNING *`,
        [name, imageUrl || null, regularPrice, dealPrice, dealWindowMinutes ?? 10, sortOrder ?? 0, enabled ?? true, minQtyClean, logoZoneJson, variantClean, skuClean, id]
      );
      return res.json({ success: true, item: r.rows[0] });
    }
    const r = await pool.query(
      `INSERT INTO promo_offer_items (name, image_url, regular_price, deal_price, deal_window_minutes, sort_order, enabled, min_qty, logo_zone, logo_variant, bp_sku)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
       RETURNING *`,
      [name, imageUrl || null, regularPrice, dealPrice, dealWindowMinutes ?? 10, sortOrder ?? 0, enabled ?? true, minQtyClean, logoZoneJson, variantClean, skuClean]
    );
    res.json({ success: true, item: r.rows[0] });
  } catch (err) {
    console.error('[promo-offer] save failed:', err.message);
    res.status(500).json({ error: err.message });
  }
});

app.delete('/api/promo-offer-items/:id', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query(`DELETE FROM promo_offer_items WHERE id = $1`, [req.params.id]);
    res.json({ success: true, deleted: r.rowCount });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Build the Brightpearl/Bolt "Pay Now Online" link for an order. Confirmed the
// order-only form works (no invoice needed) — pays the order balance, which now
// includes the just-added promo items. Returns null if creds/contactId missing.
async function buildOrderPaymentLink(orderId) {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID || !orderId) return null;
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
    'Content-Type': 'application/json',
  };
  try {
    const r = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}`, { headers });
    if (!r.ok) return null;
    const data = await r.json();
    const order = Array.isArray(data.response) ? data.response[0] : data.response;
    const contactId = order?.parties?.customer?.contactId ?? order?.contactId ?? null;
    if (!contactId) return null;
    const ACCOUNT = process.env.BOLT_ACCOUNT_CODE || 'tuffworkwear';
    return `https://bpp.withbolt.com/c/bpp/s/invoice.html?accountCode=${ACCOUNT}&channelKey=bpp&salesOrderId=${orderId}&contactId=${contactId}`;
  } catch (err) {
    console.error('[promo-offer] buildOrderPaymentLink failed:', err.message);
    return null;
  }
}

// Diagnostic: build candidate Brightpearl/Bolt "Pay Now" payment links for an
// order, so we can test which form the portal accepts (order-only vs needs an
// invoice). Read-only. GET /api/promo-offer/payment-link/:orderId
app.get('/api/promo-offer/payment-link/:orderId', async (req, res) => {
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) {
    return res.status(503).json({ error: 'Brightpearl credentials missing' });
  }
  const orderId = String(req.params.orderId).replace(/[^0-9]/g, '');
  if (!orderId) return res.status(400).json({ error: 'numeric orderId required' });
  const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
    ? 'https://euw1.brightpearlconnect.com'
    : 'https://use1.brightpearlconnect.com';
  const headers = {
    'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
    'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
    'Content-Type': 'application/json',
  };
  try {
    const r = await fetch(`${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}`, { headers });
    if (!r.ok) return res.status(502).json({ error: `BP order fetch returned ${r.status}` });
    const data = await r.json();
    const order = Array.isArray(data.response) ? data.response[0] : data.response;
    if (!order) return res.status(404).json({ error: 'order not found' });

    const contactId = order?.parties?.customer?.contactId ?? order?.contactId ?? null;
    // Best-effort: surface any invoice reference the order object exposes so we
    // can see whether an invoice exists at this stage.
    const invoiceRef =
      order?.invoices?.[0]?.invoiceReference ||
      order?.invoiceReference ||
      order?.invoice?.invoiceReference ||
      null;

    const ACCOUNT = process.env.BOLT_ACCOUNT_CODE || 'tuffworkwear';
    const base = `https://bpp.withbolt.com/c/bpp/s/invoice.html?accountCode=${ACCOUNT}&channelKey=bpp`;
    const links = {
      orderOnly: `${base}&salesOrderId=${orderId}&contactId=${contactId ?? ''}`,
      invoiceAsOrderRef: `${base}&salesInvoiceId=${orderId}&salesOrderId=${orderId}&contactId=${contactId ?? ''}`,
      withInvoice: invoiceRef ? `${base}&salesInvoiceId=${invoiceRef}&salesOrderId=${orderId}&contactId=${contactId ?? ''}` : null,
    };
    res.json({
      orderId, contactId, invoiceRef,
      hasInvoicesField: order?.invoices !== undefined,
      links,
    });
  } catch (err) {
    console.error('[promo-offer/payment-link]', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// WhatsApp cross-sell — admin CRUD for the source→companion rules.
// ============================================================

// Master switch: auto-send of the post-approval cross-sell message is OFF
// until CROSSSELL_ENABLED=true on Render. Building/admin works regardless;
// this only gates actually messaging customers (marketing opt-in required).
function isCrossSellEnabled() {
  return String(process.env.CROSSSELL_ENABLED ?? 'false').toLowerCase() === 'true';
}

// Admin: list every rule (including disabled / unapproved Claude suggestions).
app.get('/api/crosssell/rules', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query(
      `SELECT id, source_brand, source_garment_type, ordered_label, companion_product_code,
              companion_sku, companion_name, companion_image_url, price_each, match_colour,
              logo_variant, logo_zone, priority, enabled, origin, approved, created_at
         FROM crosssell_rules
        ORDER BY priority DESC, id`
    );
    res.json({ rules: r.rows, enabled: isCrossSellEnabled() });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Admin: create or update a rule by id.
app.post('/api/crosssell/rules', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const {
      id, sourceBrand, sourceGarmentType, orderedLabel, companionProductCode, companionSku,
      companionName, companionImageUrl, priceEach, matchColour, logoVariant, logoZone, priority, enabled, origin, approved,
    } = req.body || {};
    if (!sourceBrand?.trim()) return res.status(400).json({ error: 'sourceBrand required' });
    if (!sourceGarmentType?.trim()) return res.status(400).json({ error: 'sourceGarmentType required' });
    if (!companionName?.trim()) return res.status(400).json({ error: 'companionName required' });
    if (!companionProductCode?.trim() && !companionSku?.trim()) {
      return res.status(400).json({ error: 'companionProductCode or companionSku required' });
    }
    const variantClean = ['dark', 'light', 'auto'].includes(logoVariant) ? logoVariant : 'auto';
    const originClean = origin === 'claude' ? 'claude' : 'manual';
    const logoZoneJson = logoZone ? JSON.stringify(logoZone) : null;
    const priceClean = (priceEach == null || priceEach === '' || isNaN(parseFloat(priceEach))) ? null : parseFloat(priceEach);
    const cols = [sourceBrand.trim(), sourceGarmentType.trim().toLowerCase(), orderedLabel?.trim() || null,
      companionProductCode?.trim() || null, companionSku?.trim() || null, companionName.trim(),
      companionImageUrl?.trim() || null, priceClean, matchColour ?? true, variantClean, logoZoneJson,
      priority ?? 0, enabled ?? true, originClean, approved ?? true];
    if (id) {
      const r = await pool.query(
        `UPDATE crosssell_rules SET
           source_brand=$1, source_garment_type=$2, ordered_label=$3, companion_product_code=$4,
           companion_sku=$5, companion_name=$6, companion_image_url=$7, price_each=$8, match_colour=$9,
           logo_variant=$10, logo_zone=$11, priority=$12, enabled=$13, origin=$14, approved=$15
         WHERE id=$16 RETURNING *`,
        [...cols, id]
      );
      return res.json({ success: true, rule: r.rows[0] });
    }
    const r = await pool.query(
      `INSERT INTO crosssell_rules
         (source_brand, source_garment_type, ordered_label, companion_product_code, companion_sku,
          companion_name, companion_image_url, price_each, match_colour, logo_variant, logo_zone, priority,
          enabled, origin, approved)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15) RETURNING *`,
      cols
    );
    res.json({ success: true, rule: r.rows[0] });
  } catch (err) {
    console.error('[crosssell] save failed:', err.message);
    res.status(500).json({ error: err.message });
  }
});

app.delete('/api/crosssell/rules/:id', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query(`DELETE FROM crosssell_rules WHERE id = $1`, [req.params.id]);
    res.json({ success: true, deleted: r.rowCount });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Diagnostic: list the account's WhatsApp message templates (name + language +
// status) so we can see the EXACT name/locale to use. Needs WHATSAPP_WABA_ID
// (the WhatsApp Business Account id) — set it on Render once; it's in WhatsApp
// Manager → Account tools / API setup.
// Message templates belong to the WABA, so both numbers share one library.
// Fetched with components so callers can see the body text and how many
// {{n}} variables it takes; cached briefly because the Quote Sent page asks
// on every chat open and the library changes about once a month.
let _waTemplateCache = { at: 0, templates: null };
async function fetchWhatsAppTemplates() {
  const token = process.env.WHATSAPP_TOKEN;
  const wabaId = process.env.WHATSAPP_WABA_ID;
  if (!token) throw Object.assign(new Error('WhatsApp not configured'), { status: 503 });
  if (!wabaId) throw Object.assign(new Error('Set WHATSAPP_WABA_ID env (WhatsApp Business Account id) to list templates'), { status: 400 });
  if (_waTemplateCache.templates && Date.now() - _waTemplateCache.at < 5 * 60 * 1000) return _waTemplateCache.templates;
  const graphVersion = process.env.WHATSAPP_GRAPH_VERSION || 'v21.0';
  const r = await fetch(
    `https://graph.facebook.com/${graphVersion}/${wabaId}/message_templates?fields=name,language,status,category,components&limit=200`,
    { headers: { Authorization: `Bearer ${token}` } }
  );
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw Object.assign(new Error(data?.error?.message || `Graph API ${r.status}`), { status: 502, details: data?.error || null });
  const templates = (data.data || []).map((t) => {
    const comps = Array.isArray(t.components) ? t.components : [];
    const body = comps.find((c) => c.type === 'BODY');
    const header = comps.find((c) => c.type === 'HEADER');
    const bodyText = body?.text || '';
    const nums = [...bodyText.matchAll(/\{\{(\d+)\}\}/g)].map((m) => Number(m[1]));
    return {
      name: t.name, language: t.language, status: t.status, category: t.category,
      bodyText,
      bodyParamCount: nums.length ? Math.max(...nums) : 0,
      headerFormat: header?.format || null,               // TEXT | IMAGE | DOCUMENT | null
      // The header's own wording, so the hub can show what the variable lands
      // INSIDE. order_update's header is "SO{{1}}", and filling it with
      // "Order SO490003" rendered "SOOrder SO490003" — invisible until it was
      // on a customer's phone, because nothing here showed the surrounding text.
      headerText: header?.format === 'TEXT' ? (header.text || '') : null,
      headerHasParam: !!(header && header.format === 'TEXT' && /\{\{\d+\}\}/.test(header.text || '')),
      // url kept so the send can tell a link button that needs a value ({{1}} in it) from a fixed one.
      buttons: (comps.find((c) => c.type === 'BUTTONS')?.buttons || []).map((b) => ({ type: b.type, text: b.text, url: b.url || null })),
    };
  });
  _waTemplateCache = { at: Date.now(), templates };
  return templates;
}

// GET /track/<courier>-<ref> - the "Track parcel" button on the order_tracking WhatsApp template
// (Dec, 12 Oct). One template serves every courier: the button carries "rm-VJ210591489GB" and
// this sends the customer on to that courier's own tracking page.
const TRACK_COURIERS = {
  rm: (r) => `https://www.royalmail.com/track-your-item#/tracking-results/${r}`,
  pf: (r) => `https://www.parcelforce.com/track-trace?trackNumber=${r}`,
  dpd: (r) => `https://track.dpd.co.uk/parcels/${r}`,
  dhl: (r) => `https://www.dhl.com/gb-en/home/tracking/tracking-express.html?tracking-id=${r}`,
  ups: (r) => `https://www.ups.com/track?tracknum=${r}`,
  evri: (r) => `https://www.evri.com/track/parcel/${r}`,
  fedex: (r) => `https://www.fedex.com/fedextrack/?trknbr=${r}`,
};
app.get('/track/:code', (req, res) => {
  const m = /^([a-z]+)-([A-Za-z0-9]{5,40})$/.exec(String(req.params.code || ''));
  const go = m && TRACK_COURIERS[m[1]];
  if (go) return res.redirect(302, go(m[2].toUpperCase()));
  const ref = String(req.params.code || '').replace(/[^A-Za-z0-9-]/g, '').slice(0, 60);
  res.type('html').send(`<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1"><title>Tracking</title>
<body style="font-family:Arial,sans-serif;padding:30px;max-width:520px;margin:auto"><h2>Your parcel</h2>
<p>Tracking reference: <b>${ref}</b></p><p>Enter this on the courier's website, or reply to our WhatsApp message and we'll check it for you.</p>
<p style="color:#666">Tuff Workwear</p></body>`);
});

app.get('/api/whatsapp/templates', async (req, res) => {
  try {
    const templates = await fetchWhatsAppTemplates();
    res.json({ count: templates.length, templates });
  } catch (err) {
    if (!err.status || err.status >= 500) console.error('[whatsapp/templates] failed:', err.message);
    res.status(err.status || 500).json({ error: err.message, details: err.details || undefined });
  }
});

// Bundled bold font for the price badge (so server-side text always renders).
let _badgeFontBuf = null;
function badgeFontBuffer() {
  if (_badgeFontBuf === null) {
    try { _badgeFontBuf = fs.readFileSync(path.join(__dirname, 'assets', 'badge-font.ttf')); }
    catch (e) { _badgeFontBuf = false; console.warn('[crosssell/badge] font missing:', e.message); }
  }
  return _badgeFontBuf || null;
}

// High-fidelity "from £X each" badge: SVG (yellow circle, slight tilt, size
// hierarchy) rendered to PNG via resvg — matches the admin PriceBadge much more
// closely than jimp's bitmap font. Returns a PNG buffer, or null on any failure
// (caller falls back to the jimp badge).
async function renderPriceBadgePng(price, diameter) {
  const fontBuf = badgeFontBuffer();
  if (!fontBuf) return null;
  const D = Math.max(120, Math.round(diameter));
  const val = Number(price);
  const display = Number.isInteger(val) ? String(val) : val.toFixed(2);
  const priceStr = `£${display}`;
  // Shrink the price font for longer amounts so it never overflows the circle.
  const priceFont = Math.min(D * 0.27, (D * 0.82) / (priceStr.length * 0.56));
  const c = (D / 2).toFixed(1);
  const svg =
    `<svg xmlns="http://www.w3.org/2000/svg" width="${D}" height="${D}" viewBox="0 0 ${D} ${D}">` +
    `<g transform="rotate(-8 ${c} ${c})" font-family="DejaVu Sans" font-weight="700" fill="#111827" text-anchor="middle">` +
    `<circle cx="${c}" cy="${c}" r="${c}" fill="#eab308"/>` +
    `<text x="${c}" y="${(D * 0.40).toFixed(1)}" font-size="${(D * 0.15).toFixed(1)}">from</text>` +
    `<text x="${c}" y="${(D * 0.61).toFixed(1)}" font-size="${priceFont.toFixed(1)}">${priceStr}</text>` +
    `<text x="${c}" y="${(D * 0.77).toFixed(1)}" font-size="${(D * 0.15).toFixed(1)}">each</text>` +
    `</g></svg>`;
  try {
    const { Resvg } = await import('@resvg/resvg-js');
    const r = new Resvg(svg, { font: { fontBuffers: [fontBuf], defaultFontFamily: 'DejaVu Sans', loadSystemFonts: false } });
    return r.render().asPng();
  } catch (e) {
    console.warn('[crosssell/badge] resvg render failed:', e.message);
    return null;
  }
}

// Build a circular "from £X each" price badge (brand yellow, black text) to
// composite onto the cross-sell mockup — jimp fallback for renderPriceBadgePng.
async function buildCrossSellPriceBadge(Jimp, price, diameter) {
  const D = Math.max(120, Math.round(diameter));
  const badge = new Jimp(D, D, 0xeab308ff); // brand yellow
  badge.circle();                            // round mask (transparent corners)
  const val = Number(price);
  const display = Number.isInteger(val) ? String(val) : val.toFixed(2);
  // Size hierarchy like the admin badge: small "from", big price, small "each".
  const fontBig = await Jimp.loadFont(D >= 240 ? Jimp.FONT_SANS_64_BLACK : Jimp.FONT_SANS_32_BLACK);
  const fontSm = await Jimp.loadFont(D >= 240 ? Jimp.FONT_SANS_32_BLACK : Jimp.FONT_SANS_16_BLACK);
  const lines = [
    { font: fontSm, text: 'from' },
    { font: fontBig, text: `£${display}` },
    { font: fontSm, text: 'each' },
  ];
  const heights = lines.map((l) => Jimp.measureTextHeight(l.font, l.text, D));
  const gap = Math.round(D * 0.015);
  const totalH = heights.reduce((a, b) => a + b, 0) + gap * (lines.length - 1);
  let y = Math.round((D - totalH) / 2);
  for (let i = 0; i < lines.length; i++) {
    const w = Jimp.measureText(lines[i].font, lines[i].text);
    badge.print(lines[i].font, Math.round((D - w) / 2), y, lines[i].text);
    y += heights[i] + gap;
  }
  return badge;
}

// Composite a customer's logo onto a companion product image in the rule's
// logo zone — the real cross-sell mockup. Served at a PUBLIC url so WhatsApp
// can fetch it as the template's image header. Generated on demand (not stored).
//   GET /api/crosssell/mockup?sessionId=<uuid>&ruleId=<n>&variant=primary|dark|light
app.get('/api/crosssell/mockup', async (req, res) => {
  if (!pool) return res.status(503).send('Database not configured');
  const { sessionId, ruleId, variant } = req.query;
  if (!sessionId) return res.status(400).send('sessionId required');
  try {
    const sr = await pool.query(
      `SELECT primary_logo_data, promo_logo_dark_data, promo_logo_light_data, crosssell_candidate
         FROM approval_sessions WHERE id = $1`,
      [sessionId]
    );
    const s = sr.rows[0];
    if (!s) return res.status(404).send('Session not found');

    // Prefer the session's stored candidate (companion already assembled in the
    // ORDERED colour). Fall back to a rule lookup (default colour) for legacy
    // sessions / explicit ruleId tests.
    const cand = s.crosssell_candidate || null;
    let companionUrl = cand?.companionImageUrl || null;
    let companionUrlFallback = cand?.companionImageUrlDefault || null;
    let zone = cand?.logoZone || null;
    let price = cand?.priceEach ?? null;
    if (!companionUrl && ruleId) {
      const rr = await pool.query(`SELECT companion_image_url, logo_zone, price_each FROM crosssell_rules WHERE id = $1`, [ruleId]);
      const rule = rr.rows[0];
      if (rule?.companion_image_url) { companionUrl = rule.companion_image_url; zone = rule.logo_zone; price = rule.price_each; }
    }
    if (!companionUrl) return res.status(404).send('No companion image (no candidate and no usable rule)');

    const logoBuffer =
      variant === 'dark' ? (s.promo_logo_dark_data || s.primary_logo_data)
      : variant === 'light' ? (s.promo_logo_light_data || s.primary_logo_data)
      : s.primary_logo_data;
    if (!logoBuffer) return res.status(404).send('No logo on this session');

    const { default: Jimp } = await import('jimp');
    // Try the colour-matched image; if that exact colour isn't stocked (our
    // /image route 500s on a missing code), fall back to the default colour.
    let companion;
    try {
      companion = await Jimp.read(companionUrl);
    } catch (e) {
      if (!companionUrlFallback) throw e;
      console.warn(`[crosssell/mockup] colour image failed (${companionUrl}); using default`);
      companion = await Jimp.read(companionUrlFallback);
    }
    const logo = await Jimp.read(Buffer.from(logoBuffer));
    const W = companion.bitmap.width, H = companion.bitmap.height;
    const z = zone || { x: 50, y: 30, width: 14, height: 10, rotation: 0 };
    const zw = (z.width / 100) * W, zh = (z.height / 100) * H;
    const zx = (z.x / 100) * W, zy = (z.y / 100) * H;
    if (z.rotation) logo.rotate(z.rotation); // degrees; zones are usually 0
    const scale = Math.min(zw / logo.bitmap.width, zh / logo.bitmap.height);
    if (scale > 0 && isFinite(scale)) logo.scale(scale);
    const lx = Math.round(zx + (zw - logo.bitmap.width) / 2);
    const ly = Math.round(zy + (zh - logo.bitmap.height) / 2);
    companion.composite(logo, lx, ly);

    // "from £X each" yellow price badge, top-right — matches the admin preview.
    if (price != null && price !== '' && !isNaN(Number(price))) {
      try {
        const D = Math.round(W * 0.30);
        const png = await renderPriceBadgePng(price, D);          // crisp SVG version
        const badge = png ? await Jimp.read(Buffer.from(png)) : await buildCrossSellPriceBadge(Jimp, price, D); // jimp fallback
        const m = Math.round(W * 0.02);
        companion.composite(badge, W - badge.bitmap.width - m, m);
      } catch (e) { console.warn('[crosssell/mockup] price badge failed:', e.message); }
    }

    const out = await companion.getBufferAsync(Jimp.MIME_PNG);
    res.setHeader('Content-Type', 'image/png');
    res.setHeader('Cache-Control', 'public, max-age=600');
    res.send(out);
  } catch (err) {
    console.error('[crosssell/mockup] failed:', err.message);
    res.status(500).send('Mockup generation failed');
  }
});

// Admin TEST SEND: fire the real proof_approved_crosssell WhatsApp template to
// an EXPLICIT test number (never a customer), using a chosen rule's companion
// image + wording. Confirms the template/image/buttons render on WhatsApp
// before the full auto-send pipeline exists. NOT gated by CROSSSELL_ENABLED —
// the recipient is explicit. Logs a crosssell_sends row so the "Yes" reply
// loop can also be tested from the test phone.
app.post('/api/crosssell/test-send', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  const token = process.env.WHATSAPP_TOKEN;
  const phoneNumberId = process.env.WHATSAPP_PHONE_NUMBER_ID;
  if (!token || !phoneNumberId) return res.status(503).json({ error: 'WhatsApp not configured' });

  const { toPhone, ruleId, firstName, templateName: tplOverride, templateLang: langOverride, sessionId, logoVariant } = req.body || {};
  const to = normaliseWhatsAppNumber(toPhone);
  if (!to) return res.status(400).json({ error: 'A valid test phone number is required' });

  try {
    // If a session with a stored candidate is given, use it (companion already
    // colour-matched + the matched wording). Otherwise fall back to a rule.
    let candidate = null;
    if (sessionId) {
      const cr = await pool.query(`SELECT crosssell_candidate FROM approval_sessions WHERE id = $1`, [sessionId]);
      candidate = cr.rows[0]?.crosssell_candidate || null;
    }
    const rRes = ruleId
      ? await pool.query(`SELECT * FROM crosssell_rules WHERE id = $1`, [ruleId])
      : candidate?.ruleId
      ? await pool.query(`SELECT * FROM crosssell_rules WHERE id = $1`, [candidate.ruleId])
      : await pool.query(`SELECT * FROM crosssell_rules WHERE enabled = true AND companion_image_url IS NOT NULL ORDER BY id LIMIT 1`);
    const rule = rRes.rows[0];
    if (!rule && !candidate) return res.status(400).json({ error: 'No usable cross-sell rule or session candidate' });

    const name = (firstName || 'there').toString().slice(0, 60);
    const ordered = (candidate?.orderedLabel || rule?.ordered_label || 'your order').toString().slice(0, 60);
    const companion = (candidate?.companionName || rule?.companion_name || 'matching item').toString().slice(0, 60);

    // Header image: if a session is given, composite that customer's logo onto
    // the (colour-matched) companion via the mockup endpoint. Otherwise the bare
    // companion product image from the rule.
    const publicBackend = process.env.PUBLIC_BACKEND_URL || 'https://server-backend-1i47.onrender.com';
    const headerImageUrl = sessionId
      ? `${publicBackend}/api/crosssell/mockup?sessionId=${encodeURIComponent(sessionId)}${rule ? `&ruleId=${rule.id}` : ''}&variant=${encodeURIComponent(logoVariant || 'primary')}&cb=${Date.now()}`
      : rule.companion_image_url;
    const templateName = (tplOverride || '').trim() || process.env.CROSSSELL_TEMPLATE_NAME || 'proof_approved_crosssell';
    // The cross-sell template was approved in plain English ("en"), NOT en_GB
    // (unlike the proof template). Confirmed by the user 2026-06-22.
    const templateLang = (langOverride || '').trim() || process.env.CROSSSELL_TEMPLATE_LANG || 'en';
    const graphVersion = process.env.WHATSAPP_GRAPH_VERSION || 'v21.0';

    const gRes = await fetch(`https://graph.facebook.com/${graphVersion}/${phoneNumberId}/messages`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({
        messaging_product: 'whatsapp',
        to,
        type: 'template',
        template: {
          name: templateName,
          language: { code: templateLang },
          components: [
            { type: 'header', parameters: [{ type: 'image', image: { link: headerImageUrl } }] },
            { type: 'body', parameters: [
              { type: 'text', text: name },
              { type: 'text', text: ordered },
              { type: 'text', text: companion },
            ] },
          ],
        },
      }),
    });
    const data = await gRes.json().catch(() => ({}));
    if (!gRes.ok) {
      console.error('[crosssell/test-send] Graph error:', JSON.stringify(data?.error || data));
      return res.status(502).json({ error: data?.error?.message || `Graph API returned ${gRes.status}`, details: data?.error || null });
    }
    const messageId = data?.messages?.[0]?.id || null;

    // Record for visibility in the chat thread + enable the reply-loop test.
    const renderedBody =
      `Hi ${name}, thanks for approving your proof! As you've ordered ${ordered}, ` +
      `we've popped your logo onto a matching ${companion} reply YES and we'll add it to your order. 🙌`;
    const ruleIdForLog = rule?.id || candidate?.ruleId || null;
    await recordWhatsAppMessage({
      waMessageId: messageId, direction: 'out', peerNumber: to, body: renderedBody,
      msgType: 'template', status: 'sent', sentBy: 'cross-sell test',
      raw: { template: templateName, test: true, ruleId: ruleIdForLog },
    });
    await pool.query(
      `INSERT INTO crosssell_sends (order_number, customer_phone, rule_id, companion_sku, companion_name, mockup_url, wa_message_id)
       VALUES ($1,$2,$3,$4,$5,$6,$7)`,
      ['TEST', to, ruleIdForLog, rule?.companion_sku || null, companion, headerImageUrl, messageId]
    );

    console.log(`[crosssell/test-send] sent to ${to} id=${messageId} (rule ${ruleIdForLog}, colour ${candidate?.orderedColour || 'default'})`);
    res.json({ success: true, messageId, to, ruleUsed: { id: ruleIdForLog, companion, colour: candidate?.orderedColour || 'default (no candidate)' } });
  } catch (err) {
    console.error('[crosssell/test-send] failed:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Admin: ask Claude to PROPOSE cross-sell rules (brand + garment → companion).
// Returns suggestions only — nothing is saved; the operator reviews each, adds
// the real product code, and clicks Add. Used occasionally, so cost is trivial.
const CROSSSELL_GARMENT_TYPES = [
  'softshell', 'bodywarmer', 'hoodie', 'sweatshirt', 'fleece', 'polo', 't-shirt',
  'jacket', 'trousers', 'shorts', 'shirt', 'beanie', 'cap', 'hi-vis', 'overall', 'apron',
];
app.post('/api/crosssell/suggest', async (req, res) => {
  if (!process.env.ANTHROPIC_API_KEY) return res.status(501).json({ error: 'ANTHROPIC_API_KEY not configured on the backend' });
  const context = (req.body?.context || '').toString().slice(0, 300);
  const count = Math.min(Math.max(parseInt(req.body?.count, 10) || 6, 1), 12);
  try {
    let existing = [];
    if (pool) {
      const r = await pool.query('SELECT source_brand, source_garment_type, companion_name FROM crosssell_rules');
      existing = r.rows.map((x) => `${x.source_brand} ${x.source_garment_type} → ${x.companion_name}`);
    }
    const prompt =
      `You propose WhatsApp cross-sell rules for Tuff Shop, a UK workwear & promotional ` +
      `decorating company. After a customer approves a proof, we offer them ONE complementary ` +
      `item from the SAME brand with their logo printed/embroidered on it.\n\n` +
      `Garment-type tokens to use for sourceGarmentType and companionGarmentType (use these exact strings): ` +
      `${CROSSSELL_GARMENT_TYPES.join(', ')}.\n\n` +
      `Existing rules — do NOT duplicate these brand+garment pairings:\n` +
      `${existing.length ? existing.map((e) => `- ${e}`).join('\n') : '(none yet)'}\n\n` +
      (context ? `Operator focus: ${context}\n\n` : '') +
      `Propose up to ${count} NEW, sensible rules. Only decoratable garments, companion from the SAME brand, ` +
      `natural pairings (e.g. polo→sweatshirt, jacket→fleece, t-shirt→hoodie). Favour brands common in UK ` +
      `workwear (Blaklader, Snickers, Uneek, Portwest, Regatta, Result, Fruit of the Loom, Gildan). ` +
      `For suggestedCompanionCode give the real style code ONLY if you are confident (e.g. Blaklader 3340 ` +
      `sweatshirt); otherwise return an empty string — never invent a code. priceEach: indicative GBP per ` +
      `item if known, else 0. orderedLabel: a natural phrase like "a Blaklader polo". rationale: one short sentence.`;

    const schema = {
      type: 'object', additionalProperties: false,
      properties: {
        suggestions: {
          type: 'array',
          items: {
            type: 'object', additionalProperties: false,
            properties: {
              sourceBrand: { type: 'string' },
              sourceGarmentType: { type: 'string' },
              companionGarmentType: { type: 'string' },
              companionName: { type: 'string' },
              suggestedCompanionCode: { type: 'string' },
              orderedLabel: { type: 'string' },
              priceEach: { type: 'number' },
              rationale: { type: 'string' },
            },
            required: ['sourceBrand', 'sourceGarmentType', 'companionGarmentType', 'companionName', 'suggestedCompanionCode', 'orderedLabel', 'priceEach', 'rationale'],
          },
        },
      },
      required: ['suggestions'],
    };

    const client = new Anthropic();
    const msg = await client.messages.create({
      model: 'claude-opus-4-8',
      max_tokens: 2000,
      messages: [{ role: 'user', content: prompt }],
      output_config: { format: { type: 'json_schema', schema } },
    });
    const text = msg.content?.find((b) => b.type === 'text')?.text || '{}';
    let parsed = {};
    try { parsed = JSON.parse(text); } catch { return res.status(502).json({ error: 'Claude returned malformed JSON' }); }
    res.json({ suggestions: Array.isArray(parsed.suggestions) ? parsed.suggestions : [] });
  } catch (e) {
    console.error('[crosssell/suggest] failed:', e.message);
    res.status(500).json({ error: e.message });
  }
});

// ============================================================
// Promo-item production jigs — templates + EPS generation.
// ============================================================

// List jig templates (notepad / coaster / mug / pen).
app.get('/api/jig/templates', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query(
      `SELECT id, item_key, label, page_w_mm, page_h_mm, placements, grid, vector_required, enabled, updated_at
         FROM jig_templates ORDER BY item_key`
    );
    res.json({ templates: r.rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Re-apply the built-in validated defaults (overwrites current templates).
app.post('/api/jig/templates/reset-defaults', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    await upsertJigDefaults(true);
    const r = await pool.query(
      `SELECT id, item_key, label, page_w_mm, page_h_mm, placements, grid, vector_required, enabled, updated_at
         FROM jig_templates ORDER BY item_key`
    );
    res.json({ success: true, templates: r.rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Upsert a jig template by item_key (admin fine-tuning).
app.post('/api/jig/templates', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const { itemKey, label, pageWmm, pageHmm, placements, grid, vectorRequired, enabled } = req.body || {};
    if (!itemKey?.trim()) return res.status(400).json({ error: 'itemKey required' });
    if (pageWmm == null || pageHmm == null) return res.status(400).json({ error: 'pageWmm and pageHmm required' });
    const r = await pool.query(
      `INSERT INTO jig_templates (item_key, label, page_w_mm, page_h_mm, placements, grid, vector_required, enabled, updated_at)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8, NOW())
       ON CONFLICT (item_key) DO UPDATE SET
         label=EXCLUDED.label, page_w_mm=EXCLUDED.page_w_mm, page_h_mm=EXCLUDED.page_h_mm,
         placements=EXCLUDED.placements, grid=EXCLUDED.grid, vector_required=EXCLUDED.vector_required,
         enabled=EXCLUDED.enabled, updated_at=NOW()
       RETURNING *`,
      [itemKey.trim(), label || itemKey, pageWmm, pageHmm,
       placements ? JSON.stringify(placements) : null,
       grid ? JSON.stringify(grid) : null,
       vectorRequired ?? false, enabled ?? true]
    );
    res.json({ success: true, template: r.rows[0] });
  } catch (err) {
    console.error('[jig] save failed:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Generate a print-ready EPS for an item from a (raster) logo.
// Body: { itemKey, logoBase64 } → EPS download.
app.post('/api/jig/generate', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const { itemKey, logoBase64, logoAdjust } = req.body || {};
    if (!itemKey || !logoBase64) return res.status(400).json({ error: 'itemKey and logoBase64 required' });
    const tRes = await pool.query(`SELECT * FROM jig_templates WHERE item_key = $1`, [itemKey]);
    if (tRes.rowCount === 0) return res.status(404).json({ error: `no jig template for '${itemKey}'` });
    const t = tRes.rows[0];
    const fileBuffer = Buffer.from(logoBase64, 'base64');
    const placements = placementsFromTemplate({ placements: t.placements, grid: t.grid });
    const pageWmm = Number(t.page_w_mm), pageHmm = Number(t.page_h_mm);
    // Route on the actual uploaded file, not the template flag: a vector .eps is
    // tiled as TRUE vector for any item (best quality); a raster image is
    // embedded. vector_required (pen) still rejects a raster upload.
    const uploadIsVector = isVectorEps(fileBuffer);
    if (t.vector_required && !uploadIsVector) {
      return res.status(422).json({ error: `'${itemKey}' needs a vector .eps logo` });
    }
    // Page-sized white box on EVERY jig, the pen bed included. It is the only
    // object spanning the full page, so without it the artwork's extents are
    // just the logos and the bed sizes/positions the job off those instead of
    // the real 710x510 jig. White is no ink, so it registers the page without
    // printing anything.
    const eps = uploadIsVector
      ? tileVectorEps({ vectorBuffer: fileBuffer, pageWmm, pageHmm, placements, logoAdjust })
      : await generateJigEps({ logoBuffer: fileBuffer, pageWmm, pageHmm, placements });
    res.setHeader('Content-Type', 'application/postscript');
    res.setHeader('Content-Disposition', `attachment; filename="jig-${itemKey}.eps"`);
    res.send(eps);
  } catch (err) {
    console.error('[jig] generate failed:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Generate a jig EPS for a specific order using that order's stored logo —
// driven from the promo uptake report ("click the job, generate the jigs").
// Body: { sessionId, itemKey } → EPS download.
app.post('/api/jig/generate-for-session', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const { sessionId, itemKey } = req.body || {};
    if (!sessionId || !itemKey) return res.status(400).json({ error: 'sessionId and itemKey required' });
    const tRes = await pool.query(`SELECT * FROM jig_templates WHERE item_key = $1`, [itemKey]);
    if (tRes.rowCount === 0) return res.status(404).json({ error: `no jig template for '${itemKey}'` });
    const t = tRes.rows[0];
    if (t.vector_required) return res.status(422).json({ error: `'${itemKey}' needs vector artwork — not supported yet` });
    const sRes = await pool.query(`SELECT primary_logo_data FROM approval_sessions WHERE id = $1`, [sessionId]);
    if (sRes.rowCount === 0) return res.status(404).json({ error: 'order/session not found' });
    const logoBuffer = sRes.rows[0].primary_logo_data;
    if (!logoBuffer) return res.status(422).json({ error: 'no logo stored for this order' });
    const placements = placementsFromTemplate({ placements: t.placements, grid: t.grid });
    const eps = await generateJigEps({
      logoBuffer, pageWmm: Number(t.page_w_mm), pageHmm: Number(t.page_h_mm), placements,
    });
    res.setHeader('Content-Type', 'application/postscript');
    res.setHeader('Content-Disposition', `attachment; filename="jig-${itemKey}-${String(sessionId).slice(0, 8)}.eps"`);
    res.send(eps);
  } catch (err) {
    console.error('[jig] generate-for-session failed:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Customer submits their selection from the approval page. Records to
// promo_offer_uptake, emails sales@tuffshop.co.uk with the line items
// + customer ref, and attaches a PDF summary to the BP order if we can.
app.post('/api/promo-offer/submit', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const previewBypass = req.query.preview === '1' || req.query.preview === 'true' || req.body?.preview === true;
    if (!isPromoOfferEnabled() && !previewBypass) {
      return res.status(503).json({ error: 'Promo offer not currently enabled' });
    }
    const { approvalSessionId, items, testEmail } = req.body || {};
    if (!approvalSessionId) return res.status(400).json({ error: 'approvalSessionId required' });
    if (!Array.isArray(items) || items.length === 0) return res.status(400).json({ error: 'items[] required' });

    // Pull the session for context (customer/order ref + the captured
    // logos so we can overlay them on the PDF preview).
    const sessRes = await pool.query(
      `SELECT customer_name, order_number, recipient_name, approver_name,
              primary_logo_data, primary_logo_mime,
              promo_logo_dark_data, promo_logo_dark_mime,
              promo_logo_light_data, promo_logo_light_mime
         FROM approval_sessions WHERE id = $1`,
      [approvalSessionId]
    );
    if (sessRes.rowCount === 0) return res.status(404).json({ error: 'approval session not found' });
    const sess = sessRes.rows[0];

    // Hydrate item details from the DB so we trust prices server-side
    // rather than whatever the client posted. Also pull image_url +
    // logo_zone + logo_variant so we can render the PDF preview.
    const ids = items.map((i) => Number(i.itemId)).filter(Boolean);
    const itemDetailsRes = await pool.query(
      `SELECT id, name, regular_price, deal_price, image_url, logo_zone, logo_variant, bp_sku
         FROM promo_offer_items WHERE id = ANY($1::int[])`,
      [ids]
    );
    const detailById = new Map(itemDetailsRes.rows.map((r) => [r.id, r]));
    // Stored prices are inc-VAT (UK 20%). Internal & customer-facing
    // figures are ex-VAT with a "+ VAT" note on the total.
    const VAT_RATE = 0.20;
    const exVat = (incVat) => Number(incVat) / (1 + VAT_RATE);

    const lineItems = items
      .map((i) => {
        const d = detailById.get(Number(i.itemId));
        if (!d) return null;
        const qty = Math.max(1, parseInt(i.qty, 10) || 1);
        const dealExVat = exVat(d.deal_price);
        return {
          itemId: d.id,
          name: d.name,
          qty,
          dealPriceExVat: dealExVat,
          regularPriceExVat: exVat(d.regular_price),
          dealPriceIncVat: Number(d.deal_price),
          lineTotalExVat: dealExVat * qty,
          imageUrl: d.image_url,
          logoZone: d.logo_zone,
          logoVariant: d.logo_variant || 'auto',
          bpSku: d.bp_sku || null,
        };
      })
      .filter(Boolean);

    if (lineItems.length === 0) return res.status(400).json({ error: 'no valid items selected' });

    // Bundle discount tiers — mirror frontend exactly so totals match.
    //   1 unique item  →  no discount
    //   2 unique items →  10% off
    //   3 unique items →  15% off
    //   4+             →  20% off
    const uniqueItemCount = lineItems.length;
    const bundleDiscountPct = uniqueItemCount >= 4 ? 0.20 : uniqueItemCount === 3 ? 0.15 : uniqueItemCount === 2 ? 0.10 : 0;
    // Round each figure to the penny and derive the next from the rounded
    // value so the displayed breakdown reconciles (subtotal − discount =
    // total), matching the customer-facing card. Display-only — the BP row
    // amounts below are computed per-line independently (and BP rounds each
    // row itself), so this doesn't change what's actually charged.
    const round2 = (n) => Math.round((n + Number.EPSILON) * 100) / 100;
    // Price at a CLEAN 2dp per-UNIT ex-VAT amount (after the bundle discount), then
    // derive each line total from it. This is exactly what BP ends up charging: when
    // a row is posted, BP re-derives a 2dp unit price (rowNet ÷ qty) and recomputes
    // the row, shedding fractional pennies. Previously the quote applied the discount
    // to the un-rounded subtotal (£100.58 ex VAT) while BP rounded per unit (£100.46
    // → £120.56 inc), so the quote and the invoice never reconciled. Computing the
    // per-unit price here and sending BP `unitNet × qty` (already 2dp) makes them
    // identical — BP has nothing left to re-round.
    for (const l of lineItems) {
      l.unitNetExVat = round2(l.dealPriceExVat * (1 - bundleDiscountPct));
      l.lineNetExVat = round2(l.unitNetExVat * l.qty);
    }
    const subtotalExVat = round2(lineItems.reduce((s, l) => s + l.lineTotalExVat, 0));
    const orderTotalExVat = round2(lineItems.reduce((s, l) => s + l.lineNetExVat, 0));
    // Effective discount = subtotal − discounted total (absorbs the per-unit rounding
    // so the displayed breakdown still reconciles: subtotal − discount = total).
    const bundleDiscount = round2(subtotalExVat - orderTotalExVat);
    // Keep `orderTotal` name as an alias so the rest of the handler /
    // PDF code (further down) doesn't need rewriting — but it's now
    // ex-VAT after bundle discount.
    const orderTotal = orderTotalExVat;
    const customerIp = req.headers['x-forwarded-for']?.split(',')[0]?.trim() || req.socket?.remoteAddress || null;

    // Record the uptake — but never for preview/test submissions, so the
    // reported order numbers / revenue stay clean.
    if (!previewBypass) {
      await pool.query(
        `INSERT INTO promo_offer_uptake (approval_session_id, order_number, customer_name, items, customer_ip)
         VALUES ($1, $2, $3, $4, $5)`,
        [approvalSessionId, sess.order_number, sess.customer_name, JSON.stringify(lineItems), customerIp]
      );
    }

    // Auto-add rows to the BP order at the agreed deal price (with the
    // bundle discount distributed proportionally per line). Only fires
    // for items that have a BP SKU configured in the admin AND when not
    // in preview mode. Each failure is logged but doesn't block the
    // rest of the response — the email still goes out so the operator
    // sees what should have been added if any addition failed.
    const bpRowResults = [];
    if (sess.order_number && !previewBypass) {
      for (const l of lineItems) {
        if (!l.bpSku) {
          bpRowResults.push({ name: l.name, sku: null, ok: false, reason: 'no SKU configured' });
          continue;
        }
        const productId = await bpLookupProductBySku(l.bpSku);
        if (!productId) {
          bpRowResults.push({ name: l.name, sku: l.bpSku, ok: false, reason: 'SKU not found in BP' });
          continue;
        }
        // Send the CLEAN per-unit-derived line net (unitNet × qty, already 2dp) so
        // BP charges exactly the quoted total — no per-unit re-rounding by BP.
        const lineExVatAfterDiscount = l.lineNetExVat;
        const addRes = await bpAddOrderRow(sess.order_number, productId, l.qty, lineExVatAfterDiscount, `${l.name} + PRINTED LOGO`);
        bpRowResults.push({
          name: l.name, sku: l.bpSku, productId, ok: addRes.ok,
          reason: addRes.ok ? null : (addRes.body || addRes.error || `status ${addRes.status}`),
        });
        if (addRes.ok) {
          console.log(`[promo-offer] added ${l.qty}x ${l.name} (SKU ${l.bpSku}, productId ${productId}) to BP order ${sess.order_number} @ £${lineExVatAfterDiscount.toFixed(2)} ex VAT`);
        }
      }
    }

    // Build the email + the PDF summary in parallel.
    const itemRows = lineItems.map((l) =>
      `<tr>
        <td style="padding:8px;border-bottom:1px solid #eee">${l.name}</td>
        <td style="padding:8px;border-bottom:1px solid #eee;text-align:center">${l.qty}</td>
        <td style="padding:8px;border-bottom:1px solid #eee;text-align:right">£${l.dealPriceExVat.toFixed(2)}</td>
        <td style="padding:8px;border-bottom:1px solid #eee;text-align:right"><strong>£${l.lineTotalExVat.toFixed(2)}</strong></td>
      </tr>`
    ).join('');

    // Discount + totals row (rendered separately so the discount line
    // only appears when applicable).
    const totalsRows = `
      <tr>
        <td colspan="3" style="padding:8px 8px 4px;text-align:right">Subtotal</td>
        <td style="padding:8px 8px 4px;text-align:right">£${subtotalExVat.toFixed(2)}</td>
      </tr>
      ${bundleDiscountPct > 0 ? `<tr>
        <td colspan="3" style="padding:4px 8px;text-align:right;color:#48C549">Bundle discount (${Math.round(bundleDiscountPct * 100)}%)</td>
        <td style="padding:4px 8px;text-align:right;color:#48C549">−£${bundleDiscount.toFixed(2)}</td>
      </tr>` : ''}
      <tr>
        <td colspan="3" style="padding:8px;text-align:right;font-weight:bold;border-top:1px solid #eee">Total + VAT</td>
        <td style="padding:8px;text-align:right;font-weight:bold;border-top:1px solid #eee">£${orderTotalExVat.toFixed(2)}</td>
      </tr>`;

    const subject = `${previewBypass ? '[PREVIEW] ' : ''}Promo add-on for ${sess.customer_name || 'customer'}${sess.order_number ? ` (order ${sess.order_number})` : ''}`;
    const html = `
      <div style="font-family:Arial,sans-serif;max-width:600px">
        <div style="background:#000;color:#fff;padding:16px 20px;border-bottom:3px solid #F3D014">
          <h2 style="margin:0;font-size:18px">Promo Add-On Request</h2>
        </div>
        <div style="padding:20px">
          <p><strong>Customer:</strong> ${sess.customer_name || '?'}</p>
          ${sess.order_number ? `<p><strong>Order:</strong> ${sess.order_number}</p>` : ''}
          ${sess.approver_name ? `<p><strong>Approved by:</strong> ${sess.approver_name}</p>` : ''}
          <p><strong>Submitted:</strong> ${new Date().toLocaleString('en-GB', { timeZone: 'Europe/London' })}</p>
          <table style="width:100%;border-collapse:collapse;margin-top:16px">
            <thead><tr style="background:#f5f5f5">
              <th style="padding:8px;text-align:left">Item</th>
              <th style="padding:8px;text-align:center">Qty</th>
              <th style="padding:8px;text-align:right">Deal £ (ex VAT)</th>
              <th style="padding:8px;text-align:right">Line £ (ex VAT)</th>
            </tr></thead>
            <tbody>${itemRows}</tbody>
            <tfoot>${totalsRows}</tfoot>
          </table>
          ${bpRowResults.length > 0 ? `<p style="color:${bpRowResults.every(r => r.ok) ? '#48C549' : '#dc0032'};font-size:12px;margin-top:12px"><strong>Auto-added to BP order:</strong> ${bpRowResults.filter(r => r.ok).length}/${bpRowResults.length} item(s).${bpRowResults.some(r => !r.ok) ? '<br>Failed:<br>' + bpRowResults.filter(r => !r.ok).map(r => `• ${r.name}${r.sku ? ` (SKU ${r.sku})` : ''}: ${r.reason}`).join('<br>') : ''}</p>` : ''}
          <p style="color:#666;font-size:12px;margin-top:20px">All prices ex-VAT. PDF summary attached.</p>
        </div>
      </div>`;
    const textBody = `Promo Add-On Request

Customer: ${sess.customer_name || '?'}${sess.order_number ? `\nOrder: ${sess.order_number}` : ''}
Submitted: ${new Date().toISOString()}

${lineItems.map((l) => `- ${l.name} x ${l.qty} @ £${l.dealPriceExVat.toFixed(2)} = £${l.lineTotalExVat.toFixed(2)} (ex VAT)`).join('\n')}

Subtotal: £${subtotalExVat.toFixed(2)}
${bundleDiscountPct > 0 ? `Bundle discount (${Math.round(bundleDiscountPct * 100)}%): -£${bundleDiscount.toFixed(2)}\n` : ''}Total + VAT: £${orderTotalExVat.toFixed(2)}`;

    // Generate a PDF summary with per-row thumbnails (item image + the
    // customer's logo overlaid in the configured zone, with rotation).
    // The thumbnail mirrors what the customer saw on the approval page.
    let pdfBuffer = null;
    try {
      const pdfDoc = await PDFDocument.create();
      const page = pdfDoc.addPage([595, 842]); // A4 portrait
      const font = await pdfDoc.embedFont('Helvetica');
      const bold = await pdfDoc.embedFont('Helvetica-Bold');

      // Helpers for image fetch + embed. Detailed logging so we can
      // diagnose which item's image failed and why.
      const fetchImageBuffer = async (url) => {
        if (!url) return null;
        try {
          const r = await fetch(url, {
            signal: AbortSignal.timeout(10000),
            redirect: 'follow',
            headers: { 'User-Agent': 'Mozilla/5.0 (compatible; TuffshopBot/1.0)' },
          });
          if (!r.ok) {
            console.warn(`[promo-offer-pdf] fetch ${url} → HTTP ${r.status}`);
            return null;
          }
          const buf = Buffer.from(await r.arrayBuffer());
          const ct = r.headers.get('content-type') || 'unknown';
          console.log(`[promo-offer-pdf] fetched ${url} (${buf.length}B, content-type=${ct})`);
          return buf;
        } catch (err) {
          console.warn(`[promo-offer-pdf] fetch ${url} failed: ${err.message}`);
          return null;
        }
      };
      const embedImageGuess = async (buf, sourceUrl) => {
        if (!buf || buf.length < 4) {
          console.warn(`[promo-offer-pdf] embed: empty/short buffer for ${sourceUrl || '?'}`);
          return null;
        }
        const magic = `${buf[0].toString(16)} ${buf[1].toString(16)} ${buf[2].toString(16)} ${buf[3].toString(16)}`;
        // WebP starts "RIFF ???? WEBP" → pdf-lib can't embed natively.
        const isWebp = buf.slice(0, 4).toString('ascii') === 'RIFF' && buf.slice(8, 12).toString('ascii') === 'WEBP';
        if (isWebp) {
          console.warn(`[promo-offer-pdf] embed: WebP not supported by pdf-lib (${sourceUrl || '?'}). Use a PNG/JPG URL instead.`);
          return null;
        }
        try {
          if (buf[0] === 0x89 && buf[1] === 0x50) return await pdfDoc.embedPng(buf);
          if (buf[0] === 0xFF && buf[1] === 0xD8) return await pdfDoc.embedJpg(buf);
          try { return await pdfDoc.embedPng(buf); }
          catch (pngErr) {
            try { return await pdfDoc.embedJpg(buf); }
            catch (jpgErr) {
              console.warn(`[promo-offer-pdf] embed failed (${sourceUrl || '?'}, magic=${magic}): PNG=${pngErr.message}; JPG=${jpgErr.message}`);
              return null;
            }
          }
        } catch (err) {
          console.warn(`[promo-offer-pdf] embed ${sourceUrl || '?'}: ${err.message}`);
          return null;
        }
      };

      // Compute the (x, y) bottom-left to pass to drawImage so that
      // rotation around the bottom-left lands the image's centre at
      // (cx, cy). pdf-lib rotates around bottom-left, so we offset.
      const rotatedDrawCoords = (cx, cy, w, h, rotDeg) => {
        if (!rotDeg) return { x: cx - w / 2, y: cy - h / 2 };
        const r = (rotDeg * Math.PI) / 180;
        const cosR = Math.cos(r), sinR = Math.sin(r);
        return {
          x: cx - (w / 2) * cosR + (h / 2) * sinR,
          y: cy - (w / 2) * sinR - (h / 2) * cosR,
        };
      };

      // Pre-embed customer logos (only the variants we need).
      const variantsUsed = new Set(lineItems.map((l) => l.logoVariant || 'auto'));
      const logosByVariant = {};
      const pickLogoBuf = (v) => {
        if (v === 'dark' && sess.promo_logo_dark_data) return sess.promo_logo_dark_data;
        if (v === 'light' && sess.promo_logo_light_data) return sess.promo_logo_light_data;
        return sess.primary_logo_data || null;
      };
      for (const v of variantsUsed) {
        const buf = pickLogoBuf(v);
        if (buf) logosByVariant[v] = await embedImageGuess(Buffer.from(buf), `customer-logo-${v}`);
      }

      // Pre-fetch + embed item images (dedup by URL across line items).
      const itemImageByUrl = {};
      for (const l of lineItems) {
        if (l.imageUrl && !(l.imageUrl in itemImageByUrl)) {
          const buf = await fetchImageBuffer(l.imageUrl);
          itemImageByUrl[l.imageUrl] = buf ? await embedImageGuess(buf, l.imageUrl) : null;
        }
      }

      let y = 800;
      page.drawText('Promo Add-On Request', { x: 40, y, size: 18, font: bold });
      y -= 26;
      page.drawText(`Customer: ${sess.customer_name || '?'}`, { x: 40, y, size: 11, font });
      y -= 14;
      if (sess.order_number) { page.drawText(`Order: ${sess.order_number}`, { x: 40, y, size: 11, font }); y -= 14; }
      page.drawText(`Submitted: ${new Date().toLocaleString('en-GB', { timeZone: 'Europe/London' })}`, { x: 40, y, size: 11, font });
      y -= 22;

      // Column headers.
      page.drawText('Preview', { x: 40, y, size: 10, font: bold });
      page.drawText('Item', { x: 130, y, size: 10, font: bold });
      page.drawText('Qty', { x: 350, y, size: 10, font: bold });
      page.drawText('Deal £', { x: 410, y, size: 10, font: bold });
      page.drawText('Line £', { x: 480, y, size: 10, font: bold });
      y -= 10;
      page.drawLine({ start: { x: 40, y, }, end: { x: 555, y }, thickness: 0.5, color: rgb(0.8, 0.8, 0.8) });
      y -= 10;

      const ROW_HEIGHT = 75;
      const THUMB_SIZE = 60;
      for (const l of lineItems) {
        // y here is the TOP of the row; draw thumbnail from top-down.
        const rowTop = y;
        const rowBottom = y - ROW_HEIGHT;
        const thumbX = 40;
        const thumbY = rowBottom + (ROW_HEIGHT - THUMB_SIZE) / 2;

        // Draw item image, scaled to fit THUMB_SIZE×THUMB_SIZE.
        const itemImg = itemImageByUrl[l.imageUrl];
        let imgDims = { width: THUMB_SIZE, height: THUMB_SIZE };
        let imgDrawX = thumbX, imgDrawY = thumbY;
        if (itemImg) {
          imgDims = itemImg.scaleToFit(THUMB_SIZE, THUMB_SIZE);
          imgDrawX = thumbX + (THUMB_SIZE - imgDims.width) / 2;
          imgDrawY = thumbY + (THUMB_SIZE - imgDims.height) / 2;
          page.drawImage(itemImg, { x: imgDrawX, y: imgDrawY, width: imgDims.width, height: imgDims.height });
        } else {
          // Stub box if image couldn't be fetched.
          page.drawRectangle({ x: thumbX, y: thumbY, width: THUMB_SIZE, height: THUMB_SIZE, borderColor: rgb(0.8, 0.8, 0.8), borderWidth: 0.5 });
        }

        // Overlay customer logo at the zone (with rotation, swapped
        // dimensions for 90/270, same as the customer-facing CSS).
        const z = l.logoZone;
        const logoImg = logosByVariant[l.logoVariant || 'auto'];
        if (logoImg && z && z.width > 0 && z.height > 0) {
          // Zone in PDF coords (Y flipped vs CSS: image's visual top
          // sits at imgDrawY + imgDims.height in PDF space).
          const zoneW = (z.width / 100) * imgDims.width;
          const zoneH = (z.height / 100) * imgDims.height;
          const zoneX = imgDrawX + (z.x / 100) * imgDims.width;
          const zoneY = imgDrawY + imgDims.height - ((z.y + z.height) / 100) * imgDims.height;
          const isQuarter = z.rotation === 90 || z.rotation === 270;
          const containerW = isQuarter ? zoneH : zoneW;
          const containerH = isQuarter ? zoneW : zoneH;
          const logoFit = logoImg.scaleToFit(containerW, containerH);
          const cx = zoneX + zoneW / 2;
          const cy = zoneY + zoneH / 2;
          const { x: lx, y: ly } = rotatedDrawCoords(cx, cy, logoFit.width, logoFit.height, z.rotation || 0);
          try {
            page.drawImage(logoImg, {
              x: lx, y: ly, width: logoFit.width, height: logoFit.height,
              rotate: z.rotation ? degrees(z.rotation) : undefined,
            });
          } catch (drawErr) {
            console.warn(`[promo-offer-pdf] logo draw: ${drawErr.message}`);
          }
        }

        // Text columns aligned to thumbnail vertical centre. Prices ex-VAT.
        const textY = thumbY + THUMB_SIZE / 2 - 4;
        page.drawText(l.name.slice(0, 36), { x: 130, y: textY, size: 10, font });
        page.drawText(String(l.qty), { x: 350, y: textY, size: 10, font });
        page.drawText(l.dealPriceExVat.toFixed(2), { x: 410, y: textY, size: 10, font });
        page.drawText(l.lineTotalExVat.toFixed(2), { x: 480, y: textY, size: 10, font });

        y -= ROW_HEIGHT;
        if (y < 100) break; // ran out of page; could add multi-page later if needed
      }

      // Totals block — subtotal, optional bundle discount, final + VAT.
      y -= 6;
      page.drawLine({ start: { x: 350, y }, end: { x: 555, y }, thickness: 0.5, color: rgb(0.8, 0.8, 0.8) });
      y -= 14;
      page.drawText('Subtotal (ex VAT)', { x: 350, y, size: 10, font });
      page.drawText(`£${subtotalExVat.toFixed(2)}`, { x: 480, y, size: 10, font });
      if (bundleDiscountPct > 0) {
        y -= 14;
        page.drawText(`Bundle discount (${Math.round(bundleDiscountPct * 100)}%)`, { x: 350, y, size: 10, font, color: rgb(0.28, 0.77, 0.29) });
        page.drawText(`-£${bundleDiscount.toFixed(2)}`, { x: 480, y, size: 10, font, color: rgb(0.28, 0.77, 0.29) });
      }
      y -= 16;
      page.drawLine({ start: { x: 350, y: y + 6 }, end: { x: 555, y: y + 6 }, thickness: 0.5, color: rgb(0.8, 0.8, 0.8) });
      page.drawText('Total + VAT', { x: 380, y, size: 12, font: bold });
      page.drawText(`£${orderTotalExVat.toFixed(2)}`, { x: 480, y, size: 12, font: bold });

      pdfBuffer = Buffer.from(await pdfDoc.save());
    } catch (pdfErr) {
      console.warn('[promo-offer] PDF build failed:', pdfErr.message);
    }

    // In preview mode the operator can redirect this test email to a chosen
    // address (the "send test to" box on a ?preview=1 link); otherwise it
    // always goes to the configured notify inbox. The override is ignored
    // for real customer submissions so production always notifies sales.
    const emailLooksValid = (e) => typeof e === 'string' && /^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(e.trim());
    const promoEmailTo = (previewBypass && emailLooksValid(testEmail))
      ? testEmail.trim()
      : (process.env.PROMO_OFFER_NOTIFY_EMAIL || 'sales@tuffshop.co.uk');

    // Send email. Best-effort: failure doesn't block the customer's response.
    if (process.env.SMTP_PASS) {
      try {
        const transporter = nodemailer.createTransport({
          host: process.env.SMTP_SERVER || 'mail-eu.smtp2go.com',
          port: parseInt(process.env.SMTP_PORT || '2525'),
          secure: false,
          auth: { user: process.env.SMTP_USERNAME || 'tuffshop.co.uk', pass: process.env.SMTP_PASS },
        });
        const filename = `Promo-AddOn-${sess.order_number || 'order'}.pdf`;
        await transporter.sendMail({
          from: `"Tuffshop Proofs" <${process.env.SENDER_EMAIL || 'noreply@tuffshop.co.uk'}>`,
          to: promoEmailTo,
          subject,
          html,
          text: textBody,
          attachments: pdfBuffer ? [{ filename, content: pdfBuffer, contentType: 'application/pdf' }] : [],
        });
        console.log(`[promo-offer] uptake email sent for ${sess.order_number || approvalSessionId} → ${promoEmailTo}`);
      } catch (mailErr) {
        console.error('[promo-offer] email send failed:', mailErr.message);
      }
    }

    // Attach the same PDF to the BP order if we have one. Skipped in
    // preview mode so test submissions don't pollute real BP orders.
    if (pdfBuffer && sess.order_number && !previewBypass) {
      try {
        const filename = `Promo-AddOn-${sess.order_number}.pdf`;
        const r = await bpAttachFileToOrder(sess.order_number, filename, pdfBuffer, 'application/pdf');
        if (r.success) console.log(`[promo-offer] PDF attached to BP order ${sess.order_number}`);
        else console.warn(`[promo-offer] BP attach failed:`, r);
      } catch (attachErr) {
        console.warn('[promo-offer] BP attach error:', attachErr.message);
      }
    }

    // "Pay Now Online" link — OFF for real customers until PROMO_PAYMENT_ENABLED=true,
    // but always built for preview submits so the team can test the journey.
    // Real submits only offer it if a promo item actually got added to the order.
    // PROMO_PAYMENT_TEST_ORDERS: comma-separated order numbers that get the live
    // link even while the global flag is off — for testing one real order at a time.
    let paymentUrl = null;
    const paymentEnabled = String(process.env.PROMO_PAYMENT_ENABLED ?? 'false').toLowerCase() === 'true';
    const testOrders = String(process.env.PROMO_PAYMENT_TEST_ORDERS ?? '')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean);
    const isTestOrder = sess.order_number && testOrders.includes(String(sess.order_number));
    if (sess.order_number && (paymentEnabled || isTestOrder || previewBypass)) {
      const anyAdded = previewBypass ? true : bpRowResults.some((r) => r.ok);
      if (anyAdded) paymentUrl = await buildOrderPaymentLink(sess.order_number);
    }

    res.json({ success: true, total: orderTotal, lineCount: lineItems.length, emailedTo: process.env.SMTP_PASS ? promoEmailTo : null, paymentUrl });
  } catch (err) {
    console.error('[promo-offer] submit failed:', err.message);
    if (!res.headersSent) res.status(500).json({ error: err.message });
  }
});

// GET /api/promo-offer/uptake — report of real (non-preview) submissions.
// Returns per-item totals (units + value at deal price ex VAT, before any
// bundle discount) and the most recent submissions, for the admin view.
app.get('/api/promo-offer/uptake', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query(
      `SELECT id, approval_session_id, order_number, customer_name, items, submitted_at
         FROM promo_offer_uptake
        ORDER BY submitted_at DESC`
    );

    // Aggregate per item across every submission. `items` is the JSONB
    // array of line items recorded at submit time.
    const byItem = new Map(); // name -> { itemId, name, units, valueExVat, orders }
    let totalUnits = 0;
    let totalValueExVat = 0;
    for (const row of r.rows) {
      const lines = Array.isArray(row.items) ? row.items : [];
      for (const l of lines) {
        const key = l.name || `#${l.itemId}`;
        const qty = Number(l.qty) || 0;
        const lineValue = Number(l.lineTotalExVat) || 0;
        const agg = byItem.get(key) || { itemId: l.itemId ?? null, name: key, units: 0, valueExVat: 0, orders: 0 };
        agg.units += qty;
        agg.valueExVat += lineValue;
        agg.orders += 1;
        byItem.set(key, agg);
        totalUnits += qty;
        totalValueExVat += lineValue;
      }
    }

    const totals = Array.from(byItem.values()).sort((a, b) => b.units - a.units);
    const recent = r.rows.slice(0, 50).map((row) => ({
      id: row.id,
      sessionId: row.approval_session_id,
      orderNumber: row.order_number,
      customerName: row.customer_name,
      submittedAt: row.submitted_at,
      items: (Array.isArray(row.items) ? row.items : []).map((l) => ({
        name: l.name, qty: Number(l.qty) || 0, lineTotalExVat: Number(l.lineTotalExVat) || 0,
      })),
    }));

    res.json({
      submissionCount: r.rows.length,
      totalUnits,
      totalValueExVat,
      totals,
      recent,
    });
  } catch (err) {
    console.error('[promo-offer] uptake report failed:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// GET /api/promo-offer/send-log?days=14 — for each proof sent in the window,
// whether it carried the promo offer (offer enabled) or not (operator ticked
// "disable promo offer"), plus whether the customer actually bought (uptake).
// Lets the operator see the reach/hit rate of the up-sell.
app.get('/api/promo-offer/send-log', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const days = Math.min(Math.max(parseInt(req.query.days, 10) || 14, 1), 90);
    const r = await pool.query(
      `SELECT s.id, s.order_number, s.customer_name, s.created_at, s.status,
              s.promo_offer_disabled,
              EXISTS (SELECT 1 FROM promo_offer_uptake u WHERE u.approval_session_id = s.id) AS converted
         FROM approval_sessions s
        WHERE s.created_at > NOW() - ($1 || ' days')::interval
        ORDER BY s.created_at DESC`,
      [String(days)]
    );
    const rows = r.rows;
    const total = rows.length;
    const sent = rows.filter((x) => !x.promo_offer_disabled).length;
    const converted = rows.filter((x) => x.converted).length;
    const approved = rows.filter((x) => x.status === 'approved').length;
    const pct = (n, d) => (d ? Math.round((n / d) * 1000) / 10 : 0);
    res.json({
      days,
      generatedAt: new Date().toISOString(),
      summary: {
        total,
        sent,
        notSent: total - sent,
        sentRatePct: pct(sent, total),     // % of proofs that carried the offer
        approved,
        converted,                          // sent AND customer bought a promo item
        convertRateOfSentPct: pct(converted, sent),
      },
      jobs: rows.map((x) => ({
        sessionId: x.id,
        orderNumber: x.order_number,
        customerName: x.customer_name,
        createdAt: x.created_at,
        status: x.status,
        sent: !x.promo_offer_disabled,
        converted: !!x.converted,
      })),
    });
  } catch (err) {
    console.error('[promo-offer] send-log failed:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// DELETE /api/promo-offer/uptake/:id — remove a single uptake row (e.g. a
// test submission added during setup). Internal admin tool; no undo.
app.delete('/api/promo-offer/uptake/:id', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  const id = parseInt(req.params.id, 10);
  if (!Number.isInteger(id)) return res.status(400).json({ error: 'invalid id' });
  try {
    const r = await pool.query('DELETE FROM promo_offer_uptake WHERE id = $1', [id]);
    res.json({ success: true, deleted: r.rowCount });
  } catch (err) {
    console.error('[promo-offer] uptake delete failed:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// EPS → PNG conversion (skip the manual Illustrator step)
// ============================================================
// POST /api/convert-eps with { dataBase64 } returns { pngBase64, bytes }.
// Pipes the EPS into Ghostscript via stdin, captures the PNG from stdout.
// Requires `gs` on PATH on the backend host — Render's Node images do
// include it. If we ever see "ENOENT" / "Ghostscript not installed",
// the deploy environment changed.
// Ghostscript can spike memory on rasterisation. On small Render
// instances, 4+ concurrent gs processes will OOM/stall and produce
// the "fetches never complete" symptom we saw. Single-slot queue:
// requests wait their turn instead of fighting for resources.
let epsConvertBusy = false;
const epsConvertWaiters = [];
async function acquireEpsSlot() {
  if (!epsConvertBusy) { epsConvertBusy = true; return; }
  return new Promise((resolve) => epsConvertWaiters.push(resolve));
}
function releaseEpsSlot() {
  const next = epsConvertWaiters.shift();
  if (next) next();
  else epsConvertBusy = false;
}

app.post('/api/convert-eps', async (req, res) => {
  const reqId = Math.random().toString(36).slice(2, 8);
  try {
    const { dataBase64, dpi } = req.body || {};
    if (!dataBase64) return res.status(400).json({ error: 'dataBase64 required' });
    const epsBuffer = Buffer.from(dataBase64, 'base64');
    if (epsBuffer.length === 0) return res.status(400).json({ error: 'empty file' });
    const resolution = Math.min(Math.max(parseInt(dpi, 10) || 300, 72), 600);

    console.log(`[convert-eps:${reqId}] received, eps=${epsBuffer.length}B, dpi=${resolution}, queue=${epsConvertWaiters.length}`);
    const acquireStart = Date.now();
    await acquireEpsSlot();
    const waitedMs = Date.now() - acquireStart;
    if (waitedMs > 50) console.log(`[convert-eps:${reqId}] waited ${waitedMs}ms in queue`);

    // If the client gave up while we were queued, no point starting gs.
    if (res.writableEnded || res.destroyed) {
      console.warn(`[convert-eps:${reqId}] client gone before slot, skipping`);
      releaseEpsSlot();
      return;
    }

    const gs = spawn('gs', [
      '-dNOPAUSE',
      '-dBATCH',
      '-dQUIET',
      '-dEPSCrop',           // crop to bounding box, no whitespace
      '-sDEVICE=pngalpha',   // transparent PNG output
      `-r${resolution}`,
      '-sOutputFile=-',      // stdout
      '-',                    // stdin
    ]);

    const chunks = [];
    const errChunks = [];
    gs.stdout.on('data', (c) => chunks.push(c));
    gs.stderr.on('data', (c) => errChunks.push(c));
    // Drain gs.stdout/stderr to /dev/null even after we've decided to
    // ignore them, otherwise an unconsumed pipe can backpressure gs.
    gs.stdout.on('error', (err) => console.warn('[convert-eps] stdout error:', err.message));
    gs.stderr.on('error', (err) => console.warn('[convert-eps] stderr error:', err.message));

    let responded = false;
    const startedAt = Date.now();
    // Guarded response write: if the client has already disconnected
    // (writableEnded / destroyed), res.json() throws EPIPE — which
    // bubbles up as an uncaught socket error and can crash the Node
    // process. Skip the write in that case.
    const finish = (status, payload) => {
      if (responded) return;
      responded = true;
      clearTimeout(timeoutHandle);
      try { if (!gs.killed) gs.kill('SIGKILL'); } catch {}
      releaseEpsSlot();
      const tookMs = Date.now() - startedAt;
      console.log(`[convert-eps:${reqId}] done in ${tookMs}ms, status=${status}`);
      if (res.writableEnded || res.destroyed) {
        console.warn(`[convert-eps:${reqId}] client gone, skipping response write`);
        return;
      }
      try {
        res.status(status).json(payload);
      } catch (err) {
        console.warn(`[convert-eps:${reqId}] response write failed:`, err.message);
      }
    };

    // Hard timeout. EPS rendering rarely takes more than a few seconds;
    // anything longer almost certainly means a malformed file is making
    // gs hang waiting for input.
    const TIMEOUT_MS = 30000;
    const timeoutHandle = setTimeout(() => {
      console.warn(`[convert-eps] timeout after ${TIMEOUT_MS}ms — killing gs`);
      finish(504, { error: `Ghostscript timed out after ${TIMEOUT_MS}ms — EPS may be malformed.` });
    }, TIMEOUT_MS);

    // Client disconnected before we finished (closed tab, navigated
    // away, fetch aborted). Kill gs so we don't waste CPU and mark the
    // request as already-handled so finish() won't try to write to a
    // dead socket — that's what was producing the EPIPE Socket errors
    // in the Render logs.
    req.on('close', () => {
      if (!responded) {
        console.warn('[convert-eps] client disconnected mid-request — aborting gs');
        responded = true;
        clearTimeout(timeoutHandle);
        try { if (!gs.killed) gs.kill('SIGKILL'); } catch {}
      }
    });

    res.on('error', (err) => {
      console.warn('[convert-eps] response stream error:', err.message);
    });

    gs.on('error', (err) => {
      if (err.code === 'ENOENT') {
        return finish(503, { error: 'Ghostscript not installed on backend (gs binary missing).' });
      }
      return finish(500, { error: err.message });
    });

    gs.stdin.on('error', (err) => {
      // EPIPE here means gs exited before we finished writing — close
      // handler will fire shortly with the real exit code, so just log.
      console.warn('[convert-eps] stdin error:', err.message);
    });

    gs.on('close', (code) => {
      if (code !== 0) {
        const stderr = Buffer.concat(errChunks).toString().slice(0, 500);
        return finish(500, { error: `Ghostscript exit ${code}: ${stderr || '(no stderr)'}` });
      }
      const png = Buffer.concat(chunks);
      if (png.length === 0) {
        return finish(500, { error: 'Ghostscript produced empty output' });
      }
      return finish(200, { success: true, pngBase64: png.toString('base64'), bytes: png.length });
    });

    gs.stdin.write(epsBuffer, (writeErr) => {
      if (writeErr) console.warn('[convert-eps] stdin write callback error:', writeErr.message);
    });
    gs.stdin.end();
  } catch (err) {
    console.error(`[convert-eps:${reqId}] handler error:`, err.message);
    // Best-effort slot release in case we crashed after acquiring.
    if (epsConvertBusy) {
      try { releaseEpsSlot(); } catch {}
    }
    if (!res.headersSent) {
      try { res.status(500).json({ error: err.message }); } catch {}
    }
  }
});

// ============================================================
// BP Order Attachments — staging + push to Brightpearl
// ============================================================
// Operator uploads scanned thread-colour sheet and embroidery digitised
// file during mockup creation; both stage here until the "Attach to BP"
// button fires. On successful BP upload, rows are deleted (this table is
// temporary staging, not an archive — the signed PDF in approval_sessions
// is the audit copy).

const VALID_ATTACHMENT_KINDS = ['scanned_sheet', 'embroidery_file'];

// Stamp the customer's signature + name + IP onto every product page of
// a proof PDF, mirroring /api/approval-sessions/:id/download. Returns
// the stamped bytes, or the original on any stamp failure. No stamp
// applied if there's nothing to stamp (returns original unchanged).
async function stampSignatureOntoPdf(pdfBytes, { approverName, signatureData, submitterIp, logoPositions }) {
  if (!approverName && !signatureData) return pdfBytes;
  try {
    const pdfDoc = await PDFDocument.load(pdfBytes);
    const pages = pdfDoc.getPages();
    const positions = typeof logoPositions === 'string' ? JSON.parse(logoPositions) : logoPositions;

    let sigImage = null;
    if (signatureData) {
      try {
        const sigBase64 = signatureData.replace(/^data:image\/png;base64,/, '');
        const sigBytes = Buffer.from(sigBase64, 'base64');
        sigImage = await pdfDoc.embedPng(sigBytes);
      } catch {}
    }

    const stampW = 150;
    const stampH = 50;
    const stampX = 179 + 373 - stampW;
    const stampY = 296;
    const borderW = 2;
    const yellow = rgb(0.95, 0.82, 0.08);
    const black = rgb(0, 0, 0);

    const stampedPages = new Set();
    for (const pos of (positions || [])) {
      const pageIdx = (pos.page || 1) - 1;
      if (pageIdx >= pages.length || stampedPages.has(pageIdx)) continue;
      stampedPages.add(pageIdx);
      const page = pages[pageIdx];

      page.drawRectangle({
        x: stampX, y: stampY, width: stampW, height: stampH,
        borderColor: yellow, borderWidth: borderW,
        color: rgb(1, 1, 1), opacity: 0.25,
      });

      if (sigImage) {
        const sigAreaH = stampH - 14;
        const sigDims = sigImage.scale(1);
        const sigScale = Math.min((stampW - 8) / sigDims.width, sigAreaH / sigDims.height);
        const sigW = sigDims.width * sigScale;
        const sigH = sigDims.height * sigScale;
        page.drawImage(sigImage, {
          x: stampX + (stampW - sigW) / 2,
          y: stampY + 14 + (sigAreaH - sigH) / 2,
          width: sigW, height: sigH,
        });
      }

      if (approverName) {
        page.drawText(approverName, { x: stampX + 4, y: stampY + 4, size: 6, color: black });
      }
      if (submitterIp) {
        const ipText = submitterIp;
        const ipX = stampX + stampW - 4 - (ipText.length * 3.2);
        page.drawText(ipText, { x: ipX, y: stampY + 4, size: 6, color: black });
      }
    }

    return Buffer.from(await pdfDoc.save());
  } catch (err) {
    console.error('[stamp] signature overlay failed, returning unsigned PDF:', err.message);
    return pdfBytes;
  }
}

// Stage a single supplementary file for a BP order.
// Body: { bpOrderId, kind, filename, mimeType, dataBase64 }
app.post('/api/bp-order-attachments', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const { bpOrderId, kind, filename, mimeType, dataBase64 } = req.body;
    if (!bpOrderId || !kind || !filename || !dataBase64) {
      return res.status(400).json({ error: 'bpOrderId, kind, filename, dataBase64 are required' });
    }
    if (!VALID_ATTACHMENT_KINDS.includes(kind)) {
      return res.status(400).json({ error: `kind must be one of ${VALID_ATTACHMENT_KINDS.join(', ')}` });
    }
    const buf = Buffer.from(dataBase64, 'base64');
    // All kinds (scanned_sheet, embroidery_file) dedup by filename —
    // same name at multiple positions = one row = one BP upload;
    // different filenames coexist as separate rows.
    await pool.query(
      `INSERT INTO bp_order_attachments (bp_order_id, kind, filename, mime_type, data)
       VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (bp_order_id, kind, filename)
       DO UPDATE SET mime_type = EXCLUDED.mime_type,
                     data = EXCLUDED.data, uploaded_at = NOW()`,
      [String(bpOrderId), kind, filename, mimeType || null, buf]
    );
    res.json({ success: true, bytes: buf.length });
  } catch (err) {
    console.error('[bp-attachments] upload failed:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// List staged attachments for an order (metadata only — no file bytes).
app.get('/api/bp-order-attachments/:bpOrderId', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query(
      `SELECT id, kind, filename, mime_type, octet_length(data) AS size_bytes, uploaded_at
         FROM bp_order_attachments WHERE bp_order_id = $1 ORDER BY uploaded_at`,
      [String(req.params.bpOrderId)]
    );
    res.json({ attachments: r.rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Delete a single staged attachment (e.g. operator re-uploads).
app.delete('/api/bp-order-attachments/:id', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const r = await pool.query(`DELETE FROM bp_order_attachments WHERE id = $1`, [req.params.id]);
    res.json({ success: true, deleted: r.rowCount });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Push everything to Brightpearl.
// Body: { bpOrderId, approvalSessionId }
// Fetches signed PDF from approval_sessions + all staged attachments from
// bp_order_attachments, uploads each to BP via the legacy web endpoint,
// and on full success deletes the staged rows. Returns per-file status.
app.post('/api/brightpearl/attach-files', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'Database not configured' });
  try {
    const { bpOrderId, approvalSessionId } = req.body;
    if (!bpOrderId) return res.status(400).json({ error: 'bpOrderId required' });

    const files = [];

    // 1. Proof PDF from approval_sessions (optional — not every attach
    //    is post-approval; we accept the call without it). If the
    //    customer has signed (approver_name or signature_data present),
    //    overlay the signature stamp before attaching so production gets
    //    the signed-off version. Otherwise the raw unsigned proof goes up.
    if (approvalSessionId) {
      const sessRes = await pool.query(
        `SELECT pdf_data, order_number, customer_name, status,
                approver_name, signature_data, submitter_ip, logo_positions
           FROM approval_sessions WHERE id = $1`,
        [approvalSessionId]
      );
      if (sessRes.rowCount === 0) {
        return res.status(404).json({ error: 'approval session not found' });
      }
      const sess = sessRes.rows[0];
      if (sess.pdf_data) {
        const orderRef = sess.order_number || bpOrderId;
        const isSigned = !!(sess.approver_name || sess.signature_data);
        const pdfBuffer = await stampSignatureOntoPdf(sess.pdf_data, {
          approverName: sess.approver_name,
          signatureData: sess.signature_data,
          submitterIp: sess.submitter_ip,
          logoPositions: sess.logo_positions,
        });
        files.push({
          source: 'approval_session',
          kind: isSigned ? 'signed_pdf' : 'unsigned_proof',
          filename: `${orderRef}-${isSigned ? 'Signed-Proof' : 'Proof'}.pdf`,
          mimeType: 'application/pdf',
          buffer: pdfBuffer,
        });
      }
    }

    // 2. Staged attachments from bp_order_attachments.
    const stagedRes = await pool.query(
      `SELECT id, kind, filename, mime_type, data
         FROM bp_order_attachments WHERE bp_order_id = $1 ORDER BY uploaded_at`,
      [String(bpOrderId)]
    );
    for (const row of stagedRes.rows) {
      files.push({
        source: 'staged',
        stagedId: row.id,
        kind: row.kind,
        filename: row.filename,
        mimeType: row.mime_type || 'application/octet-stream',
        buffer: row.data,
      });
    }

    if (files.length === 0) {
      return res.status(400).json({ error: 'no files to attach (no signed PDF and no staged attachments)' });
    }

    // 3. Upload each to BP. Continue past individual failures so partial
    //    success is reported back rather than aborting the whole batch.
    const results = [];
    for (const f of files) {
      try {
        const r = await bpAttachFileToOrder(bpOrderId, f.filename, f.buffer, f.mimeType);
        results.push({ ...stripBuffer(f), ...r });
      } catch (err) {
        console.error(`[bp-attach] ${f.filename} failed:`, err.message);
        results.push({ ...stripBuffer(f), success: false, error: err.message });
      }
    }

    // 4. Clean up staged rows that uploaded successfully. Failures stay
    //    in place so the operator can retry.
    const successfulStagedIds = results
      .filter((r) => r.source === 'staged' && r.success)
      .map((r) => r.stagedId);
    if (successfulStagedIds.length) {
      await pool.query(
        `DELETE FROM bp_order_attachments WHERE id = ANY($1::int[])`,
        [successfulStagedIds]
      );
    }

    const allOk = results.every((r) => r.success);
    res.json({ success: allOk, results });
  } catch (err) {
    console.error('[bp-attach] orchestrator failed:', err.message);
    res.status(500).json({ error: err.message });
  }
});

function stripBuffer({ buffer, ...rest }) {
  return rest;
}

// ============================================================
// Purchasing automation (Phase A) — build supplier POs from Brightpearl demand.
// Runs against the TEST account (env BP_TEST_ACCOUNT/APP_REF/TOKEN). See
// purchasingAuto.js. Sequencing: create-po builds a "Pending PO"; finalize
// (post supplier-portal placement) strips the tag + flips status.
// ============================================================
function requirePurchasing(res) {
  if (!purchasingAuto.isConfigured()) {
    res.status(503).json({ error: 'Purchasing automation not configured (set BP_TEST_APP_REF and BP_TEST_TOKEN)' });
    return false;
  }
  return true;
}
const parseOrderIds = (v) => (v ? String(v).split(',').map((s) => parseInt(s.trim(), 10)).filter(Boolean) : null);

// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [ROUTES: 34 purchasing route(s)]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
app.get('/api/purchasing/suppliers', (req, res) => {
  if (!requirePurchasing(res)) return;
  res.json({ suppliers: Object.keys(purchasingAuto.SUPPLIERS) });
});

// Read-only: what would go on this supplier's PO right now.
app.get('/api/purchasing/preview', async (req, res) => {
  if (!requirePurchasing(res)) return;
  try {
    res.json(await purchasingAuto.preview(req.query.supplier, parseOrderIds(req.query.orderIds)));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// Read-only demand preview against the LIVE account (go-live verification).
// GET-only path — creates/changes NOTHING. Proves which orders the demand filter
// picks up for a supplier before any live writes are enabled.
app.get('/api/purchasing/preview-live', async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) {
    return res.status(503).json({ error: 'Live Brightpearl creds not configured (BRIGHTPEARL_APP_REF / BRIGHTPEARL_API_TOKEN / BRIGHTPEARL_ACCOUNT_ID)' });
  }
  if (!req.query.supplier) return res.status(400).json({ error: 'supplier query param required' });
  try {
    res.json(await purchasingAuto.previewLive(req.query.supplier, parseOrderIds(req.query.orderIds)));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// Read-only: BP Low Inventory report (reorder replenishment) for a supplier/brand.
// Scrapes the legacy web report via the authenticated session; Open SO scoped to
// real statuses (all SO statuses except Draft/Quote(1), Quote sent(18), Order
// Confirmation Sent(60)). Nothing is written.
app.get('/api/purchasing/debug-lowstock', async (req, res) => {
  try {
    const { fetchLowInventory } = await import('./lowInventory.js');
    const exclude = req.query.exclude ? parseOrderIds(req.query.exclude) : purchasingAuto.NON_DEMAND_SO_STATUS_IDS;
    let statusIds = [];
    try { statusIds = await purchasingAuto.liveSalesOrderStatusIds(exclude); } catch (e) { /* fall back to report default */ }
    const r = await fetchLowInventory({
      supplierId: req.query.supplierId != null ? req.query.supplierId : 37419,
      manufacturerId: req.query.manufacturerId,
      statusIds,
      numResults: req.query.n ? parseInt(req.query.n, 10) : undefined,
    });
    const toOrder = r.rows.filter((x) => x.orderQty > 0);
    if (req.query.sku) {
      const want = req.query.sku.toString().toUpperCase();
      const match = r.rows.filter((x) => String(x.sku || '').toUpperCase().includes(want));
      let headerCells = null, rowCells = null;
      if (req.query.raw) {
        const ct = (h) => String(h || '').replace(/<[^>]*>/g, ' ').replace(/&nbsp;/gi, ' ').replace(/\s+/g, ' ').trim();
        const trs = (r.html || '').match(/<tr[\s\S]*?<\/tr>/gi) || [];
        for (const tr of trs) {
          const cells = (tr.match(/<t[dh][\s\S]*?<\/t[dh]>/gi) || []).map(ct);
          if (!headerCells && cells.some((c) => /Minimum Stock/i.test(c)) && cells.some((c) => /Open SO/i.test(c))) headerCells = cells;
          if (!rowCells && cells.some((c) => c.toUpperCase() === want)) rowCells = cells;
          if (headerCells && rowCells) break;
        }
      }
      return res.json({ status: r.status, statusIdsCount: statusIds.length, rowCount: r.rows.length, matches: match, headerCells, rowCells });
    }
    res.json({
      status: r.status, isLogin: r.isLogin, htmlLen: r.htmlLen, url: r.url,
      statusIdsCount: statusIds.length,
      rowCount: r.rows.length,
      toOrderCount: toOrder.length,
      toOrderUnits: toOrder.reduce((a, x) => a + x.orderQty, 0),
      sample: (req.query.all ? toOrder : toOrder.slice(0, 30)),
      rawSnippet: req.query.raw ? (r.html || '').slice(0, 2000) : undefined,
    });
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// READ-ONLY: would keying row selection on the product's PRIMARY SUPPLIER pick up more (or less)
// than the current name regex? ?supplier=UNEEK[&limitOrders=]. Writes nothing, orders nothing.
app.get('/api/purchasing/detect-compare', async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  try {
    res.json(await purchasingAuto.compareDetectLive(req.query.supplier || 'UNEEK', { limitOrders: req.query.limitOrders ? parseInt(req.query.limitOrders, 10) : 0 }));
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// Carry-forward lines for a supplier's NEXT order — things owed that BP demand will never ask for
// again because the sales order is already finalised. GET to list, POST to add.
// POST { supplier, sku, qty, note }   qty is in the SUPPLIER'S units and is sent RAW.
// Carry-forward lines (pendingLines.js). ?supplier=X lists one supplier; no supplier lists every
// open line for the hub. ?all=1 includes consumed ones. POST { supplier, sku, qty, note?, soId?,
// addedBy? } — qty in Brightpearl units (Blaklader: pieces, raw). PATCH { qty | note | remove |
// consumedPoId } — remove only for a line added in error; a line bought by hand gets consumedPoId.
app.get('/api/purchasing/pending-lines', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  try {
    if (!req.query.supplier) return res.json({ supplier: null, lines: await purchasingSchedule.listAllPendingLines(pool, { includeConsumed: req.query.all != null }) });
    res.json({ supplier: String(req.query.supplier).toUpperCase(),
      lines: await purchasingSchedule.listPendingLines(pool, req.query.supplier, { includeConsumed: req.query.all != null }) });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.post('/api/purchasing/pending-lines', express.json(), async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  const b = req.body || {};
  if (!b.supplier || !b.sku || !(Number(b.qty) > 0)) return res.status(400).json({ error: 'supplier, sku and qty>0 required' });
  try { res.json(await purchasingSchedule.addPendingLine(pool, { supplier: b.supplier, sku: b.sku, qty: b.qty, note: b.note, soId: b.soId, addedBy: b.addedBy || req.get('x-hub-user') || 'api' })); }
  catch (e) { res.status(500).json({ error: e.message }); }
});

// PATCH a carry-forward line: { qty } / { note } / { remove: true }. Consumed lines are immutable.
app.patch('/api/purchasing/pending-lines/:id', express.json(), async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  try { res.json(await purchasingSchedule.updatePendingLine(pool, Number(req.params.id), req.body || {})); }
  catch (e) { res.status(500).json({ error: e.message }); }
});

// Set ONE PO row unit cost (delete + re-add, tax preserved). Dry-run unless execute:true;
// expectCurrent guards against repricing a row that has already moved.

// Remove ONE row from a PO, addressed by SKU rather than rowId. Needed when a line turns out to be
// unorderable — on PO 483708 the Y-Shield H3 White hard hat was out of stock at the supplier with no
// back-order route, so the PO had to stop claiming it was on order.
// /api/debug/bp-row-delete exists but drives the Brightpearl WEB UI and returned "order form not
// found on the page"; this goes at the API instead. Refuses unless exactly one row carries the SKU,
// and (optionally) unless the quantity matches expectQty — deleting the wrong row of a PO is not
// something to leave to a typo. Dry-run unless execute:true.
// body: { poId, sku, expectQty, execute }
// Add a TEXT/misc row (productId 1000) to a PO — value for invoice matching, no stock expectation.
// Add a real STOCK row to a PO by SKU — for putting back a row removed in error.
app.post('/api/purchasing/add-po-product-row-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  const b = req.body || {};
  try { res.json(await purchasingAuto.addPoProductRowLive({ poId: Number(b.poId), sku: b.sku, qty: b.qty, unitCost: b.unitCost, execute: b.execute === true })); }
  catch (e) { res.status(400).json({ error: e.message }); }
});
app.post('/api/purchasing/add-po-misc-row-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  const b = req.body || {};
  try { res.json(await purchasingAuto.addPoMiscRowLive({ poId: Number(b.poId), name: b.name, net: b.net, qty: b.qty, taxCode: b.taxCode, execute: b.execute === true })); }
  catch (e) { res.status(400).json({ error: e.message }); }
});
app.post('/api/purchasing/remove-po-row-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  const b = req.body || {};
  try { res.json(await purchasingAuto.removePoRowLive({ poId: Number(b.poId), sku: b.sku, expectQty: b.expectQty, execute: b.execute === true })); }
  catch (e) { res.status(400).json({ error: e.message }); }
});
app.post('/api/purchasing/set-po-row-cost-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  const b = req.body || {};
  try { res.json(await purchasingAuto.setPoRowCostLive({ poId: Number(b.poId), sku: b.sku, unitCost: b.unitCost, expectCurrent: b.expectCurrent, execute: b.execute === true })); }
  catch (e) { res.status(400).json({ error: e.message }); }
});

// LIVE combined PO (SO demand + =====LOW INV==== separator + reorder replenishment).
// DRY-RUN by default — returns the full plan and writes NOTHING. Writes only when
// the body has { execute: true }.
app.post('/api/purchasing/create-combo-po-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  try {
    const b = req.body || {};
    res.json(await purchasingAuto.createComboPOLive({
      supplierKey: b.supplier || 'FRISTADS',
      contactId: b.contactId, priceListId: b.priceListId, poField: b.poField,
      lowInvSupplierId: b.lowInvSupplierId, reference: b.reference,
      padToThreshold: b.padToThreshold, padMaxPct: b.padMaxPct,
      fillExistingPoId: b.fillExistingPoId,
      logPool: pool,
      execute: b.execute === true,
    }));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// Preview the email a supplier PO would send — re-gathers the live combo demand (SO + low-inv,
// dry, NO PO created) and emails the exact PO email to `to`. Used to review before a real send.
// body: { supplier, to, send?, poId? }. send:true actually emails `to`; else returns a preview.
app.post('/api/purchasing/email-po-preview', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  try {
    const b = req.body || {};
    const supplier = String(b.supplier || 'UNEEK');
    const plan = await purchasingAuto.createComboPOLive({ supplierKey: supplier.toUpperCase(), execute: false });
    const lines = [...(plan.soLines || []), ...(plan.lowLines || [])]
      .filter((l) => String(l.productId) !== '1000' && l.sku)
      .map((l) => ({ sku: String(l.sku), name: l.name, qty: l.qty }));
    if (!lines.length) return res.json({ supplier, reason: 'no demand to order', lineCount: 0 });
    const poId = b.poId || 'PREVIEW';
    const email = await sendPurchaseOrderEmail(supplier, poId, lines, { to: b.to, send: b.send === true });
    res.json({ supplier, poId, soLines: (plan.soLines || []).length, lowLines: (plan.lowLines || []).length, lineCount: lines.length, units: lines.reduce((a, l) => a + l.qty, 0), email });
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// Demand audit log — why a PO ordered the quantities it did. Every SO-demand line the flow
// considered is recorded at PO-creation time with its ordered/allocated/fulfilled/on-order/
// in-stock → to-order figures. Query by PO (?po=), SKU (?sku=), or recent days (?days=).
//   to-order = ordered − allocated − fulfilled − on-order  (in-stock is NOT subtracted)
// Re-send a discontinued notice whose email never arrived. As far as purchasing goes this is
// read-only: it re-sends the message the run already computed, from the stored log row. Nothing is
// re-detected, re-ordered or re-placed. body: { errorId }
app.post('/api/purchasing/discontinued-resend', express.json(), async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  const errorId = (req.body && req.body.errorId) || req.query.errorId;
  if (!errorId) return res.status(400).json({ error: 'errorId required (the "discontinued" row in the error log)' });
  try {
    res.json(await purchasingSchedule.resendDiscontinuedNotice({ pool, errorId }));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// ── WHAT IS BLOCKING AN ORDER, ITEM BY ITEM ─────────────────────────────────
// A run is usually abandoned over ONE line, and the basket guard is right to refuse a short order —
// but the offending item is then buried in a context blob, in JSON inside the message, or only in
// the supplier's own words, so every occurrence has meant reading raw error rows by hand.
//
// Each blocked line is joined to the SALES ORDERS waiting on it (demand_log by PO + SKU), because
// "125949-171-406 is stuck" is a puzzle and "SO 488357 is waiting for a coverall in Medium" is a
// job. ?days= (default 14), ?supplier=, ?all=1 to include rows already handled.
// The same set the hub calls "placed": 7 Placed with supplier, 8 Received, 45 Back order,
// 68 Invoice received, 86. Anything here means the order reached the supplier, so a line that
// failed on the way is history rather than a job.
const PLACED_PO_STATUSES = new Set([7, 8, 45, 68, 86]);
app.get('/api/purchasing/blocked-lines', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  try {
    const { extractBlockedLines } = await import('./blockedLines.js');
    const days = Math.min(parseInt(req.query.days, 10) || 14, 90);
    const params = [days];
    let where = `severity = 'error' AND created_at > now() - ($1 || ' days')::interval`;
    if (req.query.supplier) { params.push(String(req.query.supplier).toUpperCase()); where += ` AND upper(supplier) = $${params.length}`; }
    if (!req.query.all) where += ' AND handled_at IS NULL';
    await purchasingSchedule.ensureErrorTable(pool);
    const r = await pool.query(
      `SELECT id, supplier, step, message, context, created_at, handled_at, handled_by, handled_note
       FROM purchasing_error_log WHERE ${where} ORDER BY id DESC LIMIT 300`, params);

    // Who is waiting. One query for every PO in play rather than one per line.
    const poIds = [...new Set(r.rows.map((x) => x.context && x.context.poId).filter(Boolean).map(Number))];
    const waiting = new Map();      // "poId|SKU" -> Map(soId -> { soId, qty, name })
    const poHasDemand = new Set();  // POs we have ANY demand rows for, so "no match" can be told from "no data"
    if (poIds.length) {
      try {
        const d = await pool.query(
          `SELECT po_id, so_id, sku, name, ordered FROM demand_log WHERE po_id = ANY($1::int[]) AND so_id IS NOT NULL`, [poIds]);
        for (const row of d.rows) {
          const k = `${row.po_id}|${String(row.sku || '').toUpperCase()}`;
          poHasDemand.add(Number(row.po_id));
          if (!waiting.has(k)) waiting.set(k, new Map());
          // One entry per SALES ORDER, not per demand_log row. A supplier that failed and retried
          // logs the same demand again each attempt, and PO 488528 accordingly listed
          // "SO488357, SO488357, SO488357, SO488357" — four attempts, one customer.
          const cur = waiting.get(k).get(row.so_id);
          const qty = Number(row.ordered) || null;
          if (!cur) waiting.get(k).set(row.so_id, { soId: row.so_id, qty, name: row.name || null });
          else if (qty != null && (cur.qty == null || qty > cur.qty)) cur.qty = qty;
        }
      } catch { /* demand_log is a nicety here, never a requirement */ }
    }

    // A failure whose PO WENT ON TO PLACE is finished, whatever the log still says. Chadwick's
    // error 229 (PO 488281, 23 lines expected, 5 landed) sat here naming 15 items to go and chase
    // while that PO had been placed days earlier as SG216130 — a list of settled problems is worse
    // than no list, because it trains you to ignore it.
    //
    // Read the POs in ONE ascending id-set. Ascending is not a style choice: BP 400s (CMNC-006) on
    // an unordered path id-list, and the catch below would then silently mark nothing as settled.
    const placedPos = new Set();
    if (poIds.length) {
      const asc = [...poIds].sort((a, b) => a - b);
      for (let i = 0; i < asc.length; i += 50) {
        const chunk = asc.slice(i, i + 50);
        try {
          const got = await purchasingAuto.bpLiveGet(`/order-service/order/${chunk.join(',')}`);
          for (const o of got || []) {
            const st = o && o.orderStatus && o.orderStatus.orderStatusId;
            if (PLACED_PO_STATUSES.has(Number(st))) placedPos.add(Number(o.id));
          }
        } catch { /* can't tell → show it, which is the safe direction */ }
      }
    }

    const out = [];
    for (const row of r.rows) {
      const lines = extractBlockedLines(row);
      if (!lines.length) continue;                       // not a line-level failure — the log has it
      const poId = (row.context && row.context.poId) || null;
      // ── A DROP IS NOT SETTLED BY THE PO PLACING ─────────────────────────────────────────────
      // "The PO went on to place" settles a CHECKOUT failure: the order got through after all.
      // It settles nothing for a DROP. There the PO placing is the expected outcome — the line was
      // taken off precisely so the rest could go — and the dropped item is still unordered with
      // nobody chasing it. Treating those alike hid the only rows that can never resolve themselves.
      //
      // Fristads PO 489329 today: 1 x 119627-271-407 (Large) dropped out of stock, SO 489299
      // waiting, logged at severity error exactly as intended — and invisible on the tab, because
      // the PO placed nine seconds later. The Portwest rows added this morning would have gone the
      // same way. Matching on the SKU being absent from the PO would be the tighter test, but a
      // blocked line often carries the supplier's resolved code where the PO row carries ours
      // (125949-171-406 vs CB170321004), so it would wrongly un-hide the settled ones instead.
      const isDrop = /-dropped$/.test(String(row.step || ''));
      const settled = !!(poId && placedPos.has(Number(poId)) && !isDrop);
      if (settled && !req.query.all) continue;
      out.push({
        errorId: row.id, supplier: row.supplier, step: row.step, at: row.created_at, poId,
        handled: !!row.handled_at, handledBy: row.handled_by || null, handledNote: row.handled_note || null,
        message: String(row.message || '').replace(/\s+/g, ' ').slice(0, 300),
        lines: lines.map((l) => {
          const hit = waiting.get(`${poId}|${String(l.sku).toUpperCase()}`);
          return {
            ...l,
            waitingFor: hit ? [...hit.values()] : [],
            // "No customer is waiting" and "we could not match this code to a demand row" are
            // different answers and only one of them is safe to act on. demand_log records the
            // SALES ORDER's code while a blocked line often carries the supplier's resolved one
            // (CB170321004 vs 125949-171-406 on PO 488528), so an unmatched code proves nothing.
            // Saying "stock reorder" there would tell someone a customer is not waiting when one is.
            demandMatched: !!hit,
          };
        }),
        demandKnown: poHasDemand.has(Number(poId)),
        settled,   // only ever true here with ?all=1; the PO placed despite this failure
      });
    }
    res.json({ days, count: out.length, lines: out.reduce((a, x) => a + x.lines.length, 0), rows: out });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/api/purchasing/demand-log', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  try {
    const where = []; const params = [];
    if (req.query.po) { params.push(parseInt(req.query.po, 10)); where.push(`po_id = $${params.length}`); }
    if (req.query.sku) { params.push(String(req.query.sku).toUpperCase()); where.push(`upper(sku) = $${params.length}`); }
    if (req.query.so) { params.push(parseInt(req.query.so, 10)); where.push(`so_id = $${params.length}`); }
    if (req.query.days) { params.push(parseInt(req.query.days, 10)); where.push(`logged_at > now() - ($${params.length} || ' days')::interval`); }
    const sql = `SELECT po_id, supplier, so_id, sku, name, ordered, allocated, fulfilled, on_order, in_stock, to_order, skipped, note, logged_at
                 FROM demand_log ${where.length ? 'WHERE ' + where.join(' AND ') : ''}
                 ORDER BY logged_at DESC, po_id DESC LIMIT ${Math.min(parseInt(req.query.limit, 10) || 500, 2000)}`;
    const r = await pool.query(sql, params);
    res.json({ count: r.rows.length, rows: r.rows });
  } catch (e) {
    if (/relation "demand_log" does not exist/i.test(e.message)) return res.json({ count: 0, rows: [], note: 'no demand logged yet (table is created on the first PO run after this deploy)' });
    res.status(400).json({ error: e.message });
  }
});

// LIVE read-only: a PO's consolidated cart lines (sku/size/qty, productId 1000 dropped,
// duplicate SKU rows summed). Used to (re)load a supplier basket when completing a PO whose
// scheduled run failed mid-flow. GET ?poId=<id>.
app.get('/api/purchasing/po-cart-lines', async (req, res) => {
  const poId = parseInt(req.query.poId, 10);
  if (!poId) return res.status(400).json({ error: 'poId required' });
  try {
    const lines = await purchasingAuto.getOrderCartLines(poId);
    res.json({ poId, lineCount: lines.length, units: lines.reduce((a, l) => a + (l.qty || 0), 0), lines });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// LIVE: clear a supplier PO custom field (e.g. PCF_CASTLEPO) off SOs when the PO was
// scrapped/voided but its number is still stamped. body: { orderIds, poField|supplier,
// ifValue?, execute }. Only removes when the current value matches ifValue (safe).
app.post('/api/purchasing/clear-po-field-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  try {
    const b = req.body || {};
    const field = b.poField || (purchasingAuto.SUPPLIERS && b.supplier ? (purchasingAuto.SUPPLIERS[String(b.supplier).toUpperCase()] || {}).poField : null);
    if (!field) return res.status(400).json({ error: 'poField (or a supplier with a known poField) required' });
    res.json(await purchasingAuto.clearOrderCustomFieldLive({
      orderIds: Array.isArray(b.orderIds) ? b.orderIds : parseOrderIds(b.orderIds),
      field,
      ifValue: b.ifValue != null ? b.ifValue : null,
      execute: b.execute === true,
    }));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// LIVE: fire Brightpearl's NATIVE "Email PO" (real BP PDF) via the File Uploader web session
// (template_print.php). Recipient = `to` (only email_to_0; other rows cleared). body:
// { poId, contactId, to, subject?, message?, send }. send:false (default) = DRY-RUN: GET the
// send form and return what it parsed (token, recipient rows, defaults) WITHOUT sending.
app.post('/api/purchasing/email-po-bp', express.json(), async (req, res) => {
  try {
    const b = req.body || {};
    if (!b.poId || !b.contactId || !b.to) return res.status(400).json({ error: 'poId, contactId and to required' });
    const bp = await import('./bpWebSession.js');
    res.json(await bp.emailOrderDocument(b.poId, { contactId: b.contactId, to: b.to, subject: b.subject, message: b.message, templateTypeId: b.templateTypeId || 7, send: b.send === true }));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// LIVE: clear a supplier from the SUPPLIERS-NEEDED tag on ordered SOs. Dry-run
// unless body { execute: true }. Optional setOrderedStatus flips status to 22.
app.post('/api/purchasing/finalize-tags-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  try {
    const b = req.body || {};
    res.json(await purchasingAuto.finalizeSupplierTagsLive({
      orderIds: Array.isArray(b.orderIds) ? b.orderIds : parseOrderIds(b.orderIds),
      supplierKey: b.supplier || 'FRISTADS',
      poId: b.poId || null,
      noteContactId: b.noteContactId || null,
      setOrderedStatus: b.setOrderedStatus === true,
      linesByOrder: b.linesByOrder || null, // { soId: [itemName, ...] } for the SO note
      execute: b.execute === true,
    }));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// Re-price a PO's rows from a price list (dry-run unless body { execute: true }).
// Fold a supplier's lump-sum discount row into the line costs (Helly Hansen / Carhartt style).
// Refuses unless the folded rows reconcile to the PO's existing total, so it cannot invent a price.
// { poId, discountPct: 0.42, execute: true, priceListId?: 20 }
app.post('/api/purchasing/absorb-discount-po', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  const b = req.body || {};
  if (!b.poId) return res.status(400).json({ error: 'poId required' });
  try {
    const out = await purchasingAuto.absorbSupplierDiscountPOLive({ poId: Number(b.poId), discountPct: Number(b.discountPct), expectedNet: b.expectedNet != null ? Number(b.expectedNet) : null, execute: b.execute === true });
    // Only repoint the header once the rows are actually right.
    if (out.done && b.priceListId) {
      try { await purchasingAuto.setOrderPriceListLive(Number(b.poId), Number(b.priceListId)); out.priceListSetTo = Number(b.priceListId); }
      catch (e) { out.priceListWarn = e.message; }
    }
    res.json(out);
  } catch (e) { res.status(400).json({ error: e.message }); }
});

app.post('/api/purchasing/reprice-po-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  try {
    const b = req.body || {};
    if (!b.poId) return res.status(400).json({ error: 'poId required' });
    res.json(await purchasingAuto.repriceComboPOLive({ poId: b.poId, priceListId: b.priceListId || 20, execute: b.execute === true }));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// LIVE: after the supplier order is placed — write their order number into the PO's
// reference (two-way linkage, via the web session) + set status → Placed with
// supplier (7). Dry-run unless body { execute:true }.
app.post('/api/purchasing/mark-po-placed-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  try {
    const b = req.body || {};
    const poId = b.poId;
    if (!poId) return res.status(400).json({ error: 'poId required' });
    if (b.execute !== true) return res.json({ dryRun: true, poId, supplierOrderRef: b.supplierOrderRef || null, willSetStatus: purchasingAuto.PLACED_WITH_SUPPLIER_STATUS });
    const out = { poId };
    // Set status → Placed(7) FIRST. A Pending(6) PO does NOT render the editable legacy
    // order form on patt-op.php?scode=invoice (no <form> wrapping orders_customer_ref), so
    // the reference write can't find the form; once Placed it renders. (Found 2026-08-07
    // finalising Sterling PO 480691 — reference-write failed at status 6, worked at 7.)
    out.status = await purchasingAuto.setOrderStatusLive(poId, purchasingAuto.PLACED_WITH_SUPPLIER_STATUS);
    if (b.supplierOrderRef) {
      // Set the Reference via the API (JSON-Patch) — surgical + tax-safe. (The old web-form
      // write zeroed row tax and only rendered its form when the PO was open in a browser.)
      try { await purchasingAuto.setOrderReferenceLive(poId, b.supplierOrderRef); out.reference = String(b.supplierOrderRef); out.refWritten = true; }
      catch (e) { out.refWritten = false; out.refWarn = `reference-set failed: ${e.message}`; await purchasingAuto.addOrderNoteLive(poId, `Placed with supplier — order ${b.supplierOrderRef}. Reference-set failed: ${e.message}`, b.noteContactId || 1).catch(() => {}); }
    }
    res.json({ done: true, ...out });
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// Read-only diagnostic: the legacy order page's per-line stock/order breakdown
// (in stock / on hand / on order) — the allocation data the API doesn't expose.
app.get('/api/purchasing/debug-order-page', async (req, res) => {
  if (!req.query.orderId) return res.status(400).json({ error: 'orderId required' });
  try {
    const bp = await import('./bpWebSession.js');
    const client = process.env.BP_WEB_CLIENT_ID || 'tuffworkwear';
    if (req.query.raw === '1') {
      const scode = (req.query.scode || 'invoice').toString();
      const r = await bp.fetchAuthed(`${bp.BP_HOST}/patt-op.php?scode=${encodeURIComponent(scode)}&oID=${encodeURIComponent(req.query.orderId)}`, { client });
      const html = r.html || '';
      const term = (req.query.q || 'reserved\\[').toString();
      const rx = new RegExp(term, 'gi'); const hits = []; let m;
      while ((m = rx.exec(html)) && hits.length < 6) { hits.push(html.slice(Math.max(0, m.index - 60), m.index + 260).replace(/\s+/g, ' ')); if (m.index === rx.lastIndex) rx.lastIndex++; }
      const refIdx = html.indexOf('name="orders_customer_ref"');
      const formStartBefore = refIdx >= 0 ? html.lastIndexOf('<form', refIdx) : -1;
      const formEndAfter = refIdx >= 0 ? html.indexOf('</form>', refIdx) : -1;
      const formTag = formStartBefore >= 0 ? html.slice(formStartBefore, formStartBefore + 200).replace(/\s+/g, ' ') : null;
      return res.json({ orderId: req.query.orderId, scode, status: r.status, len: html.length, isLogin: /name="password"|log ?in/i.test(html.slice(0, 3000)), hasCustomerRef: refIdx >= 0, formCount: (html.match(/<form/gi) || []).length, closeFormCount: (html.match(/<\/form>/gi) || []).length, refIdx, formStartBefore, formEndAfter, wouldParse: refIdx >= 0 && formStartBefore >= 0 && formEndAfter >= 0, formTag, termCount: (html.match(new RegExp(term, 'gi')) || []).length, hits });
    }
    res.json({ orderId: req.query.orderId, allocations: await bp.getOrderAllocations(req.query.orderId.toString(), { client }) });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Read-only diagnostic: raw live BP GET (allocation/warehouse endpoint probing).
app.get('/api/purchasing/debug-live-get', async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  if (!req.query.path) return res.status(400).json({ error: 'path required' });
  try { res.json({ path: req.query.path, response: await purchasingAuto.bpLiveGet(req.query.path.toString()) }); }
  catch (e) { res.status(400).json({ error: e.message }); }
});

// Read-only diagnostic: warehouse availability + product record for productIds.
app.get('/api/purchasing/debug-stock', async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  try {
    const ids = parseOrderIds(req.query.ids) || [];
    res.json(await purchasingAuto.debugLiveStock(ids));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// Read-only diagnostic: which custom-field CODE holds a value (e.g. find the code
// behind the "SUPPLIERS NEEDED" label, or where "SNICKERS" actually lives).
app.get('/api/purchasing/debug-fields', async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  try {
    res.json(await purchasingAuto.debugLiveCustomFields(parseInt(req.query.status, 10) || undefined, req.query.find));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// SANDBOX-ONLY. PUT on a free-text order row sets productId but leaves productSku empty,
// so Brightpearl's Item code column stays blank on the rewritten eBay shipping line. This
// probes whether sending productSku (and/or productPrice) in the body populates it.
// BP_TEST creds — cannot reach live.  ?orderId=&rowId=&to=&sku=&label=&execute=1
app.get('/api/purchasing/ebay-row-sku-probe', async (req, res) => {
  if (!requirePurchasing(res)) return;
  const orderId = parseInt(req.query.orderId, 10);
  const rowId = String(req.query.rowId || '');
  const to = parseInt(req.query.to, 10) || 0;
  if (!orderId || !rowId || !to) return res.status(400).json({ error: 'orderId, rowId and to required' });
  const shape = (o) => Object.entries(o.orderRows || {}).map(([id, r]) => ({
    id, productId: r.productId, productSku: r.productSku, productName: r.productName,
    net: r.rowValue && r.rowValue.rowNet && r.rowValue.rowNet.value,
  }));
  try {
    const get = async () => (await purchasingAuto.bpApi('GET', `/order-service/order/${orderId}`))[0];
    const before = await get();
    const src = (before.orderRows || {})[rowId];
    if (!src) return res.status(400).json({ error: `row ${rowId} not on order ${orderId}` });
    const rv = src.rowValue || {};
    const body = {
      productId: to,
      productName: String(req.query.label || src.productName),
      quantity: { magnitude: String(src.quantity.magnitude) },
      rowValue: {
        taxCode: rv.taxCode,
        rowNet: { currency: (rv.rowNet && rv.rowNet.currencyCode) || 'GBP', value: String(rv.rowNet.value) },
        rowTax: { currency: (rv.rowTax && rv.rowTax.currencyCode) || 'GBP', value: String(rv.rowTax.value) },
      },
    };
    if (req.query.sku) body.productSku = String(req.query.sku);   // the thing under test
    if (src.nominalCode) body.nominalCode = src.nominalCode;
    if (req.query.execute !== '1') return res.json({ dryRun: true, orderId, rowId, body, rowsBefore: shape(before) });
    let err = null;
    try { await purchasingAuto.bpApi('PUT', `/order-service/order/${orderId}/row/${rowId}`, body); }
    catch (e) { err = String(e.message || e).slice(0, 300); }
    const after = await get();
    res.json({ orderId, rowId, sentSku: body.productSku || null, error: err,
      totalsUnchanged: JSON.stringify(before.totalValue) === JSON.stringify(after.totalValue),
      rowsBefore: shape(before), rowsAfter: shape(after) });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// SANDBOX-ONLY. The fallback for getting a real SKU onto an eBay shipping line when the
// row cannot be deleted: zero the free-text row, then ADD a proper product row carrying
// the money (only a created row gets a productSku). Leaves two lines — the point of this
// probe is to confirm the order TOTAL is unchanged and the new row really has a SKU.
// PUT-first on purpose: if the POST then fails the order is briefly under-valued but the
// original row is still free-text and can be PUT back, whereas POST-first would leave it
// over-valued with no easy undo.   ?orderId=&rowId=&to=&label=&execute=1
app.get('/api/purchasing/ebay-row-split', async (req, res) => {
  if (!requirePurchasing(res)) return;
  const orderId = parseInt(req.query.orderId, 10);
  const rowId = String(req.query.rowId || '');
  const to = parseInt(req.query.to, 10) || 0;
  if (!orderId || !rowId || !to) return res.status(400).json({ error: 'orderId, rowId and to required' });
  const shape = (o) => ({ total: o.totalValue, rows: Object.entries(o.orderRows || {}).map(([id, r]) => ({
    id, productId: r.productId, productSku: r.productSku === undefined ? '<absent>' : r.productSku,
    net: r.rowValue && r.rowValue.rowNet && r.rowValue.rowNet.value, name: r.productName })) });
  try {
    const get = async () => (await purchasingAuto.bpApi('GET', `/order-service/order/${orderId}`))[0];
    const beforeRaw = await get();
    const src = (beforeRaw.orderRows || {})[rowId];
    if (!src) return res.status(400).json({ error: `row ${rowId} not on order ${orderId}` });
    const rv = src.rowValue || {};
    const cur = { code: rv.taxCode, net: String(rv.rowNet.value), tax: String(rv.rowTax.value),
      ccy: (rv.rowNet && rv.rowNet.currencyCode) || 'GBP', qty: String(src.quantity.magnitude), nominal: src.nominalCode };
    const zeroBody = {
      productId: src.productId, productName: 'Shipping superseded — see line below',
      quantity: { magnitude: cur.qty },
      rowValue: { taxCode: cur.code, rowNet: { currency: cur.ccy, value: '0.00' }, rowTax: { currency: cur.ccy, value: '0.00' } },
    };
    const newBody = {
      productId: to, productName: String(req.query.label || 'Shipping'),
      quantity: { magnitude: cur.qty },
      rowValue: { taxCode: cur.code, rowNet: { currency: cur.ccy, value: cur.net }, rowTax: { currency: cur.ccy, value: cur.tax } },
    };
    if (cur.nominal) { zeroBody.nominalCode = cur.nominal; newBody.nominalCode = cur.nominal; }
    if (req.query.execute !== '1') return res.json({ dryRun: true, orderId, rowId, before: shape(beforeRaw), zeroBody, newBody });

    await purchasingAuto.bpApi('PUT', `/order-service/order/${orderId}/row/${rowId}`, zeroBody);
    await new Promise((s) => setTimeout(s, 300));
    let addErr = null;
    try { await purchasingAuto.bpApi('POST', `/order-service/order/${orderId}/row`, newBody); }
    catch (e) { addErr = String(e.message || e).slice(0, 300); }
    const after = shape(await get());
    const before = shape(beforeRaw);
    res.json({ orderId, rowId, addError: addErr,
      totalsUnchanged: JSON.stringify(before.total) === JSON.stringify(after.total),
      movedNet: cur.net, movedTax: cur.tax, before, after });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// Create the Pending PO (+ source note, + stamp PO number on each order).
// Pass { dryRun:true } to preview via POST, or { orderIds:[...] } to scope.
app.post('/api/purchasing/create-po', async (req, res) => {
  if (!requirePurchasing(res)) return;
  try {
    const { supplier, orderIds, dryRun } = req.body || {};
    res.json(await purchasingAuto.createPO(supplier, { orderIds, dryRun }));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// Post-placement: strip the supplier tag, flip status when it was the last
// supplier, add "ordered via PO N" notes. { supplier, poId, orderIds:[...] }.
app.post('/api/purchasing/finalize', async (req, res) => {
  if (!requirePurchasing(res)) return;
  try {
    const { supplier, poId, orderIds } = req.body || {};
    res.json(await purchasingAuto.finalizePO(supplier, { poId, orderIds }));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// TEMP (sandbox validation only) — read-only BP GET proxy against the TEST account.
app.get('/api/purchasing/debug-bp', async (req, res) => {
  if (!requirePurchasing(res)) return;
  try { res.json(await purchasingAuto.bpApi('GET', String(req.query.path || ''))); }
  catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// Apply an identifier to a product via the safe merge-write helper. This is the
// write primitive for the stock auto-heal (fill a blank EAN so lookups resolve).
// body: { productId, ean?, sku? }. Preserves all other identifiers; reversible by
// re-applying. Currently targets the SANDBOX (BP_TEST creds); a live switch is just
// live product-write credentials. Gated by requirePurchasing.
app.post('/api/purchasing/product-identity', async (req, res) => {
  if (!requirePurchasing(res)) return;
  const { productId, ean, sku } = req.body || {};
  if (!productId) return res.status(400).json({ error: 'productId required' });
  const changes = {};
  if (ean !== undefined) changes.ean = ean;
  if (sku !== undefined) changes.sku = sku;
  if (!Object.keys(changes).length) return res.status(400).json({ error: 'ean or sku required' });
  try {
    const before = await purchasingAuto.getProductIdentity(productId);
    await purchasingAuto.setProductIdentity(productId, changes);
    const after = await purchasingAuto.getProductIdentity(productId);
    res.json({ productId, changes, before, after, skuPreserved: after.sku === before.sku });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});
// ⚠ END PURCHASING [ROUTES: 34 purchasing route(s)] — DELETE AFTER CUTOVER

// ── LIVE product-identity write (stock barcode auto-heal) ────────────────────
// UNLIKE /api/purchasing/product-identity (SANDBOX via BP_TEST creds), this writes
// to the LIVE account (BRIGHTPEARL_* creds, euw1). Read-merge-write so no other
// identifier is cleared. GATED behind HEAL_LIVE_ENABLED=true so a live product write
// can never happen by accident — set it on the Render backend only while healing,
// then switch it off. body: { productId, ean?, sku? }. Reversible (re-apply old ean).
const IDENTITY_KEYS_LIVE = ['sku', 'ean', 'upc', 'mpn', 'isbn'];
const bpLiveBase = () => `${BRIGHTPEARL_DATACENTER === 'euw1' ? 'https://euw1.brightpearlconnect.com' : 'https://use1.brightpearlconnect.com'}/public-api/${BRIGHTPEARL_ACCOUNT_ID}`;
const bpLiveHeaders = () => ({
  'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
  'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
  'Content-Type': 'application/json',
});
async function bpLive(method, path, body) {
  for (let attempt = 0; ; attempt++) {
    const opts = { method, headers: bpLiveHeaders() };
    if (body !== undefined) opts.body = JSON.stringify(body);
    const r = await fetch(`${bpLiveBase()}${path}`, opts);
    if ((r.status === 429 || r.status === 503) && attempt < 5) {
      const wait = parseInt(r.headers.get('brightpearl-next-throttle-period') || '2000', 10);
      await new Promise((res) => setTimeout(res, Math.min(isNaN(wait) ? 2000 : wait, 60000) + 300));
      continue;
    }
    const text = await r.text();
    let json = null; try { json = text ? JSON.parse(text) : null; } catch { /* non-JSON */ }
    if (!r.ok) { const e = new Error(`BP ${method} ${path} -> ${r.status}: ${(json && json.errors) ? JSON.stringify(json.errors) : text.slice(0, 200)}`); e.status = r.status; throw e; }
    return json ? json.response : null;
  }
}
async function liveGetIdentity(productId) {
  const resp = await bpLive('GET', `/product-service/product/${productId}`);
  const p = Array.isArray(resp) ? resp[0] : resp;
  return (p && p.identity) || {};
}
async function liveSetIdentity(productId, changes) {
  const cur = await liveGetIdentity(productId);
  // `barcode` is a real identity field in Brightpearl but is deliberately NOT in
  // IDENTITY_KEYS_LIVE, so it is only ever sent when a caller is actually changing it.
  // Adding it to the standing list would put it in EVERY identity PUT, which would change
  // the behaviour of callers that have nothing to do with barcodes.
  const keys = ('barcode' in changes) ? [...IDENTITY_KEYS_LIVE, 'barcode'] : IDENTITY_KEYS_LIVE;
  const put = {};
  for (const k of keys) {
    const v = (k in changes) ? changes[k] : cur[k];
    if (v != null && String(v).trim() !== '') put[k] = String(v).trim();
  }
  await bpLive('PUT', `/product-service/product/${productId}/identity`, put);
  return { before: cur, put };
}
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [ROUTES: 11 purchasing route(s)]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
app.post('/api/purchasing/product-identity-live', async (req, res) => {
  if (process.env.HEAL_LIVE_ENABLED !== 'true') return res.status(503).json({ error: 'live heal disabled — set HEAL_LIVE_ENABLED=true on the backend' });
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return res.status(500).json({ error: 'live BP creds not configured' });
  const { productId, ean, sku, mpn, barcode } = req.body || {};
  if (!productId) return res.status(400).json({ error: 'productId required' });
  const changes = {};
  if (ean !== undefined) changes.ean = ean;
  if (sku !== undefined) changes.sku = sku;
  if (mpn !== undefined) changes.mpn = mpn;
  if (barcode !== undefined) changes.barcode = barcode;
  if (!Object.keys(changes).length) return res.status(400).json({ error: 'ean, sku, mpn or barcode required' });
  try {
    const before = await liveGetIdentity(productId);
    await liveSetIdentity(productId, changes);
    const after = await liveGetIdentity(productId);
    res.json({ productId, changes, before, after, skuPreserved: after.sku === before.sku,
      eanSet: after.ean || null, barcodeSet: after.barcode || null });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// LIVE product-status write — the per-variant LIVE / ARCHIVED / DISCONTINUED dropdown,
// for retiring a supplier's dead range in bulk. BP has no status PATCH, so read-modify-PUT
// the whole product (same method as the name and native-weight writes).
// Guarded by expectOld so a product whose status has already moved is never overwritten
// silently, and it reports what BP ACTUALLY set: Brightpearl may hold a product that still
// has stock at DISCONTINUED rather than ARCHIVED until the stock depletes, so `after` can
// legitimately differ from what was asked for. body: { productId, status, expectOld }.
const PRODUCT_STATUSES = ['LIVE', 'ARCHIVED', 'DISCONTINUED'];
app.post('/api/purchasing/product-status-live', async (req, res) => {
  if (process.env.HEAL_LIVE_ENABLED !== 'true') return res.status(503).json({ error: 'live heal disabled — set HEAL_LIVE_ENABLED=true on the backend' });
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return res.status(500).json({ error: 'live BP creds not configured' });
  const { productId, status, expectOld } = req.body || {};
  const want = String(status || '').toUpperCase();
  if (!productId || !PRODUCT_STATUSES.includes(want)) {
    return res.status(400).json({ error: `productId and status (${PRODUCT_STATUSES.join('|')}) required` });
  }
  try {
    const g = await bpLive('GET', `/product-service/product/${productId}`);
    const p = Array.isArray(g) ? g[0] : g;
    if (!p) return res.status(404).json({ error: 'product not found' });
    const before = p.status;
    if (expectOld != null && String(before).toUpperCase() !== String(expectOld).toUpperCase()) {
      return res.json({ productId, changed: false, reason: 'status mismatch', before, wanted: want });
    }
    if (String(before).toUpperCase() === want) {
      return res.json({ productId, changed: false, reason: 'already set', before, after: before });
    }
    const skuBefore = (p.identity && p.identity.sku) || null;
    // A whole-product PUT SILENTLY IGNORES status — it returns 200 and leaves the product
    // LIVE. So try the field-level routes first and fall back, reporting which one worked.
    const full = JSON.parse(JSON.stringify(p)); full.status = want;
    const attempts = [
      ['PATCH-op',   () => bpLive('PATCH', `/product-service/product/${productId}`, [{ op: 'replace', path: '/status', value: want }])],
      ['PUT-status', () => bpLive('PUT',   `/product-service/product/${productId}/status`, { status: want })],
      ['PATCH-obj',  () => bpLive('PATCH', `/product-service/product/${productId}`, { status: want })],
      ['PUT-full',   () => bpLive('PUT',   `/product-service/product/${productId}`, full)],
    ];
    const tried = [];
    let after = before, method = null;
    for (const [name, run] of attempts) {
      try { await run(); } catch (e) { tried.push(`${name}: ${String(e.message).slice(0, 90)}`); continue; }
      const chk = await bpLive('GET', `/product-service/product/${productId}`);
      const cp = Array.isArray(chk) ? chk[0] : chk;
      after = cp && cp.status;
      if (String(after).toUpperCase() !== String(before).toUpperCase()) { method = name; break; }
      tried.push(`${name}: 2xx but status unchanged`);
    }
    const fin = await bpLive('GET', `/product-service/product/${productId}`);
    const ap = Array.isArray(fin) ? fin[0] : fin;
    res.json({
      productId, changed: String(after).toUpperCase() !== String(before).toUpperCase(),
      before, wanted: want, after, method, tried,
      asAsked: String(after).toUpperCase() === want,
      skuIntact: !!(ap && ap.identity && (ap.identity.sku || null) === skuBefore),
    });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// LIVE primary-supplier write, for the 7,803 live products that have NO supplier set at all.
//
// Brightpearl will not let the API MOVE a primary supplier — PUTting primarySupplierId onto a
// product that already has one returns 200 and changes nothing, and so does the /supplier
// sub-resource (see purchasingAuto.js). Setting one where the field is EMPTY has never been
// tested, so this route tries the candidates in turn and reports which one actually took,
// exactly like product-status-live does for status. It never reports success from a 2xx: it
// re-reads the product and compares.
//
// `expectNone: true` (the default) refuses any product that already has a supplier, so this
// can never silently attempt the move that does not work — or worse, half-work.
// body: { productId, supplierId, expectNone }
app.post('/api/purchasing/product-supplier-live', async (req, res) => {
  if (process.env.HEAL_LIVE_ENABLED !== 'true') return res.status(503).json({ error: 'live heal disabled — set HEAL_LIVE_ENABLED=true on the backend' });
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return res.status(500).json({ error: 'live BP creds not configured' });
  const { productId, supplierId, expectNone = true } = req.body || {};
  const want = Number(supplierId);
  if (!productId || !Number.isFinite(want) || want <= 0) return res.status(400).json({ error: 'productId and a numeric supplierId required' });
  try {
    const g = await bpLive('GET', `/product-service/product/${productId}`);
    const p = Array.isArray(g) ? g[0] : g;
    if (!p) return res.status(404).json({ error: 'product not found' });
    const before = p.primarySupplierId ?? null;
    if (before === want) return res.json({ productId, changed: false, reason: 'already set', before, after: before });
    if (expectNone && before != null) {
      return res.json({ productId, changed: false, reason: 'product already has a supplier — moving one is not supported by the API', before, wanted: want });
    }
    const skuBefore = (p.identity && p.identity.sku) || null;
    const full = JSON.parse(JSON.stringify(p)); full.primarySupplierId = want;
    const attempts = [
      ['PATCH-op',     () => bpLive('PATCH', `/product-service/product/${productId}`, [{ op: 'replace', path: '/primarySupplierId', value: want }])],
      ['PUT-supplier', () => bpLive('PUT',   `/product-service/product/${productId}/supplier`, { primarySupplierId: want })],
      ['PATCH-obj',    () => bpLive('PATCH', `/product-service/product/${productId}`, { primarySupplierId: want })],
      ['PUT-full',     () => bpLive('PUT',   `/product-service/product/${productId}`, full)],
    ];
    const tried = [];
    let after = before, method = null;
    for (const [name, run] of attempts) {
      try { await run(); } catch (e) { tried.push(`${name}: ${String(e.message).slice(0, 90)}`); continue; }
      const chk = await bpLive('GET', `/product-service/product/${productId}`);
      const cp = Array.isArray(chk) ? chk[0] : chk;
      after = (cp && cp.primarySupplierId) ?? null;
      if (after === want) { method = name; break; }
      tried.push(`${name}: 2xx but primarySupplierId unchanged`);
    }
    const fin = await bpLive('GET', `/product-service/product/${productId}`);
    const fp = Array.isArray(fin) ? fin[0] : fin;
    res.json({
      productId, changed: after === want, before, wanted: want, after, method, tried,
      skuIntact: !!(fp && fp.identity && (fp.identity.sku || null) === skuBefore),
      statusIntact: !!(fp && fp.status === p.status),
    });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// Remove a '-' £0 placeholder row. The API can delete it on an UNPAID order; on a paid one it
// refuses (ORDC-053 "Order has payments"), so the row goes to the browser worker (module BPROW),
// which deletes it through the real order screen. The worker applies the same placeholder check
// itself before clicking anything.
async function deletePlaceholderRow(orderId, rowId, { wait = false } = {}) {
  try {
    await bpLive('DELETE', `/order-service/order/${orderId}/row/${rowId}`);
    return { via: 'api', deleted: true };
  } catch (e) {
    const url = process.env.STERLING_WORKER_URL || 'https://portal-order-worker.onrender.com';
    const r = await fetch(`${url}/place-order`, {
      method: 'POST', headers: { 'Content-Type': 'application/json', 'x-worker-secret': process.env.STERLING_WORKER_SECRET || '' },
      body: JSON.stringify({ supplier: 'BPROW', ref: `placeholder ${orderId}/${rowId}`, lines: [{ orderId, rowId: String(rowId) }], execute: true, async: !wait }),
    });
    const j = await r.json().catch(() => ({}));
    return { via: 'browser', apiRefused: String(e.message || e).slice(0, 160), ...(wait ? { deleted: !!j.placed, worker: j } : { jobId: j.jobId || null, worker: j.jobId ? undefined : j }) };
  }
}

// POST /api/purchasing/so-delete-placeholder-row-live { orderId, rowId, execute }
// Remove a '-' placeholder left by add-variant-live: ONLY a product-1000 row named '-' at
// £0.00 on a Stock needs ordering order. Anything else is refused, whatever is asked.
app.post('/api/purchasing/so-delete-placeholder-row-live', async (req, res) => {
  if (process.env.HEAL_LIVE_ENABLED !== 'true') return res.status(503).json({ error: 'live heal disabled' });
  const b = req.body || {};
  const orderId = Number(b.orderId), rowId = String(b.rowId || '');
  if (!orderId || !rowId) return res.status(400).json({ error: 'orderId and rowId required' });
  try {
    const first = (r) => (Array.isArray(r) ? r[0] : r);
    const order = first(await bpLive('GET', `/order-service/order/${orderId}`));
    if (!order) return res.status(404).json({ error: 'order not found' });
    const sno = Number(process.env.PURCHASING_DEMAND_STATUS_ID || 23);
    if (order.orderStatus.orderStatusId !== sno) return res.status(409).json({ error: 'order is not in Stock needs ordering' });
    const row = (order.orderRows || {})[rowId];
    if (!row) return res.status(404).json({ error: 'row not on order' });
    const isPlaceholder = row.productId === 1000 && String(row.productName || '').trim() === '-'
      && Number(row.rowValue.rowNet.value) === 0 && Number(row.rowValue.rowTax.value) === 0;
    if (!isPlaceholder) return res.status(409).json({ error: 'not a placeholder row — refusing', row: { productId: row.productId, name: row.productName, net: row.rowValue.rowNet.value } });
    if (!b.execute) return res.json({ dryRun: true, orderId, rowId, totalBefore: order.totalValue });
    const how = await deletePlaceholderRow(orderId, rowId, { wait: true });
    const after = first(await bpLive('GET', `/order-service/order/${orderId}`));
    res.json({ ok: true, orderId, rowId, how, gone: !(after.orderRows || {})[rowId], totalBefore: order.totalValue, totalAfter: after.totalValue,
      totalUnchanged: JSON.stringify(order.totalValue) === JSON.stringify(after.totalValue) });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// POST /api/purchasing/so-set-supplier-tag-live { orderId, expect, tag, execute }
// Set an SNO order's supplier tag (PCF_SUPPLIER), only if it still reads `expect`.
app.post('/api/purchasing/so-set-supplier-tag-live', async (req, res) => {
  if (process.env.HEAL_LIVE_ENABLED !== 'true') return res.status(503).json({ error: 'live heal disabled' });
  const b = req.body || {};
  const orderId = Number(b.orderId);
  if (!orderId || !b.tag || b.expect == null) return res.status(400).json({ error: 'orderId, expect and tag required' });
  try {
    const cf = (await bpLive('GET', `/order-service/order/${orderId}/custom-field`)) || {};
    const before = cf.PCF_SUPPLIER == null ? '' : String(cf.PCF_SUPPLIER);
    if (before !== String(b.expect)) return res.status(409).json({ error: 'tag has changed', before });
    if (!b.execute) return res.json({ dryRun: true, orderId, before, after: String(b.tag) });
    await bpLive('PATCH', `/order-service/order/${orderId}/custom-field`, [{ op: 'add', path: '/PCF_SUPPLIER', value: String(b.tag) }]);
    const now = (await bpLive('GET', `/order-service/order/${orderId}/custom-field`)) || {};
    res.json({ ok: true, orderId, before, after: now.PCF_SUPPLIER });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// POST /api/purchasing/so-add-row-live { orderId, productId, qty, net, tax, taxCode?, nominalCode?, execute }
// Put a real product row on a sales order still in Stock needs ordering, at a stated price.
// Brightpearl wants a whole-number quantity string ("1"), not the "1.0000" it returns.
app.post('/api/purchasing/so-add-row-live', async (req, res) => {
  if (process.env.HEAL_LIVE_ENABLED !== 'true') return res.status(503).json({ error: 'live heal disabled' });
  const b = req.body || {};
  const orderId = Number(b.orderId), productId = Number(b.productId), qty = Number(b.qty);
  if (!orderId || !productId || !(qty > 0) || b.net == null || b.tax == null) return res.status(400).json({ error: 'orderId, productId, qty, net and tax required' });
  try {
    const first = (r) => (Array.isArray(r) ? r[0] : r);
    const order = first(await bpLive('GET', `/order-service/order/${orderId}`));
    if (!order) return res.status(404).json({ error: 'order not found' });
    const sno = Number(process.env.PURCHASING_DEMAND_STATUS_ID || 23);
    if (order.orderStatus.orderStatusId !== sno) return res.status(409).json({ error: `order is in "${order.orderStatus.name}", not Stock needs ordering` });
    const row = {
      productId, quantity: { magnitude: String(qty) },
      rowValue: { taxCode: b.taxCode || 'T20', rowNet: { currency: 'GBP', value: String(b.net) }, rowTax: { currency: 'GBP', value: String(b.tax) } },
      ...(b.nominalCode ? { nominalCode: String(b.nominalCode) } : {}),
    };
    if (!b.execute) return res.json({ dryRun: true, orderId, row, totalBefore: order.totalValue });
    await bpLive('POST', `/order-service/order/${orderId}/row`, row);
    const after = first(await bpLive('GET', `/order-service/order/${orderId}`));
    res.json({ ok: true, orderId, totalBefore: order.totalValue, totalAfter: after.totalValue });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// ── Add a missing size/colour variant to an existing product group ─────────────────────────
// Sales orders arrive with a free-text row ("... ++ NEEDS ADDING ++") when the style exists
// but that one size doesn't. The API has NO productGroupId on create: BP groups a new product
// with existing ones by NAME, so the sibling's exact name is copied and the group is checked
// on the re-read, never assumed. Brand, category, tax, nominals, prices and custom fields are
// copied off the sibling. The API cannot set a primary supplier — the response names the one
// to set via Data Manager map 3. BP ignores barcode writes, so the code goes on the EAN.
// Dry run unless execute:true.
app.post('/api/purchasing/add-variant-live', async (req, res) => {
  if (process.env.HEAL_LIVE_ENABLED !== 'true') return res.status(503).json({ error: 'live heal disabled — set HEAL_LIVE_ENABLED=true on the backend' });
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return res.status(500).json({ error: 'live BP creds not configured' });
  const { siblingId, sizeValueId, colourValueId, sku, ean, orderId, rowId, execute = false } = req.body || {};
  if (!siblingId || !sizeValueId || !sku) return res.status(400).json({ error: 'siblingId, sizeValueId and sku required' });
  if (!orderId !== !rowId) return res.status(400).json({ error: 'orderId and rowId go together' });
  const first = (r) => (Array.isArray(r) ? r[0] : r);
  const SIZE_OPT = 2, COLOUR_OPT = 1;
  try {
    const sib = first(await bpLive('GET', `/product-service/product/${siblingId}`));
    if (!sib) return res.status(404).json({ error: `sibling ${siblingId} not found` });
    if (!sib.productGroupId) return res.status(400).json({ error: 'sibling is not in a product group' });
    const sc = (sib.salesChannels || [])[0] || {};
    const name = sc.productName;
    const sibColour = (sib.variations || []).find((v) => v.optionId === COLOUR_OPT);
    const colourId = Number(colourValueId || (sibColour && sibColour.optionValueId));
    if (!colourId) return res.status(400).json({ error: 'no colour on the sibling — pass colourValueId' });

    const sizes = (await bpLive('GET', `/product-service/option/${SIZE_OPT}/value`)) || [];
    const size = sizes.find((v) => v.optionValueId === Number(sizeValueId));
    if (!size) return res.status(400).json({ error: `size value ${sizeValueId} does not exist on option ${SIZE_OPT}` });

    // The group as it stands: everything sharing the name and group id, read in full.
    const cols = [], rows = [];
    for (let firstResult = 1; ; firstResult += 500) {
      const s = await bpLive('GET', `/product-service/product-search?productName=${encodeURIComponent(name)}&pageSize=500&firstResult=${firstResult}`);
      if (!cols.length) cols.push(...s.metaData.columns.map((c) => c.name));
      rows.push(...s.results);
      if (!s.metaData.morePagesAvailable) break;
    }
    const ix = (c) => cols.indexOf(c);
    const groupIds = rows.filter((r) => r[ix('productGroupId')] === sib.productGroupId).map((r) => r[ix('productId')]).sort((a, b) => a - b);
    const group = groupIds.length ? await bpLive('GET', `/product-service/product/${groupIds.join(',')}`) : [];
    const opt = (p, id) => ((p.variations || []).find((v) => v.optionId === id) || {}).optionValueId;
    const clash = group.find((p) => opt(p, SIZE_OPT) === size.optionValueId && opt(p, COLOUR_OPT) === colourId);
    if (clash) return res.json({ changed: false, reason: 'variant already exists', productId: clash.id, sku: clash.identity && clash.identity.sku });
    const skuHit = await bpLive('GET', `/product-service/product-search?SKU=${encodeURIComponent(sku)}`);
    if (skuHit && skuHit.results && skuHit.results.length) return res.status(409).json({ error: `SKU ${sku} already used by product ${skuHit.results[0][0]}` });

    const identity = { sku: String(sku).trim() };
    if (ean) identity.ean = String(ean).trim();
    const body = {
      brandId: sib.brandId, productTypeId: sib.productTypeId, featured: false,
      identity,
      stock: { stockTracked: !!(sib.stock && sib.stock.stockTracked), weight: { magnitude: (sib.stock && sib.stock.weight && sib.stock.weight.magnitude) || 0 } },
      financialDetails: { taxable: !!(sib.financialDetails && sib.financialDetails.taxable), taxCode: { id: sib.financialDetails.taxCode.id } },
      salesChannels: [{
        salesChannelName: sc.salesChannelName || 'Brightpearl', productName: name, productCondition: sc.productCondition || 'new',
        categories: sc.categories || [],
        // BP rejects a description with empty text (PRDC-009), and most siblings have one.
        ...(sc.description && sc.description.text ? { description: sc.description } : {}),
        ...(sc.shortDescription && sc.shortDescription.text ? { shortDescription: sc.shortDescription } : {}),
      }],
      seasonIds: sib.seasonIds || [],
      nominalCodeStock: sib.nominalCodeStock, nominalCodePurchases: sib.nominalCodePurchases, nominalCodeSales: sib.nominalCodeSales,
      variations: [{ optionId: SIZE_OPT, optionValueId: size.optionValueId }, { optionId: COLOUR_OPT, optionValueId: colourId }],
    };
    const sibPrices = ((first(await bpLive('GET', `/product-service/product-price/${siblingId}`)) || {}).priceLists || [])
      .filter((pl) => pl.quantityPrice && pl.quantityPrice['1'] != null)
      .map((pl) => ({ priceListId: pl.priceListId, quantityPrice: { '1': String(pl.quantityPrice['1']) } }));
    const sibFields = (await bpLive('GET', `/product-service/product/${siblingId}/custom-field`)) || {};
    const fieldOps = Object.entries(sibFields).filter(([, v]) => v != null && v !== '' && typeof v !== 'object')
      .map(([k, v]) => ({ op: 'add', path: `/${k}`, value: v }));

    let order = null, src = null;
    if (orderId) {
      order = first(await bpLive('GET', `/order-service/order/${orderId}`));
      src = order && (order.orderRows || {})[rowId];
      if (!src) return res.status(400).json({ error: `row ${rowId} not on order ${orderId}` });
      if (src.productId !== 1000) return res.status(400).json({ error: `row ${rowId} is product ${src.productId}, not free text` });
    }
    const plan = {
      name, groupId: sib.productGroupId, groupSize: group.length, size: size.optionValueName,
      colour: sibColour && sibColour.optionValue, prices: sibPrices, customFields: fieldOps.map((o) => o.path.slice(1)),
      orderRow: src ? { orderId, rowId, text: src.productName, qty: src.quantity.magnitude, net: src.rowValue.rowNet.value } : null,
    };
    if (!execute) return res.json({ dryRun: true, ...plan, body });

    const created = await bpLive('POST', '/product-service/product', body);
    const newId = Number(Array.isArray(created) ? created[0] : created);
    const steps = { created: newId };
    const step = async (label, fn) => { try { await fn(); steps[label] = 'ok'; } catch (e) { steps[label] = String(e.message).slice(0, 200); } };
    if (sibPrices.length) await step('prices', () => bpLive('PUT', `/product-service/product-price/${newId}/price-list`, { priceLists: sibPrices }));
    if (fieldOps.length) await step('customFields', () => bpLive('PATCH', `/product-service/product/${newId}/custom-field`, fieldOps));

    const np = first(await bpLive('GET', `/product-service/product/${newId}`));
    const inGroup = np.productGroupId === sib.productGroupId;
    const result = {
      ...plan, productId: newId, steps,
      after: {
        sku: np.identity && np.identity.sku, ean: np.identity && np.identity.ean, productGroupId: np.productGroupId, inGroup,
        variations: (np.variations || []).map((v) => `${v.optionName}=${v.optionValue}`), primarySupplierId: np.primarySupplierId ?? null,
      },
      supplierToSet: sib.primarySupplierId ?? null,
    };
    // Only move the order onto the product once it is really in the group — one that landed
    // in a group of its own needs fixing in the UI first, not selling.
    if (src && inGroup) {
      const rv = src.rowValue;
      const ccy = rv.rowNet.currencyCode || 'GBP';
      const blank = { productId: src.productId, productName: '-', quantity: { magnitude: String(src.quantity.magnitude) },
        rowValue: { taxCode: rv.taxCode, rowNet: { currency: ccy, value: '0.00' }, rowTax: { currency: ccy, value: '0.00' } } };
      const real = { productId: newId, quantity: { magnitude: String(Number(src.quantity.magnitude)) },   // "1", not "1.0000" (ORDC-024)
        rowValue: { taxCode: rv.taxCode, rowNet: { currency: ccy, value: String(rv.rowNet.value) }, rowTax: { currency: ccy, value: String(rv.rowTax.value) } } };
      if (src.nominalCode) { blank.nominalCode = src.nominalCode; real.nominalCode = src.nominalCode; }
      // PUT first: a failed add leaves the order short, never double-valued.
      await step('rowBlanked', () => bpLive('PUT', `/order-service/order/${orderId}/row/${rowId}`, blank));
      if (steps.rowBlanked === 'ok') await step('rowAdded', () => bpLive('POST', `/order-service/order/${orderId}/row`, real));
      // The blanked row is now a '-' £0 placeholder; take it off (API, or the browser worker
      // on a paid order — that runs in the background and reports as a worker job).
      if (steps.rowAdded === 'ok') {
        try { result.placeholder = await deletePlaceholderRow(orderId, rowId); steps.placeholderRemoved = result.placeholder.via === 'api' ? 'ok' : 'queued (browser worker)'; }
        catch (e) { steps.placeholderRemoved = String(e.message || e).slice(0, 160); }
      }
      const ao = first(await bpLive('GET', `/order-service/order/${orderId}`));
      result.orderTotals = { before: order.totalValue, after: ao.totalValue, unchanged: JSON.stringify(order.totalValue) === JSON.stringify(ao.totalValue) };
    }
    res.json(result);
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// Brightpearl Data Manager import (legacy web UI). The public API cannot set a product's
// LIVE/ARCHIVED/DISCONTINUED status at all — PATCH and PUT /status both 404 and a whole-
// product PUT silently ignores the field — so a saved import map is the only route.
//
// The form at /patt-op.php?scode=data-manager&xfer_map_id=N posts multipart with:
//   xfer_file (the spreadsheet), action=import, xfer_map_id, MAX_FILE_SIZE
//   doit=1        ACTUALLY import. WITHOUT IT THE UPLOAD IS A TEST RUN — use that first.
//   skip=1        skip items not found using match column A
//   update_only=1 update only, never create new products
// body: { fileBase64, filename, mapId, doit, skip, updateOnly, emailReport, client }
app.post('/api/purchasing/bp-import-upload', async (req, res) => {
  if (process.env.HEAL_LIVE_ENABLED !== 'true') return res.status(503).json({ error: 'live heal disabled — set HEAL_LIVE_ENABLED=true on the backend' });
  const { fileBase64, filename, mapId = 41, doit = false, skip = true, updateOnly = true, emailReport = false, client } = req.body || {};
  if (!fileBase64 || !filename) return res.status(400).json({ error: 'fileBase64 and filename required' });
  try {
    const buf = Buffer.from(fileBase64, 'base64');
    if (buf.length > 10000000) return res.status(400).json({ error: `file is ${buf.length} bytes, over the form's MAX_FILE_SIZE of 10000000` });
    const pageUrl = `${BP_WEB_HOST}/patt-op.php?scode=data-manager&xfer_map_id=${encodeURIComponent(mapId)}`;
    // The page carries __fc_csrf_token in a meta tag and its JS stamps it into every form.
    // Posting without it is a bare 403 with a 10-byte body, so read it off the page first
    // and send it BOTH as a form field and as the X-CSRF-Token header.
    const page = await bpWebFetch(pageUrl, { ...(client ? { client } : {}) });
    const csrf = (page.html || '').match(/name="__fc_csrf_token"\s+content="([^"]+)"/i)?.[1]
              || (page.html || '').match(/__fc_csrf_token"[^>]*value="([^"]+)"/i)?.[1] || null;
    if (!csrf) return res.status(502).json({ error: 'could not read __fc_csrf_token from the import page', pageStatus: page.status });
    const fd = new FormData();
    fd.set('__fc_csrf_token', csrf);
    fd.set('action', 'import');
    fd.set('xfer_map_id', String(mapId));
    fd.set('MAX_FILE_SIZE', '10000000');
    if (skip) fd.set('skip', '1');
    if (updateOnly) fd.set('update_only', '1');
    if (emailReport) fd.set('email_report', '1');
    if (doit) fd.set('doit', '1');                       // omitted => BP treats it as a test run
    fd.set('xfer_file', new Blob([buf]), filename);
    let r = await bpWebFetch(pageUrl, {
      method: 'POST', body: fd, ...(client ? { client } : {}),
      headers: { 'X-CSRF-Token': csrf, Origin: BP_WEB_HOST, Referer: pageUrl },
    });
    // fetchAuthed only follows redirects for GET, and the importer 302s to its result
    // page, so chase it here or the outcome is never seen.
    const hops = [];
    for (let i = 0; i < 3 && [301, 302, 303, 307, 308].includes(r.status) && r.location; i++) {
      const next = r.location.startsWith('http') ? r.location : `${BP_WEB_HOST}${r.location.startsWith('/') ? '' : '/'}${r.location}`;
      hops.push(next);
      r = await bpWebFetch(next, { ...(client ? { client } : {}) });
    }
    const html = r.html || '';
    // Pull the human-readable outcome out of the response rather than returning 260KB.
    // Scripts and styles must go FIRST or the digest just scrapes minified JS and reports
    // every "Error" identifier in the bundle as though it were an import failure.
    const strip = (s) => s
      .replace(/<script[\s\S]*?<\/script>/gi, ' ')
      .replace(/<style[\s\S]*?<\/style>/gi, ' ')
      .replace(/<[^>]+>/g, ' ').replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&')
      .replace(/\s+/g, ' ').trim();
    const grab = (rx) => { const m = html.match(rx); return m ? strip(m[0]).slice(0, 600) : null; };
    res.json({
      ok: r.status === 200, status: r.status, finalUrl: r.finalUrl, hops, bytes: buf.length,
      testRun: !doit, filename, mapId,
      summary: grab(/<div[^>]*(?:result|summary|message|report)[^>]*>[\s\S]{0,2000}?<\/div>/i),
      rowsMentioned: (strip(html).match(/\b\d+\s+(?:rows?|records?|items?|products?|updated|skipped)\b[^.]{0,70}/gi) || []).slice(0, 12),
      errors: (strip(html).match(/\b(?:error|failed|invalid|not found|could not|no match)\b[^.]{0,120}/gi) || []).slice(0, 12),
      len: html.length,
      // The outcome is plain text on the page; return a slice of it so the result can be
      // read without dumping the whole document.
      text: strip(html).slice(0, Number(req.body?.textChars) || 2500),
    });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// LIVE product-name append: add a token (e.g. the Ralawise style code) to every
// salesChannels[].productName when it isn't already present. BP has no name PATCH,
// so read-modify-PUT the whole product (same method as the native-weight write).
// Idempotent (skips if the token is already a word in the name) and HEAL-gated.
// body: { productId, append }.
app.post('/api/purchasing/product-name-append-live', async (req, res) => {
  if (process.env.HEAL_LIVE_ENABLED !== 'true') return res.status(503).json({ error: 'live heal disabled — set HEAL_LIVE_ENABLED=true on the backend' });
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return res.status(500).json({ error: 'live BP creds not configured' });
  const { productId, append, newName, expectOld } = req.body || {};
  const token = String(append || '').trim();
  const setName = String(newName || '').trim();
  if (!productId || (!token && !setName)) return res.status(400).json({ error: 'productId and (append or newName) required' });
  try {
    const g = await bpLive('GET', `/product-service/product/${productId}`);
    const p = Array.isArray(g) ? g[0] : g;
    if (!p || !Array.isArray(p.salesChannels) || !p.salesChannels.length) return res.status(404).json({ error: 'product has no salesChannels' });
    const before = p.salesChannels[0].productName || '';
    if (setName) {
      // SET mode: replace the name outright. Guarded by expectOld so we never clobber
      // a variant whose current name isn't the one we planned for.
      if (expectOld != null && before.trim() !== String(expectOld).trim()) return res.json({ productId, changed: false, reason: 'name mismatch', name: before });
      if (before.trim() === setName) return res.json({ productId, changed: false, reason: 'already set', name: before });
      for (const sc of p.salesChannels) sc.productName = setName;
      await bpLive('PUT', `/product-service/product/${productId}`, p);
      const a = await bpLive('GET', `/product-service/product/${productId}`); const ap = Array.isArray(a) ? a[0] : a;
      return res.json({ productId, changed: true, before, name: (ap.salesChannels[0] && ap.salesChannels[0].productName) || null });
    }
    // APPEND mode: add the token if not already a word in the name.
    const esc = token.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const rx = new RegExp('(^|[^A-Za-z0-9])' + esc + '([^A-Za-z0-9]|$)', 'i');
    if (rx.test(before)) return res.json({ productId, changed: false, reason: 'already present', name: before });
    for (const sc of p.salesChannels) { const nm = sc.productName || ''; if (!rx.test(nm)) sc.productName = `${nm} ${token}`.trim(); }
    await bpLive('PUT', `/product-service/product/${productId}`, p);
    const g2 = await bpLive('GET', `/product-service/product/${productId}`);
    const p2 = Array.isArray(g2) ? g2[0] : g2;
    res.json({ productId, changed: true, before, name: (p2.salesChannels[0] && p2.salesChannels[0].productName) || null });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// SANDBOX weight-write method test — BP has no field-level PATCH for native weight,
// so validate the full-product read-modify-PUT here (tuffbsitc) before any live write.
// Reports whether weight updated AND whether key fields survived, then restores.
app.get('/api/purchasing/weight-put-test', async (req, res) => {
  if (!requirePurchasing(res)) return;
  const pid = parseInt(req.query.productId, 10) || 1019;
  const w = Number(req.query.weight || 0.15);
  const snap = (p) => ({ weight: p && p.stock && p.stock.weight, sku: p && p.identity && p.identity.sku, name: p && p.salesChannels && p.salesChannels[0] && p.salesChannels[0].productName, brandId: p && p.brandId, taxCode: p && p.financialDetails && p.financialDetails.taxCode });
  try {
    const got = await purchasingAuto.bpApi('GET', `/product-service/product/${pid}`);
    const p = Array.isArray(got) ? got[0] : got;
    const before = snap(p);
    const origWeight = (p.stock && p.stock.weight && p.stock.weight.magnitude) || 0;
    const payload = JSON.parse(JSON.stringify(p));
    payload.stock.weight.magnitude = w;
    let putError = null;
    try { await purchasingAuto.bpApi('PUT', `/product-service/product/${pid}`, payload); }
    catch (e) { putError = e.message; }
    const after = snap((Array.isArray(await purchasingAuto.bpApi('GET', `/product-service/product/${pid}`)) ? (await purchasingAuto.bpApi('GET', `/product-service/product/${pid}`))[0] : null) || {});
    // restore original weight if the PUT went through
    if (!putError) { try { const g2 = await purchasingAuto.bpApi('GET', `/product-service/product/${pid}`); const p2 = Array.isArray(g2) ? g2[0] : g2; p2.stock.weight.magnitude = origWeight; await purchasingAuto.bpApi('PUT', `/product-service/product/${pid}`, p2); } catch {} }
    res.json({ pid, requestedWeight: w, putError, before, after, restored: !putError });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// LIVE: repoint products at a different PRIMARY SUPPLIER. Product data, not pricing — but it now
// drives ORDERING too (row selection unions the name regex with primarySupplierId), so a wrong id
// here silently sends stock to the wrong supplier. Hence: dry-run by default and two independent
// guards that must BOTH hold per product, checked against the live record at the moment of writing.
//   expectName              — the product's name must equal this exactly
//   expectCurrentSupplierId — it must currently belong to this supplier
// A product failing either is skipped and reported, never written. That is what makes a
// 20-product change safe to run against a catalogue where 76 neighbouring products look similar:
// Future Garments' 20 "HI VIS WAISTCOAT" records are bought from Uneek, while its Aqua TS178,
// TR795 AQUA and PS020 FGXeco lines (56 products) are genuinely theirs and must not move.
// body: { productIds:[], supplierId, expectName, expectCurrentSupplierId, execute }
app.post('/api/purchasing/set-primary-supplier-live', express.json(), async (req, res) => {
  if (process.env.HEAL_LIVE_ENABLED !== 'true') return res.status(503).json({ error: 'live product writes disabled — set HEAL_LIVE_ENABLED=true' });
  const b = req.body || {};
  const ids = Array.isArray(b.productIds) ? b.productIds.map(Number).filter(Boolean) : [];
  const supplierId = Number(b.supplierId);
  if (!ids.length) return res.status(400).json({ error: 'productIds[] required' });
  if (!supplierId) return res.status(400).json({ error: 'supplierId required' });
  const out = { supplierId, execute: b.execute === true, changed: [], skipped: [], failed: [] };
  for (const productId of ids) {
    try {
      const g = await bpLive('GET', `/product-service/product/${productId}`);
      const p = Array.isArray(g) ? g[0] : g;
      if (!p) { out.failed.push({ productId, reason: 'not found' }); continue; }
      const name = ((p.salesChannels && p.salesChannels[0] && p.salesChannels[0].productName) || '').trim();
      const cur = p.primarySupplierId ?? null;
      if (b.expectName != null && name !== String(b.expectName).trim()) { out.skipped.push({ productId, name, reason: `name is not "${b.expectName}"` }); continue; }
      if (b.expectCurrentSupplierId != null && String(cur) !== String(b.expectCurrentSupplierId)) { out.skipped.push({ productId, name, currentSupplierId: cur, reason: `current supplier is ${cur}, expected ${b.expectCurrentSupplierId}` }); continue; }
      if (String(cur) === String(supplierId)) { out.skipped.push({ productId, name, reason: 'already set' }); continue; }
      if (!out.execute) { out.changed.push({ productId, name, from: cur, to: supplierId, dryRun: true }); continue; }
      // primarySupplierId is READ-ONLY on the product record: PUTting it there returns 200 and
      // changes nothing. All 20 waistcoats reported a successful write and were still on 18049
      // afterwards — only the read-back caught it. The association really lives on the /supplier
      // sub-resource, which reads back as { "<productId>": [supplierId, ...] }, primary first.
      // The accepted body shape is undocumented for this account, so try the bare array, verify,
      // then the wrapped form — each attempt confirmed by re-reading the product, never by the
      // response code, since that is precisely the assumption that just failed.
      let now = cur;
      for (const body of [[supplierId], { supplierIds: [supplierId] }]) {
        try { await bpLive('PUT', `/product-service/product/${productId}/supplier`, body); }
        catch (e) { out.failed.push({ productId, name, reason: `PUT /supplier rejected ${JSON.stringify(body)}: ${e.message}` }); continue; }
        const chk = await bpLive('GET', `/product-service/product/${productId}`);
        const cp = Array.isArray(chk) ? chk[0] : chk;
        now = cp && (cp.primarySupplierId ?? null);
        if (String(now) === String(supplierId)) break;
      }
      if (String(now) === String(supplierId)) out.changed.push({ productId, name, from: cur, to: now });
      else out.failed.push({ productId, name, reason: `write did not stick — still ${now}` });
    } catch (e) { out.failed.push({ productId, reason: e.message }); }
  }
  out.summary = { changed: out.changed.length, skipped: out.skipped.length, failed: out.failed.length };
  res.json(out);
});

// READ-ONLY live BP GET proxy, restricted to product-service paths — for inspecting
// product custom fields / metadata on the live account (sandbox has none defined).
app.get('/api/purchasing/bp-live-get', async (req, res) => {
  const path = String(req.query.path || '');
  // Read-only GET. order-service is allowed too so order rows can be inspected (e.g. why
  // a row shows no item code); this endpoint cannot write, whatever path it is given.
  if (!/^\/(product-service|order-service|warehouse-service|contact-service)\//.test(path)) {
    return res.status(400).json({ error: 'path must start with /product-service/, /order-service/, /warehouse-service/ or /contact-service/' });
  }
  try { res.json(await bpLive('GET', path)); }
  catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// LIVE product custom-field + weight write (data enrichment from supplier files).
// Same HEAL_LIVE_ENABLED gate as the identity write. Custom fields via JSON-Patch
// op:add (upsert/overwrite) on the /custom-field sub-resource — the exact method
// purchasingAuto uses for order custom fields. Weight (native stock.weight.magnitude)
// via JSON-Patch on the product resource. body: { productId, fields?:{PCF_X:val,...}, weight? }.
async function liveGetCustomFields(productId) {
  return (await bpLive('GET', `/product-service/product/${productId}/custom-field`)) || {};
}
app.post('/api/purchasing/product-fields-live', async (req, res) => {
  if (process.env.HEAL_LIVE_ENABLED !== 'true') return res.status(503).json({ error: 'live heal disabled — set HEAL_LIVE_ENABLED=true on the backend' });
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return res.status(500).json({ error: 'live BP creds not configured' });
  const { productId, fields, weight } = req.body || {};
  if (!productId) return res.status(400).json({ error: 'productId required' });
  try {
    const before = await liveGetCustomFields(productId);
    const wroteFields = {};
    if (fields && typeof fields === 'object') {
      const patch = [];
      for (const [code, value] of Object.entries(fields)) {
        if (value == null || String(value).trim() === '') continue;
        patch.push({ op: 'add', path: `/${code}`, value: String(value).trim() });
        wroteFields[code] = String(value).trim();
      }
      if (patch.length) await bpLive('PATCH', `/product-service/product/${productId}/custom-field`, patch);
    }
    // NOTE: weight belongs in a CUSTOM FIELD (pass it in `fields`), not native stock
    // weight. `nativeWeight` is kept only to reset a stray native weight back to 0.
    let wroteWeight = null, weightError = null;
    const nw = req.body && req.body.nativeWeight;
    if (nw != null && nw !== '' && Number(nw) >= 0) {
      try {
        const got = await bpLive('GET', `/product-service/product/${productId}`);
        const prod = Array.isArray(got) ? got[0] : got;
        if (prod && prod.stock && prod.stock.weight) {
          prod.stock.weight.magnitude = Number(nw);
          await bpLive('PUT', `/product-service/product/${productId}`, prod);
          wroteWeight = Number(nw);
        } else weightError = 'no stock.weight on product';
      } catch (e) { weightError = e.message; }
    }
    const after = await liveGetCustomFields(productId);
    res.json({ productId, wroteFields, wroteWeight, weightError, before, after });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// RRP from cost — tiered multiplier → ex-VAT RRP → +VAT → nearest .49/.99 inc price →
// ex-VAT figure to store (BP price mode is EXC, so storing ex makes the inc land on .x9).
function rrpFromCost(cost) {
  const c = Number(cost);
  if (!(c > 0)) return null;
  const round2 = (n) => Math.round((n + 1e-9) * 100) / 100;
  // Tiered multiplier on cost (ex-VAT). Updated bands 2026-07-31.
  const m = c <= 0.50 ? 4.00 : c <= 1.00 ? 3.70 : c <= 2.00 ? 3.34 : c <= 3.00 ? 3.00
    : c <= 5.00 ? 2.83 : c <= 7.50 ? 2.67 : c <= 10.00 ? 2.53 : c <= 15.00 ? 2.40
    : c <= 20.00 ? 2.29 : c <= 30.00 ? 2.19 : c <= 40.00 ? 2.09 : c <= 50.00 ? 2.00
    : c <= 75.00 ? 1.91 : c <= 100.00 ? 1.82 : 1.72;
  const rrpExVat = round2(c * m);
  const rrpIncVat = round2(Math.round((rrpExVat * 1.2 - 0.49) / 0.5) * 0.5 + 0.49);
  return { cost: c, mult: m, rrpExVat, rrpIncVat, rrpExStore: round2(rrpIncVat / 1.2) };
}

// TEMP (sandbox): the FULL flow, reversibly. Given a cost, compute RRP, then write
// cost → list 20 (Cost Launch) and RRP → list 13, verify, and RESTORE (clearing any
// list that was empty before). ?productId=&cost=3.05
const COST_LIST = 20, RRP_LIST = 13;
app.get('/api/purchasing/product-price-test', async (req, res) => {
  if (!requirePurchasing(res)) return;
  const pid = parseInt(req.query.productId, 10) || 1019;
  const cost = parseFloat(req.query.cost || '3.05');
  const rrp = rrpFromCost(cost);
  try {
    const readAll = async () => { const r = await purchasingAuto.bpApi('GET', `/product-service/product-price/${pid}`); return (r[0] && r[0].priceLists) || []; };
    const valOf = (lists, id) => { const pl = lists.find((x) => x.priceListId === id); return pl && pl.quantityPrice ? (pl.quantityPrice['1'] ?? null) : null; };
    const populated = (lists) => lists.filter((pl) => pl.quantityPrice && pl.quantityPrice['1'] != null);
    const before = await readAll();
    const overrides = { [COST_LIST]: String(cost), [RRP_LIST]: String(rrp.rrpExStore) };
    const seen = new Set();
    const body = populated(before).map((pl) => { seen.add(pl.priceListId); return { priceListId: pl.priceListId, quantityPrice: { '1': String(overrides[pl.priceListId] ?? pl.quantityPrice['1']) } }; });
    for (const id of [COST_LIST, RRP_LIST]) if (!seen.has(id)) body.push({ priceListId: id, quantityPrice: { '1': String(overrides[id]) } });
    let putErr = null;
    try { await purchasingAuto.bpApi('PUT', `/product-service/product-price/${pid}/price-list`, { priceLists: body }); } catch (e) { putErr = e.message; }
    const after = await readAll();
    // Restore the originally-populated lists. NOTE: BP won't clear a list back to
    // empty (PRDC-031 "Price Break required"), so a list that was empty before and we
    // added stays set — harmless on the sandbox, and in production it's the goal.
    const restoreBody = populated(before).map((pl) => ({ priceListId: pl.priceListId, quantityPrice: { '1': String(pl.quantityPrice['1']) } }));
    let restoreErr = null;
    try { await purchasingAuto.bpApi('PUT', `/product-service/product-price/${pid}/price-list`, { priceLists: restoreBody }); } catch (e) { restoreErr = e.message; }
    const restored = await readAll();
    res.json({
      pid, cost, rrp, costList: COST_LIST, rrpList: RRP_LIST,
      before: { cost: valOf(before, COST_LIST), rrp: valOf(before, RRP_LIST) },
      after: { cost: valOf(after, COST_LIST), rrp: valOf(after, RRP_LIST) },
      restored: { cost: valOf(restored, COST_LIST), rrp: valOf(restored, RRP_LIST) },
      wroteCost: String(valOf(after, COST_LIST)) === String(cost),
      wroteRrp: String(valOf(after, RRP_LIST)) === String(rrp.rrpExStore),
      restoredClean: valOf(restored, COST_LIST) == valOf(before, COST_LIST) && String(valOf(restored, RRP_LIST)) === String(valOf(before, RRP_LIST)),
      putErr, restoreErr,
    });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// LIVE price write — cost (list 20 "Cost (Launch)") + retail (list 3 "Retail").
// Read-merge-write: re-send every currently-populated list so none are cleared, then
// override/add cost & retail. Net (ex-VAT) values (BP price mode EXC). Gated by
// HEAL_LIVE_ENABLED. body: { productId, cost?, retail? }.
const RETAIL_LIST = 3;
app.post('/api/purchasing/product-price-live', async (req, res) => {
  if (process.env.HEAL_LIVE_ENABLED !== 'true') return res.status(503).json({ error: 'live heal disabled — set HEAL_LIVE_ENABLED=true on the backend' });
  if (!BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return res.status(500).json({ error: 'live BP creds not configured' });
  // priceListId targets a cost list OTHER than Launch(20) — suppliers differ (Snickers 10,
  // Portwest 7, Blaklader 12), and a stale cost on the supplier's OWN list is invisible to a
  // Launch-only write. First case: CL1001526 was right on list 20 (£4.80) but stale on list 10
  // (£30.70), which is the list the Snickers PO actually priced from.
  const { productId, cost, retail, priceListId } = req.body || {};
  if (!productId) return res.status(400).json({ error: 'productId required' });
  const costList = priceListId != null && priceListId !== '' ? Number(priceListId) : COST_LIST;
  if (!Number.isFinite(costList) || costList <= 0) return res.status(400).json({ error: 'priceListId must be a positive number' });
  const overrides = {};
  if (cost != null && cost !== '') overrides[costList] = String(cost);
  if (retail != null && retail !== '') overrides[RETAIL_LIST] = String(retail);
  if (!Object.keys(overrides).length) return res.status(400).json({ error: 'cost or retail required' });
  try {
    const readAll = async () => { const r = await bpLive('GET', `/product-service/product-price/${productId}`); return (r[0] && r[0].priceLists) || []; };
    const valOf = (lists, id) => { const pl = lists.find((x) => x.priceListId === id); return pl && pl.quantityPrice ? (pl.quantityPrice['1'] ?? null) : null; };
    const populated = (lists) => lists.filter((pl) => pl.quantityPrice && pl.quantityPrice['1'] != null);
    const before = await readAll();
    const seen = new Set();
    const body = populated(before).map((pl) => { seen.add(pl.priceListId); return { priceListId: pl.priceListId, quantityPrice: { '1': String(overrides[pl.priceListId] ?? pl.quantityPrice['1']) } }; });
    for (const id of Object.keys(overrides).map(Number)) if (!seen.has(id)) body.push({ priceListId: id, quantityPrice: { '1': String(overrides[id]) } });
    await bpLive('PUT', `/product-service/product-price/${productId}/price-list`, { priceLists: body });
    const after = await readAll();
    res.json({
      productId, costListId: costList,
      wroteCost: cost != null && cost !== '' ? Number(valOf(after, costList)) === Number(cost) : null,
      wroteRetail: retail != null && retail !== '' ? String(valOf(after, RETAIL_LIST)) === String(retail) : null,
      cost: valOf(after, costList), retail: valOf(after, RETAIL_LIST),
    });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});
// ⚠ END PURCHASING [ROUTES: 11 purchasing route(s)] — DELETE AFTER CUTOVER

/* ---------------- price approvals ----------------
   The price-check step has always logged what a supplier CHARGED against Brightpearl's cost, but
   acting on it was a manual job: read the log, work out the SKU, write the price, hope none were
   missed. These two endpoints turn that log into a decision list — GET derives what is outstanding,
   POST applies what was approved.

   Four things the parser has to get right, each of which cost real time when it was done by hand:
    · a "price-heal-applied" row means that SKU was ALREADY corrected on the same run. Listing it
      again made 68 fixed SKUs look outstanding and produced a wrong total.
    · the "article NNNNNN ours £X vs theirs £Y (spans SKU, SKU, ... — size not pinned)" form has no
      SKU of its own. Read naively the article code itself looks like a SKU (114137, 131144), then
      matches no product and the change is silently dropped. So the article form is expanded to the
      SKUs it names, and cut out of the message before the per-SKU pattern runs.
    · a SKU is resolved from the ROWS OF THE PO THE ERROR CAME FROM, not by price. Matching on the
      price alone pulls in coincidences: pid 80751 (Fristads knee pads, 124292-896-999) also sits at
      £7.95 and would have been repriced as if it were a t-shirt.
    · the list is filtered against the CURRENT cost, so anything already sitting at the charged
      price falls off by itself. That is what empties the list — not a handled flag — so applying a
      price by any route (here, price-heal, or by hand in Brightpearl) clears it.
   "Keep ours" has to be recorded, or a line Dec has already judged reappears on every load and the
   list never reaches empty. Hence purchasing_price_decision. */

async function ensurePriceDecisionTable() {
  await pool.query(`CREATE TABLE IF NOT EXISTS purchasing_price_decision (
    id serial PRIMARY KEY,
    supplier text NOT NULL,
    sku text NOT NULL,
    charged numeric,
    was numeric,
    decision text NOT NULL,
    error_id integer,
    decided_at timestamptz NOT NULL DEFAULT now(),
    decided_by text,
    note text
  )`);
  await pool.query(`CREATE INDEX IF NOT EXISTS purchasing_price_decision_sku
                    ON purchasing_price_decision (upper(sku))`);
}

// Read-merge-write a cost price: re-send every currently-populated list so none get cleared, then
// override the target one. Same shape as /product-price-live, kept in one place so the approvals
// route and the single-product route cannot drift apart.
async function writeCostPrice(productId, cost, costList) {
  const readAll = async () => { const r = await bpLive('GET', `/product-service/product-price/${productId}`); return (r[0] && r[0].priceLists) || []; };
  const valOf = (lists, id) => { const pl = lists.find((x) => x.priceListId === id); return pl && pl.quantityPrice ? (pl.quantityPrice['1'] ?? null) : null; };
  const populated = (lists) => lists.filter((pl) => pl.quantityPrice && pl.quantityPrice['1'] != null);
  const before = await readAll();
  let seen = false;
  const body = populated(before).map((pl) => {
    if (pl.priceListId === costList) seen = true;
    return { priceListId: pl.priceListId, quantityPrice: { '1': String(pl.priceListId === costList ? cost : pl.quantityPrice['1']) } };
  });
  if (!seen) body.push({ priceListId: costList, quantityPrice: { '1': String(cost) } });
  await bpLive('PUT', `/product-service/product-price/${productId}/price-list`, { priceLists: body });
  const after = await readAll();
  return { before: valOf(before, costList), after: valOf(after, costList), ok: Number(valOf(after, costList)) === Number(cost) };
}

const PRICE_ARTICLE_RE = /article\s+(\d{4,8})\s+ours £([\d.]+) vs theirs £([\d.]+)\s*\(spans ([^)]*?)(?:—|-)\s*size not pinned\)/gi;
const PRICE_PAIR_RE = /([A-Z0-9_\-.\/]{5,})\s+ours £([\d.]+) vs theirs £([\d.]+)/g;
const PRICE_ONE_RE = /^([A-Z0-9_\-.\/]+):\s*supplier charges £([\d.]+) but BP cost \(list (\d+)\) is £([\d.]+)/i;
const PRICE_APPLIED_RE = /([A-Z0-9_\-.\/]{5,}) £([\d.]+) (?:→|->) £([\d.]+)/g;

// Pull the outstanding cost changes out of the raw log rows. No BP calls, no DB writes — pure
// parsing, so it is cheap to reason about and safe to call from anywhere.
function parsePriceRows(rows) {
  const applied = new Set();
  const items = new Map();          // supplier|SKU -> item (latest wins)
  const unparsed = [];
  for (const r of rows) {
    const step = String(r.step || '');
    const sup = String(r.supplier || '').toUpperCase();
    let msg = String(r.message || '');
    if (/price-heal-applied/.test(step)) {
      for (const m of msg.matchAll(PRICE_APPLIED_RE)) applied.add(sup + '|' + m[1].toUpperCase());
      continue;
    }
    if (!/price/i.test(step)) continue;
    const poId = (r.context && (r.context.poId || r.context.po)) || null;
    const add = (sku, was, charged) => {
      if (!Number.isFinite(was) || !Number.isFinite(charged)) return;
      items.set(sup + '|' + String(sku).toUpperCase(), {
        supplier: sup, sku: String(sku), was, charged, errorId: r.id, poId,
        step, at: r.created_at, handled: !!r.handled_at,
      });
    };
    const one = msg.match(PRICE_ONE_RE);
    if (one) { add(one[1], parseFloat(one[4]), parseFloat(one[2])); continue; }
    let any = false;
    // articles FIRST, then cut them out: "article 114137 ours £7.95" also satisfies the per-SKU
    // pattern, and would otherwise land as a SKU called "114137" that no product has.
    for (const m of [...msg.matchAll(PRICE_ARTICLE_RE)]) {
      any = true;
      const spans = m[4].split(',').map((s) => s.trim()).filter(Boolean);
      for (const sku of new Set(spans)) add(sku, parseFloat(m[2]), parseFloat(m[3]));
      msg = msg.replace(m[0], ' ');
    }
    for (const m of msg.matchAll(PRICE_PAIR_RE)) { any = true; add(m[1], parseFloat(m[2]), parseFloat(m[3])); }
    if (!any && !r.handled_at) unparsed.push({ id: r.id, supplier: sup, step, at: r.created_at, message: msg.slice(0, 200) });
  }
  return { items: [...items.values()], applied, unparsed };
}

// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [ROUTES: 33 purchasing route(s)]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
app.get('/api/purchasing/price-approvals', async (req, res) => {
  if (!requirePurchasing(res)) return;
  const days = Math.min(120, Math.max(1, parseInt(req.query.days, 10) || 21));
  try {
    await ensurePriceDecisionTable();
    const log = await pool.query(
      `SELECT id, created_at, supplier, step, message, context, severity, handled_at
         FROM purchasing_error_log
        WHERE created_at > now() - ($1 || ' days')::interval
        ORDER BY id ASC`, [String(days)]);
    const parsed = parsePriceRows(log.rows);

    const dec = await pool.query('SELECT upper(supplier) AS supplier, upper(sku) AS sku, decision, charged, decided_at, decided_by FROM purchasing_price_decision');
    const kept = new Map();
    for (const d of dec.rows) if (d.decision === 'kept') kept.set(d.supplier + '|' + d.sku, d);

    // still outstanding on the face of the log
    let pending = parsed.items.filter((x) => !x.handled)
      .filter((x) => !parsed.applied.has(x.supplier + '|' + x.sku.toUpperCase()));
    const keptOut = pending.filter((x) => kept.has(x.supplier + '|' + x.sku.toUpperCase()));
    if (req.query.includeKept !== '1') pending = pending.filter((x) => !kept.has(x.supplier + '|' + x.sku.toUpperCase()));
    pending = pending.slice(0, 200);

    // resolve productId from the PO the error came from — the actual ordered line, not a guess
    const skuToPid = new Map();
    for (const poId of new Set(pending.map((x) => x.poId).filter(Boolean))) {
      try {
        const [o] = await bpLive('GET', `/order-service/order/${poId}`);
        for (const row of Object.values((o && o.orderRows) || {})) {
          if (row.productSku && row.productId && String(row.productId) !== '1000') skuToPid.set(String(row.productSku).toUpperCase(), Number(row.productId));
        }
      } catch (e) { /* PO gone or unreadable — fall through to the SKU search */ }
    }
    for (const x of pending) {
      const k = x.sku.toUpperCase();
      if (skuToPid.has(k)) continue;
      try {
        const s = await bpLive('GET', `/product-service/product-search?SKU=${encodeURIComponent(x.sku)}`);
        const cols = ((s.metaData && s.metaData.columns) || []).map((c) => c.name);
        const hits = s.results || [];
        if (hits.length === 1) skuToPid.set(k, Number(hits[0][cols.indexOf('productId')]));
        else x.resolveNote = hits.length ? `${hits.length} products share this SKU` : 'no product with this SKU';
      } catch (e) { x.resolveNote = 'lookup failed: ' + e.message; }
    }

    // current prices, batched. ids MUST be ascending or BP 400s with CMNC-006.
    const pids = [...new Set([...skuToPid.values()])].sort((a, b) => a - b);
    const priceOf = new Map();
    for (let i = 0; i < pids.length; i += 25) {
      const chunk = pids.slice(i, i + 25);
      try {
        const arr = await bpLive('GET', `/product-service/product-price/${chunk.join(',')}`) || [];
        for (const p of arr) priceOf.set(Number(p.productId), (p.priceLists || []));
      } catch (e) { /* leave unknown; reported per item below */ }
    }

    const out = [];
    const suspect = [];
    let alreadyCorrect = 0;
    for (const x of pending) {
      const pid = skuToPid.get(x.sku.toUpperCase()) || null;
      const lists = pid != null ? (priceOf.get(pid) || []) : [];
      const cur = (() => { const pl = lists.find((l) => l.priceListId === COST_LIST); return pl && pl.quantityPrice && pl.quantityPrice['1'] != null ? Number(pl.quantityPrice['1']) : null; })();
      // already at what the supplier charged — fixed here, by price-heal, or by hand. Drop it.
      if (cur != null && Math.abs(cur - x.charged) < 0.005) { alreadyCorrect++; continue; }

      // Helly Hansen and Carhartt quote LIST on the portal and take the discount off as one lump
      // row at invoice, so a "charged" figure scraped before that was handled is not what we paid.
      // Nine HH lines sat here reading £8.70 vs £15.00 — every one of them exactly our cost over
      // 0.58, i.e. the 42% discount. Approving them would have raised cost 72% on stock bought at
      // the right price. So if taking the supplier's discount off the charged figure lands on what
      // Brightpearl already holds, our cost is RIGHT and the log entry is the stale one.
      const reg = (purchasingAuto.SUPPLIERS && purchasingAuto.SUPPLIERS[x.supplier]) || null;
      const disc = reg && reg.portalPriceIsPreDiscount ? Number(reg.supplierDiscountPct) || 0 : 0;
      if (disc > 0 && cur != null) {
        const netOfDisc = x.charged * (1 - disc);
        if (Math.abs(netOfDisc - cur) <= Math.max(0.02, cur * 0.01)) {
          suspect.push({
            supplier: x.supplier, sku: x.sku, productId: pid, current: cur, charged: x.charged,
            errorId: x.errorId, poId: x.poId, at: x.at,
            why: `£${x.charged.toFixed(2)} less ${Math.round(disc * 100)}% is £${netOfDisc.toFixed(2)}, which is what Brightpearl already holds — so this is a pre-discount list price, not what was paid. Our cost looks right.`,
          });
          continue;
        }
      }
      // a supplier can price from its OWN cost list; a Launch-only write leaves that one stale
      const other = lists.filter((l) => l.priceListId !== COST_LIST && l.priceListId !== 3 && l.priceListId !== 13
                                        && l.quantityPrice && l.quantityPrice['1'] != null)
        .map((l) => ({ list: l.priceListId, value: Number(l.quantityPrice['1']) }))
        .filter((l) => l.value > 0 && Math.abs(l.value - x.charged) > 0.01);
      out.push({
        supplier: x.supplier, sku: x.sku, productId: pid,
        current: cur, loggedWas: x.was, charged: x.charged,
        diff: cur != null ? +(x.charged - cur).toFixed(2) : +(x.charged - x.was).toFixed(2),
        pct: cur ? +(((x.charged - cur) / cur) * 100).toFixed(1) : null,
        errorId: x.errorId, poId: x.poId, at: x.at, step: x.step,
        resolveNote: x.resolveNote || null, otherLists: other,
        canApply: pid != null,
      });
    }
    out.sort((a, b) => Math.abs(b.diff) - Math.abs(a.diff));
    res.json({
      costList: COST_LIST, days,
      writeEnabled: process.env.HEAL_LIVE_ENABLED === 'true',
      pending: out,
      totals: { count: out.length, costDelta: +out.reduce((a, x) => a + (x.diff || 0), 0).toFixed(2) },
      suspect,
      alreadyCorrect, autoHealed: parsed.applied.size,
      kept: keptOut.map((x) => ({ supplier: x.supplier, sku: x.sku, charged: x.charged })),
      unparsed: parsed.unparsed,
    });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// Apply or dismiss approved cost changes. decision:'apply' writes what the supplier charged;
// decision:'keep' writes nothing and records that Dec judged our cost right, so the line stops
// coming back. Every write is read back before it is called done.
app.post('/api/purchasing/price-approvals/apply', express.json(), async (req, res) => {
  if (!requirePurchasing(res)) return;
  // This route CHANGES cost prices, so unlike the read side it can take a shared secret. The hub's
  // password box is client-side only — a door, not a lock — and every other purchasing route here
  // is unauthenticated. Setting PURCHASING_HUB_SECRET to the hub password makes the same password
  // Dec already types into the page an actual server-side check. Left unset it behaves as before,
  // so nothing breaks by not setting it; it just is not protected.
  const secret = process.env.PURCHASING_HUB_SECRET;
  if (secret && String(req.get('x-hub-secret') || '') !== String(secret)) {
    return res.status(401).json({ error: 'bad or missing x-hub-secret' });
  }
  const { items, decision = 'apply', by = 'hub', note = null, priceListId } = req.body || {};
  if (!Array.isArray(items) || !items.length) return res.status(400).json({ error: 'items required' });
  if (items.length > 100) return res.status(400).json({ error: 'too many items in one call (max 100)' });
  if (!['apply', 'keep'].includes(decision)) return res.status(400).json({ error: "decision must be 'apply' or 'keep'" });
  if (decision === 'apply' && process.env.HEAL_LIVE_ENABLED !== 'true') {
    return res.status(503).json({ error: 'live price writes disabled — set HEAL_LIVE_ENABLED=true on the backend' });
  }
  const costList = priceListId != null && priceListId !== '' ? Number(priceListId) : COST_LIST;
  if (!Number.isFinite(costList) || costList <= 0) return res.status(400).json({ error: 'priceListId must be a positive number' });
  try {
    await ensurePriceDecisionTable();
    const results = [];
    for (const it of items) {
      const sku = String((it && it.sku) || '').trim();
      const supplier = String((it && it.supplier) || '').toUpperCase();
      const cost = Number(it && it.cost);
      if (!sku || !supplier) { results.push({ sku, supplier, ok: false, error: 'sku and supplier required' }); continue; }
      if (decision === 'keep') {
        await pool.query('INSERT INTO purchasing_price_decision (supplier, sku, charged, decision, error_id, decided_by, note) VALUES ($1,$2,$3,$4,$5,$6,$7)',
          [supplier, sku, Number.isFinite(cost) ? cost : null, 'kept', it.errorId || null, String(by), note]);
        results.push({ sku, supplier, ok: true, decision: 'kept' });
        continue;
      }
      const pid = Number(it && it.productId);
      if (!Number.isFinite(pid) || pid <= 0) { results.push({ sku, supplier, ok: false, error: 'productId required to write a price' }); continue; }
      if (!Number.isFinite(cost) || cost <= 0) { results.push({ sku, supplier, ok: false, error: 'cost must be a positive number' }); continue; }
      try {
        const w = await writeCostPrice(pid, cost.toFixed(2), costList);
        if (w.ok) {
          await pool.query('INSERT INTO purchasing_price_decision (supplier, sku, charged, was, decision, error_id, decided_by, note) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)',
            [supplier, sku, cost, w.before, 'applied', it.errorId || null, String(by), note]);
        }
        results.push({ sku, supplier, productId: pid, ok: w.ok, before: w.before, after: w.after, wanted: cost, list: costList });
      } catch (e) { results.push({ sku, supplier, productId: pid, ok: false, error: e.message }); }
    }
    res.json({ decision, costList, applied: results.filter((r) => r.ok).length, of: items.length, results });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// READ-ONLY dry-run: build the cost/RRP change plan for a style. Matches each BP
// variant (by colour+size) to its Pencarrie SKU, computes cost + RRP, and returns
// current-vs-new for cost (list 20) and RRP (list 13). NO writes. ?style=GD01[&full=1][&limit=]
app.get('/api/purchasing/gildan-plan', async (req, res) => {
  if (!requirePurchasing(res)) return;
  const style = (req.query.style || 'GD01').toString().toUpperCase();
  const limit = parseInt(req.query.limit, 10) || 0;
  const ALT = process.env.ALT_ITEMS_URL || 'https://alternate-items.onrender.com';
  const norm = (s) => String(s || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
  const chunk = (a, n) => { const o = []; for (let i = 0; i < a.length; i += n) o.push(a.slice(i, i + n)); return o; };
  try {
    const pc = await (await fetch(`${ALT}/api/debug/pencarrie-products?style=${encodeURIComponent(style)}&full=1`)).json();
    if (!pc.rows) return res.status(502).json({ error: 'no pencarrie rows', pc });
    // Index Pencarrie rows by normalised SIZE (sizes match cleanly); colour is matched
    // fuzzily within a size because BP abbreviates ("Ant. cherry red" ↔ "Antique Cherry
    // Red"). Also keep exact colourName/colourCode maps for a fast exact hit first.
    const bySize = new Map(), pcByName = new Map(), pcByCode = new Map();
    for (const r of pc.rows) {
      const sz = norm(r.size);
      if (!bySize.has(sz)) bySize.set(sz, []);
      bySize.get(sz).push(r);
      pcByName.set(`${norm(r.colName)}|${sz}`, r);
      pcByCode.set(`${norm(r.colCode)}|${sz}`, r);
    }
    const toks = (s) => String(s || '').toUpperCase().replace(/[^A-Z0-9]+/g, ' ').trim().split(' ').filter(Boolean);
    const colourScore = (a, b) => { if (!a.length || !b.length) return 0; let m = 0; for (const t of a) if (b.some((u) => u === t || u.startsWith(t) || t.startsWith(u))) m++; return m / Math.max(a.length, b.length); };
    const matchPc = (colour, size) => {
      const sz = norm(size);
      const exact = pcByName.get(`${norm(colour)}|${sz}`) || pcByCode.get(`${norm(colour)}|${sz}`);
      if (exact) return { row: exact, how: 'exact' };
      const cands = bySize.get(sz) || [];
      const bt = toks(colour);
      let best = null, bestS = 0;
      for (const r of cands) { const s = colourScore(bt, toks(r.colName)); if (s > bestS) { bestS = s; best = r; } }
      return bestS >= 0.75 ? { row: best, how: `fuzzy ${bestS.toFixed(2)}` } : null;
    };

    const search = await purchasingAuto.bpApi('GET', `/product-service/product-search?productName=${encodeURIComponent(style + '*')}&pageSize=500`);
    const cols = (search.metaData.columns || []).map((c) => c.name);
    const iId = cols.indexOf('productId'), iName = cols.indexOf('productName'), iStatus = cols.indexOf('productStatus');
    let ids = (search.results || []).filter((r) => new RegExp('^' + style + '\\b|^' + style + '\\*', 'i').test(String(r[iName] || '')) && (iStatus < 0 || r[iStatus] === 'LIVE')).map((r) => r[iId]);
    ids = [...new Set(ids)].sort((a, b) => a - b);
    if (limit) ids = ids.slice(0, limit);

    const prodById = new Map(), priceById = new Map();
    for (const grp of chunk(ids, 100)) {
      const idset = grp.join(',');
      const prods = await purchasingAuto.bpApi('GET', `/product-service/product/${idset}`);
      for (const p of (prods || [])) prodById.set(p.id, p);
      const prices = await purchasingAuto.bpApi('GET', `/product-service/product-price/${idset}`);
      for (const pr of (prices || [])) priceById.set(pr.productId, pr.priceLists || []);
    }
    const varVal = (p, re) => { for (const v of (p.variations || [])) if (re.test(v.optionName || '')) return v.optionValue; return null; };
    const priceOf = (lists, id) => { const pl = (lists || []).find((x) => x.priceListId === id); return pl && pl.quantityPrice ? (pl.quantityPrice['1'] ?? null) : null; };

    const plan = [], unmatched = [];
    for (const id of ids) {
      const p = prodById.get(id);
      if (!p) { unmatched.push({ productId: id, why: 'no product record' }); continue; }
      const colour = varVal(p, /colou?r/i), size = varVal(p, /size/i);
      const mm = matchPc(colour, size);
      if (!mm) { unmatched.push({ productId: id, colour, size, why: 'no pencarrie match' }); continue; }
      const pcRow = mm.row;
      const cost = parseFloat(pcRow.single);
      const rrp = rrpFromCost(cost);
      const lists = priceById.get(id);
      plan.push({
        productId: id, colour, size, match: mm.how, pencarrieSku: pcRow.sku, discontinued: pcRow.discontinued,
        curCost: priceOf(lists, COST_LIST), newCost: cost.toFixed(4),
        curRrp: priceOf(lists, RRP_LIST), newRrp: rrp.rrpExStore.toFixed(4), rrpIncVat: rrp.rrpIncVat,
      });
    }
    res.json({
      style, bpVariants: ids.length, pencarrieRows: pc.rows.length, matched: plan.length, unmatched: unmatched.length,
      firstProductVariationsRaw: ids[0] && prodById.get(ids[0]) ? prodById.get(ids[0]).variations : null,
      ...(req.query.full ? { unmatchedRows: unmatched } : { unmatchedSample: unmatched.slice(0, 10) }),
      plan: req.query.full ? plan : plan.slice(0, 15),
    });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// READ-ONLY (sandbox): does the test account have GD01 / Gildan products to run the
// full flow against? ?q=GD01
app.get('/api/purchasing/product-find', async (req, res) => {
  if (!requirePurchasing(res)) return;
  const q = (req.query.q || 'GD01').toString();
  try {
    const byName = await purchasingAuto.bpApi('GET', `/product-service/product-search?productName=${encodeURIComponent(q + '*')}&pageSize=30`);
    const cols = (byName.metaData.columns || []).map((c) => c.name);
    const iId = cols.indexOf('productId'), iSku = cols.indexOf('SKU'), iName = cols.indexOf('productName');
    const rows = (byName.results || []).map((r) => ({ productId: r[iId], sku: r[iSku], name: r[iName] }));
    res.json({ q, count: rows.length, rows: rows.slice(0, 30) });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// READ-ONLY (sandbox): all price-list definitions (id + name) so we can find e.g. the
// "Launch" list the business prices on.
app.get('/api/purchasing/price-lists', async (req, res) => {
  if (!requirePurchasing(res)) return;
  try {
    const lists = await purchasingAuto.bpApi('GET', '/product-service/price-list');
    const norm = (l) => ({ id: l.id ?? l.priceListId, name: (l.name && l.name.text) || l.name, currency: l.currencyCode });
    const all = (lists || []).map(norm);
    const q = (req.query.find || '').toString().toLowerCase();
    res.json({ count: all.length, lists: q ? all.filter((l) => String(l.name).toLowerCase().includes(q)) : all });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// READ-ONLY (sandbox): inspect a product's price lists + cost so we can see which
// priceListId is retail vs cost and the exact value shape before writing. ?productId=
app.get('/api/purchasing/price-inspect', async (req, res) => {
  if (!requirePurchasing(res)) return;
  // ?sku= is resolved to a productId. This used to read ONLY productId and fall back to 1019, so
  // passing a sku returned product 1019's prices labelled as whatever sku you asked about — it
  // reported identical figures for two different Fristads codes on 2026-08-21 and looked real.
  let pid = parseInt(req.query.productId, 10) || 0;
  if (!pid && req.query.sku) {
    try {
      const sr = await purchasingAuto.bpLiveGet(`/product-service/product-search?SKU=${encodeURIComponent(req.query.sku)}`);
      const cols = ((sr && sr.metaData && sr.metaData.columns) || []).map((c) => c.name);
      const row = ((sr && sr.results) || [])[0];
      if (row) pid = row[cols.indexOf('productId')];
    } catch (e) { return res.status(502).json({ error: `sku lookup failed: ${e.message}` }); }
    if (!pid) return res.status(404).json({ error: `no product found for SKU ${req.query.sku}` });
  }
  if (!pid) return res.status(400).json({ error: 'productId or sku required' });
  try {
    // bpLiveGet, not bpApi. bpApi points at a DIFFERENT Brightpearl client that cannot see live
    // products at all — with the sku lookup fixed this route immediately 404'd on product 360049,
    // which does exist. Same trap that made removePoRowLive report "PO not found" for a real PO.
    const priceResp = await purchasingAuto.bpLiveGet(`/product-service/product-price/${pid}`);
    const prodResp = await purchasingAuto.bpLiveGet(`/product-service/product/${pid}`);
    const p = Array.isArray(prodResp) ? prodResp[0] : prodResp;
    const priceLists = (priceResp[0] && priceResp[0].priceLists) || priceResp;
    res.json({
      productId: pid,
      name: p && p.stock ? undefined : undefined,
      sku: p && p.identity && p.identity.sku,
      priceLists: (priceLists || []).map((pl) => ({ priceListId: pl.priceListId, currencyCode: pl.currencyCode, quantityPrice: pl.quantityPrice })),
      financialDetails: p && p.financialDetails,
      salesChannelsCount: p && p.salesChannels ? p.salesChannels.length : undefined,
    });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// TEMP (sandbox): find the correct BP price-WRITE endpoint. Tries several method/path
// shapes, each writing the CURRENT value back (a NO-OP → safe), and reports each status.
app.get('/api/purchasing/price-probe', async (req, res) => {
  if (!requirePurchasing(res)) return;
  const pid = parseInt(req.query.productId, 10) || 1019;
  const listId = parseInt(req.query.listId, 10) || 3;
  try {
    const r = await purchasingAuto.bpApi('GET', `/product-service/product-price/${pid}`);
    const pl = ((r[0] && r[0].priceLists) || []).find((x) => x.priceListId === listId);
    const cur = pl && pl.quantityPrice ? pl.quantityPrice['1'] : null;
    const candidates = [
      ['PUT', `/product-service/product-price/${pid}/${listId}`, { quantityPrice: { '1': String(cur) } }],
      ['PATCH', `/product-service/product-price/${pid}`, [{ priceListId: listId, quantityPrice: { '1': String(cur) } }]],
      ['POST', `/product-service/product-price/${pid}`, [{ priceListId: listId, quantityPrice: { '1': String(cur) } }]],
      ['PUT', `/product-service/price-list/${listId}/product-price/${pid}`, { quantityPrice: { '1': String(cur) } }],
      ['POST', `/product-service/price-list/${listId}/product-price/${pid}`, { quantityPrice: { '1': String(cur) } }],
      ['PUT', `/product-service/product/${pid}/price`, [{ priceListId: listId, quantityPrice: { '1': String(cur) } }]],
    ];
    const out = [];
    for (const [method, path, body] of candidates) {
      try { await purchasingAuto.bpApi(method, path, body); out.push({ method, path, ok: true }); }
      catch (e) { out.push({ method, path, err: (e.message || '').slice(0, 120) }); }
    }
    res.json({ pid, listId, cur, results: out });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// TEMP (sandbox): prove the price WRITE works + is safe. Reads ALL populated price
// lists, writes a test value to one list (default 3 = retail), verifies, then RESTORES
// — and re-sends the full populated set each time so no other list can be wiped if
// BP's PUT replaces the block. ?productId=&listId=3[&value=]
app.get('/api/purchasing/price-test', async (req, res) => {
  if (!requirePurchasing(res)) return;
  const pid = parseInt(req.query.productId, 10) || 1019;
  const listId = parseInt(req.query.listId, 10) || 3;
  try {
    const readAll = async () => {
      const r = await purchasingAuto.bpApi('GET', `/product-service/product-price/${pid}`);
      return (r[0] && r[0].priceLists) || [];
    };
    const valOf = (lists, id) => { const pl = lists.find((x) => x.priceListId === id); return pl && pl.quantityPrice ? (pl.quantityPrice['1'] ?? null) : null; };
    // Only the lists that already carry a price — modify one, keep the rest as-is.
    const bodyFrom = (lists, overrideId, overrideVal) => lists
      .filter((pl) => pl.quantityPrice && pl.quantityPrice['1'] != null)
      .map((pl) => ({ priceListId: pl.priceListId, quantityPrice: { '1': String(pl.priceListId === overrideId ? overrideVal : pl.quantityPrice['1']) } }));

    const before = await readAll();
    const beforeVal = valOf(before, listId);
    const testVal = req.query.value != null ? String(req.query.value) : (beforeVal != null ? (parseFloat(beforeVal) + 1).toFixed(2) : '9.99');

    // Correct endpoint (per BP docs): PUT /product-service/product-price/{id}/price-list
    // with body { priceLists: [...] }. Net prices.
    let putResult, putErr = null;
    try { putResult = await purchasingAuto.bpApi('PUT', `/product-service/product-price/${pid}/price-list`, { priceLists: bodyFrom(before, listId, testVal) }); }
    catch (e) { putErr = e.message; }

    const afterWrite = await readAll();
    // restore every populated list to its original value (unless ?norestore=1, which
    // leaves the written value in place — used to set a specific value cleanly)
    let restoreErr = null;
    if (!req.query.norestore) {
      try { await purchasingAuto.bpApi('PUT', `/product-service/product-price/${pid}/price-list`, { priceLists: bodyFrom(before, -1, null) }); }
      catch (e) { restoreErr = e.message; }
    }
    const restored = await readAll();

    const populated = (l) => l.filter((pl) => pl.quantityPrice && pl.quantityPrice['1'] != null).map((pl) => ({ id: pl.priceListId, v: pl.quantityPrice['1'] }));
    res.json({
      pid, listId, beforeVal, testVal,
      afterVal: valOf(afterWrite, listId), restoredVal: valOf(restored, listId),
      wroteOk: String(valOf(afterWrite, listId)) === String(testVal),
      restoredOk: String(valOf(restored, listId)) === String(beforeVal),
      othersUntouched: JSON.stringify(populated(before).filter((x) => x.id !== listId)) === JSON.stringify(populated(restored).filter((x) => x.id !== listId)),
      putErr, restoreErr,
      populatedBefore: populated(before), populatedRestored: populated(restored),
    });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// TEMP (sandbox validation only) — prove the product-identity read-merge-write is
// safe: (1) no-op round-trip preserves every identifier, (2) writing `ean` sets it
// and PRESERVES the sku, (3) whether `barcode` follows `ean`, (4) full restore.
// Reversible — restores the original identity at the end. ?productId= (default 1019).
app.get('/api/purchasing/identity-test', async (req, res) => {
  if (!requirePurchasing(res)) return;
  const pid = parseInt(req.query.productId, 10) || 1019;
  const testEan = String(req.query.ean || '5000000000017');
  try {
    const before = await purchasingAuto.getProductIdentity(pid);
    await purchasingAuto.setProductIdentity(pid, {});                 // no-op round-trip
    const afterNoop = await purchasingAuto.getProductIdentity(pid);
    await purchasingAuto.setProductIdentity(pid, { ean: testEan });   // set a test EAN
    const afterSet = await purchasingAuto.getProductIdentity(pid);
    // Does BP's product-search `barcode` column (what Alt-Items syncs into
    // product_cache.barcode, which the stock lookups read) reflect the EAN we set?
    // Poll a few times to allow for search-index lag.
    let searchBarcode = null, searchRow = null;
    for (let t = 0; t < 5; t++) {
      try {
        const srch = await purchasingAuto.bpApi('GET', `/product-service/product-search?productId=${pid}`);
        const cols = (srch.metaData.columns || []).map((c) => c.name);
        const row = (srch.results || [])[0] || [];
        searchRow = {}; cols.forEach((c, i) => { if (/barcode|sku|ean|upc/i.test(c)) searchRow[c] = row[i]; });
        searchBarcode = row[cols.indexOf('barcode')];
        if (searchBarcode) break;
      } catch (e) { searchRow = { error: e.message }; break; }
      await new Promise((r) => setTimeout(r, 2000));
    }
    await purchasingAuto.setProductIdentity(pid, { ean: before.ean || null }); // restore
    const restored = await purchasingAuto.getProductIdentity(pid);
    const eq = (a, b) => JSON.stringify(a) === JSON.stringify(b);
    res.json({
      productId: pid, before, afterNoop, afterSet, restored, searchRow,
      checks: {
        noopPreservedEverything: eq(before, afterNoop),
        eanWasSet: afterSet.ean === testEan,
        skuPreservedOnWrite: afterSet.sku === before.sku,
        identityBarcodeFollowedEan: afterSet.barcode === testEan,
        searchBarcodeFollowedEan: searchBarcode === testEan,
        fullyRestored: eq(before, restored),
      },
    });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// TEMP (sandbox validation only) — seed a test SO tagged for a supplier so we can
// run prepare-supplier-order end-to-end. body: { supplier, customerId, reference,
// rows:[{ productId, productName?, qty, price?, taxCode? }] }. colour/size come from
// the variant's own productOptions (so pass real variant productIds).
app.post('/api/purchasing/seed-test-order', async (req, res) => {
  if (!requirePurchasing(res)) return;
  try {
    const { supplier = 'PRESTIGE', customerId = 128071, rows = [], reference = `AUTOTEST ${supplier}` } = req.body || {};
    if (!Array.isArray(rows) || !rows.length) return res.status(400).json({ error: 'rows[] required' });
    const soId = await purchasingAuto.bpApi('POST', '/order-service/order', {
      orderTypeCode: 'SO', reference, priceListId: 1, priceModeCode: 'INC', warehouseId: 2,
      currency: { orderCurrencyCode: 'GBP' }, parties: { customer: { contactId: customerId } },
    });
    for (const r of rows) {
      const net = (r.price || 0) * (r.qty || 1);
      await purchasingAuto.bpApi('POST', `/order-service/order/${soId}/row`, {
        productId: r.productId,
        ...(r.productName ? { productName: r.productName } : {}),
        quantity: { magnitude: String(r.qty || 1) },
        rowValue: { taxCode: r.taxCode || 'T20', rowNet: { currency: 'GBP', value: net.toFixed(2) }, rowTax: { currency: 'GBP', value: (net * 0.2).toFixed(2) } },
      });
    }
    await purchasingAuto.bpApi('PATCH', `/order-service/order/${soId}/custom-field`, [{ op: 'add', path: '/PCF_SUPPLIER', value: supplier }]);
    await purchasingAuto.bpApi('PUT', `/order-service/order/${soId}/status`, { orderStatusId: 23 });
    res.json({ ok: true, soId, reference });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// Set a LIVE order's status. The neighbouring /cancel-order writes to bpApi — the TEST account —
// so there was no way to cancel a real PO from here at all; cancelling PO 483299 on 19 Aug needed a
// human in Brightpearl. An orphaned PO is not cosmetic: while it exists its low-inventory lines read
// as onOrder, so they drop out of the next demand scan silently (483299 hid 16 of 18 lines, and a
// retry would have ordered 2 items and reported success).
// Dry-run unless { execute: true }. Refuses anything but the statuses we actually use, so this
// cannot be pointed at an arbitrary status by mistake.
// EMPTY a PO's rows. Setting a PO to "Cancelled" does NOT release its stock: the rows still count
// as ON ORDER, so a cancelled-but-populated PO goes on suppressing the low-inventory read and the
// next PO comes out short — which is the whole problem orphan drafts cause (user, 2026-08-26).
// A cancel is only real once the items are gone.
//
// remove-po-row-live cannot do it: it matches by SKU and refuses when two rows share one
// ("refusing to guess which"). Orphans routinely have repeats — PO 484700 carried the same bomber
// SKU on 6 of its 8 rows. This deletes by rowId and reads back to prove zero remain.
//
// GUARDED: PO only, and only a draft (6) or cancelled (62). It must never strip a PO that was
// actually sent to a supplier.
const EMPTIABLE_PO_STATUSES = { 6: 'Pending PO', 62: 'PO Cancelled' };
app.post('/api/purchasing/empty-po-rows-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  const b = req.body || {};
  const poId = Number(b.poId);
  if (!poId) return res.status(400).json({ error: 'poId required' });
  try {
    const cur = (await purchasingAuto.bpLiveGet(`/order-service/order/${poId}`))[0] || {};
    const statusId = cur.orderStatus && cur.orderStatus.orderStatusId;
    const before = {
      poId, type: cur.orderTypeCode, reference: cur.reference, statusId,
      supplier: cur.parties && cur.parties.supplier && cur.parties.supplier.companyName,
      net: cur.totalValue && cur.totalValue.net, rows: Object.keys(cur.orderRows || {}).length,
    };
    if (cur.orderTypeCode !== 'PO') return res.status(400).json({ error: `order ${poId} is a ${cur.orderTypeCode}, not a PO`, before });
    if (!EMPTIABLE_PO_STATUSES[statusId]) {
      return res.status(400).json({ error: `PO ${poId} is status ${statusId} — only ${Object.entries(EMPTIABLE_PO_STATUSES).map(([k, v]) => `${k} (${v})`).join(' or ')} may be emptied`, before });
    }
    if (b.execute !== true) return res.json({ dryRun: true, before, wouldRemove: before.rows });
    const out = await purchasingAuto.emptyPoRowsLive(poId);
    const after = (await purchasingAuto.bpLiveGet(`/order-service/order/${poId}`))[0] || {};
    res.json({ done: out.ok, before, removed: out.removed, left: out.left, confirmedRows: Object.keys(after.orderRows || {}).length, cleared: out.cleared });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

const LIVE_STATUS_ALLOWED = { 62: 'PO Cancelled', 7: 'Placed with supplier', 6: 'Pending PO', 22: 'Ordered Stock', 23: 'Stock needs ordering' };
app.post('/api/purchasing/set-order-status-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  const b = req.body || {};
  const orderId = Number(b.orderId), statusId = Number(b.statusId);
  if (!orderId) return res.status(400).json({ error: 'orderId required' });
  if (!LIVE_STATUS_ALLOWED[statusId]) return res.status(400).json({ error: `statusId must be one of ${Object.keys(LIVE_STATUS_ALLOWED).join(', ')}` });
  try {
    // Always report what it IS before touching it — a cancel aimed at the wrong id is unrecoverable.
    const cur = (await purchasingAuto.bpLiveGet(`/order-service/order/${orderId}`))[0] || {};
    const before = {
      orderId, type: cur.orderTypeCode, reference: cur.reference,
      statusId: cur.orderStatus && cur.orderStatus.orderStatusId,
      supplier: cur.parties && cur.parties.supplier && cur.parties.supplier.companyName,
      net: cur.totalValue && cur.totalValue.net, rows: Object.keys(cur.orderRows || {}).length,
    };
    if (b.execute !== true) return res.json({ dryRun: true, before, wouldSet: `${statusId} (${LIVE_STATUS_ALLOWED[statusId]})` });
    await purchasingAuto.setOrderStatusLive(orderId, statusId);
    const after = (await purchasingAuto.bpLiveGet(`/order-service/order/${orderId}`))[0] || {};
    const now = after.orderStatus && after.orderStatus.orderStatusId;
    res.json({ done: now === statusId, before, statusId, statusName: LIVE_STATUS_ALLOWED[statusId], confirmedStatus: now });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// TEMP (sandbox cleanup) — set an order's status (default cancel SO=5, PO=62).
app.post('/api/purchasing/cancel-order', async (req, res) => {
  if (!requirePurchasing(res)) return;
  try {
    const { orderId, statusId = 5 } = req.body || {};
    if (!orderId) return res.status(400).json({ error: 'orderId required' });
    await purchasingAuto.bpApi('PUT', `/order-service/order/${orderId}/status`, { orderStatusId: statusId });
    res.json({ ok: true, orderId, statusId });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// Prepare a supplier order: take the demand, check LIVE supplier stock per line,
// import the in-stock qty into the supplier basket, and email the out-of-stock
// shortfall (for back-order / alternative). Leaves the basket for human review;
// does NOT place the order. Stock + basket run on the Alternate-Items service.
const ALT_ITEMS_URL = process.env.ALT_ITEMS_URL || 'https://alternate-items.onrender.com';
const OOS_EMAIL_TO = process.env.PURCHASING_OOS_EMAIL || 'dec@tuffshop.co.uk';

// Scheduled Fristads auto-purchase — manual trigger. ?dryRun=1 values the demand +
// shows the decision without placing; ?force=1 bypasses the once-per-day guard.
app.post('/api/purchasing/fristads-scheduled-run', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  if (!pool) return res.status(503).json({ error: 'DB not available (schedule state)' });
  try {
    const b = { ...req.query, ...(req.body || {}) };
    // This route is FRISTADS-ONLY and used to IGNORE a `supplier` field entirely, so POSTing
    // {supplier:'X'} here silently ran Fristads instead - harmless with dryRun (state is only
    // written when !dryRun) and decidedly not harmless without. Refuse loudly and point at the
    // generic route rather than quietly running the wrong supplier.
    const asked = b.supplier != null ? String(b.supplier).toUpperCase() : null;
    if (asked && asked !== 'FRISTADS') {
      return res.status(400).json({ error: `this route only runs FRISTADS (you asked for ${asked}) - use POST /api/purchasing/supplier-scheduled-run` });
    }
    res.json(await purchasingSchedule.runFristadsScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, dryRun: b.dryRun === '1' || b.dryRun === true, force: b.force === '1' || b.force === true }));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// Stamp a supplier PO custom field (e.g. PCF_CASTLEPO) with the PO id on given SOs.
// Dry-run unless body { execute: true }.
app.post('/api/purchasing/stamp-po-field-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  try {
    const b = req.body || {};
    res.json(await purchasingAuto.stampPoFieldLive({
      orderIds: Array.isArray(b.orderIds) ? b.orderIds : parseOrderIds(b.orderIds),
      supplierKey: b.supplier, poField: b.poField, poId: b.poId, execute: b.execute === true,
    }));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// READ-ONLY: Sterling tracking for one PO — Order History (Customer Ref. = our PO) -> the order's
// detail page -> each line's Carrier Ref. (DPD). orderNo skips the history lookup. Used by the
// Alternate-Items PO tracking sweep; nothing is changed on the portal.
app.get('/api/purchasing/sterling-tracking', async (req, res) => {
  const poId = Number(req.query.po);
  const orderNo = /^\d{5,9}$/.test(String(req.query.orderNo || '')) ? String(req.query.orderNo) : null;
  if (!poId && !orderNo) return res.status(400).json({ error: 'po or orderNo required' });
  try {
    const { sterlingOrderTracking } = await import('./sterlingPortal.js');
    res.json({ ok: true, ...(await sterlingOrderTracking({ poId, orderNo })) });
  } catch (e) { res.status(502).json({ ok: false, error: String(e.message || e).slice(0, 300) }); }
});

// READ-ONLY: dry-run the Sterling combo PO, resolve each line to the worker payload
// (EAN -> search/colour/size via sterlingProducts.json). NO PO, NO placement — just
// shows what would be sent to the portal worker.
app.get('/api/purchasing/sterling-resolve-test', async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  try {
    const plan = await purchasingAuto.createComboPOLive({ supplierKey: 'STERLING', execute: false });
    const { resolveSterlingLine, isNonSterlingOrderable } = await import('./sterlingResolve.js');
    const poLines = [...(plan.soLines || []), ...(plan.lowLines || [])].filter((l) => String(l.productId) !== '1000');
    const lines = [], unresolved = [], skipped = [];
    for (const l of poLines) {
      if (isNonSterlingOrderable(l.sku)) { skipped.push(l.sku); continue; }
      const r = await resolveSterlingLine({ sku: l.sku, productId: l.productId });
      if (!r.resolved) { unresolved.push({ sku: l.sku, ean: r.ean }); continue; }
      lines.push({ sku: l.sku, search: r.search, colour: r.colour, size: r.size, qty: Math.round(l.qty) });
    }
    res.json({ poLines: poLines.length, resolved: lines.length, unresolved, skipped, lines });
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// READ-ONLY: resolve an EXISTING PO's rows into the worker payload. When a run aborts at checkout
// the PO survives with the right rows on it, and re-running the whole chain just builds a second one
// — three Sterling POs existed on 19 Aug for one order. This lets an existing PO be driven to the
// portal instead of replaced.
// Unlike /sterling-resolve-test (which reports search/colour/size for eyeballing) this returns the
// FULL resolved line, leg/waist/legIndex/legCount included. Those matter: a leg×waist trouser grid
// has unlabelled rows, so without legIndex the matcher cannot tell 29 leg from 33 leg. Dropping
// them would silently order the wrong length.
// Dedupe is by shop VARIANT (search|colour|size), summing qty, exactly as placeSterlingOrder does —
// the basket keeps the LAST qty for a repeated add rather than the sum, so two PO rows for the same
// variant must arrive as one line or units go missing.
app.get('/api/purchasing/sterling-resolve-po', async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  const poId = Number(req.query.poId);
  if (!poId) return res.status(400).json({ error: 'poId required' });
  try {
    const order = (await purchasingAuto.bpLiveGet(`/order-service/order/${poId}`))[0];
    if (!order) return res.status(404).json({ error: `PO ${poId} not found` });
    const { resolveSterlingLine, isNonSterlingOrderable } = await import('./sterlingResolve.js');
    const rows = Object.values(order.orderRows || {}).filter((r) => String(r.productId) !== '1000');
    const byVariant = new Map(); const unresolved = []; const skipped = [];
    for (const r of rows) {
      const sku = r.productSku, qty = Math.round(parseFloat(r.quantity.magnitude));
      if (isNonSterlingOrderable(sku)) { skipped.push(sku); continue; }
      const x = await resolveSterlingLine({ sku, productId: r.productId });
      if (!x.resolved) { unresolved.push({ sku, ean: x.ean }); continue; }
      const key = [x.search, x.colour || '', x.size].map((s) => String(s).trim().toLowerCase()).join('|');
      if (byVariant.has(key)) byVariant.get(key).qty += qty;
      else byVariant.set(key, { search: x.search, colour: x.colour, size: x.size, qty, leg: x.leg, waist: x.waist, legIndex: x.legIndex, legCount: x.legCount });
    }
    const lines = [...byVariant.values()];
    res.json({
      poId, status: order.orderStatus && order.orderStatus.orderStatusId, reference: order.reference,
      poRows: rows.length, poUnits: rows.reduce((a, r) => a + Math.round(parseFloat(r.quantity.magnitude)), 0),
      lines: lines.length, units: lines.reduce((a, l) => a + l.qty, 0), unresolved, skipped, payload: lines,
    });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// Fire a Sterling worker DRY-RUN (execute:false) with an explicit deduped lines[] payload,
// using the server-side worker URL/secret. Returns the async jobId; poll with the job route
// below. Used to verify per-line qty staging before a real placement. Never places.
// ── NEW STERLING B2B PORTAL (b2b.sterlingsafetywear.co.uk) ───────────────────
// Built here on purpose: this service no longer owns the schedule, so it can be deployed and
// re-deployed freely while the shapes are being proved against the live site. Once each step is
// confirmed, sterlingPortal.js is copied to Purchasing-Automation byte-for-byte like every other
// purchasing file. Nothing here is wired into a lane yet.
//
// GET  /api/purchasing/sterling-portal?step=login|basket|checkout
// POST /api/purchasing/sterling-portal/basket   { lines:[{barcode|sku, qty}] }
// POST /api/purchasing/sterling-portal/checkout { orderRef, orderText, execute:true }
//      — execute defaults to FALSE and returns exactly what would be posted.
app.get('/api/purchasing/sterling-portal', async (req, res) => {
  try {
    const sp = await import('./sterlingPortal.js');
    const step = String(req.query.step || 'login');
    // `trace` runs BEFORE any login attempt on purpose: it is the tool for working out why login
    // fails, so it must not be behind the thing it is diagnosing. It posts no credentials.
    if (step === 'trace') return res.json({ step, ...(await sp.sterlingLoginTrace()) });
    const loginTrace = [];
    const jar = await sp.sterlingLogin({ force: req.query.force === '1', trace: loginTrace })
      .catch((e) => { const err = new Error(e.message); err.loginTrace = loginTrace; throw err; });
    if (step === 'login') return res.json({ ok: true, step, cookies: Object.keys(jar), ourPostcode: sp.STERLING_OUR_POSTCODE });
    if (step === 'basket') return res.json({ ok: true, step, ...(await sp.sterlingBasket({ jar, sample: req.query.raw === '1', from: req.query.from })) });
    if (step === 'trace') return res.json({ step, ...(await sp.sterlingLoginTrace()) });
    if (step === 'diag') return res.json({ step, ...(await sp.sterlingDiag(req.query.path ? [String(req.query.path)] : undefined, { jar })) });
    if (step === 'checkout') return res.json({ step, ...(await sp.sterlingCheckout({ orderRef: req.query.ref || 'PREVIEW', jar, execute: false })) });
    res.status(400).json({ error: 'step must be login | basket | checkout' });
  } catch (e) { res.status(500).json({ error: e.message, loginTrace: e.loginTrace || undefined }); }
});
app.post('/api/purchasing/sterling-portal/basket', express.json({ limit: '2mb' }), async (req, res) => {
  try {
    const sp = await import('./sterlingPortal.js');
    const lines = Array.isArray(req.body && req.body.lines) ? req.body.lines : null;
    if (!lines || !lines.length) return res.status(400).json({ error: 'lines[] required — [{barcode|sku, qty}]' });
    const jar = await sp.sterlingLogin();
    const add = await sp.sterlingAddToBasket(lines, { jar });
    res.json({ ...add, basket: await sp.sterlingBasket({ jar }).catch((e) => ({ error: e.message })) });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.post('/api/purchasing/sterling-portal/remove', express.json(), async (req, res) => {
  try {
    const sp = await import('./sterlingPortal.js');
    const b = req.body || {};
    const codes = Array.isArray(b.barcodes) ? b.barcodes : (b.barcode ? [b.barcode] : null);
    if (b.empty !== true && (!codes || !codes.length)) return res.status(400).json({ error: 'barcodes[] required (or { empty: true })' });
    res.json(b.empty === true ? await sp.sterlingEmptyBasket() : await sp.sterlingRemoveFromBasket(codes));
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.post('/api/purchasing/sterling-portal/checkout', express.json(), async (req, res) => {
  try {
    const sp = await import('./sterlingPortal.js');
    const b = req.body || {};
    const jar = await sp.sterlingLogin();
    res.json(await sp.sterlingCheckout({ orderRef: b.orderRef, orderText: b.orderText, jar, execute: b.execute === true }));
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/purchasing/sterling-worker-dry', express.json({ limit: '2mb' }), async (req, res) => {
  try {
    const url = process.env.STERLING_WORKER_URL || 'https://portal-order-worker.onrender.com';
    const secret = process.env.STERLING_WORKER_SECRET || '';
    const lines = req.body && Array.isArray(req.body.lines) ? req.body.lines : null;
    if (!lines || !lines.length) return res.status(400).json({ error: 'lines[] required' });
    const payload = { supplier: 'STERLING', ref: String(req.body.ref || 'dry'), lines, execute: false, async: true };
    if (req.body.inspect) payload.opts = { inspect: true };
    if (req.body.checkoutProbe) payload.opts = { checkoutProbe: true };
    if (req.body.ordersList) payload.opts = { ordersList: true };
    const r = await fetch(`${url}/place-order`, {
      method: 'POST', headers: { 'Content-Type': 'application/json', 'x-worker-secret': secret },
      body: JSON.stringify(payload),
    });
    res.status(r.status).json(await r.json());
  } catch (e) { res.status(400).json({ error: e.message }); }
});
// Generic passthrough to the portal-order worker for ANY module (BRIGHTPEARL, CASTLE, …),
// using the server-side URL/secret so the secret never leaves this box. execute defaults
// to FALSE — it must be asked for explicitly. Poll results on sterling-worker-job/:id,
// which is already supplier-agnostic.
// body: { supplier, lines[], opts?, execute?, async?, ref? }
app.post('/api/purchasing/worker-run', express.json({ limit: '2mb' }), async (req, res) => {
  try {
    const url = process.env.STERLING_WORKER_URL || 'https://portal-order-worker.onrender.com';
    const secret = process.env.STERLING_WORKER_SECRET || '';
    const b = req.body || {};
    if (!b.supplier) return res.status(400).json({ error: 'supplier required' });
    if (!Array.isArray(b.lines) || !b.lines.length) return res.status(400).json({ error: 'lines[] required' });
    const payload = {
      supplier: b.supplier, ref: String(b.ref || ''), lines: b.lines,
      opts: b.opts || {}, execute: b.execute === true, async: b.async === true,
    };
    const r = await fetch(`${url}/place-order`, {
      method: 'POST', headers: { 'Content-Type': 'application/json', 'x-worker-secret': secret },
      body: JSON.stringify(payload),
    });
    res.status(r.status).json(await r.json());
  } catch (e) { res.status(400).json({ error: e.message }); }
});

app.get('/api/purchasing/sterling-worker-job/:id', async (req, res) => {
  try {
    const url = process.env.STERLING_WORKER_URL || 'https://portal-order-worker.onrender.com';
    const secret = process.env.STERLING_WORKER_SECRET || '';
    const r = await fetch(`${url}/job/${req.params.id}`, { headers: { 'x-worker-secret': secret } });
    res.status(r.status).json(await r.json());
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// Generic scheduled-run trigger for any registered supplier (?supplier=CASTLE). Dry-run
// by default; execute=true places for real. Castle has no auto-poller yet — this is the
// manual trigger used to validate the first real Castle order before enabling a poller.
app.post('/api/purchasing/supplier-scheduled-run', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  if (!pool) return res.status(503).json({ error: 'DB not available (schedule state)' });
  try {
    const b = { ...req.query, ...(req.body || {}) };
    res.json(await purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: b.supplier || 'FRISTADS', dryRun: b.dryRun === '1' || b.dryRun === true, force: b.force === '1' || b.force === true, forcePlace: b.forcePlace === '1' || b.forcePlace === true, excludeSkus: Array.isArray(b.excludeSkus) ? b.excludeSkus : String(b.excludeSkus || '').split(',').map((x) => x.trim()).filter(Boolean) }));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// Tidy a PO's duplicate rows (same SKU on several rows → one row per SKU). Read-only unless execute.
app.post('/api/purchasing/consolidate-po', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  const poId = (req.body && (req.body.poId || req.body.po)) || req.query.poId;
  if (!poId) return res.status(400).json({ error: 'poId required' });
  try { res.json(await purchasingAuto.consolidatePoRows({ poId: Number(poId), execute: (req.body && req.body.execute === true) || req.query.execute === '1' })); }
  catch (e) { res.status(400).json({ error: e.message }); }
});

// Price auto-heal, manual/dry-run entry point: body { supplier, poId, changes:[{sku,now}], execute }.
// Writes each product's cost on the list THAT supplier reads (Snickers 10, HH 6, Portwest 7, Uneek
// 11, Blaklader 12; Carhartt/Fristads/Castle/Sterling/PenCarrie 20) — never retail. Modest moves
// apply; anything outside ±PRICE_HEAL_MAX_PCT / ±PRICE_HEAL_MAX_ABS is returned as `escalated` for a
// human. Writes only on execute:true (and PRICE_HEAL_ENABLED != 'false'); every decision lands in
// price_heal_log. Use this to replay a supplier's confirmation (e.g. a PenCarrie Goods Confirmation)
// against Brightpearl without waiting for the next scheduled order.
app.post('/api/purchasing/price-heal', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  const b = req.body || {};
  if (!b.supplier || !b.poId) return res.status(400).json({ error: 'supplier and poId required' });
  if (!Array.isArray(b.changes) || !b.changes.length) return res.status(400).json({ error: 'changes[{sku,now}] required' });
  const execute = b.execute === true && process.env.PRICE_HEAL_ENABLED !== 'false';
  try {
    const r = await purchasingAuto.healSupplierCosts({ supplierKey: b.supplier, poId: Number(b.poId), changes: b.changes, pool, execute });
    res.json({ ...r, executed: execute, note: b.execute === true && !execute ? 'PRICE_HEAL_ENABLED=false — returned as a dry run' : undefined });
  } catch (e) { res.status(400).json({ error: e.message }); }
});

// Reconcile a PO's rows to the quantities a supplier's portal ACTUALLY took: body
// { poId, cart: {SKU: qty}, execute }. Bumps or drops rows to match, preserving each row's
// per-unit cost and real tax. `reconcilePortwestPO` is supplier-agnostic despite the name —
// the Portwest flow calls it internally for carton round-ups, and this route makes it usable
// for any supplier whose portal changes a quantity (first case: Snickers ID badge holders
// 97600400000, which the Hultafors portal only sells in 10-packs, so a demand of 1 must be
// ordered — and received — as 10). Dry-run unless execute:true.
app.post('/api/purchasing/reconcile-po', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  const b = req.body || {};
  if (!b.poId) return res.status(400).json({ error: 'poId required' });
  if (!b.cart || typeof b.cart !== 'object' || Array.isArray(b.cart)) return res.status(400).json({ error: 'cart {SKU: qty} required' });
  try { res.json(await purchasingAuto.reconcilePortwestPO({ poId: Number(b.poId), cart: b.cart, execute: b.execute === true })); }
  catch (e) { res.status(400).json({ error: e.message }); }
});

// Portwest first-order review flow. PREPARE (non-placing): create the PO, load the Portwest
// basket, and verify it matches the PO line-for-line — returns the diff, nothing is placed.
app.post('/api/purchasing/portwest-prepare', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  try { res.json(await purchasingSchedule.portwestPrepare({ pool, altItemsUrl: ALT_ITEMS_URL, poId: (req.body && (req.body.poId || req.body.po)) || req.query.poId || null, packSizes: (req.body && req.body.packSizes) || {}, excludeSkus: (req.body && req.body.excludeSkus) || [] })); }
  catch (e) { res.status(400).json({ error: e.message, step: e.step, context: e.context }); }
});
// PLACE a PO that prepare already created + verified. Re-verifies the basket == PO, then
// places at Portwest (custref = PO#) + finalises. { poId } required.
app.post('/api/purchasing/portwest-place', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  const poId = (req.body && (req.body.poId || req.body.po)) || req.query.poId;
  if (!poId) return res.status(400).json({ error: 'poId required' });
  try { res.json(await purchasingSchedule.portwestPlaceExisting({ pool, altItemsUrl: ALT_ITEMS_URL, poId: Number(poId), packSizes: (req.body && req.body.packSizes) || {}, excludeSkus: (req.body && req.body.excludeSkus) || [] })); }
  catch (e) { res.status(400).json({ error: e.message, step: e.step, context: e.context }); }
});

// View recent purchasing errors (also emailed when they happen).
app.get('/api/purchasing/error-log', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  try {
    const limit = Math.min(parseInt(req.query.limit, 10) || 30, 200);
    // One shared table definition (purchasingSchedule) — this route used to CREATE its own with a
    // different column list, so a column added in one place was missing in the other.
    await purchasingSchedule.ensureErrorTable(pool);
    // ?supplier= and ?step= used to be ACCEPTED AND IGNORED, so asking about one supplier quietly
    // returned everyone's rows - which reads as 'that supplier errored' when it did not.
    const where = [], args = [];
    if (req.query.supplier) { args.push(String(req.query.supplier).toUpperCase()); where.push(`upper(supplier) = $${args.length}`); }
    if (req.query.step) { args.push(String(req.query.step)); where.push(`step = $${args.length}`); }
    if (req.query.severity) { args.push(String(req.query.severity)); where.push(`severity = $${args.length}`); }
    // ?unhandled=1 is the triage WORK QUEUE: rows nobody has claimed yet. Without it an automated
    // pass re-diagnoses the same failure on every run.
    if (req.query.unhandled === '1') where.push(`handled_at IS NULL`);
    // severity 'info' rows are NOTIFICATIONS (e.g. "a cost price was corrected"), not work. They
    // would otherwise sit in the unhandled queue forever and read as a backlog of failures.
    if (req.query.includeInfo !== '1' && !req.query.severity) where.push(`(severity IS DISTINCT FROM 'info')`);
    if (req.query.sinceHours) { args.push(Number(req.query.sinceHours)); where.push(`created_at > now() - ($${args.length} || ' hours')::interval`); }
    args.push(limit);
    // triage_* columns ride along so a session can see whether another one is ALREADY on a row
    // (claimed within the last 90 minutes and not yet handled) before it starts the same work.
    const r = await pool.query(`SELECT id, created_at, supplier, step, message, context, severity, handled_at, handled_by, handled_note,
        triage_sig, triage_fired_at, triage_claimed_at, triage_claimed_by,
        (handled_at IS NULL AND triage_claimed_at > now() - interval '90 minutes') AS being_worked
      FROM purchasing_error_log`
      + (where.length ? ` WHERE ${where.join(' AND ')}` : '') + ` ORDER BY id DESC LIMIT $${args.length}`, args);
    res.json({
      count: r.rows.length,
      filtered: { supplier: req.query.supplier || null, step: req.query.step || null, severity: req.query.severity || null, unhandled: req.query.unhandled === '1', sinceHours: req.query.sinceHours || null },
      note: 'being_worked:true = another session claimed this failure in the last 90 minutes and has not finished. Do not start on it; POST /error-log/:id/claim first and stop on 409.',
      errors: r.rows,
    });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Is the triage routine wired up, and does firing it actually work? Without this the first proof
// would be a real supplier failure, which is the worst moment to discover a bad token or a blocked
// domain. GET reports configuration only; POST sends a clearly-labelled TEST fire.
app.get('/api/purchasing/triage-fire-test', async (req, res) => {
  res.json({
    configured: !!(process.env.TRIAGE_ROUTINE_URL && process.env.TRIAGE_ROUTINE_TOKEN),
    urlSet: !!process.env.TRIAGE_ROUTINE_URL,
    tokenSet: !!process.env.TRIAGE_ROUTINE_TOKEN,
    note: 'POST here to send a test fire. Only severity "error" fires in normal operation.',
  });
});
app.post('/api/purchasing/triage-fire-test', express.json(), async (req, res) => {
  if (!process.env.TRIAGE_ROUTINE_URL || !process.env.TRIAGE_ROUTINE_TOKEN) {
    return res.status(503).json({ error: 'TRIAGE_ROUTINE_URL / TRIAGE_ROUTINE_TOKEN not set' });
  }
  try {
    const r = await fetch(process.env.TRIAGE_ROUTINE_URL, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${process.env.TRIAGE_ROUTINE_TOKEN}`,
        'anthropic-beta': 'experimental-cc-routine-2026-04-01',
        'anthropic-version': '2023-06-01',
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        text: 'THIS IS A TEST FIRE, not a real failure. No supplier has failed and there is nothing to fix. '
          + 'Confirm you can reach https://purchasing-automation.onrender.com/api/purchasing/error-log?unhandled=1&sinceHours=36 '
          + 'and report what the work queue contains. Do NOT change any code, do NOT push, and do NOT re-run any supplier.',
      }),
      signal: AbortSignal.timeout(20000),
    });
    const body = await r.text();
    let parsed = null; try { parsed = JSON.parse(body); } catch { /* non-json */ }
    res.status(r.ok ? 200 : 502).json({ ok: r.ok, status: r.status, response: parsed || body.slice(0, 500) });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// What the scheduler currently knows: is a run in flight, and who has already claimed today.
// A deploy is dangerous while a run is IN FLIGHT (the 2026-08-19 duplicate came from restarting
// mid-run so the day-claim never saved). It is NOT dangerous for a supplier that has already
// claimed today, because the claim stops it firing again whatever happens to the process.
// Env parity for the purchasing cutover: which of the variables the purchasing code reads are SET
// here. Names only, never values. Purchasing-Automation reports the same list on /health.
app.get('/api/purchasing/env-report', async (req, res) => {
  try { const { envReport } = await import('./purchasingEnv.js'); res.json(envReport()); }
  catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/api/purchasing/run-state', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  try { res.json(await purchasingSchedule.schedulerState(pool)); }
  catch (e) { res.status(500).json({ error: e.message }); }
});

// Go/no-go on re-running a supplier after a failure. READ-ONLY — it decides nothing and places
// nothing; it gathers the evidence so a caller (or an unattended triage pass) cannot re-run on a
// hunch. Ordering twice cannot be undone by a revert, so every check defaults to UNSAFE when it
// cannot prove otherwise.
// Empty a supplier's basket, but ONLY when no run is in flight. The rehearsal modes
// (/api/mascot-order, /api/chadwick-order, /api/performance-brands-order with place:false) fill the
// basket and stop short of submitting, so a fix rehearsed before a re-run leaves lines sitting
// there — which then ride along into the real order, or trip the cart check and block the very run
// that was meant to place it. Rehearse, clear, confirm empty, THEN force-run.
// Clearing DURING a run would delete the cart that run is building, which is why this is here and
// not called on Alt-Items directly. body: { supplier, reason }
app.post('/api/purchasing/clear-supplier-basket', express.json(), async (req, res) => {
  const supplier = String((req.body && req.body.supplier) || '').toUpperCase().trim();
  if (!supplier) return res.status(400).json({ error: 'supplier required' });
  if (purchasingSchedule.isRunInFlight()) {
    return res.status(409).json({ error: 'a purchasing run is IN FLIGHT — clearing now would empty the basket that run is building', supplier });
  }
  try {
    const r = await fetch(`${ALT_ITEMS_URL}/api/supplier-cart-clear`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ supplier }), signal: AbortSignal.timeout(120000),
    });
    const j = await r.json().catch(() => null);
    if (!r.ok || !j) return res.status(502).json({ error: `clear failed: HTTP ${r.status}`, supplier });
    // Re-check in-flight AFTER the fact too: a poller could have started while the clear was running.
    if (purchasingSchedule.isRunInFlight()) j.warning = 'a run STARTED while this clear was in progress — verify the basket before doing anything else';
    res.json(j);
  } catch (e) { res.status(500).json({ error: e.message, supplier }); }
});

app.get('/api/purchasing/force-run-safety', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  const supplier = String(req.query.supplier || '').toUpperCase();
  if (!supplier) return res.status(400).json({ error: 'supplier query param required' });
  try {
    const sched = await purchasingSchedule.schedulerState(pool);
    const entry = sched.suppliers.find((s) => s.supplier === supplier);
    if (!entry) return res.status(400).json({ error: `${supplier} is not a scheduled supplier`, known: sched.suppliers.map((s) => s.supplier) });

    let bp = null, bpError = null;
    try { bp = await purchasingAuto.supplierPosToday(supplier); }
    catch (e) { bpError = e.message; }

    // What is sitting at the SUPPLIER. Nothing above can see this: a checkout that died after the
    // cart was filled leaves Brightpearl with no PO at Placed and logs no 'review' row, so every
    // other check here says "nothing was ordered" while the supplier's basket still holds the lines.
    // Re-running then adds them a second time. Reading it is read-only (Alt-Items /supplier-cart-state).
    let cart = null, cartError = null;
    try {
      const r = await fetch(`${ALT_ITEMS_URL}/api/supplier-cart-state?supplier=${encodeURIComponent(supplier)}`, { signal: AbortSignal.timeout(60000) });
      const j = await r.json().catch(() => null);
      if (!r.ok || !j || j.error) cartError = (j && j.error) || `HTTP ${r.status}`;
      else cart = j;
    } catch (e) { cartError = e.message; }

    await purchasingSchedule.ensureErrorTable(pool);
    const errs = await pool.query(
      // context is selected because the 'review' blocker below reads placed from it. Without it the
      // flag silently reads undefined and the blocker fires on every review row regardless.
      `SELECT id, step, message, severity, created_at, handled_at, context FROM purchasing_error_log
       WHERE upper(supplier) = $1 AND created_at > now() - interval '20 hours' ORDER BY id DESC LIMIT 20`, [supplier]);

    const blockers = [];
    if (sched.running) blockers.push('a purchasing run is IN FLIGHT right now — wait for it to finish');
    if (!entry.claimedToday) blockers.push('this supplier has NOT claimed today, so its own poller will still run — forcing would duplicate that');
    if (bpError) blockers.push(`could not read today's POs from Brightpearl (${bpError}) — cannot prove an order was not already placed`);
    else {
      if (!bp.contactFilterApplied) blockers.push('the PO search returned no contactId column, so POs could not be attributed to this supplier — cannot prove anything');
      if (bp.placed.length) blockers.push(`Brightpearl already has ${bp.placed.length} PO(s) at Placed for this supplier today (${bp.placed.map((p) => p.poId).join(', ')}) — an order went out`);
    }
    // Fail CLOSED on the basket: an unreadable cart is not an empty one. Sterling (a separate
    // worker service) and Snickers (import-only, no read) are unreadable by design, so they will
    // always land here — that is the honest answer, and it tells a person exactly what to check.
    if (cartError) blockers.push(`could not read ${supplier}'s basket at the supplier (${cartError}) — cannot prove a half-finished run left nothing sitting in it`);
    else if (cart && !cart.readable) blockers.push(`${supplier}'s basket cannot be read here — ${cart.note}`);
    else if (cart && cart.occupied) blockers.push(`something is already sitting at ${supplier}: ${cart.note}`);
    // severity 'review' USUALLY means the order went through — but not always, and this used to
    // treat it as proof. tagged-but-nothing-to-order is logged before the run decides whether to
    // place at all, so on 2026-08-24 a PenCarrie run that placed NOTHING was refused a re-run on
    // the grounds that "an order DID go through". A row that states placed:false is taken at its
    // word; one that says nothing keeps the old, cautious reading.
    const reviewToday = errs.rows.filter((r) => r.severity === 'review' && !(r.context && r.context.placed === false));
    if (reviewToday.length) blockers.push(`today's failure(s) include severity 'review', which means an order DID go through (rows ${reviewToday.map((r) => r.id).join(', ')})`);
    if (!errs.rows.length) blockers.push('no logged failure for this supplier in the last 20 hours — nothing to re-run for');

    res.json({
      supplier,
      safeToForceRun: blockers.length === 0,
      blockers,
      checks: {
        runInFlight: sched.running,
        claimedToday: entry.claimedToday,
        lastRunDate: entry.lastRunDate,
        posToday: bp ? bp.pos : null,
        placedToday: bp ? bp.placed : null,
        bpError,
        supplierCart: cart,
        cartError,
        recentErrors: errs.rows.map((r) => ({ id: r.id, step: r.step, severity: r.severity, handled: !!r.handled_at, at: r.created_at })),
      },
      ukNow: sched.uk,
      reminder: 'safeToForceRun only means no evidence of an existing order was found — in Brightpearl AND in the supplier\'s own basket. Re-read it after any deploy.',
    });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Claim an error as handled, recording WHO dealt with it and WHAT they did. Written for the
// automated triage pass so it doesn't re-work the same failure every hour, but a human marking one
// off by hand is the same call. Deliberately refuses to re-claim a row that is already handled —
// two passes racing the same error is exactly how the same fix gets applied twice.
// body: { by, note, force }
// Re-fire the dropped-line notice for an error row, from that row's OWN stored context — the
// dropped lines, PO and (where the run carried it) linesByOrder are all in there, so nothing is
// invented. ?dry=1 resolves recipients and reports without sending. The outcome is recorded as an
// 'info' row either way, so the result is readable on the hub afterwards.
// Built for 2026-09-17: two Fristads drops on SO 488357 reached no one, and the only way to find
// out what the notifier would do was to make it run again in the open.
// Who has been told about a dropped line, and when. The dedupe table is the only record of a
// notice having gone out; until this route existed nothing could read it back.
app.get('/api/purchasing/dropped-line-notices', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  try {
    const where = [], args = [];
    if (req.query.so) { args.push(Number(req.query.so)); where.push(`so_id = $${args.length}`); }
    if (req.query.po) { args.push(Number(req.query.po)); where.push(`po_id = $${args.length}`); }
    if (req.query.supplier) { args.push(String(req.query.supplier).toUpperCase()); where.push(`upper(supplier) = $${args.length}`); }
    const days = Math.min(parseInt(req.query.days, 10) || 14, 90); args.push(days); where.push(`last_notified > now() - ($${args.length} || ' days')::interval`);
    const r = await pool.query(`SELECT so_id, product_id, supplier, sku, po_id, notified_to, first_seen, last_notified
      FROM dropped_line_notice WHERE ${where.join(' AND ')} ORDER BY last_notified DESC LIMIT 200`, args);
    res.json({ count: r.rows.length, rows: r.rows });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// A supplier told us AFTER accepting the order that a line is gone — by email, by phone, on the
// delivery note. Nothing in the run can see that, so until now it lived in an inbox and went no
// further. This records it exactly as an automated drop is recorded: an error row with the dropped
// lines in context, so the sales notice fires, the Stuck items tab lists it, and triage can see it.
// Scruffs, 2026-09-17: "T55476 is currently unavailable and has been removed from your order" —
// two customer lines, two POs, no record anywhere. body: { supplier, poId, lines:[{sku,qty,deldate}], note }
// LIVE: put lines a supplier could not supply on their own "On Back Order" PO (status 45), as a
// child of the original, so they stay visibly on order until the restock date rather than
// disappearing when the drop step removed them. Dry-run unless execute:true.
// body: { supplier, parentPoId, lines:[{productId|sku, qty, cost?}], note, execute }
// LIVE: set a PO's reference and/or add a note WITHOUT touching its status. mark-po-placed-live
// bundles a move to Placed(7), which is wrong for a back-order PO: status 45 is what makes it read
// as "On Back Order", and placing it at the supplier does not change that. This records the
// supplier's reservation/order number and the fact of placement while leaving the status alone.
// body: { poId, reference?, note?, noteContactId?, execute }
app.post('/api/purchasing/annotate-po-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  try {
    const b = req.body || {};
    if (!b.poId) return res.status(400).json({ error: 'poId required' });
    if (!b.reference && !b.note) return res.status(400).json({ error: 'reference or note required' });
    if (b.execute !== true) return res.json({ dryRun: true, poId: b.poId, reference: b.reference || null, note: b.note || null });
    const out = { poId: b.poId };
    if (b.reference) { try { await purchasingAuto.setOrderReferenceLive(b.poId, b.reference); out.refWritten = true; } catch (e) { out.refWritten = false; out.refWarn = e.message; } }
    if (b.note) { try { await purchasingAuto.addOrderNoteLive(b.poId, b.note, b.noteContactId || 1); out.noted = true; } catch (e) { out.noted = false; out.noteWarn = e.message; } }
    res.json(out);
  } catch (e) { res.status(400).json({ error: e.message }); }
});

app.post('/api/purchasing/backorder-po-live', express.json(), async (req, res) => {
  if (!purchasingAuto.isLiveConfigured()) return res.status(503).json({ error: 'Live BP creds not configured' });
  try {
    const b = req.body || {};
    res.json(await purchasingAuto.createBackorderPoLive({
      supplierKey: b.supplier, parentPoId: b.parentPoId, lines: Array.isArray(b.lines) ? b.lines : [],
      note: b.note || '', execute: b.execute === true,
    }));
  } catch (e) { res.status(400).json({ error: e.message }); }
});

app.post('/api/purchasing/supplier-dropped-lines', express.json(), async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  const b = req.body || {};
  const supplier = String(b.supplier || '').toUpperCase();
  const poId = parseInt(b.poId, 10);
  const lines = Array.isArray(b.lines) ? b.lines.filter((l) => l && l.sku) : [];
  if (!supplier || !poId || !lines.length) return res.status(400).json({ error: 'supplier, poId and lines[{sku,qty}] required' });
  try {
    // Resolve productId from the PO so the notice can match on it — the exact match, never the
    // near miss (see reference: order rows freeze the sku).
    const poLines = await purchasingAuto.getOrderCartLines(poId).catch(() => []);
    const byCode = new Map(poLines.map((l) => [String(l.sku).toUpperCase(), l]));
    const dropped = lines.map((l) => {
      const hit = byCode.get(String(l.sku).toUpperCase());
      return { sku: l.sku, qty: Number(l.qty) || (hit && hit.qty) || null, productId: hit ? hit.productId : null,
        name: hit ? hit.name : null, size: hit ? hit.size : null, deldate: l.deldate || null, reason: b.note || 'removed by the supplier after the order was accepted' };
    });
    const unmatched = dropped.filter((d) => d.productId == null).map((d) => d.sku);
    const detail = dropped.map((d) => `${d.qty != null ? d.qty : '?'} × ${d.sku}${d.deldate ? ` (back ${d.deldate})` : ''}`).join('; ');
    await purchasingSchedule.logPurchasingError(pool, {
      supplier, step: 'supplier-removed-line', severity: 'error', placed: true,
      message: `${supplier} removed ${dropped.length} line(s) from PO#${poId} AFTER accepting the order${b.note ? ` — ${b.note}` : ''}: ${detail}. `
        + `The PO is placed without them and nothing will chase them — source elsewhere, back-order with the customer, or credit.`
        + (unmatched.length ? ` ⚠ ${unmatched.join(', ')} not found on the PO rows — check the code.` : ''),
      context: { poId, dropped, source: 'supplier-notified', unmatched },
    });
    res.json({ ok: true, supplier, poId, recorded: dropped.length, unmatched });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/purchasing/error-log/:id/notify', express.json(), async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  const id = parseInt(req.params.id, 10);
  if (!id) return res.status(400).json({ error: 'id required' });
  try {
    await purchasingSchedule.ensureErrorTable(pool);
    const r = await pool.query(`SELECT id, supplier, step, message, context FROM purchasing_error_log WHERE id = $1`, [id]);
    const row = r.rows[0];
    if (!row) return res.status(404).json({ error: `no error row ${id}` });
    const c = row.context || {};
    const { extractBlockedLines } = await import('./blockedLines.js');
    const lines = (Array.isArray(c.dropped) && c.dropped.length) ? c.dropped : extractBlockedLines(row);
    if (!lines.length) return res.json({ id, sent: 0, reason: 'that row names no dropped line' });
    const dry = req.query.dry === '1' || (req.body && req.body.dry === true);
    const out = await purchasingSchedule.notifyDroppedLines(pool, {
      supplier: row.supplier, poId: c.poId || null, dropped: lines, linesByOrder: c.linesByOrder || {},
      placed: /-dropped$/.test(String(row.step)), execute: !dry, force: req.query.force === '1' || !!(req.body && req.body.force),
      // ?backorderPoId= / body.backorderPoId: the line was back-ordered AFTER the row was logged
      // (by hand), so send the "on back order, PO#…" wording rather than repeat "not ordered".
      backorderPoId: Number(req.query.backorderPoId || (req.body && req.body.backorderPoId)) || c.backorderPoId || null,
    });
    res.json({ id, supplier: row.supplier, step: row.step, poId: c.poId || null, dry, lines: lines.length, ...out });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Claim a failure before working it. Covers EVERY unhandled row of the same failure (same
// signature, last 36h), so the scheduled run and its retry-sweep re-fires are one claim. 200 =
// yours, with the ids it covers; 409 = another session holds it (or it is already handled) — stop
// and say so. A claim expires after 90 minutes so a session that died does not lock the failure.
// body: { by }  (default "triage-routine"; put the session/run id in it if you have one)
app.post('/api/purchasing/error-log/:id/claim', express.json(), async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  const id = parseInt(req.params.id, 10);
  if (!Number.isFinite(id)) return res.status(400).json({ error: 'numeric id required' });
  try {
    const r = await purchasingSchedule.claimTriageRows(pool, { id, by: String((req.body && req.body.by) || 'triage-routine').slice(0, 120) });
    res.status(r.ok ? 200 : (r.status || 409)).json(r);
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.post('/api/purchasing/error-log/:id/handled', express.json(), async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  const id = parseInt(req.params.id, 10);
  if (!Number.isFinite(id)) return res.status(400).json({ error: 'numeric id required' });
  const { by = 'unknown', note = '', force = false } = req.body || {};
  if (!note) return res.status(400).json({ error: 'note required — record what was actually done' });
  try {
    await purchasingSchedule.ensureErrorTable(pool);
    const cur = await pool.query('SELECT id, handled_at, handled_by, handled_note FROM purchasing_error_log WHERE id = $1', [id]);
    if (!cur.rows.length) return res.status(404).json({ error: `no error row ${id}` });
    if (cur.rows[0].handled_at && !force) {
      return res.status(409).json({ error: 'already handled', alreadyHandled: cur.rows[0] });
    }
    const r = await pool.query(
      `UPDATE purchasing_error_log SET handled_at = now(), handled_by = $2, handled_note = $3 WHERE id = $1
       RETURNING id, supplier, step, severity, message, created_at, handled_at, handled_by, handled_note`, [id, String(by), String(note)]);
    res.json({ ok: true, row: r.rows[0] });
    // Close the loop by email. A failure already emails out via logPurchasingError; without this the
    // resolution lived only in the error log, so the inbox showed problems and never their endings.
    // AFTER res.json and swallowed exactly like the alert send in logPurchasingError: marking a row
    // handled must never fail because SMTP did, or a triage pass would report failure having already
    // committed the update, and the next pass would work an error that was actually resolved.
    const row = r.rows[0];
    purchasingSchedule.sendResolutionEmail({
      id: row.id, supplier: row.supplier, step: row.step, severity: row.severity,
      by: row.handled_by, note: row.handled_note, message: row.message,
      loggedAt: row.created_at, handledAt: row.handled_at,
    }).catch((e) => console.error('[purchasing-error-log] resolution email failed:', e.message));
  } catch (e) { res.status(500).json({ error: e.message }); }
});
// ⚠ END PURCHASING [ROUTES: 33 purchasing route(s)] — DELETE AFTER CUTOVER

// ═══════════════════════════════════════════════════════════════════════════════════════════════
//  THE PURCHASING SCHEDULE NO LONGER RUNS HERE. Cut over to Purchasing-Automation on 2026-09-20
//  (purchasing-automation.onrender.com, MASTER_ENABLED = true there in the same change). Every
//  poller and sweep below is gated on this ONE constant, so there is no eighteenth block that can
//  quietly keep firing. Two services polling the same windows both claim the same day and place
//  the same order twice (2026-08-19, £539.85) — flip this back to true ONLY with MASTER_ENABLED
//  set false there first, never both at once. The routes stay for now (manual triggers, the hub
//  during the changeover); see PURCHASING-MIGRATION.md for what gets deleted next.
// ═══════════════════════════════════════════════════════════════════════════════════════════════
const PURCHASING_POLLERS_HERE = false;
if (!PURCHASING_POLLERS_HERE) console.log('⏸️  PURCHASING POLLERS OFF IN THIS SERVICE — the schedule is owned by purchasing-automation.onrender.com (cut over 2026-09-20)');

// Poller: every 5 min check UK local time; run the Fristads purchase once at ~10:30
// on weekdays. The once-per-day guard (last_run_date) keeps it to a single run.
if (PURCHASING_POLLERS_HERE && process.env.FRISTADS_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      if (!(uk.hour === 10 && uk.minute >= 30)) return; // fire in the 10:30–10:59 window
      purchasingSchedule.runFristadsScheduled({ pool, altItemsUrl: ALT_ITEMS_URL })
        .then((r) => { if (!r.skipped) console.log('[fristads-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[fristads-schedule] error:', e.message));
    } catch (e) { console.error('[fristads-schedule] poller error:', e.message); }
  }, 5 * 60 * 1000);
  console.log('✅ Fristads auto-purchase poller scheduled (weekdays 10:30 UK)');
}

// Castle auto-purchase poller — weekdays 12:00 UK (weekends off, per user 2026-08-07).
// Free-carriage threshold £150 ex-VAT (CASTLE_FREESHIP_THRESHOLD). State row id 2.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: CASTLE]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.CASTLE_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return; // weekdays only (no weekend orders)
      if (!(uk.hour === 12 && uk.minute < 30)) return; // fire in the 12:00–12:29 window
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'CASTLE' })
        .then((r) => { if (!r.skipped) console.log('[castle-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[castle-schedule] error:', e.message));
    } catch (e) { console.error('[castle-schedule] poller error:', e.message); }
  }, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: CASTLE] — DELETE AFTER CUTOVER
  console.log('✅ Castle auto-purchase poller scheduled (weekdays 12:00 UK, £150 ex-VAT)');
}

// Sterling auto-purchase poller — daily 13:00 UK (user: "like the others, for 1pm").
// Places via the headless portal-order worker. Threshold £150 ex-VAT, state row id 4.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: CASTLE]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.STERLING_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return; // weekdays only (no weekend orders)
      if (!(uk.hour === 13 && uk.minute < 30)) return; // fire in the 13:00–13:29 window
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'STERLING' })
        .then((r) => { if (!r.skipped) console.log('[sterling-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[sterling-schedule] error:', e.message));
    } catch (e) { console.error('[sterling-schedule] poller error:', e.message); }
  }, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: CASTLE] — DELETE AFTER CUTOVER
  console.log('✅ Sterling auto-purchase poller scheduled (weekdays 13:00 UK, £150 ex-VAT)');
}

// Uneek auto-purchase poller — weekdays 16:00 UK. EMAIL supplier: creates the PO, emails
// Brightpearl's own PO PDF to Uneek's order desk (auto-send), marks placed + finalises.
// Free-carriage threshold £100 ex-VAT (no min order), state row id 3.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: STERLING]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.UNEEK_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return; // weekdays only
      if (!(uk.hour === 16 && uk.minute < 30)) return; // fire in the 16:00–16:29 window
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'UNEEK' })
        .then((r) => { if (!r.skipped) console.log('[uneek-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[uneek-schedule] error:', e.message));
    } catch (e) { console.error('[uneek-schedule] poller error:', e.message); }
  }, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: STERLING] — DELETE AFTER CUTOVER
  console.log('✅ Uneek auto-purchase poller scheduled (weekdays 16:00 UK, £100 ex-VAT, email)');
}

// Snickers auto-purchase poller — weekdays 10:00 UK. Places via the headless portal-order
// worker (Hultafors partner portal). ON by default (SNICKERS_SCHEDULE_ENABLED != 'false').
// £300 ex-VAT threshold as a failsafe (SNICKERS_FREESHIP_THRESHOLD; rarely hit — high volume),
// so tiny orders accumulate instead of placing daily. State row id 5.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: UNEEK]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.SNICKERS_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return; // weekdays only (no weekend orders)
      if (!(uk.hour === 10 && uk.minute < 30)) return; // fire in the 10:00–10:29 window (before Fristads 10:30)
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'SNICKERS' })
        .then((r) => { if (!r.skipped) console.log('[snickers-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[snickers-schedule] error:', e.message));
    } catch (e) { console.error('[snickers-schedule] poller error:', e.message); }
  }, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: UNEEK] — DELETE AFTER CUTOVER
  console.log('✅ Snickers auto-purchase poller scheduled (weekdays 10:00 UK, £300 ex-VAT failsafe, portal worker)');
}

// Carhartt auto-purchase poller — Mon/Wed/Fri 13:30 UK. Elastic Suite portal (order.carhartt.com).
// ON by default since 2026-08-19 (user) — set CARHARTT_SCHEDULE_ENABLED=false to stop.
// £300 ex-VAT failsafe, state row id 6.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: SNICKERS]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.CARHARTT_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!['Mon', 'Wed', 'Fri'].includes(uk.weekday)) return;   // Carhartt process orders Wed & Fri (user, 2026-08-19)
      if (!(uk.hour === 13 && uk.minute >= 30)) return; // 13:30–13:59 window
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'CARHARTT' })
        .then((r) => { if (!r.skipped) console.log('[carhartt-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[carhartt-schedule] error:', e.message));
    } catch (e) { console.error('[carhartt-schedule] poller error:', e.message); }
  }, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: SNICKERS] — DELETE AFTER CUTOVER
  console.log('✅ Carhartt auto-purchase poller scheduled (Mon/Wed/Fri 13:30 UK, £300 ex-VAT failsafe)');
} else { console.log('⏸️  Carhartt auto-purchase poller DISABLED (CARHARTT_SCHEDULE_ENABLED=false)'); }

// Helly Hansen auto-purchase poller — weekdays 11:00 UK. Elastic Suite portal
// (b2bwork.hellyhansen.com). ON by default (HELLYHANSEN_SCHEDULE_ENABLED != 'false').
// PO line costs come from the portal's live wholesale price (portal wins) so the PO reconciles
// to the HH invoice; OOS lines get back-ordered. £300 ex-VAT failsafe, state row id 7.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: CARHARTT]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.HELLYHANSEN_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      if (!(uk.hour === 11 && uk.minute < 30)) return; // 11:00–11:29 window
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'HELLY HANSEN' })
        .then((r) => { if (!r.skipped) console.log('[hellyhansen-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[hellyhansen-schedule] error:', e.message));
    } catch (e) { console.error('[hellyhansen-schedule] poller error:', e.message); }
  }, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: CARHARTT] — DELETE AFTER CUTOVER
  console.log('✅ Helly Hansen auto-purchase poller scheduled (weekdays 11:00 UK, £300 ex-VAT failsafe)');
} else { console.log('⏸️  Helly Hansen auto-purchase poller DISABLED (HELLYHANSEN_SCHEDULE_ENABLED=false)'); }

// Portwest auto-purchase poller — weekdays 15:00 UK. portwest.com: CSV upload + two-step
// checkout_summary→place_order, basket-vs-PO reconcile (carton round-ups) + row consolidation.
// ON by default (PORTWEST_SCHEDULE_ENABLED != 'false'). £150 free-carriage threshold, state row
// id 8. (P351WHR temporarily excluded in purchasingSchedule — box/single unit mismatch.)
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: HELLY HANSEN]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.PORTWEST_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      if (!(uk.hour === 15 && uk.minute < 30)) return; // 15:00–15:29 window
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'PORTWEST' })
        .then((r) => { if (!r.skipped) console.log('[portwest-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[portwest-schedule] error:', e.message));
    } catch (e) { console.error('[portwest-schedule] poller error:', e.message); }
  }, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: HELLY HANSEN] — DELETE AFTER CUTOVER
  console.log('✅ Portwest auto-purchase poller scheduled (weekdays 15:00 UK, £150 threshold)');
} else { console.log('⏸️  Portwest auto-purchase poller DISABLED (PORTWEST_SCHEDULE_ENABLED=false)'); }

// PenCarrie auto-purchase poller — weekdays 15:40 UK (user's chosen slot, 2026-08-17). Official
// pcautoorder XML API (parkorder=2, fully placed). ON by default now the first live order is proven
// (TUWO_TW482741 / ordno 7701889, 18 lines, £217.74); set PENCARRIE_SCHEDULE_ENABLED=false to stop.
// £175 carriage-paid threshold, state row id 9. placePencarrieOrder refuses to finalise unless the
// order came back from the LIVE gateway, so a missing PENCARRIE_ENV=live fails loudly, not silently.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: PORTWEST]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.PENCARRIE_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      if (!(uk.hour === 15 && uk.minute >= 40)) return; // 15:40–15:59 window
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'PENCARRIE' })
        .then((r) => { if (!r.skipped) console.log('[pencarrie-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[pencarrie-schedule] error:', e.message));
    } catch (e) { console.error('[pencarrie-schedule] poller error:', e.message); }
  }, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: PORTWEST] — DELETE AFTER CUTOVER
  console.log('✅ PenCarrie auto-purchase poller scheduled (weekdays 15:40 UK, £175 threshold)');
} else { console.log('⏸️  PenCarrie auto-purchase poller DISABLED (PENCARRIE_SCHEDULE_ENABLED=false)'); }

// Blaklader auto-purchase poller — weekdays 09:30 UK. Submits through the STOREFRONT
// (POST https://www.blaklader.uk/api/orders/send), not the api host. Carriage paid @ £300 ex-VAT,
// state row id 10.
// ON by default since 2026-08-20 (user) — set BLAKLADER_SCHEDULE_ENABLED=false to stop. It was
// dormant while the submit was unvalidated; that is now settled, and the basket is verified against
// the request before anything is sent, so a short basket refuses instead of ordering.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: PENCARRIE]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.BLAKLADER_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      if (!(uk.hour === 9 && uk.minute >= 30)) return; // 09:30–09:59 window
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'BLAKLADER' })
        .then((r) => { if (!r.skipped) console.log('[blaklader-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[blaklader-schedule] error:', e.message));
    } catch (e) { console.error('[blaklader-schedule] poller error:', e.message); }
  }, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: PENCARRIE] — DELETE AFTER CUTOVER
  console.log('✅ Blaklader auto-purchase poller scheduled (weekdays 09:30 UK, £300 carriage-paid threshold)');
} else { console.log('⏸️  Blaklader auto-purchase poller DISABLED (BLAKLADER_SCHEDULE_ENABLED=false)'); }

// ── The REORDER halves: Blaklader 16:20, Snickers 16:40 (owner, 2026-09-07) ──────────────────
// The 09:30 and 10:00 runs now order customer demand only; these two order the replenishment.
// Late on purpose — by this point the day's orders are already on a PO, so lowInventory's
// "Minimum + Open SO - On PO - On hand" sees them as on order and does not buy the same units
// twice. That subtraction is what replaces the same-PO dedupe the combined run relied on.
//
// They share the supplier's own kill switch: turning BLAKLADER_SCHEDULE_ENABLED off stops both
// halves, which is what anyone reaching for it would expect.
//
// ON in CODE, not an environment variable (owner, 2026-09-09). A hardcoded constant so nothing
// about the deployment can change it by accident — not a copied env block, not a Render preset,
// not a typo — and so turning it off again is a commit, which is reviewable and revertible. It was
// an env var while the reorder basis was unproven; that basis is now fixed (purchasingAuto.js: a
// reorder-only run uses minStock - onPO - onHand, never the report's orderQty), so the
// double-order path the flag was guarding is closed.
//
// WHY THIS MATTERS: the customer halves are lineMode 'so', which sets includeLowInv FALSE. While
// these two pollers were gated off, Blaklader and Snickers bought customer demand and topped up
// NO stock at all — from 291e29e going live on 2026-09-07 until today. Nothing covered the gap.
const REORDER_SPLIT_ENABLED = true;
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: BLAKLADER_LOW (reorder half)]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.BLAKLADER_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      if (!REORDER_SPLIT_ENABLED) return;
      if (!(uk.hour === 16 && uk.minute >= 20 && uk.minute < 40)) return; // 16:20–16:39, before Snickers' reorder
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'BLAKLADER_LOW' })
        .then((r) => { if (!r.skipped) console.log('[blaklader-reorder]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[blaklader-reorder] error:', e.message));
    } catch (e) { console.error('[blaklader-reorder] poller error:', e.message); }
  }, 60 * 1000);
// ⚠ END PURCHASING [POLLER: BLAKLADER_LOW (reorder half)] — DELETE AFTER CUTOVER
  console.log('✅ Blaklader REORDER poller scheduled (weekdays 16:20 UK, low-inventory only)');
}

// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: SNICKERS_LOW (reorder half)]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.SNICKERS_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      if (!REORDER_SPLIT_ENABLED) return;   // see the Blaklader reorder poller above
      if (!(uk.hour === 16 && uk.minute >= 40)) return; // 16:40–16:59
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'SNICKERS_LOW' })
        .then((r) => { if (!r.skipped) console.log('[snickers-reorder]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[snickers-reorder] error:', e.message));
    } catch (e) { console.error('[snickers-reorder] poller error:', e.message); }
  }, 60 * 1000);
// ⚠ END PURCHASING [POLLER: SNICKERS_LOW (reorder half)] — DELETE AFTER CUTOVER
  console.log('✅ Snickers REORDER poller scheduled (weekdays 16:40 UK, low-inventory only)');
}

// Tags that name a supplier we automate but never reach it. READ-ONLY — it reports, it never edits
// a tag: a tag is somebody's instruction about what to buy, and rewriting one on a guess is how the
// wrong thing gets ordered.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [ROUTES: 1 purchasing route(s)]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
app.get('/api/purchasing/tag-audit', async (req, res) => {
  if (!requirePurchasing(res)) return;
  try { res.json(await purchasingAuto.auditSupplierTags()); }
  catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});
// ⚠ END PURCHASING [ROUTES: 1 purchasing route(s)] — DELETE AFTER CUTOVER

// Run it once a day and LOG what it finds, because the whole point is that this failure is silent.
// 17:30 is after the retry sweep and clear of every supplier window, so it cannot compete for the
// run lock. severity 'review': nothing failed and no order is stuck — but orders are being missed,
// which is worth an alert rather than a line in a report nobody opens.
if (PURCHASING_POLLERS_HERE && process.env.TAG_AUDIT_ENABLED !== 'false') {
  let lastTagAudit = null;
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      if (!(uk.hour === 17 && uk.minute >= 30)) return;
      if (lastTagAudit === uk.date) return;                 // once a day, not once every tick
      lastTagAudit = uk.date;
      purchasingAuto.auditSupplierTags()
        .then(async (r) => {
          if (!r.problems.length) { console.log('[tag-audit] all supplier tags resolve'); return; }
          await purchasingSchedule.logPurchasingError(pool, {
            supplier: r.suppliersAffected[0] || 'PURCHASING', step: 'tag-unmatched', severity: 'review',
            message: `${r.problems.length} order(s) carry a supplier tag that will never be picked up, so nothing is ordered and nothing fails. `
              + `Affects ${r.suppliersAffected.join(', ')}. `
              + r.problems.slice(0, 12).map((p) => `#${p.orderId} "${p.tag}" (misses ${p.missed.map((m) => m.means).join('/')})`).join('; '),
            context: { checked: r.checked, problems: r.problems.slice(0, 40), suppliersAffected: r.suppliersAffected },
          }).catch(() => {});
        })
        .catch((e) => console.error('[tag-audit] failed:', e.message));
    } catch (e) { console.error('[tag-audit] poller error:', e.message); }
  }, 5 * 60 * 1000);
  console.log('✅ Supplier-tag audit scheduled (weekdays 17:30 UK)');
} else { console.log('⏸️  Supplier-tag audit DISABLED (TAG_AUDIT_ENABLED=false)'); }

// Read-only: what does the WORKER'S BROWSER actually see on Blaklader's checkout page?
//
// The run on 2026-09-07 refused to submit because the page parser found zero rows — while
// Blaklader's own API cart held 63 lines / 90 units and pass 1 reported a successful reprice, which
// an empty cart cannot do. So either the browser session is on a different cart, or the row parser
// has stopped matching their markup. Those need opposite fixes and nothing in the failure context
// separates them: it records counts, not the page.
//
// The worker's cartProbe mode logs in, opens the checkout and reports what it sees WITHOUT touching
// the basket or submitting anything. This just exposes it, because guessing at a page nobody has
// looked at is how the 500 cost a full day in August.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [ROUTES: 1 purchasing route(s)]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
app.get('/api/purchasing/blaklader-cart-probe', async (req, res) => {
  if (!requirePurchasing(res)) return;
  if (purchasingSchedule.isRunInFlight()) {
    return res.status(409).json({ error: 'a purchasing run is IN FLIGHT — probing now would fight it for the session' });
  }
  try {
    res.json(await purchasingSchedule.blakladerCartProbe({ tries: Number(req.query.tries) || 2 }));
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});
// ⚠ END PURCHASING [ROUTES: 1 purchasing route(s)] — DELETE AFTER CUTOVER

// V12 Footwear auto-purchase poller — weekdays 12:20 UK. Email supplier: Brightpearl builds the PO
// and emails its own PDF to sales@v12footwear.com, so there is no portal step that can fail.
// Free carriage @ £200 ex-VAT; below that a £6.95 carriage row goes ON the PO before it is emailed,
// because we order every few days and most orders pay it. State row id 15.
// 12:20 is clear of Castle (12:00) and sits before Chadwick, which moved to 12:40 to make room.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: V12]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.V12_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      // 12:20-12:29. This used to run to :39, straight through BUCKLER's entire window, so V12
      // taking the lock at :30 or :35 used up both of Buckler's only two chances — which is exactly
      // why Buckler never ran on its first day (2026-09-07, lastRun=never, no error logged
      // anywhere, because a supplier that never gets the lock has nothing to report).
      if (!(uk.hour === 12 && uk.minute >= 20 && uk.minute < 30)) return; // 12:20–12:29
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'V12' })
        .then((r) => { if (!r.skipped) console.log('[v12-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[v12-schedule] error:', e.message));
    } catch (e) { console.error('[v12-schedule] poller error:', e.message); }
  }, 60 * 1000);
// ⚠ END PURCHASING [POLLER: V12] — DELETE AFTER CUTOVER
  console.log('✅ V12 auto-purchase poller scheduled (weekdays 12:20 UK, £200 free-carriage threshold)');
} else { console.log('⏸️  V12 auto-purchase poller DISABLED (V12_SCHEDULE_ENABLED=false)'); }

// Buckler Boots auto-purchase poller — weekdays 12:30 UK. Email supplier: Brightpearl emails its own
// PO PDF to orders@bucklerboots.com, so there is no portal step that can fail. State row id 16.
// Email suppliers finish in well under ten minutes, which is why V12 (12:20), Buckler (12:30) and
// Chadwick (12:40) sit that close together; the run lock serialises them if one overruns.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: BUCKLER]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.BUCKLER_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      if (!(uk.hour === 12 && uk.minute >= 30 && uk.minute < 40)) return; // 12:30–12:39, before Chadwick
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'BUCKLER' })
        .then((r) => { if (!r.skipped) console.log('[buckler-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[buckler-schedule] error:', e.message));
    } catch (e) { console.error('[buckler-schedule] poller error:', e.message); }
  }, 60 * 1000);
// ⚠ END PURCHASING [POLLER: BUCKLER] — DELETE AFTER CUTOVER
  console.log('✅ Buckler Boots auto-purchase poller scheduled (weekdays 12:30 UK)');
} else { console.log('⏸️  Buckler Boots auto-purchase poller DISABLED (BUCKLER_SCHEDULE_ENABLED=false)'); }

// Chadwick auto-purchase poller — weekdays 12:40 UK. Two POSTs to portal.chadwicktextiles.co.uk
// (wcp-ordupload then wcp-cartorder), whose response body IS the order number; no spreadsheet and
// no browser worker, so it is one of the quicker suppliers. Free carriage @ £300 ex-VAT, state row
// id 14.
//
// 12:30 is the gap between Castle (12:00) and Sterling (13:00) — the only free half-hour left in
// the middle of the day. scripts/deploy-window.mjs has been given the same slot, so a deploy now
// refuses inside it; without that a restart mid-run is exactly what duplicated the Fristads order
// on 2026-08-19.
//
// Matching is on brandId 213, not the product name: every Chadwick product is named "CT <style>"
// but the name detect misses roughly 60 of them, and the brand is a field on the record.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: CHADWICK]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.CHADWICK_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      if (!(uk.hour === 12 && uk.minute >= 40)) return; // 12:40–12:59 window
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'CHADWICK' })
        .then((r) => { if (!r.skipped) console.log('[chadwick-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[chadwick-schedule] error:', e.message));
    } catch (e) { console.error('[chadwick-schedule] poller error:', e.message); }
  }, 60 * 1000);
// ⚠ END PURCHASING [POLLER: CHADWICK] — DELETE AFTER CUTOVER
  console.log('✅ Chadwick auto-purchase poller scheduled (weekdays 12:40 UK, £300 carriage-paid threshold)');
} else { console.log('⏸️  Chadwick auto-purchase poller DISABLED (CHADWICK_SCHEDULE_ENABLED=false)'); }

// Scruffs auto-purchase poller — weekdays 14:00 UK. Email supplier: Brightpearl builds the PO and
// emails its own PDF to salesorders@scruffs.com, so there is no portal step to fail. Carriage
// minimum £100 ex-VAT, state row id 11. 14:00–14:29 is a clear slot — nothing else runs in hour 14.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: CHADWICK]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.SCRUFFS_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      if (!(uk.hour === 14 && uk.minute < 30)) return; // 14:00–14:29 window
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'SCRUFFS' })
        .then((r) => { if (!r.skipped) console.log('[scruffs-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[scruffs-schedule] error:', e.message));
    } catch (e) { console.error('[scruffs-schedule] poller error:', e.message); }
  }, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: CHADWICK] — DELETE AFTER CUTOVER
  console.log('✅ Scruffs auto-purchase poller scheduled (weekdays 14:00 UK, £100 carriage minimum)');
} else { console.log('⏸️  Scruffs auto-purchase poller DISABLED (SCRUFFS_SCHEDULE_ENABLED=false)'); }
// Performance Brands auto-purchase poller — weekdays 14:30 UK. WooCommerce trade shop: Alt-Items
// resolves each SKU against the live variation grid, loads the basket and checks out on the
// b2b_credit_limit trade credit account. Free delivery @ £200 ex-VAT, state row id 12.
// 14:30–14:59 sits between Scruffs (14:00) and Portwest (15:00).
// Requires PERFORMANCE_BRANDS_USER / PERFORMANCE_BRANDS_PASS on the Alt-Items service.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: SCRUFFS]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.PERFORMANCE_BRANDS_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      if (!(uk.hour === 14 && uk.minute >= 30)) return; // 14:30–14:59 window
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'PERFORMANCE BRANDS' })
        .then((r) => { if (!r.skipped) console.log('[performance-brands-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[performance-brands-schedule] error:', e.message));
    } catch (e) { console.error('[performance-brands-schedule] poller error:', e.message); }
  }, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: SCRUFFS] — DELETE AFTER CUTOVER
  console.log('✅ Performance Brands auto-purchase poller scheduled (weekdays 14:30 UK, £200 free-delivery threshold)');
} else { console.log('⏸️  Performance Brands auto-purchase poller DISABLED (PERFORMANCE_BRANDS_SCHEDULE_ENABLED=false)'); }
// Mascot auto-purchase poller — weekdays 11:30 UK. Alt-Items fills the basket then runs Mascot's
// TWO-STAGE SAP commit (CreateOrder → ReleaseOrder). Free carriage @ £250 ex-VAT, state row id 13.
// 11:30–11:59 sits after Helly Hansen (11:00) and before Castle (12:00). HH is a portal run that can
// overrun its 30 minutes and hold the single `running` lock; that only costs Mascot a tick, because
// the poller retries every 5 minutes across its own window.
// A ReleaseOrder failure is reported with needsHuman + the SAP number and MUST NOT be re-run: the
// CreateOrder before it has already left a draft at Mascot that Brightpearl cannot see.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: PERFORMANCE BRANDS]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.MASCOT_SCHEDULE_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      if (!(uk.hour === 11 && uk.minute >= 30)) return; // 11:30–11:59 window
      purchasingSchedule.runSupplierScheduled({ pool, altItemsUrl: ALT_ITEMS_URL, supplier: 'MASCOT' })
        .then((r) => { if (!r.skipped) console.log('[mascot-schedule]', JSON.stringify(r).slice(0, 300)); })
        .catch((e) => console.error('[mascot-schedule] error:', e.message));
    } catch (e) { console.error('[mascot-schedule] poller error:', e.message); }
  }, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: PERFORMANCE BRANDS] — DELETE AFTER CUTOVER
  console.log('✅ Mascot auto-purchase poller scheduled (weekdays 11:30 UK, £250 threshold)');
} else { console.log('⏸️  Mascot auto-purchase poller DISABLED (MASCOT_SCHEDULE_ENABLED=false)'); }

// ── End-of-day RETRY SWEEP (weekdays 17:00–17:29 UK) ─────────────────────────
// Placing the order is the goal. A supplier whose run died BEFORE it ever reached the supplier
// bought nothing that day, and the fix often lands within the hour — but the day-claim plus each
// poller's own 30-minute window mean nothing tries again. HELLY HANSEN 2026-08-27: failed 11:03,
// fixed by 12:13, still bought nothing, because its window had closed and the day was claimed.
//
// 17:00 is safe by construction: the last supplier window is Uneek at 16:00, and deploy-window.mjs
// treats a window as busy until 15 minutes after it closes (16:45). Keep those two in step.
// Only pre-supplier failures are retried — see RETRY_SAFE_STEPS in purchasingSchedule.js.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: RETRY SWEEP]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
if (PURCHASING_POLLERS_HERE && process.env.RETRY_SWEEP_ENABLED !== 'false') {
  setInterval(() => {
    try {
      if (!pool) return;
      const uk = purchasingSchedule.ukNow();
      if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
      // 11:00-17:29, not just 17:00. A fix deployed at lunchtime used to wait until the evening
      // sweep before the order it unblocked could be placed — Sterling failed at "resolve" at 13:03
      // on 2026-09-07, was fixed by 13:15, and would still have sat unplaced for nearly four hours.
      // Retrying sooner is safe for the same reason retrying at all is: only pre-supplier steps are
      // eligible, so no attempt can reach the supplier twice, and the per-day attempt budget means
      // an early try that fails does not use up the day.
      if (!(uk.hour >= 11 && (uk.hour < 17 || uk.minute < 30))) return; // 11:00–17:29
      purchasingSchedule.retrySafeFailuresToday({ pool, altItemsUrl: ALT_ITEMS_URL, execute: true })
        .then((r) => { if ((r.suppliers || []).some((s) => s.retried)) console.log('[retry-sweep]', JSON.stringify(r).slice(0, 500)); })
        .catch((e) => console.error('[retry-sweep] error:', e.message));
    } catch (e) { console.error('[retry-sweep] poller error:', e.message); }
  }, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: RETRY SWEEP] — DELETE AFTER CUTOVER
  console.log('✅ End-of-day retry sweep scheduled (weekdays 17:00 UK — pre-supplier failures only)');
} else { console.log('⏸️  End-of-day retry sweep DISABLED (RETRY_SWEEP_ENABLED=false)'); }

// Catch the runs that never came back. Deliberately its OWN timer rather than a line inside the
// retry sweep above: that block is switched off by RETRY_SWEEP_ENABLED, and losing the detector for
// silent failures — silently, via an env var — is the exact shape of the bug this exists to catch.
// No 11:00 gate either, or Blaklader's 09:30 window would go unreported until lunchtime.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [POLLER: RETRY SWEEP]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
setInterval(() => {
  try {
    if (!PURCHASING_POLLERS_HERE) return;
    if (!pool) return;
    const uk = purchasingSchedule.ukNow();
    if (!purchasingSchedule.isUkWeekday(uk.weekday)) return;
    purchasingSchedule.sweepStuckClaims({ pool, execute: true })
      .then((r) => { if ((r.found || []).length) console.log('[stuck-claim]', JSON.stringify(r).slice(0, 400)); })
      .catch((e) => console.error('[stuck-claim] error:', e.message));
  } catch (e) { console.error('[stuck-claim] poller error:', e.message); }
}, 5 * 60 * 1000);
// ⚠ END PURCHASING [POLLER: RETRY SWEEP] — DELETE AFTER CUTOVER
console.log('✅ Stuck-claim sweep scheduled (weekdays, every 5 min — runs that claimed a day and never reported)');

// Read-only by default: what the sweep WOULD report. ?execute=1 actually logs the rows.
// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [ROUTES: 2 purchasing route(s)]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
app.get('/api/purchasing/stuck-claims', async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available' });
  try { res.json(await purchasingSchedule.sweepStuckClaims({ pool, execute: req.query.execute === '1' })); }
  catch (e) { res.status(500).json({ error: e.message }); }
});

// Manual trigger / dry run for the sweep. { execute: true } actually retries; default reports only.
app.post('/api/purchasing/retry-sweep', express.json(), async (req, res) => {
  if (!pool) return res.status(503).json({ error: 'DB not available (schedule state)' });
  try {
    const b = req.body || {};
    res.json(await purchasingSchedule.retrySafeFailuresToday({ pool, altItemsUrl: ALT_ITEMS_URL, execute: b.execute === true }));
  } catch (e) { res.status(400).json({ error: e.message }); }
});
// ⚠ END PURCHASING [ROUTES: 2 purchasing route(s)] — DELETE AFTER CUTOVER


async function sendOutOfStockEmail(supplier, lines, to) {
  const recipient = to || OOS_EMAIL_TO;
  const rows = lines.map((l) => `<tr>
    <td style="padding:6px;border:1px solid #ddd">${l.orderId}</td>
    <td style="padding:6px;border:1px solid #ddd">${l.ref || ''}</td>
    <td style="padding:6px;border:1px solid #ddd;font-family:monospace">${l.sku}</td>
    <td style="padding:6px;border:1px solid #ddd">${(l.name || '').slice(0, 60)}</td>
    <td style="padding:6px;border:1px solid #ddd;text-align:right">${l.qty}</td>
    <td style="padding:6px;border:1px solid #ddd;text-align:right">${l.avail != null ? l.avail : '?'}</td>
    <td style="padding:6px;border:1px solid #ddd;text-align:right;font-weight:bold;color:#cc0000">${l.short}</td>
    <td style="padding:6px;border:1px solid #ddd">${(l.stock && l.stock.deldate) || ''}</td>
  </tr>`).join('');
  const html = `<div style="font-family:Arial,sans-serif;max-width:900px;color:#333">
    <h2 style="color:#cc0000">${supplier} — ${lines.length} line${lines.length === 1 ? '' : 's'} short</h2>
    <p>These lines couldn't be fully ordered from the ${supplier} basket — the <strong>Short</strong> quantity needs a back-order or an alternative. (Any in-stock quantity was ordered.)</p>
    <table style="border-collapse:collapse;font-size:13px">
      <tr style="background:#f2f2f2">
        <th style="padding:6px;border:1px solid #ddd;text-align:left">Order</th>
        <th style="padding:6px;border:1px solid #ddd;text-align:left">Reference</th>
        <th style="padding:6px;border:1px solid #ddd;text-align:left">SKU</th>
        <th style="padding:6px;border:1px solid #ddd;text-align:left">Item</th>
        <th style="padding:6px;border:1px solid #ddd;text-align:right">Need</th>
        <th style="padding:6px;border:1px solid #ddd;text-align:right">Avail</th>
        <th style="padding:6px;border:1px solid #ddd;text-align:right">Short</th>
        <th style="padding:6px;border:1px solid #ddd;text-align:left">Restock</th>
      </tr>${rows}</table>
    <p style="font-size:11px;color:#888;margin-top:16px">Automated by the purchasing flow • live stock from the supplier portal.</p>
  </div>`;
  const smtpHost = process.env.SMTP_SERVER || 'mail-eu.smtp2go.com';
  const ports = [...new Set([parseInt(process.env.SMTP_PORT || '2525', 10), 2525, 587, 8025])];
  let lastErr;
  for (const port of ports) {
    try {
      const t = nodemailer.createTransport({ host: smtpHost, port, secure: false, auth: { user: process.env.SMTP_USERNAME || 'tuffshop.co.uk', pass: process.env.SMTP_PASS }, connectionTimeout: 15000, greetingTimeout: 15000, socketTimeout: 20000 });
      await t.sendMail({ from: `"Tuffshop Purchasing" <${OOS_EMAIL_TO}>`, to: recipient, subject: `${supplier} order — ${lines.length} line(s) short`, html });
      return true;
    } catch (e) { lastErr = e; }
  }
  throw lastErr;
}

// ── Email-based suppliers: the "place" step is emailing the PO to the supplier's
// order address (they process it their end). GATED — nothing sends unless
// PURCHASING_PO_EMAIL_ENABLED=true (or req.sendPoEmail:true); otherwise preview.
const TUFF_PO_DELIVERY = {
  company: process.env.PURCHASING_DEL_COMPANY || 'Tuff Workwear Ltd',
  address: process.env.PURCHASING_DEL_ADDRESS || '144-146 Aberford Road, Woodlesford, Leeds, LS26 8LG',
  contact: process.env.PURCHASING_CONTACT_NAME || 'Matt',
  phone: process.env.PURCHASING_CONTACT_PHONE || '0113 288 7713',
  from: process.env.PURCHASING_FROM_EMAIL || 'purchasing@tuffshop.co.uk',
};
// Suppliers ordered by email (from the supplier order-methods list). Their order
// email is read from env PO_EMAIL_<SUPPLIER> (e.g. PO_EMAIL_UNEEK); populate as
// the addresses come in. No email = preview only (can't send).
const EMAIL_SUPPLIERS = new Set(['UNEEK', 'DELTA PLUS', 'BUCKBOOTZ', 'BUCKLER', 'BURLINGTON', 'CENTURION', 'PANTHER', 'ALSICO', 'TRANEMO', 'V12', 'ZECO', 'AS APPAREL', 'BLUE MAX BANNER', 'COFRA', 'DISLEY', 'ELKA', 'FUTURE GARMENTS', 'GAAARD', 'POLYCO', 'ROWLINSON', 'SHOES FOR CREWS', 'GLOBAL SAFETY', 'CLEAN BOOT', 'OCTOGRIP', 'PERFORMANCE BRANDS', 'PULSAR', 'U-POWER']);
// Recipient resolution order (see the purchasing flow): req.emailTo → the supplier's
// PRIMARY email on its Brightpearl contact (supplierEmailOf — covers ~20 of these) →
// PO_EMAIL_<SUPPLIER> env → this fallback map (order emails we know but that aren't on
// a BP contact). Keep known addresses here so they work without env vars.
const PO_EMAIL_FALLBACK = {
  UPOWER: 'sales.uk@u-power.it',
  // PULSAR / BLUEMAXBANNER / FUTUREGARMENTS / GLOBALSAFETY — no BP contact + address unknown; add when confirmed.
};
const supplierOrderEmail = (supplier) => {
  const k = String(supplier || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
  return process.env['PO_EMAIL_' + k] || PO_EMAIL_FALLBACK[k] || null;
};

function poEmailHtml(supplier, poId, lines) {
  const rows = lines.map((l) => `<tr>
    <td style="padding:6px;border:1px solid #ddd;font-family:monospace">${l.sku || ''}</td>
    <td style="padding:6px;border:1px solid #ddd">${(l.name || '').slice(0, 70)}</td>
    <td style="padding:6px;border:1px solid #ddd">${[l.colour, l.size].filter(Boolean).join(' / ')}</td>
    <td style="padding:6px;border:1px solid #ddd;text-align:right;font-weight:bold">${l.qty}</td>
  </tr>`).join('');
  const units = lines.reduce((a, l) => a + (Number(l.qty) || 0), 0);
  return `<div style="font-family:Arial,sans-serif;max-width:820px;color:#333">
    <h2 style="color:#0073e6;border-bottom:2px solid #0073e6;padding-bottom:8px">Purchase Order — PO#${poId}</h2>
    <p><strong>To:</strong> ${supplier}<br><strong>Our reference:</strong> PO#${poId}</p>
    <p><strong>Deliver to:</strong><br>${TUFF_PO_DELIVERY.company}<br>${TUFF_PO_DELIVERY.address}</p>
    <table style="border-collapse:collapse;font-size:13px;margin:10px 0">
      <tr style="background:#f2f2f2"><th style="padding:6px;border:1px solid #ddd;text-align:left">SKU</th><th style="padding:6px;border:1px solid #ddd;text-align:left">Item</th><th style="padding:6px;border:1px solid #ddd;text-align:left">Colour / Size</th><th style="padding:6px;border:1px solid #ddd;text-align:right">Qty</th></tr>
      ${rows}
      <tr style="background:#d9ebd3;font-weight:bold"><td colspan="3" style="padding:6px;border:1px solid #ddd">TOTAL UNITS</td><td style="padding:6px;border:1px solid #ddd;text-align:right">${units}</td></tr>
    </table>
    <p>Please confirm receipt and quote <strong>PO#${poId}</strong> on your order acknowledgement.</p>
    <p style="font-size:12px;color:#555">${TUFF_PO_DELIVERY.contact} &middot; ${TUFF_PO_DELIVERY.phone} &middot; ${TUFF_PO_DELIVERY.from}</p>
  </div>`;
}

async function sendPurchaseOrderEmail(supplier, poId, lines, { to, send } = {}) {
  const recipient = to || supplierOrderEmail(supplier);
  const subject = `Purchase Order PO#${poId} — ${TUFF_PO_DELIVERY.company}`;
  const html = poEmailHtml(supplier, poId, lines);
  if (!send || !recipient) return { sent: false, to: recipient, subject, reason: !recipient ? 'no supplier order email configured (set PO_EMAIL_' + String(supplier).toUpperCase().replace(/[^A-Z0-9]/g, '') + ')' : 'send disabled — preview only', units: lines.reduce((a, l) => a + (Number(l.qty) || 0), 0) };
  const smtpHost = process.env.SMTP_SERVER || 'mail-eu.smtp2go.com';
  const ports = [...new Set([parseInt(process.env.SMTP_PORT || '2525', 10), 2525, 587, 8025])];
  let lastErr;
  for (const port of ports) {
    try {
      const t = nodemailer.createTransport({ host: smtpHost, port, secure: false, auth: { user: process.env.SMTP_USERNAME || 'tuffshop.co.uk', pass: process.env.SMTP_PASS }, connectionTimeout: 15000, greetingTimeout: 15000, socketTimeout: 20000 });
      await t.sendMail({ from: `"Tuffshop Purchasing" <${TUFF_PO_DELIVERY.from}>`, to: recipient, subject, html });
      return { sent: true, to: recipient, subject };
    } catch (e) { lastErr = e; }
  }
  throw lastErr;
}

// Remove one LINE from an order via the legacy form re-submit — the only mechanism that
// works, since the API refuses row deletion on a paid order (ORDC-053) and the web UI's
// own delete is DOM-only, persisted by re-saving the whole form. Defaults to the SANDBOX
// and to a DRY RUN: check fieldsAfter, dropping, and especially arraysNotTreatedAsPerLine
// (must be empty) before ever passing execute=1.
// ?orderId=&rowId=&client=tuffbsitc[&execute=1]
app.get('/api/debug/bp-row-delete', async (req, res) => {
  try {
    const { deleteOrderRow } = await import('./bpOrderRow.js');
    const orderId = req.query.orderId;
    const rowId = String(req.query.rowId || '');
    if (!orderId || !rowId) return res.status(400).json({ error: 'orderId and rowId required' });
    res.json(await deleteOrderRow(orderId, rowId, {
      client: (req.query.client || 'tuffbsitc').toString(),
      dryRun: req.query.execute !== '1',
    }));
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ---- eBay customer mobile numbers -------------------------------------------------
// eBay puts the buyer's number in the contact's Telephone (PRI) and leaves Mobile (MOB)
// empty, so anything that texts them silently reaches nobody. Values are free text too:
// "44 7892 872364", "Angela 07587036566", "+44 (0)7123 456789".
//
// ukMobileNumber() returns a clean 07xxxxxxxxx or null. Letters and "/,;&|" start a new
// candidate; spaces and hyphens do NOT, because they occur inside single numbers. A
// landline or a non-UK number returns null and is never written — filling Mobile with a
// landline makes a record LOOK fixed while SMS still fails, which is worse than empty.
function ukMobileNumber(raw) {
  if (raw == null) return null;
  for (const seg of String(raw).split(/[A-Za-z]+|[/,;&|]+/)) {
    let d = seg.replace(/[^\d+]/g, '').replace(/^\+/, '');
    if (!d) continue;
    if (d.startsWith('00')) d = d.slice(2);
    if (d.startsWith('44')) {
      d = d.slice(2);
      if (d.startsWith('0')) d = d.slice(1); // "+44 (0)7123..." leaves a trunk 0 behind
      d = '0' + d;
    } else if (d[0] === '7' && d.length === 10) {
      d = '0' + d;
    }
    if (/^07\d{9}$/.test(d)) return d;
  }
  return null;
}

// Set the ORDER's Mobile fields through the legacy editor instead of the REST API.
// The API refuses: PATCH /order-service/order/{id} returns CMNC-043 "path
// /parties/customer/mobileTelephone not supported", and there is no order-party
// sub-resource. But order HEADER fields do save via pageLock -> order:validateOrder ->
// release (that is how supplier PO numbers are stamped), and header fields are handled
// separately from rows — so this is worth a shot where the row work was not.
// ?orderId=&mobile=07...[&parties=customer,billing,delivery][&execute=1]
app.get('/api/debug/order-mobile-form', async (req, res) => {
  const orderId = parseInt(req.query.orderId, 10);
  if (!orderId) return res.status(400).json({ error: 'orderId required' });
  const want = String(req.query.parties || 'customer,billing,delivery').split(',').map((s) => s.trim()).filter(Boolean);
  try {
    const get = async () => (await bpLive('GET', `/order-service/order/${orderId}`))[0];
    const before = await get();
    const parties = before.parties || {};
    // explicit ?mobile= wins, else derive each party's own telephone
    const explicit = req.query.mobile ? ukMobileNumber(req.query.mobile) : null;
    if (req.query.mobile && !explicit) return res.status(400).json({ error: `"${req.query.mobile}" is not a UK mobile` });
    const fields = {};
    const plan = [];
    for (const p of want) {
      const party = parties[p];
      if (!party) continue;
      const m = explicit || ukMobileNumber(party.mobileTelephone) || ukMobileNumber(party.telephone);
      if (!m) { plan.push({ party: p, skip: 'no UK mobile available' }); continue; }
      if (m === party.mobileTelephone) { plan.push({ party: p, skip: 'already set' }); continue; }
      fields[`${p}_mobile`] = m;               // customer_mobile / billing_mobile / delivery_mobile
      plan.push({ party: p, set: m, field: `${p}_mobile` });
    }
    const shape = (o) => want.reduce((a, p) => { const x = (o.parties || {})[p]; if (x) a[p] = { telephone: x.telephone, mobileTelephone: x.mobileTelephone }; return a; }, {});
    if (!Object.keys(fields).length) return res.json({ dryRun: true, orderId, plan, reason: 'nothing to write', before: shape(before) });
    if (req.query.execute !== '1') return res.json({ dryRun: true, orderId, plan, fields, before: shape(before) });

    const saved = await bpLockedValidateOrder(orderId, fields);
    const after = await get();
    res.json({ orderId, plan, fields, saved,
      before: shape(before), after: shape(after),
      changed: JSON.stringify(shape(before)) !== JSON.stringify(shape(after)) });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// Fill the ORDER's Mobile fields. The order carries its own copy of the phone numbers,
// taken at import and independent of the contact record — so fixing the contact does NOT
// populate these, which is the mistake this endpoint exists to correct. eBay fills
// telephone on all three parties and leaves every mobile empty.
// Dry by default.  ?orderId=&execute=1[&parties=customer,billing,delivery]
app.get('/api/debug/order-mobile', async (req, res) => {
  const orderId = parseInt(req.query.orderId, 10);
  if (!orderId) return res.status(400).json({ error: 'orderId required' });
  const want = String(req.query.parties || 'customer,billing,delivery').split(',').map((s) => s.trim()).filter(Boolean);
  try {
    const get = async () => (await bpLive('GET', `/order-service/order/${orderId}`))[0];
    const before = await get();
    const parties = before.parties || {};
    const plan = [];
    for (const p of want) {
      const party = parties[p];
      if (!party) continue;
      if (ukMobileNumber(party.mobileTelephone)) { plan.push({ party: p, skip: 'already a valid mobile', current: party.mobileTelephone }); continue; }
      const m = ukMobileNumber(party.mobileTelephone) || ukMobileNumber(party.telephone);
      if (!m) { plan.push({ party: p, skip: 'no UK mobile on this party — left as is', telephone: party.telephone || '' }); continue; }
      plan.push({ party: p, from: party.telephone, set: m });
    }
    const toWrite = plan.filter((x) => x.set);
    const summary = { orderId, status: (before.orderStatus || {}).name, plan };
    if (!toWrite.length) return res.json({ dryRun: true, ...summary, reason: 'nothing to write' });
    if (req.query.execute !== '1') return res.json({ dryRun: true, ...summary });

    const results = [];
    for (const w of toWrite) {
      try {
        await bpLive('PATCH', `/order-service/order/${orderId}`,
          [{ op: 'add', path: `/parties/${w.party}/mobileTelephone`, value: w.set }]);
        results.push({ party: w.party, ok: true });
      } catch (e) { results.push({ party: w.party, ok: false, error: String(e.message || e).slice(0, 250) }); }
    }
    const after = await get();
    const shape = (o) => want.reduce((a, p) => { const x = (o.parties || {})[p]; if (x) a[p] = { telephone: x.telephone, mobileTelephone: x.mobileTelephone }; return a; }, {});
    res.json({ ...summary, results, before: shape(before), after: shape(after) });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// Normalise one contact's Mobile. Dry by default.
// ?contactId=&execute=1[&client=tuffbsitc]
app.get('/api/debug/contact-mobile', async (req, res) => {
  const contactId = parseInt(req.query.contactId, 10);
  if (!contactId) return res.status(400).json({ error: 'contactId required' });
  // sandbox when a client is given, so the create-path can be proved without writing to a
  // real customer's record
  const sandbox = !!req.query.client;
  const call = (m, p, b) => (sandbox ? purchasingAuto.bpApi(m, p, b) : bpLive(m, p, b));
  try {
    const get = async () => (await call('GET', `/contact-service/contact/${contactId}`))[0];
    const before = await get();
    const tel = (before.communication && before.communication.telephones) || {};
    // Preference: an existing Mobile, then Telephone, then Secondary.
    const sources = [['MOB', tel.MOB], ['PRI', tel.PRI], ['SEC', tel.SEC]];
    let picked = null;
    for (const [k, v] of sources) { const m = ukMobileNumber(v); if (m) { picked = { from: k, raw: v, mobile: m }; break; } }
    const summary = {
      contactId, name: `${before.firstName || ''} ${before.lastName || ''}`.trim(),
      telephonesBefore: tel, picked,
      wouldChange: picked ? picked.mobile !== tel.MOB : false,
      note: picked ? undefined : 'no UK mobile found in any field — nothing written (landline/non-UK/blank)',
    };
    if (!picked || !summary.wouldChange) return res.json({ dryRun: true, ...summary, reason: picked ? 'already correct' : 'nothing to write' });
    if (req.query.execute !== '1') return res.json({ dryRun: true, ...summary });

    // JSON-Patch so only this one field moves — a full PUT on a contact risks clearing
    // whatever isn't resent, the same trap as the product identity write.
    // op:'add' NOT 'replace': the whole point is contacts that have no MOB key at all
    // (eBay puts the number in PRI), and replace on a missing path fails. add upserts.
    let patchErr = null;
    try {
      await call('PATCH', `/contact-service/contact/${contactId}`,
        [{ op: 'add', path: '/communication/telephones/MOB', value: picked.mobile }]);
    } catch (e) { patchErr = String(e.message || e).slice(0, 300); }
    const after = await get();
    res.json({ ...summary, patchErr,
      telephonesAfter: (after.communication && after.communication.telephones) || {},
      ok: !patchErr && ((after.communication || {}).telephones || {}).MOB === picked.mobile });
  } catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// TEMP debug: fetch a Brightpearl legacy web page as the uploader account, on a
// chosen client (default sandbox), to discover the order-reference edit endpoint.
// ?path=/patt-op.php?oID=123 &client=tuffbsitc &find=<regex>
app.get('/api/debug/bp-web', async (req, res) => {
  try {
    if (req.query.env) return res.json({ DEC_USER: !!process.env.DEC_USER, DEC_PASS: !!process.env.DEC_PASS, BP_WEB_TEST_EMAIL: !!process.env.BP_WEB_TEST_EMAIL, BP_WEB_EMAIL: !!process.env.BP_WEB_EMAIL, BP_WEB_TEST_CLIENT: process.env.BP_WEB_TEST_CLIENT || '(default tuffbsitc)' });
    if (req.query.logintrace) {
      const client = (req.query.client || 'tuffbsitc').toString();
      bpWebInvalidate(client);
      const trace = [];
      try { await bpWebLogin(client, trace); return res.json({ ok: true, trace }); }
      catch (e) { return res.json({ ok: false, error: e.message, trace }); }
    }
    const client = (req.query.client || 'tuffbsitc').toString();
    const path = (req.query.path || '/').toString();
    const url = path.startsWith('http') ? path : `${BP_WEB_HOST}${path}`;
    const r = await bpWebFetch(url, { client });
    const html = r.html || '';
    if (req.query.find) {
      const rx = new RegExp(req.query.find.toString(), 'gi'); const hits = []; let m, n = 0;
      while ((m = rx.exec(html)) && n < 10) { hits.push(html.slice(Math.max(0, m.index - 100), m.index + 260).replace(/\s+/g, ' ')); n++; if (m.index === rx.lastIndex) rx.lastIndex++; }
      return res.json({ status: r.status, finalUrl: r.finalUrl, hits });
    }
    res.json({ status: r.status, finalUrl: r.finalUrl, len: html.length, forms: [...html.matchAll(/<form[^>]*>/gi)].map((x) => x[0].replace(/\s+/g, ' ')).slice(0, 10), refInputs: [...html.matchAll(/<(?:input|textarea)[^>]*(?:ref|reference)[^>]*>/gi)].map((x) => x[0].replace(/\s+/g, ' ')).slice(0, 10) });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// TEMP debug: set an order's Reference box via the legacy web UI (live account).
// POST { orderId, reference, client? }.
app.post('/api/debug/bp-setref', async (req, res) => {
  try {
    const { orderId, reference, client, op, data, fields } = req.body || {};
    if (!orderId) return res.status(400).json({ error: 'orderId required' });
    const opts = client ? { client } : {};
    const r = fields ? await bpLockedValidateOrder(orderId, fields, opts)
                     : op ? await bpOrderAjaxPost(orderId, op, data || {}, opts)
                     : await bpUpdateOrderReference(orderId, String(reference), opts);
    res.json(r);
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ⚠ PURCHASING — MOVED TO PURCHASING-AUTOMATION — DELETE AFTER CUTOVER [ROUTES: 1 purchasing route(s)]
// See PURCHASING-MIGRATION.md. Pollers go in the SAME commit that sets MASTER_ENABLED=true there,
// or both services claim the same day and the order is placed twice (19 Aug 2026, £539.85).
app.post('/api/purchasing/prepare-supplier-order', async (req, res) => {
  if (!requirePurchasing(res)) return;
  try {
    const { supplier, orderIds, dryRun, simulateOosSkus, simulateStock, createPo } = req.body || {};
    const simOos = new Set((simulateOosSkus || []).map((x) => String(x))); // test hook: force these SKUs OOS
    const simStock = simulateStock || {}; // test hook (sandbox): force avail for these SKUs {sku: avail}
    const ids = parseOrderIds(orderIds);
    const plan = await purchasingAuto.preview(supplier, ids);
    const lines = [];
    for (const o of plan.orders) for (const l of o.lines) lines.push({ orderId: o.orderId, ref: o.ref, sku: l.sku, name: l.name, qty: l.qty, size: l.size, colour: l.colour, productId: l.productId, cost: l.cost });
    // "<name> <colour> <size>" for a line (skips blanks).
    const itemLabel = (l) => [l.name, l.colour, l.size].filter(Boolean).join(' ');

    // LIVE portal EXACT stock per line (?live=1), cached by sku+size. Then a
    // quantity-aware split: order min(need, available) now, back-order the rest.
    // Email-based suppliers have no live-stock feed — don't split; order everything
    // on one PO and email it (they fulfil / back-order their end).
    const isEmailSupplier = EMAIL_SUPPLIERS.has(String(supplier).toUpperCase());
    const stockCache = {};
    for (const l of lines) {
      if (isEmailSupplier) { l.stock = { avail: l.qty, emailSupplier: true }; }
      else if (simOos.has(String(l.sku))) { l.stock = { avail: 0, simulated: true }; }
      else if (String(l.sku) in simStock) { l.stock = { avail: Number(simStock[String(l.sku)]), simulated: true }; }
      else {
        const key = `${l.sku}|${l.size || ''}`;
        if (!(key in stockCache)) {
          try { const r = await fetch(`${ALT_ITEMS_URL}/api/supplier-stock?live=1&supplier=${encodeURIComponent(supplier)}&sku=${encodeURIComponent(l.sku)}&sizeLabel=${encodeURIComponent(l.size || '')}&name=${encodeURIComponent(l.name || '')}&colour=${encodeURIComponent(l.colour || '')}`); stockCache[key] = await r.json(); }
          catch (e) { stockCache[key] = { found: false, reason: e.message }; }
        }
        l.stock = stockCache[key];
      }
      l.avail = (l.stock && typeof l.stock.avail === 'number') ? l.stock.avail : 0; // unresolved → 0 orderable (conservative)
      l.order = Math.min(l.qty, l.avail);
      l.short = l.qty - l.order;
    }
    const inStock = lines.filter((l) => l.order > 0);   // has something in stock
    const outOfStock = lines.filter((l) => l.short > 0); // has a shortfall (flagged on note + email)

    // Order EVERYTHING regardless of stock (full qty) — the short lines still get
    // flagged (note on the order + email) so a human decides later (keep on
    // order / cancel / swap).
    const agg = {};
    for (const l of lines) { if (!agg[l.sku]) agg[l.sku] = { qty: 0, name: l.name, colour: l.colour, size: l.size }; agg[l.sku].qty += l.qty; }
    // name/colour/size carried through for suppliers whose basket resolves by product
    // attributes (Mascot=name; Prestige=name+colour+size); ignored by the SKU-keyed ones.
    const importLines = Object.entries(agg).map(([stockCode, v]) => ({ stockCode, qty: v.qty, name: v.name, colour: v.colour, size: v.size }));

    // Resolve the email recipient for each short order (Magento -> sales, else
    // the creator). Computed always so a dry-run shows the routing.
    const salesEmail = process.env.PURCHASING_SALES_EMAIL || 'sales@tuffshop.co.uk';
    const shortByOrder = {};
    for (const l of outOfStock) (shortByOrder[l.orderId] = shortByOrder[l.orderId] || []).push(l);
    const routing = [];
    for (const oid of Object.keys(shortByOrder)) {
      const order = plan.orders.find((o) => String(o.orderId) === String(oid)) || {};
      routing.push({ orderId: Number(oid), resolvedTo: await purchasingAuto.orderRecipient(order, salesEmail) });
    }

    let basket = null, emailed = false, po = null, backorderPo = null, notesAdded = 0, poEmail = null, ralawiseOrder = null, pencarrieOrder = null;
    if (!dryRun) {
      if (createPo) {
        // Split the demand: main Pending PO = in-stock qty; a separate "On Back
        // Order" PO (child of the main) = the shortfall qty. Create both first so
        // the notes can cross-reference each other's PO#.
        const supContact = (purchasingAuto.SUPPLIERS[String(supplier).toUpperCase()] || {}).contactId;
        const mainItems = lines.filter((l) => l.order > 0).map((l) => ({ productId: l.productId, qty: l.order, cost: l.cost }));
        const boItems = lines.filter((l) => l.short > 0).map((l) => ({ productId: l.productId, qty: l.short, cost: l.cost }));
        const mainSrc = lines.filter((l) => l.order > 0).sort((a, b) => a.orderId - b.orderId);
        const shortSrc = outOfStock.slice().sort((a, b) => a.orderId - b.orderId);

        po = await purchasingAuto.createSupplierPO(supplier, mainItems, { reference: `Auto-PO ${plan.supplier}` });
        if (boItems.length) backorderPo = await purchasingAuto.createSupplierPO(supplier, boItems, { reference: `Auto-PO ${plan.supplier} BACK ORDER`, status: purchasingAuto.PO_BACKORDER_STATUS, parentOrderId: po && po.poId ? po.poId : undefined });

        // main PO note — items grouped by order, plus any split-to-back-order lines
        if (po && po.poId) {
          let note = 'This purchase order was created using the following sales orders:\n'
            + mainSrc.map((l) => `${l.order} of ${itemLabel(l)} from order SO#${l.orderId}`).join('\n');
          if (backorderPo && backorderPo.poId) note += '\n\n' + shortSrc.map((l) => `${itemLabel(l)} split to back order to PO#${backorderPo.poId}`).join('\n');
          try { await purchasingAuto.addOrderNote(po.poId, note, supContact); } catch (e) { console.error('[purchasing] main note', e.message); }
        }
        // back-order PO note — split from the main PO, items grouped by order
        if (backorderPo && backorderPo.poId) {
          const note = `This back order was split from PO#${po && po.poId ? po.poId : '?'}, using the following sales orders:\n`
            + shortSrc.map((l) => `${l.short} of ${itemLabel(l)} from order SO#${l.orderId}`).join('\n');
          try { await purchasingAuto.addOrderNote(backorderPo.poId, note, supContact); } catch (e) { console.error('[purchasing] bo note', e.message); }
        }

        const stampId = (po && po.poId) || (backorderPo && backorderPo.poId);
        if (stampId) for (const o of plan.orders) { try { await purchasingAuto.stampPoField(supplier, o.orderId, stampId); } catch (e) { console.error('[purchasing] stamp failed', o.orderId, e.message); } }
      }
      // Basket import is GATED (default off) — we know it works; don't keep
      // touching the live Snickers basket during testing (avoid accidental order).
      // It is also SUPPLIER-SPECIFIC: only the Snickers/Hultafors basket is built,
      // so never push another supplier's lines into it.
      const basketEnabled = process.env.PURCHASING_BASKET_ENABLED === 'true' || req.body.importBasket === true;
      const BASKET_SUPPLIERS = new Set(['SNICKERS', 'PORTWEST', 'BLAKLADER', 'MASCOT', 'PRESTIGE', 'BTC', 'CASTLE', 'FRISTADS', 'LEO', 'BEHRENS', 'STEEL BLUE', 'STEELBLUE', 'CHADWICK', 'CHADWICK TEXTILES', 'ROCK FALL', 'ROCKFALL', 'ENGEL', 'ULTIMATE INDUSTRIAL', 'ULTIMATE', 'PUMA', 'SAFETY JOGGER', 'SAFETYJOGGER', 'BEESWIFT', 'ALEXANDRA', 'COTTON RIDGE', 'COTTONRIDGE', 'ORBIT', 'ORBIT INTERNATIONAL']); // suppliers with a built basket flow (Beeswift needs BEESWIFT_TOKEN on Alt-Items)
      const basketSupplier = BASKET_SUPPLIERS.has(String(supplier).toUpperCase());
      if (importLines.length && basketEnabled && basketSupplier) {
        const r = await fetch(`${ALT_ITEMS_URL}/api/basket-import`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ supplier: String(supplier).toUpperCase(), lines: importLines }) });
        basket = await r.json();
      } else if (importLines.length && basketEnabled && !basketSupplier) {
        basket = { skipped: true, reason: `basket automation not built for ${plan.supplier}` };
      }
      // Email-based suppliers: the "place" step = email the PO to their order
      // address. GATED — sends only if PURCHASING_PO_EMAIL_ENABLED=true or
      // req.sendPoEmail:true; otherwise returns a preview and sends nothing.
      if (po && po.poId && (req.body.emailPo === true || EMAIL_SUPPLIERS.has(String(supplier).toUpperCase()))) {
        const sendPo = process.env.PURCHASING_PO_EMAIL_ENABLED === 'true' || req.body.sendPoEmail === true;
        const emailLines = lines.map((l) => ({ sku: l.sku, name: l.name, qty: l.qty, colour: l.colour, size: l.size }));
        // Recipient = the order email ON the PO (supplier party snapshot) — the
        // authoritative address; then req.emailTo / the supplier's BP contact / env.
        let recipient = req.body.emailTo || (await purchasingAuto.poSupplierEmail(po.poId)) || (await purchasingAuto.supplierEmailOf(supplier)) || supplierOrderEmail(supplier);
        try { poEmail = await sendPurchaseOrderEmail(plan.supplier, po.poId, emailLines, { to: recipient, send: sendPo }); }
        catch (e) { poEmail = { sent: false, error: e.message }; console.error('[purchasing] po email failed', e.message); }
      }
      // Ralawise: the "place" step is a direct API order (POST /v1/order). GATED —
      // it does NOT call Ralawise unless PURCHASING_RALAWISE_ORDER_ENABLED=true (or
      // req.placeRalawise:true). Even then it uses orderReference=APITEST (not
      // dispatched) unless req.ralawiseLive:true AND RALAWISE_ORDER_LIVE=true. Our PO
      // number rides on orderReference; the returned order number feeds refStamped.
      if (po && po.poId && String(supplier).toUpperCase() === 'RALAWISE') {
        const placeEnabled = process.env.PURCHASING_RALAWISE_ORDER_ENABLED === 'true' || req.body.placeRalawise === true;
        if (placeEnabled) {
          const ralLines = lines.map((l) => ({ sku: l.sku, quantity: l.qty, orderLineRef: `SO${l.orderId}` }));
          try {
            const rr = await fetch(`${ALT_ITEMS_URL}/api/ralawise-order`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ lines: ralLines, reference: String(po.poId), test: req.body.ralawiseLive !== true, notes: `Tuff PO ${po.poId}` }) });
            ralawiseOrder = await rr.json();
          } catch (e) { ralawiseOrder = { ok: false, error: e.message }; console.error('[purchasing] ralawise order', e.message); }
        } else {
          ralawiseOrder = { skipped: true, reason: 'placement gated off — no API call' };
        }
      }
      // PenCarrie: direct-order API (pcautoorder) — no web basket. GATED. Does NOT
      // call PenCarrie unless PURCHASING_PENCARRIE_ORDER_ENABLED=true or
      // req.placePencarrie=true. Even then parkorder=1 (order left PARKED/editable —
      // NOT sent for picking; the "basket" equivalent) and the SANDBOX gateway
      // unless req.pencarrieLive=true. assumebo=1 → PenCarrie back-orders shortfalls.
      if (po && po.poId && String(supplier).toUpperCase() === 'PENCARRIE') {
        const placeEnabled = process.env.PURCHASING_PENCARRIE_ORDER_ENABLED === 'true' || req.body.placePencarrie === true;
        if (placeEnabled) {
          const pcLines = importLines.map((l) => ({ sku: l.stockCode, qty: l.qty, ref: `PO${po.poId}` }));
          try {
            const pr = await fetch(`${ALT_ITEMS_URL}/api/pencarrie-order`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ lines: pcLines, reference: `TW${po.poId}`, parkorder: 1, assumebo: 1, sandbox: req.body.pencarrieLive !== true }) });
            pencarrieOrder = await pr.json();
          } catch (e) { pencarrieOrder = { ok: false, error: e.message }; console.error('[purchasing] pencarrie order', e.message); }
        } else {
          pencarrieOrder = { skipped: true, reason: 'placement gated off — no API call' };
        }
      }
      // Shortfall notes/emails only make sense once a back-order PO exists to
      // reference — otherwise (e.g. a basket-only run) we'd stamp "PO#?" notes and
      // re-stamp them on every re-run (the order isn't PO-tagged yet, so it keeps
      // being re-picked). Tie them to the actual split.
      if (outOfStock.length && backorderPo && backorderPo.poId) {
        const supContact = (purchasingAuto.SUPPLIERS[String(supplier).toUpperCase()] || {}).contactId;
        // 1. note on each affected order: item, stock situation, next delivery date
        for (const oid of Object.keys(shortByOrder)) {
          const noteText = shortByOrder[oid].map((l) => `${l.short} of ${itemLabel(l)} split to back order PO#${backorderPo && backorderPo.poId ? backorderPo.poId : '?'}${l.stock && l.stock.deldate ? `. Next delivery ${l.stock.deldate}` : ''}`).join('\n');
          try { await purchasingAuto.addOrderNote(Number(oid), noteText, supContact); notesAdded++; } catch (e) { console.error('[purchasing] note failed', oid, e.message); }
        }
        // 2. email, grouped by recipient. GATED OFF by default so testing never
        //    sends to real people — only sends when PURCHASING_EMAIL_ENABLED=true
        //    (production) or the request explicitly sets sendEmail:true. `emailTo`
        //    overrides the routing (safe testing to one address).
        const emailEnabled = process.env.PURCHASING_EMAIL_ENABLED === 'true' || req.body.sendEmail === true;
        if (emailEnabled) {
          const byRecipient = {};
          for (const r of routing) { const to = req.body.emailTo || r.resolvedTo; (byRecipient[to] = byRecipient[to] || []).push(...shortByOrder[r.orderId]); }
          for (const to of Object.keys(byRecipient)) {
            try { await sendOutOfStockEmail(supplier, byRecipient[to], to); emailed = true; } catch (e) { console.error('[purchasing] oos email failed', to, e.message); }
          }
        }
      }
    }

    // Optionally finalize the contributing orders (flip status -> Ordered Stock,
    // strip tag, add "ordered via PO" note). Currently all-or-nothing (not yet
    // shortfall-aware). Requires the PO to have been created.
    let finalized = null;
    if (!dryRun && req.body.finalize && po && po.created) {
      // Per-order "ordered via" note listing the actual items ordered on the PO.
      const orderedByOrder = {};
      for (const l of lines) if (l.order > 0) (orderedByOrder[l.orderId] = orderedByOrder[l.orderId] || []).push(l);
      const finalizeNotes = {};
      for (const o of plan.orders) {
        const ol = orderedByOrder[o.orderId];
        if (ol && ol.length) finalizeNotes[o.orderId] = 'Ordered via PO#' + po.poId + ':\n' + ol.map((l) => `${l.order} of ${itemLabel(l)}`).join('\n');
      }
      finalized = await purchasingAuto.finalizePO(supplier, { poId: po.poId, orderIds: plan.orders.map((o) => o.orderId), notes: finalizeNotes });
    }

    // Two-way reference linkage (ALL suppliers): write the supplier's order number
    // into the BP PO's Reference box (searchable) via the legacy web session — the
    // counterpart to our PO number going onto the supplier's order at placement.
    // The number comes from the supplier's order placement (Ralawise API today;
    // basket-supplier checkout when built) or req.body.supplierOrderRef for testing.
    // Public API can't set the reference post-create, hence the web session; the
    // client follows the purchasing BP account (sandbox=DEC login; live=uploader).
    let refStamped = null;
    const supplierOrderRef = req.body.supplierOrderRef || (ralawiseOrder && ralawiseOrder.orderNumber) || (basket && basket.orderNumber) || null;
    if (!dryRun && po && po.poId && supplierOrderRef) {
      const refClient = process.env.BP_TEST_ACCOUNT || 'tuffbsitc';
      try {
        const rr = await bpUpdateOrderReference(po.poId, String(supplierOrderRef), { client: refClient });
        refStamped = { ok: !!rr.ok, reference: String(supplierOrderRef), poId: po.poId };
      } catch (e) { refStamped = { ok: false, error: e.message }; console.error('[purchasing] ref stamp failed', e.message); }
    }

    res.json({
      supplier: plan.supplier, dryRun: !!dryRun,
      totalLines: lines.length,
      basketUnits: lines.reduce((a, l) => a + l.qty, 0),   // all ordered to basket
      inStockUnits: lines.reduce((a, l) => a + l.order, 0), // of which in stock
      shortLines: outOfStock.length, shortUnits: lines.reduce((a, l) => a + l.short, 0),
      importedSkus: importLines.length,
      po: po && po.poId ? { poId: po.poId } : null,
      backorderPo: backorderPo && backorderPo.poId ? { poId: backorderPo.poId, status: 'On Back Order' } : null,
      basket, emailed, notesAdded, refStamped, poEmail, ralawiseOrder, pencarrieOrder, finalized: finalized ? { finalized: true, orders: finalized.results.length } : null,
      routing,
      shortfall: outOfStock.map((l) => ({ orderId: l.orderId, ref: l.ref, sku: l.sku, name: l.name, need: l.qty, avail: l.avail, short: l.short, deldate: l.stock && l.stock.deldate })),
    });
  } catch (e) { res.status(400).json({ error: e.message }); }
});
// ⚠ END PURCHASING [ROUTES: 1 purchasing route(s)] — DELETE AFTER CUTOVER

// ============================================================
// Proof Approval System
// ============================================================

async function initApprovalDB() {
  if (!pool) {
    console.log("⚠️  No DATABASE_URL — approval system disabled");
    return;
  }
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS approval_sessions (
        id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        order_number VARCHAR(50),
        customer_name VARCHAR(255),
        recipient_name VARCHAR(255),
        pdf_data BYTEA,
        logo_positions JSONB NOT NULL,
        status VARCHAR(20) DEFAULT 'pending',
        created_at TIMESTAMP DEFAULT NOW(),
        completed_at TIMESTAMP,
        submitter_ip VARCHAR(100),
        approver_name VARCHAR(255),
        signature_data TEXT
      );
      -- Allow existing NOT NULL column to be nullable
      ALTER TABLE approval_sessions ALTER COLUMN pdf_data DROP NOT NULL;
      -- Add columns if missing
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS submitter_ip VARCHAR(100);
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS approver_name VARCHAR(255);
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS signature_data TEXT;
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS pdf_delete_after TIMESTAMP;
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS created_by VARCHAR(100);
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS opened_at TIMESTAMP;
      -- Captured at proof-send time so the customer-facing promo panel
      -- can overlay their actual logo onto promo item images.
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS primary_logo_data BYTEA;
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS primary_logo_mime VARCHAR(100);
      -- Dedicated dark + light promo logos uploaded by the operator.
      -- These take precedence over primary_logo_data on the promo panel.
      -- Operator picks the right variant per item type (dark for mugs/
      -- pens/coasters, light for notepads etc.).
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS promo_logo_dark_data BYTEA;
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS promo_logo_dark_mime VARCHAR(100);
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS promo_logo_light_data BYTEA;
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS promo_logo_light_mime VARCHAR(100);
      -- Tracks operator resends so the Approval History timeline shows
      -- "Resent on email/whatsapp at <date>" alongside Sent / Opened.
      -- Each entry: { channel, recipient, sentBy, ts }
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS resend_log JSONB NOT NULL DEFAULT '[]'::jsonb;
      -- When true, the customer-facing promo item up-sell panel is
      -- suppressed on this session's approval page. Set per-link by the
      -- operator at proof-send time.
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS promo_offer_disabled BOOLEAN NOT NULL DEFAULT FALSE;
      -- WhatsApp cross-sell candidate computed at proof-send (matched rule +
      -- companion image assembled in the ORDERED colour + logo zone/variant).
      ALTER TABLE approval_sessions ADD COLUMN IF NOT EXISTS crosssell_candidate JSONB;
      CREATE TABLE IF NOT EXISTS approval_items (
        id SERIAL PRIMARY KEY,
        session_id UUID REFERENCES approval_sessions(id) ON DELETE CASCADE,
        position_index INTEGER NOT NULL,
        label VARCHAR(255),
        page_number INTEGER NOT NULL,
        status VARCHAR(20) DEFAULT 'pending',
        rejection_reason TEXT,
        reviewed_at TIMESTAMP,
        UNIQUE(session_id, position_index)
      );
    `);
    console.log("✅ Approval tables ready");
  } catch (err) {
    console.error("❌ Failed to init approval DB:", err.message);
  }
}

initApprovalDB();

// Create approval session
app.post("/api/approval-sessions", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });

  try {
    const {
      pdfBase64, logoPositions, orderNumber, customerName, recipientName, createdBy,
      primaryLogoBase64, primaryLogoMime,
      promoLogoDarkBase64, promoLogoDarkMime,
      promoLogoLightBase64, promoLogoLightMime,
      disablePromoOffer, crossSellCandidate,
    } = req.body;

    if (!pdfBase64 || !logoPositions?.length) {
      return res.status(400).json({ error: "pdfBase64 and logoPositions are required" });
    }

    const pdfBuffer = Buffer.from(pdfBase64, "base64");
    // 2026-10-30: one session carrying the same 6.5MB logo three times (logo + dark + light promo)
    // got the 256MB database OOM-killed on every insert, taking every service on it down with it.
    // The logos only feed the approval page and the cross-sell picture, never production artwork,
    // so a big one is scaled to fit 1500px, and a promo logo identical to the main logo isn't
    // stored again (every reader already falls back to primary_logo_data).
    const shrinkLogo = async (buf) => {
      if (!buf || buf.length <= 1.5 * 1048576) return buf;
      try {
        const { default: Jimp } = await import('jimp');
        const img = await Jimp.read(buf);
        if (img.bitmap.width > 1500 || img.bitmap.height > 1500) img.scaleToFit(1500, 1500);
        const out = await img.getBufferAsync(Jimp.MIME_PNG);
        return out.length < buf.length ? out : buf;
      } catch (e) {
        console.warn(`[approval-session] couldn't shrink a ${(buf.length / 1048576).toFixed(2)}MB logo: ${e.message}`);
        return buf;
      }
    };
    const rawLogo = primaryLogoBase64 ? Buffer.from(primaryLogoBase64, "base64") : null;
    const rawDark = promoLogoDarkBase64 ? Buffer.from(promoLogoDarkBase64, "base64") : null;
    const rawLight = promoLogoLightBase64 ? Buffer.from(promoLogoLightBase64, "base64") : null;
    const sameAsLogo = (b) => !!(b && rawLogo && b.equals(rawLogo));
    const primaryLogoBuffer = await shrinkLogo(rawLogo);
    const promoDarkBuffer = sameAsLogo(rawDark) ? null : await shrinkLogo(rawDark);
    const promoLightBuffer = sameAsLogo(rawLight) ? null : await shrinkLogo(rawLight);
    // Last line of defence: refuse a payload big enough to take the database down, with a reason.
    const totalMb = [pdfBuffer, primaryLogoBuffer, promoDarkBuffer, promoLightBuffer].reduce((s, b) => s + (b ? b.length : 0), 0) / 1048576;
    if (totalMb > 15) {
      console.warn(`[approval-session] refused ${orderNumber || '?'}: ${totalMb.toFixed(1)}MB after shrinking`);
      return res.status(413).json({ error: `This proof is too large to send (${totalMb.toFixed(1)}MB). Use smaller logo files or a smaller PDF and try again.` });
    }

    // A pooled socket Render has just reaped fails the query with "Connection terminated
    // unexpectedly" (seen 2026-10-05, and before). Whether the row committed is unknowable from the
    // error, so the id is minted HERE and every write is idempotent — a retry can then never make a
    // second session. One retry, only for connection-level errors.
    const sessionId = crypto.randomUUID();
    // Size first, so a crash that follows can be tied to the payload (2026-10-05: inserts here
    // coincided with "the database system is in recovery mode").
    const mb = (b) => b ? +(b.length / 1048576).toFixed(2) : 0;
    console.log(`[approval-session] creating ${sessionId} for ${orderNumber || '?'}: pdf ${mb(pdfBuffer)}MB, logo ${mb(primaryLogoBuffer)}MB, promo ${mb(promoDarkBuffer)}+${mb(promoLightBuffer)}MB`);
    const transient = (e) => /Connection terminated|ECONNRESET|terminating connection|Client has encountered a connection error/i.test(String(e && (e.message || e.code) || ''));
    const q = async (sql, params) => {
      try { return await pool.query(sql, params); }
      catch (e) { if (!transient(e)) throw e; console.warn(`[approval-session] retrying after: ${e.message}`); return pool.query(sql, params); }
    };
    const sessionResult = await q(
      `INSERT INTO approval_sessions
         (id, order_number, customer_name, recipient_name, pdf_data, logo_positions, created_by,
          primary_logo_data, primary_logo_mime,
          promo_logo_dark_data, promo_logo_dark_mime,
          promo_logo_light_data, promo_logo_light_mime,
          promo_offer_disabled, crosssell_candidate)
       VALUES ($15, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
       ON CONFLICT (id) DO UPDATE SET id = EXCLUDED.id
       RETURNING id, status, created_at`,
      [
        orderNumber || null, customerName || null, recipientName || null, pdfBuffer,
        JSON.stringify(logoPositions), createdBy || null,
        primaryLogoBuffer, primaryLogoBuffer !== rawLogo ? "image/png" : (primaryLogoMime || null),
        promoDarkBuffer, promoDarkBuffer && promoDarkBuffer !== rawDark ? "image/png" : (promoDarkBuffer ? promoLogoDarkMime || null : null),
        promoLightBuffer, promoLightBuffer && promoLightBuffer !== rawLight ? "image/png" : (promoLightBuffer ? promoLogoLightMime || null : null),
        disablePromoOffer === true,
        crossSellCandidate ? JSON.stringify(crossSellCandidate) : null,
        sessionId,
      ]
    );

    const session = sessionResult.rows[0];

    for (let i = 0; i < logoPositions.length; i++) {
      const pos = logoPositions[i];
      await q(
        `INSERT INTO approval_items (session_id, position_index, label, page_number)
         SELECT $1, $2, $3, $4
         WHERE NOT EXISTS (SELECT 1 FROM approval_items WHERE session_id = $1 AND position_index = $2)`,
        [session.id, i, pos.label || `Position ${i + 1}`, pos.page || 1]
      );
    }

    // A new proof for an order supersedes any earlier one where the customer asked for
    // changes, so the redone proof clears it from Approval History (Dec, 21 Oct 2026).
    // Best effort: failing this must never fail sending the new proof.
    if (orderNumber) {
      try {
        const old = await q(
          `UPDATE approval_sessions SET status = 'archived'
            WHERE order_number = $1 AND id <> $2 AND status = 'changes_requested'`,
          [String(orderNumber), session.id]
        );
        if (old.rowCount) console.log(`[approval-session] order ${orderNumber}: archived ${old.rowCount} changes-requested proof(s) superseded by ${session.id}`);
      } catch (e) {
        console.error("[approval-session] archiving superseded proofs failed:", e.message);
      }
    }

    const frontendUrl = process.env.FRONTEND_URL || "https://mock-up-creator-hosted-web.onrender.com";

    res.json({
      success: true,
      sessionId: session.id,
      approvalUrl: `${frontendUrl}/approve/${session.id}`,
    });
  } catch (err) {
    console.error("Create approval session error:", err);
    res.status(500).json({ error: err.message });
  }
});

// Normalise a UK-centric phone string to WhatsApp's E.164-without-plus format.
// Accepts "07911 123456", "+44 7911 123456", "0044...", "447911123456",
// and bare mobiles missing the leading 0 like "7911123456".
function normaliseWhatsAppNumber(raw) {
  if (!raw) return null;
  let digits = String(raw).replace(/[^\d+]/g, "");
  if (digits.startsWith("+")) digits = digits.slice(1);
  else if (digits.startsWith("00")) digits = digits.slice(2);
  // Bare UK national number (leading 0) -> prepend country code 44.
  if (digits.startsWith("0")) digits = "44" + digits.slice(1);
  // UK mobile entered without the leading 0 (10 digits starting 7,
  // e.g. "7892872364") -> prepend country code. WhatsApp will accept a
  // malformed number and return a messageId, then silently fail to
  // deliver, so we must fix this before sending.
  else if (/^7\d{9}$/.test(digits)) digits = "44" + digits;
  // Must be all digits, plausible length (8-15 per E.164).
  if (!/^\d{8,15}$/.test(digits)) return null;
  return digits;
}

// Fetch a Brightpearl order's parties so the WhatsApp greeting can use the
// real customer name — same source the order-tracking emails use. Returns
// null on any problem (creds missing, non-BP order id, API error) so the
// caller falls back to "there".
async function fetchBrightpearlParties(orderId) {
  if (!orderId || !BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return null;
  try {
    const baseUrl = BRIGHTPEARL_DATACENTER === 'euw1'
      ? 'https://euw1.brightpearlconnect.com'
      : 'https://use1.brightpearlconnect.com';
    const url = `${baseUrl}/public-api/${BRIGHTPEARL_ACCOUNT_ID}/order-service/order/${orderId}`;
    const response = await fetch(url, {
      method: 'GET',
      headers: {
        'brightpearl-app-ref': process.env.BRIGHTPEARL_APP_REF,
        'brightpearl-account-token': BRIGHTPEARL_API_TOKEN,
        'Content-Type': 'application/json',
      },
    });
    if (!response.ok) return null;
    const data = await response.json();
    const order = Array.isArray(data?.response)
      ? data.response[0]
      : (Array.isArray(data) ? data[0] : data);
    return order?.parties || null;
  } catch {
    return null;
  }
}

// ---------------------------------------------------------------------------
// WhatsApp channels. Two of our numbers share one WhatsApp Business Account:
//   proof — the original proofing number (WHATSAPP_PHONE_NUMBER_ID)
//   sales — the sales number (WHATSAPP_SALES_PHONE_NUMBER_ID), surfaced on the
//           Quote Sent dashboard, never in the proof inbox
// Meta posts BOTH numbers' traffic to the same webhook; value.metadata
// .phone_number_id says which number a customer wrote to. Every read and
// send is scoped by channel so sales never see proof chats and vice versa.
// ---------------------------------------------------------------------------
const WA_CHANNELS = ["proof", "sales"];

/**
 * Guard the SALES channel behind a Sales Hub sign-in, and leave proof alone.
 *
 * These endpoints are shared: the React app (src/WhatsAppInbox.js, App.js) uses
 * them for proofing and has no hub session, so a blanket requirement would
 * break it. But the React app never passes a channel — it defaults to proof —
 * which makes the channel a clean dividing line.
 *
 * So: reading or sending on the SALES number needs a signed-in salesperson;
 * everything proofing does is untouched.
 */
async function requireHubForSales(req, res, next) {
  const channel = waChannelParam(req.query.channel || (req.body || {}).channel);
  if (channel !== "sales") return next();
  const check = app.locals.requireHubUser;
  // If auth is not mounted (no database), refuse rather than fall open.
  if (!check) return res.status(503).json({ error: "Sales Hub sign-in is unavailable" });
  return check(req, res, next);
}

// GET /api/whatsapp/number-status?channel=sales
//
// What META thinks of our number, as opposed to what our env vars say. The
// dashboard's existing "salesConfigured" only means WHATSAPP_SALES_PHONE_NUMBER_ID
// is set — it says nothing about whether the number can actually send, which is
// a different thing and the reason a "Pending" number looks configured here.
//
// Read-only. Registering a number is a deliberate act and is not done from a GET.
app.get('/api/whatsapp/number-status', async (req, res) => {
  const channel = WA_CHANNELS.includes(String(req.query.channel)) ? String(req.query.channel) : 'proof';
  const token = process.env.WHATSAPP_TOKEN;
  const phoneNumberId = waPhoneNumberId(channel);
  const graphVersion = process.env.WHATSAPP_GRAPH_VERSION || 'v21.0';
  if (!token) return res.status(400).json({ error: 'WHATSAPP_TOKEN is not set' });
  if (!phoneNumberId) return res.status(400).json({ error: `No phone number id configured for channel "${channel}"` });
  try {
    // These fields are what distinguishes "the display name is in review" from
    // "the number was never registered for the Cloud API" — the two states that
    // both show as Pending in WhatsApp Manager but need opposite actions.
    const fields = [
      'display_phone_number', 'verified_name', 'name_status', 'new_name_status',
      'code_verification_status', 'quality_rating', 'platform_type',
      'throughput', 'status', 'account_mode',
    ].join(',');
    const r = await fetch(
      `https://graph.facebook.com/${graphVersion}/${phoneNumberId}?fields=${fields}`,
      { headers: { Authorization: `Bearer ${token}` } }
    );
    const body = await r.json();
    if (!r.ok) return res.status(r.status).json({ error: (body && body.error && body.error.message) || 'Graph rejected the request', graph: body });
    res.json({ channel, phoneNumberId, graph: body });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// POST /api/whatsapp/register-number  { channel, pin, confirm: true }
//
// Finishes Cloud API setup for a number that is verified but never registered —
// the state WhatsApp Manager shows as "Pending" with no button, because it
// expects this step to be done through the API.
//
// SAFETY: this backend has no admin auth, and registering sets the number's
// two-step PIN. Left open, anyone could set a PIN we do not know and lock us
// out of our own number. So it REFUSES once the number is already on the Cloud
// API — it works exactly once, for the number it was written for, and is inert
// from then on. Re-registering (a PIN change, say) is deliberately not possible
// here; do that from Meta's own tools where it belongs.
app.post('/api/whatsapp/register-number', express.json(), async (req, res) => {
  const b = req.body || {};
  const channel = WA_CHANNELS.includes(String(b.channel)) ? String(b.channel) : 'sales';
  const pin = String(b.pin == null ? '' : b.pin);
  const token = process.env.WHATSAPP_TOKEN;
  const phoneNumberId = waPhoneNumberId(channel);
  const graphVersion = process.env.WHATSAPP_GRAPH_VERSION || 'v21.0';

  if (b.confirm !== true) return res.status(400).json({ error: 'Pass confirm:true — this changes the number on Meta.' });
  // Six digits exactly. Meta rejects anything else, but with a vaguer message.
  if (!/^\d{6}$/.test(pin)) return res.status(400).json({ error: 'pin must be exactly 6 digits' });
  if (!token) return res.status(400).json({ error: 'WHATSAPP_TOKEN is not set' });
  if (!phoneNumberId) return res.status(400).json({ error: `No phone number id configured for channel "${channel}"` });

  const readStatus = async () => {
    const r = await fetch(
      `https://graph.facebook.com/${graphVersion}/${phoneNumberId}?fields=display_phone_number,verified_name,platform_type,status,code_verification_status,quality_rating`,
      { headers: { Authorization: `Bearer ${token}` } }
    );
    return r.json();
  };

  try {
    const before = await readStatus();
    if (before && before.platform_type === 'CLOUD_API') {
      return res.status(409).json({
        error: 'Already registered on the Cloud API. This endpoint only does the first registration; change a PIN in Meta\'s tools.',
        current: before,
      });
    }

    const r = await fetch(`https://graph.facebook.com/${graphVersion}/${phoneNumberId}/register`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ messaging_product: 'whatsapp', pin }),
    });
    const body = await r.json();
    if (!r.ok) {
      // Meta's message is the useful part here ("pin mismatch", "already
      // registered", "number in use on the WhatsApp app"). Pass it through —
      // but never the pin itself, which is not echoed and is not logged.
      console.error('[whatsapp] register failed for', channel, '->', (body && body.error && body.error.message) || r.status);
      return res.status(r.status).json({
        registered: false,
        error: (body && body.error && body.error.message) || 'Graph rejected the registration',
        graph: body,
        before,
      });
    }
    const after = await readStatus();
    console.log('[whatsapp] registered', channel, 'number', (after && after.display_phone_number) || phoneNumberId,
                '-> platform_type', (after && after.platform_type) || '?');
    res.json({ registered: true, graph: body, before, after });
  } catch (e) {
    res.status(500).json({ registered: false, error: e.message });
  }
});

function waPhoneNumberId(channel) {
  return channel === "sales"
    ? process.env.WHATSAPP_SALES_PHONE_NUMBER_ID || null
    : process.env.WHATSAPP_PHONE_NUMBER_ID || null;
}

// Which channel a webhook payload belongs to. Returns null for a number we do
// not recognise (a third number added to the WABA later) so it is logged and
// dropped rather than silently landing in the proof inbox. A payload with no
// metadata at all is treated as proof — that is what every payload was before
// the sales number existed.
function waChannelForPhoneNumberId(phoneNumberId) {
  if (!phoneNumberId) return "proof";
  const id = String(phoneNumberId);
  if (id === String(process.env.WHATSAPP_SALES_PHONE_NUMBER_ID || "")) return "sales";
  if (id === String(process.env.WHATSAPP_PHONE_NUMBER_ID || "")) return "proof";
  return null;
}

// Validate a channel from a query/body param. Anything but an exact known
// value falls back to proof, so an old caller that never sends one keeps
// working and a typo cannot open a third bucket.
function waChannelParam(v) {
  return WA_CHANNELS.includes(v) ? v : "proof";
}

// Insert one message row into whatsapp_messages. Best-effort: a logging
// failure must never break the actual send/receive path, so we swallow.
async function recordWhatsAppMessage({
  waMessageId = null,
  direction,
  peerNumber,
  body = null,
  msgType = "text",
  status = null,
  orderNumber = null,
  mediaId = null,
  sentBy = null,
  raw = null,
  channel = "proof",
}) {
  if (!useDatabase) return;
  try {
    await pool.query(
      `INSERT INTO whatsapp_messages
         (wa_message_id, direction, peer_number, body, msg_type, status, order_number, media_id, sent_by, raw, channel)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
      [waMessageId, direction, peerNumber, body, msgType, status, orderNumber, mediaId, sentBy,
       raw ? JSON.stringify(raw) : null, waChannelParam(channel)]
    );
  } catch (err) {
    console.error("[whatsapp] recordWhatsAppMessage failed:", err.message);
  }
}

// The 24h customer-service window is open iff the customer sent us an
// inbound message within the last 24h. Returns { open, expiresAt }.
// The window is per (our number, customer) pair — a customer who messaged the
// proof number has NOT opened a window on the sales number — so it is scoped
// by channel.
async function whatsAppWindow(peerNumber, channel = "proof") {
  if (!useDatabase) return { open: false, expiresAt: null };
  const r = await pool.query(
    `SELECT MAX(created_at) AS last_in FROM whatsapp_messages
       WHERE peer_number = $1 AND direction = 'in' AND channel = $2`,
    [peerNumber, waChannelParam(channel)]
  );
  const lastIn = r.rows[0]?.last_in ? new Date(r.rows[0].last_in) : null;
  if (!lastIn) return { open: false, expiresAt: null };
  const expiresAt = new Date(lastIn.getTime() + 24 * 60 * 60 * 1000);
  return { open: expiresAt.getTime() > Date.now(), expiresAt };
}

// Default auto-reply body, sent once per cooldown when a customer messages
// the proof number. Wording overridable via env without a deploy.
const DEFAULT_AUTO_REPLY =
  "This is a proof only service. For sales or general enquiries please WhatsApp " +
  "our sales team on 0113 887 9482: https://wa.me/441138879482. If your message " +
  "is about your proof, please wait and we will be in touch shortly.";

// Send a one-shot auto-reply to a customer who just messaged us. Skips:
//  - if WHATSAPP_AUTO_REPLY_DISABLED is set (kill switch)
//  - if an auto-reply or human-typed reply went out in the cooldown window
//    (default 60 min) — prevents spam on rapid messages and stays silent
//    while a human is actively chatting
// Best-effort: a failure here must NOT break the webhook ack path.
async function maybeSendAutoReply(peer) {
  if (!peer) return;
  if (process.env.WHATSAPP_AUTO_REPLY_DISABLED === "1") return;
  const token = process.env.WHATSAPP_TOKEN;
  const phoneNumberId = process.env.WHATSAPP_PHONE_NUMBER_ID;
  if (!token || !phoneNumberId || !useDatabase) return;

  const cooldownMin = Number(process.env.WHATSAPP_AUTO_REPLY_COOLDOWN_MIN) || 60;
  try {
    const r = await pool.query(
      `SELECT 1 FROM whatsapp_messages
        WHERE peer_number = $1
          AND channel = 'proof'
          AND direction = 'out'
          AND msg_type IN ('auto_reply','text')
          AND created_at > NOW() - ($2 || ' minutes')::interval
        LIMIT 1`,
      [peer, String(cooldownMin)]
    );
    if (r.rowCount > 0) return; // recent outbound — stay quiet
  } catch (err) {
    console.error("[whatsapp/auto-reply] lookup failed:", err.message);
    return;
  }

  const body = process.env.WHATSAPP_AUTO_REPLY_TEXT || DEFAULT_AUTO_REPLY;
  const graphVersion = process.env.WHATSAPP_GRAPH_VERSION || "v21.0";
  try {
    const gRes = await fetch(
      `https://graph.facebook.com/${graphVersion}/${phoneNumberId}/messages`,
      {
        method: "POST",
        headers: {
          Authorization: `Bearer ${token}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          messaging_product: "whatsapp",
          to: peer,
          type: "text",
          text: { body },
        }),
      }
    );
    const data = await gRes.json().catch(() => ({}));
    if (!gRes.ok) {
      console.error(
        "[whatsapp/auto-reply] Graph error:",
        JSON.stringify(data?.error || data)
      );
      return;
    }
    const messageId = data?.messages?.[0]?.id || null;
    await recordWhatsAppMessage({
      waMessageId: messageId,
      direction: "out",
      peerNumber: peer,
      body,
      msgType: "auto_reply",
      status: "sent",
    });
    console.log(`[whatsapp/auto-reply] sent to ${peer}`);
  } catch (err) {
    console.error("[whatsapp/auto-reply] error:", err.message);
  }
}

// Send a free-typed WhatsApp text to a customer (only valid inside the 24h
// service window opened by their inbound message). Records it as an outbound
// 'text' so the generic auto-reply cooldown also suppresses the proof-only
// message during an active conversation. Returns the wa message id or null.
async function sendWhatsAppText(peer, body, msgType = "text") {
  const token = process.env.WHATSAPP_TOKEN;
  const phoneNumberId = process.env.WHATSAPP_PHONE_NUMBER_ID;
  if (!token || !phoneNumberId || !peer || !body) return null;
  const graphVersion = process.env.WHATSAPP_GRAPH_VERSION || "v21.0";
  try {
    const gRes = await fetch(`https://graph.facebook.com/${graphVersion}/${phoneNumberId}/messages`, {
      method: "POST",
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
      body: JSON.stringify({ messaging_product: "whatsapp", to: peer, type: "text", text: { body } }),
    });
    const data = await gRes.json().catch(() => ({}));
    if (!gRes.ok) { console.error("[whatsapp/text] Graph error:", JSON.stringify(data?.error || data)); return null; }
    const messageId = data?.messages?.[0]?.id || null;
    await recordWhatsAppMessage({ waMessageId: messageId, direction: "out", peerNumber: peer, body, msgType, status: "sent" });
    return messageId;
  } catch (err) {
    console.error("[whatsapp/text] send failed:", err.message);
    return null;
  }
}

// Classify a reply to the cross-sell offer. Button titles are definitive; free
// text is matched so a customer who types "yes please" instead of tapping the
// button is still understood.
function classifyCrossSellReply(text) {
  const t = (text || "").trim().toLowerCase();
  if (!t) return "other";
  if (t === "yes, add it") return "yes";
  if (t === "no thanks") return "no";
  if (/\b(yes|yeah|yep|yup|yup|sure|ok|okay|please do|go on|go ahead|add it|add one|i'?ll take|sounds good|definitely|love it)\b/.test(t)) return "yes";
  if (/\b(no|nah|nope|not interested|no thanks|don'?t|do not|leave it)\b/.test(t)) return "no";
  return "other";
}

const DEFAULT_CROSSSELL_REPLY =
  "Great! 🙌 What size, colour and quantity would you like? A member of the team " +
  "will get it added to your order.";

// Handle an inbound message as a reply to a recent cross-sell offer. Returns
// true if it was a cross-sell reply (so the generic proof-only auto-reply is
// suppressed). Flow:
//   1st reply = YES   → ask for size/colour/qty; DON'T email yet (wait).
//   1st reply = NO    → just logged.
//   1st reply = other → email (unclear, a human should look).
//   next message after a YES = the size details → send ONE combined email.
async function handleCrossSellReply(peer, text, contactName) {
  if (!useDatabase || !peer) return false;

  // 1) Is this the FIRST reply to a pending offer?
  let send;
  try {
    const r = await pool.query(
      `SELECT * FROM crosssell_sends
        WHERE customer_phone = $1 AND response IS NULL
          AND sent_at > NOW() - INTERVAL '7 days'
        ORDER BY sent_at DESC LIMIT 1`,
      [peer]
    );
    send = r.rows[0];
  } catch (err) {
    console.error("[crosssell/reply] lookup failed:", err.message);
    return false;
  }

  if (send) {
    const verdict = classifyCrossSellReply(text); // 'yes' | 'no' | 'other'
    try {
      await pool.query(
        `UPDATE crosssell_sends SET response = $1, responded_at = NOW() WHERE id = $2`,
        [verdict, send.id]
      );
    } catch (err) { console.error("[crosssell/reply] update failed:", err.message); }

    if (verdict === "yes" && process.env.CROSSSELL_AUTO_REPLY_DISABLED !== "1") {
      // Ask for the details; the email waits until they reply with them.
      const body = process.env.CROSSSELL_REPLY_TEXT || DEFAULT_CROSSSELL_REPLY;
      await sendWhatsAppText(peer, body, "crosssell_reply");
    }
    // Only an UNCLEAR first reply emails now (no size question was asked, so no
    // follow-up to wait for). A clear yes waits for details; a clear no is logged.
    if (verdict === "other") {
      notifyCrossSellReply(send, contactName, text, verdict).catch((e) =>
        console.error("[crosssell/reply] notify failed:", e.message)
      );
    }
    console.log(`[crosssell/reply] ${peer} → ${verdict} (order ${send.order_number || "?"})`);
    return true;
  }

  // 2) Not a first reply — is this the size/colour/qty FOLLOW-UP to a recent
  // YES that hasn't been emailed yet? If so, send the single combined email.
  let pendingDetails;
  try {
    const r = await pool.query(
      `SELECT * FROM crosssell_sends
        WHERE customer_phone = $1 AND response = 'yes' AND details_at IS NULL
          AND responded_at > NOW() - INTERVAL '24 hours'
        ORDER BY responded_at DESC LIMIT 1`,
      [peer]
    );
    pendingDetails = r.rows[0];
  } catch (err) {
    console.error("[crosssell/reply] details lookup failed:", err.message);
    return false;
  }
  if (!pendingDetails) return false; // not cross-sell related

  try {
    await pool.query(
      `UPDATE crosssell_sends SET details_text = $1, details_at = NOW(), notified_at = NOW() WHERE id = $2`,
      [text || null, pendingDetails.id]
    );
  } catch (err) { console.error("[crosssell/reply] details update failed:", err.message); }

  notifyCrossSellReply(pendingDetails, contactName, text, "yes").catch((e) =>
    console.error("[crosssell/reply] notify failed:", e.message)
  );
  // Acknowledge the customer so they know it's in hand.
  if (process.env.CROSSSELL_AUTO_REPLY_DISABLED !== "1") {
    const ack = process.env.CROSSSELL_ACK_TEXT ||
      "Thanks! 👍 We'll get that added to your order and confirm shortly.";
    await sendWhatsAppText(peer, ack, "crosssell_reply");
  }
  console.log(`[crosssell/reply] ${peer} → size details captured (order ${pendingDetails.order_number || "?"})`);
  return true;
}

// Safety net: a customer who said YES but never sent their size/colour/qty.
// After a grace period (default 2h), email anyway so the lead isn't lost.
// Runs periodically; each row is emailed at most once (notified_at).
async function sweepCrossSellAwaitingDetails() {
  if (!useDatabase) return;
  const graceMin = Number(process.env.CROSSSELL_DETAILS_GRACE_MIN) || 120;
  try {
    const r = await pool.query(
      `SELECT * FROM crosssell_sends
        WHERE response = 'yes' AND details_at IS NULL AND notified_at IS NULL
          AND responded_at < NOW() - ($1 || ' minutes')::interval
          AND responded_at > NOW() - INTERVAL '24 hours'
        ORDER BY responded_at ASC LIMIT 20`,
      [String(graceMin)]
    );
    for (const send of r.rows) {
      try {
        await pool.query(`UPDATE crosssell_sends SET notified_at = NOW() WHERE id = $1`, [send.id]);
        await notifyCrossSellReply(send, null, null, "yes_nodetails");
        console.log(`[crosssell/sweep] chased order ${send.order_number || "?"} (yes, no details after ${graceMin}m)`);
      } catch (e) {
        console.error("[crosssell/sweep] row failed:", e.message);
      }
    }
  } catch (err) {
    console.error("[crosssell/sweep] query failed:", err.message);
  }
}
setInterval(() => { sweepCrossSellAwaitingDetails().catch(() => {}); }, 15 * 60 * 1000);

// Email sales when a customer responds to a cross-sell offer (yes, or an
// unclear reply). They confirm size/colour/qty with the customer and add it to
// Brightpearl manually.
async function notifyCrossSellReply(send, contactName, rawText, verdict) {
  if (!process.env.SMTP_PASS) { console.warn("[crosssell/reply] SMTP_PASS unset — not emailed"); return; }
  // Test sends (logged with order "TEST") go to the tester so real sales never
  // see test traffic; real sends go to the configured sales address.
  const isTest = send?.order_number === "TEST";
  const to = isTest
    ? (process.env.CROSSSELL_TEST_NOTIFY_EMAIL || "dec@tuffshop.co.uk")
    : (process.env.CROSSSELL_NOTIFY_EMAIL || process.env.PROMO_OFFER_NOTIFY_EMAIL || "sales@tuffshop.co.uk");
  const transporter = nodemailer.createTransport({
    host: process.env.SMTP_SERVER || "mail-eu.smtp2go.com",
    port: parseInt(process.env.SMTP_PORT || "2525", 10),
    secure: false,
    auth: { user: process.env.SMTP_USERNAME || "tuffshop.co.uk", pass: process.env.SMTP_PASS },
  });
  const name = contactName || "Customer";
  const isYes = verdict === "yes";
  const isAwaiting = verdict === "yes_nodetails";
  const orderNo = send.order_number || "—";
  const item = [send.companion_name, send.companion_sku && `(${send.companion_sku})`].filter(Boolean).join(" ") || "—";
  const sizes = isAwaiting
    ? "<em>not sent yet — chase the customer</em>"
    : isYes
    ? `<strong>${(rawText || "—").replace(/</g, "&lt;")}</strong>`
    : (rawText || "—").replace(/</g, "&lt;");
  const intro = isAwaiting
    ? `<strong>${name}</strong> (order ${orderNo}) would like to add some items to their order but hasn't sent their sizes yet — please give them a nudge.`
    : isYes
    ? `<strong>${name}</strong> (order ${orderNo}) would like to add some items to their order, see the information below.`
    : `<strong>${name}</strong> (order ${orderNo}) replied to an add-on offer but it wasn't a clear yes/no — please take a look.`;
  const td = 'style="padding:4px 12px 4px 0;color:#666;vertical-align:top"';
  const html = `<div style="font-family:Arial,sans-serif;font-size:14px;color:#111">
    <p>${intro}</p>
    <table style="border-collapse:collapse;font-size:14px;margin-top:8px">
      <tr><td ${td}>Customer Name</td><td><strong>${name}</strong></td></tr>
      <tr><td ${td}>Order Number</td><td><strong>${orderNo}</strong></td></tr>
      <tr><td ${td}>Phone</td><td><a href="https://wa.me/${(send.customer_phone || "").replace(/[^\d]/g, "")}">${send.customer_phone || "—"}</a></td></tr>
      <tr><td ${td}>Item</td><td>${item}</td></tr>
      <tr><td ${td}>Size / colour / qty</td><td>${sizes}</td></tr>
    </table>
    ${send.mockup_url ? `<p style="margin-top:12px"><img src="${send.mockup_url}" alt="mockup" style="max-width:280px;border:1px solid #e5e7eb;border-radius:6px"></p>` : ""}
  </div>`;
  await transporter.sendMail({
    from: "Tuff Shop <ordertracking@tuffshop.co.uk>",
    to,
    subject: `Customer Order ${orderNo} Add On${isAwaiting ? " — awaiting sizes" : ""}`,
    html,
  });
  console.log(`[crosssell/reply] notified ${to} (order ${orderNo})`);
}

// GET webhook — Meta's one-time verification handshake. Echoes
// hub.challenge only when the verify token matches.
app.get("/api/whatsapp/webhook", (req, res) => {
  const mode = req.query["hub.mode"];
  const token = req.query["hub.verify_token"];
  const challenge = req.query["hub.challenge"];
  if (mode === "subscribe" && token && token === process.env.WHATSAPP_VERIFY_TOKEN) {
    return res.status(200).send(challenge);
  }
  return res.sendStatus(403);
});

// POST webhook — inbound messages + delivery-status callbacks from Meta.
// Always 200 quickly (Meta retries on non-2xx); do work after responding.
app.post("/api/whatsapp/webhook", async (req, res) => {
  // Verify X-Hub-Signature-256 over the exact raw bytes.
  const appSecret = process.env.WHATSAPP_APP_SECRET;
  const sigHeader = req.get("x-hub-signature-256") || "";
  if (appSecret && req.rawBody) {
    const expected =
      "sha256=" +
      crypto.createHmac("sha256", appSecret).update(req.rawBody).digest("hex");
    const a = Buffer.from(sigHeader);
    const b = Buffer.from(expected);
    if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) {
      console.warn("[whatsapp/webhook] signature mismatch — rejected");
      return res.sendStatus(403);
    }
  }
  res.sendStatus(200);

  try {
    const entries = req.body?.entry || [];
    for (const entry of entries) {
      for (const change of entry.changes || []) {
        const value = change.value || {};
        // Which of OUR numbers this payload is for. Both numbers share the
        // WABA and therefore this webhook; a message to the sales number must
        // never be recorded as proof traffic (it would surface in the proof
        // inbox, get the "proof only" auto-reply and could even be read as a
        // cross-sell YES). Status callbacks are keyed by our own message id and
        // carry no channel, so only inbound messages are gated.
        const channel = waChannelForPhoneNumberId(value.metadata?.phone_number_id);
        if (channel === null) {
          console.warn(
            `[whatsapp/webhook] payload for unknown phone_number_id ${value.metadata?.phone_number_id} ` +
            `(display ${value.metadata?.display_phone_number || "?"}) — dropped ${(value.messages || []).length} message(s)`
          );
          // Fall through so status updates in the same payload still apply.
          value.messages = [];
        }
        const contacts = value.contacts || [];
        const nameByWaId = {};
        for (const c of contacts) nameByWaId[c.wa_id] = c.profile?.name;

        // Inbound customer messages
        for (const m of value.messages || []) {
          const peer = m.from;
          // Media messages (image/document/video/audio/sticker) carry a Graph
          // media id + optional caption. We store the id (not the bytes) and
          // fetch on demand via /api/whatsapp/media/:id.
          const media = m.image || m.document || m.video || m.audio || m.sticker || null;
          const mediaId = media?.id || null;
          let text = null;
          if (m.type === "text") text = m.text?.body || null;
          else if (m.type === "button") text = m.button?.text || null;
          else if (m.type === "interactive")
            text =
              m.interactive?.button_reply?.title ||
              m.interactive?.list_reply?.title ||
              null;
          else if (mediaId)
            // Use the caption as the bubble text; the image itself renders from media_id.
            text = media?.caption || media?.filename || null;
          else if (m.type === "reaction") text = m.reaction?.emoji ? `Reacted ${m.reaction.emoji}` : "[reaction removed]";
          else if (m.type === "location") text = `[location] ${[m.location?.name, m.location?.address].filter(Boolean).join(", ") || `${m.location?.latitude},${m.location?.longitude}`}`;
          else if (m.type === "contacts") text = `[contact card] ${(m.contacts || []).map((c) => c.name?.formatted_name).filter(Boolean).join(", ")}`;
          // "unsupported" = WhatsApp would not pass the content to the API (edited, view-once, poll, forwarded
          // business message ...). Show Meta's own reason so staff know to check the phone, not a bug of ours.
          else if (m.type === "unsupported") text = `[WhatsApp could not show this message${m.errors?.[0] ? `: ${m.errors[0].error_data?.details || m.errors[0].title || m.errors[0].message}` : ""} - check the phone]`;
          else text = `[${m.type} message]`;
          await recordWhatsAppMessage({
            waMessageId: m.id,
            direction: "in",
            peerNumber: peer,
            body: text,
            msgType: m.type || "text",
            mediaId,
            raw: { message: m, contactName: nameByWaId[peer] || null },
            channel,
          });
          console.log(`[whatsapp/webhook] inbound (${channel}) from ${peer}: ${text?.slice(0, 80)}`);
          // "Stop promotions" on a sale_item_alert: record the opt-out (saleAlerts.js) and confirm in the chat.
          if ((m.type === "button" || m.type === "interactive") && /^\s*stop promotions\s*$/i.test(text || ""))
            saleAlertsOptOut({ pool, phone: peer, channel }).catch((err) => console.error("[sale-alerts] opt-out failed:", err.message));
          // Sales messages are a human conversation on the Quote Sent page —
          // no cross-sell handling and no "proof only" auto-reply.
          if (channel !== "proof") continue;
          // If this is a reply to a cross-sell offer, handle it (auto-reply +
          // notify sales) and skip the generic proof-only auto-reply. Otherwise
          // fall back to the rate-limited generic auto-reply.
          handleCrossSellReply(peer, text, nameByWaId[peer] || null)
            .then((handled) => { if (!handled) return maybeSendAutoReply(peer); })
            .catch((err) => console.error("[whatsapp/reply] unhandled:", err.message));
        }

        // Delivery-status updates for our outbound messages
        for (const s of value.statuses || []) {
          // Log every status so delivery problems are visible. A 'failed'
          // status carries an errors[] array with the real reason (e.g.
          // recipient has no WhatsApp account, not in allowed list, etc).
          if (s.status === "failed") {
            console.error(
              `[whatsapp/webhook] message ${s.id} to ${s.recipient_id} FAILED:`,
              JSON.stringify(s.errors || s)
            );
          } else {
            console.log(
              `[whatsapp/webhook] status ${s.status} for ${s.id} (to ${s.recipient_id})`
            );
          }
          if (!useDatabase) continue;
          try {
            await pool.query(
              `UPDATE whatsapp_messages
                 SET status = $1
               WHERE wa_message_id = $2 AND direction = 'out'`,
              [s.status, s.id]
            );
          } catch (err) {
            console.error("[whatsapp/webhook] status update failed:", err.message);
          }
        }
      }
    }
  } catch (err) {
    console.error("[whatsapp/webhook] processing error:", err.message);
  }
});

// Send a proof-approval link to a customer via the WhatsApp Cloud API,
// using the pre-approved "proof_approval_request" message template.
app.post("/api/whatsapp/send-proof", async (req, res) => {
  const token = process.env.WHATSAPP_TOKEN;
  const phoneNumberId = process.env.WHATSAPP_PHONE_NUMBER_ID;
  if (!token || !phoneNumberId) {
    return res.status(503).json({
      error: "WhatsApp not configured (set WHATSAPP_TOKEN and WHATSAPP_PHONE_NUMBER_ID)",
    });
  }

  const { phone, customerName, orderNumber, approvalUrl, sentBy } = req.body || {};

  const to = normaliseWhatsAppNumber(phone);
  if (!to) {
    return res.status(400).json({ error: "A valid phone number is required" });
  }
  if (!approvalUrl) {
    return res.status(400).json({ error: "approvalUrl is required" });
  }

  const templateName = process.env.WHATSAPP_TEMPLATE_NAME || "proof_approval_request";
  const templateLang = process.env.WHATSAPP_TEMPLATE_LANG || "en_GB";
  const graphVersion = process.env.WHATSAPP_GRAPH_VERSION || "v21.0";

  // Template body: "Hi {{1}}, your proof for order {{2}} is ready... tap the
  // button below." The link is a dynamic URL button, NOT a body variable.
  //
  // Greeting name priority:
  //   1. an explicit recipient name typed in the UI (customerName)
  //   2. otherwise the customer's name from the Brightpearl order
  //   3. deriveFirstName() handles title-casing + first-name extraction,
  //      and returns "there" when there's genuinely no usable name —
  //      identical to the order-tracking emails. So named orders greet
  //      "Hi Glyn" and only nameless ones get "Hi there".
  let nameSource = customerName;
  if (!nameSource && orderNumber) {
    const parties = await fetchBrightpearlParties(orderNumber);
    if (parties) nameSource = pickCustomerName(parties);
  }
  const greetingName = deriveFirstName(nameSource);
  const nameParam = (greetingName || "there").toString().slice(0, 60);
  const orderParam = (orderNumber || "your order").toString().slice(0, 60);
  const bodyParams = [
    { type: "text", text: nameParam },
    { type: "text", text: orderParam },
  ];

  // The button's URL is configured in WhatsApp Manager as
  // https://mock-up-creator-hosted-web.onrender.com/approve/{{1}}
  // so we pass only the path suffix after /approve/ as the variable.
  const fullUrl = approvalUrl.toString();
  const suffixMatch = fullUrl.match(/\/approve\/(.+)$/);
  const urlSuffix = suffixMatch ? suffixMatch[1] : fullUrl;

  try {
    const gRes = await fetch(
      `https://graph.facebook.com/${graphVersion}/${phoneNumberId}/messages`,
      {
        method: "POST",
        headers: {
          Authorization: `Bearer ${token}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          messaging_product: "whatsapp",
          to,
          type: "template",
          template: {
            name: templateName,
            language: { code: templateLang },
            components: [
              { type: "body", parameters: bodyParams },
              {
                type: "button",
                sub_type: "url",
                index: "0",
                parameters: [{ type: "text", text: urlSuffix }],
              },
            ],
          },
        }),
      }
    );

    const data = await gRes.json().catch(() => ({}));

    if (!gRes.ok) {
      const fbErr = data?.error?.message || `Graph API returned ${gRes.status}`;
      console.error("[whatsapp/send-proof] Graph API error:", JSON.stringify(data?.error || data));
      return res.status(502).json({ error: fbErr, details: data?.error || null });
    }

    const messageId = data?.messages?.[0]?.id || null;
    console.log(`[whatsapp/send-proof] sent to ${to} (order ${orderNumber || "?"}) id=${messageId}`);
    // Store the exact rendered message (matching the approved template
    // body + button) so staff can verify in the inbox what the customer
    // actually received. Keep this wording in sync with the WhatsApp
    // Manager template.
    const renderedBody =
      `Hi ${nameParam}, your proof for order ${orderParam} is ready to ` +
      `review. Tap the button below to approve or request changes.\n\n` +
      `🔗 Review proof: ${fullUrl}`;
    await recordWhatsAppMessage({
      waMessageId: messageId,
      direction: "out",
      peerNumber: to,
      body: renderedBody,
      msgType: "template",
      status: "sent",
      orderNumber: orderNumber ? String(orderNumber) : null,
      raw: { template: templateName, approvalUrl: fullUrl },
    });
    res.json({ success: true, messageId, to });

    // Best-effort: transition BP order from "Proof Required" (34) to
    // "Proof Sent" (35) now the proof's gone out. Fires async after the
    // response so it doesn't delay the UI. No-op if already past 34.
    if (orderNumber) {
      const noteText = sentBy
        ? `${sentBy} sent Proof via WhatsApp to ${to}`
        : `Proof sent via WhatsApp to ${to}`;
      transitionBpStatusProofRequiredToSent(String(orderNumber), noteText)
        .catch((err) => console.error(`[bp-status] ${orderNumber} transition unexpected error:`, err.message));
    }
  } catch (err) {
    console.error("[whatsapp/send-proof] error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// Send a proof approval link to a customer via email. Mirrors the
// WhatsApp send flow: From is the operator's email (so replies route
// to them), display name is "Tuffshop Proofs". Fires the same BP
// status 34 → 35 transition + BP note as the WhatsApp path so the
// downstream automation behaves identically regardless of channel.
//
// Body: { to: string|string[], orderNumber, customerName, approvalUrl, sentBy }
app.post('/api/proof/send-email', async (req, res) => {
  if (!process.env.SMTP_PASS) {
    return res.status(503).json({ error: 'SMTP not configured (SMTP_PASS missing)' });
  }
  try {
    const { to, orderNumber, customerName, approvalUrl, sentBy } = req.body || {};
    if (!to) return res.status(400).json({ error: 'to required' });
    if (!approvalUrl) return res.status(400).json({ error: 'approvalUrl required' });

    const recipients = Array.isArray(to) ? to.filter(Boolean) : [to];
    if (recipients.length === 0) return res.status(400).json({ error: 'to is empty' });

    const fromEmail = operatorEmailFor(sentBy);

    // Greeting name resolution mirrors the WhatsApp template logic.
    let nameSource = customerName;
    if (!nameSource && orderNumber) {
      const parties = await fetchBrightpearlParties(orderNumber);
      if (parties) nameSource = pickCustomerName(parties);
    }
    const greeting = deriveFirstName(nameSource) || 'there';
    const orderRef = orderNumber || 'your order';
    const subject = `Your proof for order ${orderRef} is ready to review`;

    const ctaButton = `
      <table cellpadding="0" cellspacing="0" border="0" style="margin:24px 0">
        <tr>
          <td style="background:#F3D014;border-radius:8px;padding:0;text-align:center">
            <a href="${approvalUrl}" target="_blank"
               style="display:inline-block;padding:16px 32px;color:#000;text-decoration:none;font-weight:bold;font-size:16px;font-family:Arial,sans-serif;letter-spacing:0.5px">
              ► REVIEW YOUR PROOF
            </a>
          </td>
        </tr>
      </table>`;

    const html = `
      <div style="font-family:Arial,sans-serif;max-width:600px;margin:0 auto;color:#222;background:#fff">
        <div style="background:#000;color:#fff;padding:16px 20px;border-bottom:3px solid #F3D014">
          <h2 style="margin:0;font-size:18px">Your proof is ready</h2>
        </div>
        <div style="padding:20px;font-size:14px;line-height:1.5">
          <p>Hi ${greeting},</p>
          <p>Your proof for order <strong>${orderRef}</strong> is ready to review.</p>
          <p>Click the button below to open your <strong>proof confirmation page</strong>, where you can approve each logo or request changes.</p>
          ${ctaButton}
          <p style="color:#666;font-size:12px;margin-top:24px">
            Button not working? Copy and paste this link into your browser:<br>
            <a href="${approvalUrl}" style="color:#666;word-break:break-all">${approvalUrl}</a>
          </p>
          ${SIGNATURE_HTML || ''}
        </div>
      </div>`;

    const text = `Hi ${greeting},

Your proof for order ${orderRef} is ready to review.

Click here to open your proof confirmation page, where you can approve each logo or request changes:

${approvalUrl}

${SIGNATURE_TEXT || ''}`;

    const smtpHost = process.env.SMTP_SERVER || 'mail-eu.smtp2go.com';
    const primaryPort = parseInt(process.env.SMTP_PORT || '2525');
    // smtp2go accepts submission on several ports (2525/587/8025). If one is
    // briefly throttled/blocked from Render's IP, a same-port retry just times
    // out again — so rotate through known-good ports across attempts.
    const portRotation = [...new Set([primaryPort, 2525, 587, 8025])];
    const makeTransport = (port) => nodemailer.createTransport({
      host: smtpHost,
      port,
      secure: false,
      auth: { user: process.env.SMTP_USERNAME || 'tuffshop.co.uk', pass: process.env.SMTP_PASS },
      connectionTimeout: 15000,
      greetingTimeout: 15000,
      socketTimeout: 20000,
    });

    // Retry transient SMTP failures ("Greeting never received", timeouts, resets)
    // — smtp2go occasionally doesn't complete the handshake in time. Each attempt
    // opens a fresh connection (non-pooled) on the next port in the rotation.
    const sendWithRetry = async (mail, tries = 4) => {
      let lastErr;
      for (let i = 0; i < tries; i++) {
        const port = portRotation[i % portRotation.length];
        try { return await makeTransport(port).sendMail(mail); }
        catch (e) {
          lastErr = e;
          // ECONNREFUSED is the one that matters most: a port refused at the door is exactly the
          // case the rotation exists for (2525 refused 2026-09-30 while 587 was fine).
          const transient = /greeting never received|timeout|ETIMEDOUT|ECONNRESET|ECONNREFUSED|EHOSTUNREACH|ENETUNREACH|ECONNECTION|ESOCKET|EAI_AGAIN|connection closed/i.test(`${e.code || ''} ${e.message || ''}`);
          if (!transient || i === tries - 1) throw e;
          console.warn(`[proof-email] transient send error on port ${port} (retry ${i + 1}/${tries - 1}):`, e.message);
          await new Promise((r) => setTimeout(r, 1500 * (i + 1)));
        }
      }
      throw lastErr;
    };

    await sendWithRetry({
      from: `"Tuffshop Proofs" <${fromEmail}>`,
      to: recipients.join(', '),
      replyTo: fromEmail,
      subject,
      text,
      html,
    });

    console.log(`[proof-email] sent to ${recipients.join(', ')} from ${fromEmail} (order ${orderNumber || '?'})`);
    res.json({ success: true, to: recipients });

    // Best-effort BP status transition 34 → 35, same as WhatsApp path.
    if (orderNumber) {
      const noteText = sentBy
        ? `${sentBy} sent Proof via Email to ${recipients.join(', ')}`
        : `Proof sent via Email to ${recipients.join(', ')}`;
      transitionBpStatusProofRequiredToSent(String(orderNumber), noteText)
        .catch((err) => console.error(`[bp-status] ${orderNumber} transition unexpected error:`, err.message));
    }
  } catch (err) {
    console.error('[proof-email] error:', err.message);
    if (!res.headersSent) res.status(500).json({ error: err.message });
  }
});

// Send a free-form reply to a customer. Only allowed inside the 24h
// customer-service window (i.e. they messaged us within 24h); outside it
// WhatsApp requires a template, so we 409 with windowClosed so the UI can
// explain and offer the proof template instead.
// Free-text reply from staff. `channel` picks which of our numbers sends it
// (default proof, so the proof inbox is unchanged); the 24h window is checked
// on that same number.
app.post("/api/whatsapp/send-message", requireHubForSales, async (req, res) => {
  const token = process.env.WHATSAPP_TOKEN;
  const channel = waChannelParam((req.body || {}).channel);
  const phoneNumberId = waPhoneNumberId(channel);
  if (!token || !phoneNumberId) {
    return res.status(503).json({ error: `WhatsApp ${channel} number not configured` });
  }
  const { phone, body, sentBy, orderNumber } = req.body || {};
  const to = normaliseWhatsAppNumber(phone);
  if (!to) return res.status(400).json({ error: "A valid phone number is required" });
  const text = (body || "").toString().trim();
  if (!text) return res.status(400).json({ error: "Message body is required" });

  const win = await whatsAppWindow(to, channel);
  if (!win.open) {
    return res.status(409).json({
      error: "The 24-hour reply window has closed for this customer.",
      windowClosed: true,
    });
  }

  const graphVersion = process.env.WHATSAPP_GRAPH_VERSION || "v21.0";
  try {
    const gRes = await fetch(
      `https://graph.facebook.com/${graphVersion}/${phoneNumberId}/messages`,
      {
        method: "POST",
        headers: {
          Authorization: `Bearer ${token}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          messaging_product: "whatsapp",
          to,
          type: "text",
          text: { body: text.slice(0, 4096) },
        }),
      }
    );
    const data = await gRes.json().catch(() => ({}));
    if (!gRes.ok) {
      const fbErr = data?.error?.message || `Graph API returned ${gRes.status}`;
      console.error("[whatsapp/send-message] Graph error:", JSON.stringify(data?.error || data));
      return res.status(502).json({ error: fbErr });
    }
    const messageId = data?.messages?.[0]?.id || null;
    await recordWhatsAppMessage({
      waMessageId: messageId,
      direction: "out",
      peerNumber: to,
      body: text,
      msgType: "text",
      status: "sent",
      orderNumber: (orderNumber || "").toString().trim().slice(0, 40) || null,
      sentBy: (sentBy || "").toString().trim().slice(0, 120) || null,
      channel,
    });
    res.json({ success: true, messageId, to, channel });
  } catch (err) {
    console.error("[whatsapp/send-message] error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// ---------------------------------------------------------------------------
// The customer-facing quote PDF, as Brightpearl prints it. Brightpearl only
// generates its own PDF inside the email flow (there is no download URL), and
// the print view is HTML for the browser's print dialog — so the portal worker
// opens template_print.php as our logged-in web session and saves it as PDF,
// which is exactly what "Print → Save as PDF" does in Chrome.
// ---------------------------------------------------------------------------
const BP_QUOTE_TEMPLATE_ID = Number(process.env.BP_QUOTE_TEMPLATE_ID) || 13;   // "TuffShop Quote"

async function brightpearlQuotePdf(orderId) {
  const id = Number(orderId);
  if (!id) throw Object.assign(new Error('orderId required'), { status: 400 });
  const workerUrl = process.env.STERLING_WORKER_URL || 'https://portal-order-worker.onrender.com';
  const secret = process.env.STERLING_WORKER_SECRET || '';
  const orders = await bpLive('GET', `/order-service/order/${id}`) || [];
  const order = orders[0];
  if (!order) throw Object.assign(new Error(`Order ${id} not found in Brightpearl`), { status: 404 });
  const contactId = order.parties?.customer?.contactId;
  if (!contactId) throw Object.assign(new Error(`Order ${id} has no customer contact`), { status: 422 });
  const url = `${BP_WEB_HOST}/template_print.php?template_id=${BP_QUOTE_TEMPLATE_ID}&oID=${id}&contacts_id=${contactId}&output=print`;

  // One retry with a fresh login: the worker tells us if the page came back as
  // the login form, which means our cached session lapsed.
  for (let attempt = 0; attempt < 2; attempt++) {
    const cookies = await bpWebExportCookies();
    const r = await fetch(`${workerUrl}/print-pdf`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'x-worker-secret': secret },
      body: JSON.stringify({ url, cookies }),
      signal: AbortSignal.timeout(90000),
    });
    const j = await r.json().catch(() => ({}));
    if (r.status === 401 && attempt === 0) { bpWebInvalidate(); continue; }
    if (!r.ok || !j.pdfBase64) throw Object.assign(new Error(j.error || `worker returned ${r.status}`), { status: 502 });
    const buf = Buffer.from(j.pdfBase64, 'base64');
    if (buf.slice(0, 5).toString() !== '%PDF-') throw Object.assign(new Error('worker did not return a PDF'), { status: 502 });
    return { buf, filename: `Quote-SO${id}.pdf`, order };
  }
  throw Object.assign(new Error('Brightpearl session could not be established'), { status: 502 });
}

// Preview / download the quote PDF — the "preview" link on the Quote Sent page.
app.get('/api/quote-chase/:orderId/quote.pdf', async (req, res) => {
  try {
    const { buf, filename } = await brightpearlQuotePdf(req.params.orderId);
    res.setHeader('Content-Type', 'application/pdf');
    res.setHeader('Content-Disposition', `${req.query.download ? 'attachment' : 'inline'}; filename="${filename}"`);
    res.send(buf);
  } catch (e) {
    console.error('[quote-pdf] failed:', e.message);
    res.status(e.status || 500).json({ error: e.message });
  }
});

// Upload a PDF to WhatsApp media for the given channel; returns the media id.
async function whatsAppUploadPdf(channel, buf, filename) {
  const token = process.env.WHATSAPP_TOKEN;
  const phoneNumberId = waPhoneNumberId(channel);
  const graphVersion = process.env.WHATSAPP_GRAPH_VERSION || "v21.0";
  const form = new FormData();
  form.append("messaging_product", "whatsapp");
  form.append("type", "application/pdf");
  form.append("file", new Blob([buf], { type: "application/pdf" }), filename);
  const upRes = await fetch(`https://graph.facebook.com/${graphVersion}/${phoneNumberId}/media`, {
    method: "POST", headers: { Authorization: `Bearer ${token}` }, body: form,
  });
  const upData = await upRes.json().catch(() => ({}));
  if (!upRes.ok || !upData?.id) {
    console.error("[whatsapp/media-upload] error:", JSON.stringify(upData?.error || upData));
    throw Object.assign(new Error(upData?.error?.message || `Media upload failed (${upRes.status})`), { status: 502 });
  }
  return upData.id;
}

// Send an approved message template from staff — the only way to open a
// conversation when the customer has not messaged us in the last 24h. Built
// for the sales number on the Quote Sent page, but channel-agnostic. Only
// templates with plain text BODY variables (and no header variable) are
// supported; the body is rendered server-side so the chat log shows what
// the customer actually received, not "[template]".
app.post("/api/whatsapp/send-template", requireHubForSales, async (req, res) => {
  const token = process.env.WHATSAPP_TOKEN;
  const channel = waChannelParam((req.body || {}).channel);
  const phoneNumberId = waPhoneNumberId(channel);
  if (!token || !phoneNumberId) {
    return res.status(503).json({ error: `WhatsApp ${channel} number not configured` });
  }
  const { phone, templateName, templateLang, bodyParams, sentBy, orderNumber, quoteOrderId, buttonParams } = req.body || {};
  const to = normaliseWhatsAppNumber(phone);
  if (!to) return res.status(400).json({ error: "A valid phone number is required" });
  const name = (templateName || "").toString().trim();
  if (!name) return res.status(400).json({ error: "templateName is required" });

  let tpl;
  try {
    const all = await fetchWhatsAppTemplates();
    tpl = all.find((t) => t.name === name && (!templateLang || t.language === templateLang))
       || all.find((t) => t.name === name);
  } catch (err) {
    return res.status(err.status || 500).json({ error: err.message });
  }
  if (!tpl) return res.status(404).json({ error: `Template "${name}" not found in the WhatsApp Business Account` });
  if (tpl.status !== "APPROVED") return res.status(409).json({ error: `Template "${name}" is ${tpl.status}, not APPROVED` });
  // A DOCUMENT header is filled with the quote PDF (quoteOrderId); any other
  // header variable/media is not something this send knows how to fill.
  const wantsQuote = tpl.headerFormat === "DOCUMENT";
  if (wantsQuote && !Number(quoteOrderId)) {
    return res.status(400).json({ error: `Template "${name}" has a document header — send it from a quote so the PDF can be attached` });
  }
  // A TEXT header CAN carry one variable, and now does: order_update is
  // "Hi {{1}}, there's a problem or we have an update on your order" with a
  // headline above it. Meta allows exactly one variable in a text header.
  // Anything else with a parameter (an IMAGE or VIDEO header) is still refused,
  // because there is nothing sensible to fill it with from here.
  const wantsHeaderText = tpl.headerFormat === "TEXT" && tpl.headerHasParam;
  const headerParams = Array.isArray((req.body || {}).headerParams)
    ? (req.body || {}).headerParams.map((v) => (v == null ? "" : String(v)).trim())
    : [];
  if (wantsHeaderText && (headerParams.length !== 1 || !headerParams[0])) {
    return res.status(400).json({ error: `Template "${name}" has a text header variable — pass headerParams: ["..."]` });
  }
  if (!wantsHeaderText && tpl.headerHasParam) {
    return res.status(400).json({ error: `Template "${name}" needs a header variable/media, which this send does not support` });
  }
  if (tpl.headerFormat && tpl.headerFormat !== "TEXT" && !wantsQuote) {
    return res.status(400).json({ error: `Template "${name}" needs a header variable/media, which this send does not support` });
  }
  const params = Array.isArray(bodyParams) ? bodyParams.map((v) => (v == null ? "" : String(v)).trim()) : [];
  if (params.length !== tpl.bodyParamCount || params.some((v) => !v)) {
    return res.status(400).json({ error: `Template "${name}" takes ${tpl.bodyParamCount} variable(s); all must be filled` });
  }
  // WhatsApp rejects newlines / tabs / 4+ spaces inside a variable.
  const clean = params.map((v) => v.replace(/\s+/g, " ").slice(0, 1024));
  const rendered = tpl.bodyText.replace(/\{\{(\d+)\}\}/g, (_, n) => clean[Number(n) - 1] ?? "");

  const graphVersion = process.env.WHATSAPP_GRAPH_VERSION || "v21.0";
  const components = clean.length
    ? [{ type: "body", parameters: clean.map((text) => ({ type: "text", text })) }]
    : [];
  // Link buttons with a variable (order_tracking's "Track parcel" -> /track/{{1}}): one value
  // each, in button order. Missing values refuse the send rather than sending a dead button.
  // The braces must be escaped: /{{1}}/ reads as "{ once, then }" and never matched, so the
  // button went without its value and WhatsApp refused every tracking send (#131008, to 16 Nov).
  const dynButtons = (tpl.buttons || []).map((b, i) => ({ ...b, index: i })).filter((b) => b.type === "URL" && /\{\{\d+\}\}/.test(b.url || ""));
  const bVals = Array.isArray(buttonParams) ? buttonParams.map((v) => String(v == null ? "" : v).trim()) : [];
  if (dynButtons.length && dynButtons.some((_, i) => !bVals[i])) {
    return res.status(400).json({ error: `Template "${name}" has a link button that needs a value - pass buttonParams` });
  }
  dynButtons.forEach((b, i) => components.push({ type: "button", sub_type: "url", index: String(b.index), parameters: [{ type: "text", text: bVals[i].slice(0, 200) }] }));
  if (wantsHeaderText) {
    // Same sanitising as the body: WhatsApp rejects newlines, tabs and runs of
    // spaces inside any variable, header included.
    components.unshift({
      type: "header",
      parameters: [{ type: "text", text: headerParams[0].replace(/\s+/g, " ").slice(0, 60) }],
    });
  }
  let quoteMediaId = null, quoteFilename = null;
  try {
    if (wantsQuote) {
      const { buf, filename } = await brightpearlQuotePdf(quoteOrderId);
      quoteFilename = filename;
      quoteMediaId = await whatsAppUploadPdf(channel, buf, filename);
      components.unshift({ type: "header", parameters: [{ type: "document", document: { id: quoteMediaId, filename } }] });
    }
    const gRes = await fetch(`https://graph.facebook.com/${graphVersion}/${phoneNumberId}/messages`, {
      method: "POST",
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
      body: JSON.stringify({
        messaging_product: "whatsapp",
        to,
        type: "template",
        template: { name: tpl.name, language: { code: tpl.language }, components },
      }),
    });
    const data = await gRes.json().catch(() => ({}));
    if (!gRes.ok) {
      const fbErr = data?.error?.message || `Graph API returned ${gRes.status}`;
      console.error("[whatsapp/send-template] Graph error:", JSON.stringify(data?.error || data));
      return res.status(502).json({ error: fbErr });
    }
    const messageId = data?.messages?.[0]?.id || null;
    await recordWhatsAppMessage({
      waMessageId: messageId,
      direction: "out",
      peerNumber: to,
      body: quoteFilename ? `📎 ${quoteFilename}\n${rendered}` : rendered,
      msgType: "template",
      status: "sent",
      orderNumber: (orderNumber || "").toString().trim().slice(0, 40) || null,
      mediaId: quoteMediaId,
      sentBy: (sentBy || "").toString().trim().slice(0, 120) || null,
      raw: { template: tpl.name, language: tpl.language, bodyParams: clean, quoteOrderId: wantsQuote ? Number(quoteOrderId) : null },
      channel,
    });
    res.json({ success: true, messageId, to, channel, template: tpl.name, rendered, attached: quoteFilename });
  } catch (err) {
    console.error("[whatsapp/send-template] error:", err.message);
    res.status(err.status || 500).json({ error: err.message });
  }
});

// Send an image to a customer (within the 24h service window). The operator
// uploads the bytes; we upload them to WhatsApp media, send an image message,
// and record it with the returned media id so the chat can render it back via
// the media proxy.
const WA_SEND_IMAGE_TYPES = ["image/jpeg", "image/png"];
app.post("/api/whatsapp/send-image", async (req, res) => {
  const token = process.env.WHATSAPP_TOKEN;
  const channel = waChannelParam((req.body || {}).channel);
  const phoneNumberId = waPhoneNumberId(channel);
  if (!token || !phoneNumberId) return res.status(503).json({ error: `WhatsApp ${channel} number not configured` });

  const { phone, imageBase64, mimeType, caption, sentBy } = req.body || {};
  const to = normaliseWhatsAppNumber(phone);
  if (!to) return res.status(400).json({ error: "A valid phone number is required" });
  const mime = (mimeType || "").toLowerCase();
  if (!imageBase64 || !WA_SEND_IMAGE_TYPES.includes(mime)) {
    return res.status(400).json({ error: "A JPEG or PNG image is required" });
  }
  const buf = Buffer.from(imageBase64, "base64");
  if (!buf.length) return res.status(400).json({ error: "Empty image" });
  if (buf.length > 5 * 1024 * 1024) return res.status(413).json({ error: "Image too large (max 5MB)" });

  const win = await whatsAppWindow(to, channel);
  if (!win.open) {
    return res.status(409).json({ error: "The 24-hour reply window has closed for this customer.", windowClosed: true });
  }

  const graphVersion = process.env.WHATSAPP_GRAPH_VERSION || "v21.0";
  const cap = (caption || "").toString().trim().slice(0, 1024);
  try {
    // 1) Upload the media to get a reusable id.
    const form = new FormData();
    form.append("messaging_product", "whatsapp");
    form.append("type", mime);
    form.append("file", new Blob([buf], { type: mime }), mime === "image/png" ? "image.png" : "image.jpg");
    const upRes = await fetch(`https://graph.facebook.com/${graphVersion}/${phoneNumberId}/media`, {
      method: "POST",
      headers: { Authorization: `Bearer ${token}` },
      body: form,
    });
    const upData = await upRes.json().catch(() => ({}));
    if (!upRes.ok || !upData?.id) {
      console.error("[whatsapp/send-image] upload error:", JSON.stringify(upData?.error || upData));
      return res.status(502).json({ error: upData?.error?.message || `Media upload failed (${upRes.status})` });
    }
    const mediaId = upData.id;

    // 2) Send the image message referencing the uploaded media.
    const gRes = await fetch(`https://graph.facebook.com/${graphVersion}/${phoneNumberId}/messages`, {
      method: "POST",
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
      body: JSON.stringify({
        messaging_product: "whatsapp",
        to,
        type: "image",
        image: { id: mediaId, ...(cap ? { caption: cap } : {}) },
      }),
    });
    const data = await gRes.json().catch(() => ({}));
    if (!gRes.ok) {
      console.error("[whatsapp/send-image] Graph error:", JSON.stringify(data?.error || data));
      return res.status(502).json({ error: data?.error?.message || `Graph API returned ${gRes.status}` });
    }
    const messageId = data?.messages?.[0]?.id || null;
    await recordWhatsAppMessage({
      waMessageId: messageId,
      direction: "out",
      peerNumber: to,
      body: cap || null,
      msgType: "image",
      status: "sent",
      mediaId,
      sentBy: (sentBy || "").toString().trim().slice(0, 120) || null,
      channel,
    });
    res.json({ success: true, messageId, to });
  } catch (err) {
    console.error("[whatsapp/send-image] error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// Send a PDF document to a customer (within the 24h service window). Mirrors
// send-image: the operator uploads the bytes, we upload them to WhatsApp media,
// send a document message (with the original filename + any typed caption), and
// record it with the returned media id so the chat shows a "📎 Open document"
// link via the media proxy.
const WA_SEND_DOC_TYPES = ["application/pdf"];
app.post("/api/whatsapp/send-document", requireHubForSales, async (req, res) => {
  const token = process.env.WHATSAPP_TOKEN;
  const channel = waChannelParam((req.body || {}).channel);
  const phoneNumberId = waPhoneNumberId(channel);
  if (!token || !phoneNumberId) return res.status(503).json({ error: `WhatsApp ${channel} number not configured` });

  const { phone, fileBase64, mimeType, filename: filenameIn, caption, sentBy, quoteOrderId, orderNumber } = req.body || {};
  const to = normaliseWhatsAppNumber(phone);
  if (!to) return res.status(400).json({ error: "A valid phone number is required" });
  // Either the operator uploaded a PDF, or asked for the quote PDF of an order
  // (rendered from Brightpearl's print view via the portal worker).
  let buf, filename = filenameIn, mime = (mimeType || "").toLowerCase();
  if (Number(quoteOrderId)) {
    try {
      const q = await brightpearlQuotePdf(quoteOrderId);
      buf = q.buf; filename = filename || q.filename; mime = "application/pdf";
    } catch (e) {
      console.error("[whatsapp/send-document] quote pdf failed:", e.message);
      return res.status(e.status || 500).json({ error: `Could not produce the quote PDF: ${e.message}` });
    }
  } else {
    if (!fileBase64 || !WA_SEND_DOC_TYPES.includes(mime)) {
      return res.status(400).json({ error: "A PDF document is required" });
    }
    buf = Buffer.from(fileBase64, "base64");
  }
  if (!buf.length) return res.status(400).json({ error: "Empty document" });
  if (buf.length > 25 * 1024 * 1024) return res.status(413).json({ error: "Document too large (max 25MB)" });

  const win = await whatsAppWindow(to, channel);
  if (!win.open) {
    return res.status(409).json({ error: "The 24-hour reply window has closed for this customer.", windowClosed: true });
  }

  // Sanitise the display filename; WhatsApp shows it to the customer. Always
  // end in .pdf so it opens as a document on the recipient's device.
  let docName = (filename || "document.pdf").toString().trim().replace(/[\r\n"]/g, "").slice(0, 240) || "document.pdf";
  if (!/\.pdf$/i.test(docName)) docName += ".pdf";

  const graphVersion = process.env.WHATSAPP_GRAPH_VERSION || "v21.0";
  const cap = (caption || "").toString().trim().slice(0, 1024);
  try {
    // 1) Upload the media to get a reusable id.
    const form = new FormData();
    form.append("messaging_product", "whatsapp");
    form.append("type", mime);
    form.append("file", new Blob([buf], { type: mime }), docName);
    const upRes = await fetch(`https://graph.facebook.com/${graphVersion}/${phoneNumberId}/media`, {
      method: "POST",
      headers: { Authorization: `Bearer ${token}` },
      body: form,
    });
    const upData = await upRes.json().catch(() => ({}));
    if (!upRes.ok || !upData?.id) {
      console.error("[whatsapp/send-document] upload error:", JSON.stringify(upData?.error || upData));
      return res.status(502).json({ error: upData?.error?.message || `Media upload failed (${upRes.status})` });
    }
    const mediaId = upData.id;

    // 2) Send the document message referencing the uploaded media.
    const gRes = await fetch(`https://graph.facebook.com/${graphVersion}/${phoneNumberId}/messages`, {
      method: "POST",
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
      body: JSON.stringify({
        messaging_product: "whatsapp",
        to,
        type: "document",
        document: { id: mediaId, filename: docName, ...(cap ? { caption: cap } : {}) },
      }),
    });
    const data = await gRes.json().catch(() => ({}));
    if (!gRes.ok) {
      console.error("[whatsapp/send-document] Graph error:", JSON.stringify(data?.error || data));
      return res.status(502).json({ error: data?.error?.message || `Graph API returned ${gRes.status}` });
    }
    const messageId = data?.messages?.[0]?.id || null;
    await recordWhatsAppMessage({
      waMessageId: messageId,
      direction: "out",
      peerNumber: to,
      body: cap || docName,
      msgType: "document",
      status: "sent",
      mediaId,
      orderNumber: (orderNumber || "").toString().trim().slice(0, 40) || null,
      sentBy: (sentBy || "").toString().trim().slice(0, 120) || null,
      channel,
    });
    res.json({ success: true, messageId, to, attached: docName });
  } catch (err) {
    console.error("[whatsapp/send-document] error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// Conversation list — one row per customer number, newest activity first.
// Conversation list for ONE channel (?channel=proof|sales, default proof).
// Grouping is per channel too: the same customer on both numbers is two
// separate conversations, which is the whole point.
app.get("/api/whatsapp/conversations", requireHubForSales, async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: "Database not configured" });
  const channel = waChannelParam(req.query.channel);
  // Interpolated into the HAVING below, never into a value position — it is a
  // boolean derived here, not anything the caller supplies.
  const archived = String(req.query.archived || '') === '1';
  try {
    const r = await pool.query(`
      SELECT m.peer_number,
             MAX(m.created_at) AS last_at,
             COUNT(*) FILTER (
               WHERE m.direction = 'in' AND m.read_at IS NULL
                 AND m.dismissed_at IS NULL
             ) AS unread,
             MAX(m.created_at) FILTER (WHERE m.direction = 'in') AS last_in_at,
             -- Exclude auto-replies from "last message" derivation so the
             -- inbox preview and the Approval-History WhatsApp pill reflect
             -- the last human exchange, not the canned "proof-only" reply
             -- that fires after every inbound message.
             -- Each "latest X" is the first of an ordered aggregate over the same
             -- group (was 4 correlated subqueries per conversation: ~4,100 index
             -- lookups, 0.6s on the 0.1-CPU database, and the inbox polls it).
             (array_agg(m.body ORDER BY m.created_at DESC)
                FILTER (WHERE m.msg_type <> 'auto_reply'))[1] AS last_body,
             (array_agg(m.direction ORDER BY m.created_at DESC)
                FILTER (WHERE m.msg_type <> 'auto_reply'))[1] AS last_direction,
             (array_agg(m.order_number ORDER BY m.created_at DESC)
                FILTER (WHERE m.order_number IS NOT NULL))[1] AS order_number,
             -- The name on the customer's WhatsApp profile, captured from the
             -- webhook contacts[] block. For a sales chat with no quote this is
             -- the only name we have.
             (array_agg(m.raw->>'contactName' ORDER BY m.created_at DESC)
                FILTER (WHERE m.direction = 'in' AND m.raw->>'contactName' IS NOT NULL))[1] AS contact_name
        FROM whatsapp_messages m
       WHERE m.channel = $1
       GROUP BY m.peer_number
      -- Normally hide fully-dismissed conversations. ?archived=1 asks for
      -- exactly those instead, so the UI can offer an Archived view rather
      -- than archiving being a one-way trip into nowhere.
      HAVING ${archived ? 'NOT bool_or(m.dismissed_at IS NULL)' : 'bool_or(m.dismissed_at IS NULL)'}
       ORDER BY last_at DESC
    `, [channel]);
    const now = Date.now();
    const conversations = r.rows.map((row) => {
      const lastIn = row.last_in_at ? new Date(row.last_in_at).getTime() : null;
      const expiresAt = lastIn ? new Date(lastIn + 24 * 3600 * 1000) : null;
      return {
        phone: row.peer_number,
        lastAt: row.last_at,
        lastBody: row.last_body,
        lastDirection: row.last_direction,
        unread: Number(row.unread) || 0,
        orderNumber: row.order_number || null,
        contactName: row.contact_name || null,
        windowOpen: expiresAt ? expiresAt.getTime() > now : false,
        windowExpiresAt: expiresAt,
      };
    });
    res.json({ channel, conversations });
  } catch (err) {
    console.error("[whatsapp/conversations] error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// Proxy a WhatsApp media object so the chat can show images without storing
// them. Graph media ids aren't directly fetchable: first resolve the id to a
// short-lived signed URL, then fetch THAT with the bearer token. Streams the
// bytes straight back (and lets the browser cache for a few minutes).
app.get("/api/whatsapp/media/:mediaId", async (req, res) => {
  const token = process.env.WHATSAPP_TOKEN;
  if (!token) return res.status(503).send("WhatsApp not configured");
  const mediaId = req.params.mediaId;
  if (!/^\d+$/.test(mediaId)) return res.status(400).send("Bad media id");
  const graphVersion = process.env.WHATSAPP_GRAPH_VERSION || "v21.0";
  try {
    const metaRes = await fetch(
      `https://graph.facebook.com/${graphVersion}/${mediaId}`,
      { headers: { Authorization: `Bearer ${token}` } }
    );
    if (!metaRes.ok) {
      return res.status(metaRes.status === 404 ? 404 : 502).send("Media lookup failed");
    }
    const meta = await metaRes.json();
    if (!meta?.url) return res.status(404).send("No media url");
    const binRes = await fetch(meta.url, { headers: { Authorization: `Bearer ${token}` } });
    if (!binRes.ok) return res.status(502).send("Media fetch failed");
    res.setHeader("Content-Type", meta.mime_type || binRes.headers.get("content-type") || "application/octet-stream");
    res.setHeader("Cache-Control", "private, max-age=300");
    const buf = Buffer.from(await binRes.arrayBuffer());
    res.send(buf);
  } catch (err) {
    console.error("[whatsapp/media] error:", err.message);
    res.status(500).send("Media proxy error");
  }
});

// Full message thread for one customer number.
app.get("/api/whatsapp/conversations/:phone/messages", requireHubForSales, async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: "Database not configured" });
  const channel = waChannelParam(req.query.channel);
  try {
    const phone = req.params.phone;
    const r = await pool.query(
      `SELECT id, wa_message_id, direction, peer_number, body, msg_type,
              status, order_number, read_at, created_at, media_id, sent_by
         FROM whatsapp_messages
        WHERE peer_number = $1 AND channel = $2
        ORDER BY created_at ASC`,
      [phone, channel]
    );
    const win = await whatsAppWindow(phone, channel);
    res.json({ phone, channel, messages: r.rows, windowOpen: win.open, windowExpiresAt: win.expiresAt });
  } catch (err) {
    console.error("[whatsapp/messages] error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// Mark all inbound messages from a customer as read.
app.post("/api/whatsapp/conversations/:phone/read", requireHubForSales, async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: "Database not configured" });
  const channel = waChannelParam(req.query.channel || (req.body || {}).channel);
  try {
    await pool.query(
      `UPDATE whatsapp_messages
          SET read_at = NOW()
        WHERE peer_number = $1 AND channel = $2 AND direction = 'in' AND read_at IS NULL`,
      [req.params.phone, channel]
    );
    res.json({ success: true });
  } catch (err) {
    console.error("[whatsapp/read] error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// Dismiss a conversation — stamps every current row for the peer so it
// drops out of the conversation list (and the Unmatched panel). A later
// inbound message has dismissed_at NULL, so the conversation resurfaces.
app.post("/api/whatsapp/conversations/:phone/dismiss", requireHubForSales, async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: "Database not configured" });
  const channel = waChannelParam(req.query.channel || (req.body || {}).channel);
  try {
    await pool.query(
      `UPDATE whatsapp_messages
          SET dismissed_at = NOW()
        WHERE peer_number = $1 AND channel = $2 AND dismissed_at IS NULL`,
      [req.params.phone, channel]
    );
    res.json({ success: true });
  } catch (err) {
    console.error("[whatsapp/dismiss] error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// Un-archive: bring a dismissed conversation back into the list.
//
// Dismissing was one-way, which is fine for a proof chat you are finished with
// and wrong for an archive — archiving something you cannot get back is just
// deleting it with extra steps.
app.post("/api/whatsapp/conversations/:phone/restore", requireHubForSales, async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: "Database not configured" });
  const channel = waChannelParam(req.query.channel || (req.body || {}).channel);
  try {
    const r = await pool.query(
      `UPDATE whatsapp_messages
          SET dismissed_at = NULL
        WHERE peer_number = $1 AND channel = $2 AND dismissed_at IS NOT NULL`,
      [req.params.phone, channel]
    );
    res.json({ success: true, restored: r.rowCount });
  } catch (err) {
    console.error("[whatsapp/restore] error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// Mark a conversation UNREAD again — "I have not really dealt with this."
//
// Only the most recent inbound message is un-read, deliberately. Clearing
// read_at on every inbound would put a badge of 47 on a long conversation,
// when what the person meant was "there is something here to come back to".
// WhatsApp shows a plain dot for this; one is the closest honest count.
app.post("/api/whatsapp/conversations/:phone/unread", requireHubForSales, async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: "Database not configured" });
  const channel = waChannelParam(req.query.channel || (req.body || {}).channel);
  try {
    const r = await pool.query(
      `UPDATE whatsapp_messages
          SET read_at = NULL
        WHERE id = (
          SELECT id FROM whatsapp_messages
           WHERE peer_number = $1 AND channel = $2 AND direction = 'in'
             AND dismissed_at IS NULL
           ORDER BY created_at DESC LIMIT 1
        )`,
      [req.params.phone, channel]
    );
    if (!r.rowCount) {
      // Nothing inbound to un-read: an outbound-only chat cannot be unread.
      return res.status(409).json({ error: "Nothing from the customer to mark unread" });
    }
    res.json({ success: true });
  } catch (err) {
    console.error("[whatsapp/unread] error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// Lightweight: every order number that has ever had an approval session,
// regardless of age or status. Used by the Approval-History UI to decide
// whether an incoming WhatsApp conversation is "matched" — the full
// /api/approval-sessions list is capped at LIMIT 200, so old-but-genuine
// orders would otherwise be mis-classed as Unmatched once they age out of
// that window. Returns just the distinct order numbers (no PDFs, items or
// row payload), so it stays cheap even with thousands of sessions.
//
// NOTE: must be registered BEFORE the "/:sessionId" route below, or Express
// would capture "order-numbers" as a sessionId and try to load it as a UUID.
app.get("/api/approval-sessions/order-numbers", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const r = await pool.query(
      `SELECT DISTINCT order_number
         FROM approval_sessions
        WHERE order_number IS NOT NULL AND order_number <> ''`
    );
    res.json({ success: true, orderNumbers: r.rows.map((row) => row.order_number) });
  } catch (err) {
    console.error("[approval] order-numbers failed:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// Read-only DB bloat diagnostics: per-table sizes + what's actually taking
// space inside approval_sessions (PDFs vs logos vs signatures, and how much is
// on pending sessions the purge can't touch). Defined BEFORE /:sessionId so
// "db-stats" isn't parsed as a session UUID.
app.get("/api/approval-sessions/db-stats", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const db = await pool.query(
      `SELECT pg_size_pretty(pg_database_size(current_database())) AS db_size`
    );
    const tables = await pool.query(
      `SELECT relname AS table,
              pg_size_pretty(pg_total_relation_size(c.oid)) AS total,
              pg_size_pretty(pg_total_relation_size(c.oid) - pg_relation_size(c.oid)) AS toast_and_index
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public' AND c.relkind = 'r'
        ORDER BY pg_total_relation_size(c.oid) DESC
        LIMIT 12`
    );
    const breakdown = await pool.query(
      `SELECT count(*) AS rows,
              count(pdf_data) AS rows_with_pdf,
              count(*) FILTER (WHERE pdf_data IS NOT NULL AND status = 'pending') AS pending_with_pdf,
              count(*) FILTER (WHERE pdf_data IS NOT NULL AND status IN ('approved','changes_requested','archived')) AS completed_with_pdf,
              pg_size_pretty(COALESCE(sum(length(pdf_data)), 0)) AS pdf_live_total,
              pg_size_pretty(COALESCE(sum(COALESCE(length(primary_logo_data),0)
                                        + COALESCE(length(promo_logo_dark_data),0)
                                        + COALESCE(length(promo_logo_light_data),0)), 0)) AS logo_live_total,
              pg_size_pretty(COALESCE(sum(COALESCE(length(signature_data),0)), 0)) AS signature_live_total,
              min(created_at) AS oldest, max(created_at) AS newest
         FROM approval_sessions`
    );
    const deadrows = await pool.query(
      `SELECT relname AS table, n_live_tup AS live_rows, n_dead_tup AS dead_rows, last_autovacuum
         FROM pg_stat_user_tables
        ORDER BY n_dead_tup DESC
        LIMIT 8`
    );
    // The Render "storage" metric = whole Postgres disk (all DBs + WAL), not
    // just this DB. Surface those so a gap vs db_size is explained (usually a
    // WAL spike after VACUUM FULL, which recycles on the next checkpoint).
    let databases = null, wal = null;
    try {
      const r = await pool.query(
        `SELECT datname, pg_size_pretty(pg_database_size(datname)) AS size, pg_database_size(datname) AS bytes
           FROM pg_database ORDER BY pg_database_size(datname) DESC`
      );
      databases = r.rows;
    } catch (e) { databases = `unavailable: ${e.message}`; }
    try {
      const r = await pool.query(
        `SELECT pg_size_pretty(COALESCE(sum(size),0)) AS wal_total, count(*) AS wal_files FROM pg_ls_waldir()`
      );
      wal = r.rows[0];
    } catch (e) { wal = `unavailable: ${e.message}`; }
    res.json({ db_size: db.rows[0].db_size, databases, wal, approval_breakdown: breakdown.rows[0], tables: tables.rows, dead_tuples: deadrows.rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Get approval session metadata
app.get("/api/approval-sessions/:sessionId", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });

  try {
    const { sessionId } = req.params;

    const sessionResult = await pool.query(
      `SELECT id, order_number, customer_name, recipient_name, logo_positions,
              status, created_at, completed_at, opened_at, promo_offer_disabled
       FROM approval_sessions WHERE id = $1`,
      [sessionId]
    );

    if (sessionResult.rows.length === 0) {
      return res.status(404).json({ error: "Session not found" });
    }

    const session = sessionResult.rows[0];

    // Record first-open timestamp (only if not already set, and only for pending sessions)
    if (!session.opened_at && session.status === "pending") {
      try {
        await pool.query(`UPDATE approval_sessions SET opened_at = NOW() WHERE id = $1 AND opened_at IS NULL`, [sessionId]);
      } catch {}
    }

    const itemsResult = await pool.query(
      `SELECT id, position_index, label, page_number, status, rejection_reason, reviewed_at
       FROM approval_items WHERE session_id = $1 ORDER BY position_index`,
      [sessionId]
    );

    res.json({
      success: true,
      session: {
        id: session.id,
        orderNumber: session.order_number,
        customerName: session.customer_name,
        recipientName: session.recipient_name,
        logoPositions: session.logo_positions,
        status: session.status,
        createdAt: session.created_at,
        completedAt: session.completed_at,
        promoOfferDisabled: session.promo_offer_disabled === true,
        items: itemsResult.rows.map((item) => ({
          id: item.id,
          positionIndex: item.position_index,
          label: item.label,
          pageNumber: item.page_number,
          status: item.status,
          rejectionReason: item.rejection_reason,
          reviewedAt: item.reviewed_at,
        })),
      },
    });
  } catch (err) {
    console.error("Get approval session error:", err);
    res.status(500).json({ error: err.message });
  }
});

// Stream PDF for approval session
app.get("/api/approval-sessions/:sessionId/pdf", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });

  try {
    const { sessionId } = req.params;
    const result = await pool.query(
      `SELECT pdf_data FROM approval_sessions WHERE id = $1`,
      [sessionId]
    );

    if (result.rows.length === 0) {
      return res.status(404).json({ error: "Session not found" });
    }

    if (!result.rows[0].pdf_data) {
      return res.status(410).json({ error: "PDF has been removed after approval" });
    }

    res.setHeader("Content-Type", "application/pdf");
    res.setHeader("Content-Disposition", "inline");
    res.send(result.rows[0].pdf_data);
  } catch (err) {
    console.error("Get approval PDF error:", err);
    res.status(500).json({ error: err.message });
  }
});

// Submit all reviews
app.post("/api/approval-sessions/:sessionId/submit", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });

  try {
    const { sessionId } = req.params;
    const { items, approverName, signatureData } = req.body;

    if (!items?.length) {
      return res.status(400).json({ error: "items array is required" });
    }

    const sessionCheck = await pool.query(
      `SELECT status FROM approval_sessions WHERE id = $1`,
      [sessionId]
    );
    if (sessionCheck.rows.length === 0) {
      return res.status(404).json({ error: "Session not found" });
    }
    if (sessionCheck.rows[0].status !== "pending") {
      return res.status(400).json({ error: "Session already completed" });
    }

    for (const item of items) {
      await pool.query(
        `UPDATE approval_items
         SET status = $1, rejection_reason = $2, reviewed_at = NOW()
         WHERE id = $3 AND session_id = $4`,
        [item.status, item.rejectionReason || null, item.itemId, sessionId]
      );
    }

    const allItems = await pool.query(
      `SELECT status FROM approval_items WHERE session_id = $1`,
      [sessionId]
    );
    const hasRejected = allItems.rows.some((i) => i.status === "rejected");
    const allReviewed = allItems.rows.every((i) => i.status !== "pending");

    let sessionStatus = "pending";
    let completedAt = null;
    if (allReviewed) {
      sessionStatus = hasRejected ? "changes_requested" : "approved";
      // Set status + clear the PDF data + capture submitter IP + approver info
      const submitterIp = req.headers["x-forwarded-for"]?.split(",")[0]?.trim() || req.socket?.remoteAddress || null;
      const upd = await pool.query(
        `UPDATE approval_sessions SET status = $1, completed_at = NOW(), submitter_ip = $3, approver_name = $4, signature_data = $5 WHERE id = $2 RETURNING completed_at`,
        [sessionStatus, sessionId, submitterIp, approverName || null, signatureData || null]
      );
      completedAt = upd.rows[0]?.completed_at || null;
    }

    res.json({ success: true, sessionStatus, completedAt });

    // Send email notification to the person who created this proof (async, don't block response)
    if (allReviewed && process.env.SMTP_PASS) {
      try {
        // Get session details including created_by and PDF
        const sessionData = await pool.query(
          `SELECT customer_name, order_number, created_by, pdf_data, logo_positions, approver_name, signature_data, submitter_ip FROM approval_sessions WHERE id = $1`,
          [sessionId]
        );
        const sess = sessionData.rows[0];
        if (!sess) throw new Error("Session not found");

        // Route email based on who created the proof (uses the shared
        // operator email map so adding new operators only needs one edit).
        const recipientEmail = operatorEmailFor(sess.created_by);

        // Get item results
        const itemResults = await pool.query(
          `SELECT label, status, rejection_reason FROM approval_items WHERE session_id = $1 ORDER BY position_index`,
          [sessionId]
        );

        const statusLabel = sessionStatus === "approved" ? "APPROVED" : "CHANGES REQUESTED";
        const statusColor = sessionStatus === "approved" ? "#48C549" : "#dc0032";

        const itemRows = itemResults.rows.map((item) => {
          const icon = item.status === "approved" ? "&#10003;" : "&#10007;";
          const color = item.status === "approved" ? "#48C549" : "#dc0032";
          return `<tr>
            <td style="padding:6px 8px;border-bottom:1px solid #eee;color:${color};font-size:16px">${icon}</td>
            <td style="padding:6px 8px;border-bottom:1px solid #eee">${item.label}</td>
            <td style="padding:6px 8px;border-bottom:1px solid #eee;color:#888;font-size:12px">${item.rejection_reason || ""}</td>
          </tr>`;
        }).join("");

        // Generate signed PDF for attachment if PDF data exists
        let attachments = [];
        if (sess.pdf_data) {
          try {
            const pdfDoc = await PDFDocument.load(sess.pdf_data);
            const pages = pdfDoc.getPages();
            const positions = typeof sess.logo_positions === 'string' ? JSON.parse(sess.logo_positions) : sess.logo_positions;

            // Add signature stamp (same logic as download endpoint)
            let sigImage = null;
            if (sess.signature_data) {
              try {
                const sigBase64 = sess.signature_data.replace(/^data:image\/png;base64,/, '');
                sigImage = await pdfDoc.embedPng(Buffer.from(sigBase64, 'base64'));
              } catch {}
            }

            const stampW = 150, stampH = 50;
            const stampX = 179 + 373 - stampW, stampY = 296;
            const yellow = rgb(0.95, 0.82, 0.08), black = rgb(0, 0, 0);

            const stampedPages = new Set();
            for (const pos of (positions || [])) {
              const pageIdx = (pos.page || 1) - 1;
              if (pageIdx >= pages.length || stampedPages.has(pageIdx)) continue;
              stampedPages.add(pageIdx);
              const page = pages[pageIdx];
              page.drawRectangle({ x: stampX, y: stampY, width: stampW, height: stampH, borderColor: yellow, borderWidth: 2, color: rgb(1, 1, 1), opacity: 0.25 });
              if (sigImage) {
                const sigDims = sigImage.scale(1);
                const sigScale = Math.min((stampW - 8) / sigDims.width, (stampH - 14) / sigDims.height);
                page.drawImage(sigImage, { x: stampX + (stampW - sigDims.width * sigScale) / 2, y: stampY + 14 + ((stampH - 14) - sigDims.height * sigScale) / 2, width: sigDims.width * sigScale, height: sigDims.height * sigScale });
              }
              if (sess.approver_name) page.drawText(sess.approver_name, { x: stampX + 4, y: stampY + 4, size: 6, color: black });
              if (sess.submitter_ip) page.drawText(sess.submitter_ip, { x: stampX + stampW - 4 - (sess.submitter_ip.length * 3.2), y: stampY + 4, size: 6, color: black });
            }

            const signedPdfBytes = await pdfDoc.save();
            const filename = `${sess.customer_name || "Customer"}-${sess.order_number || "proof"}-Signed.pdf`;
            attachments = [{ filename, content: Buffer.from(signedPdfBytes), contentType: "application/pdf" }];
          } catch (pdfErr) {
            console.error("Failed to generate signed PDF for email:", pdfErr.message);
          }
        }

        const transporter = nodemailer.createTransport({
          host: process.env.SMTP_SERVER || "mail-eu.smtp2go.com",
          port: parseInt(process.env.SMTP_PORT || "2525"),
          secure: false,
          auth: { user: process.env.SMTP_USERNAME || "tuffshop.co.uk", pass: process.env.SMTP_PASS },
        });

        await transporter.sendMail({
          from: `"Tuffshop Proof Approvals" <${process.env.PROOF_SENDER_EMAIL || "proofapprovals@tuffshop.co.uk"}>`,
          to: recipientEmail,
          subject: `Proof ${statusLabel} — ${sess.customer_name || "Customer"}${sess.order_number ? ` (Order ${sess.order_number})` : ""}`,
          html: `
            <div style="font-family:Arial,sans-serif;max-width:600px;margin:0 auto">
              <div style="background:#000;color:#fff;padding:16px 20px;border-bottom:3px solid ${statusColor}">
                <h2 style="margin:0;font-size:18px">Proof ${statusLabel}</h2>
              </div>
              <div style="padding:20px">
                <p><strong>Customer:</strong> ${sess.customer_name || "N/A"}</p>
                ${sess.order_number ? `<p><strong>Order:</strong> ${sess.order_number}</p>` : ""}
                ${sess.approver_name ? `<p><strong>Approved by:</strong> ${sess.approver_name}</p>` : ""}
                ${sess.submitter_ip ? `<p><strong>IP:</strong> ${sess.submitter_ip}</p>` : ""}
                <table style="width:100%;border-collapse:collapse;margin-top:16px">
                  <thead><tr style="background:#f5f5f5">
                    <th style="padding:6px 8px;text-align:left;width:30px"></th>
                    <th style="padding:6px 8px;text-align:left">Logo</th>
                    <th style="padding:6px 8px;text-align:left">Notes</th>
                  </tr></thead>
                  <tbody>${itemRows}</tbody>
                </table>
                ${attachments.length > 0 ? '<p style="color:#888;font-size:12px;margin-top:16px">Signed PDF attached.</p>' : ""}
              </div>
            </div>
          `,
          attachments,
        });
        console.log(`Proof approval email sent to ${recipientEmail} (created by ${sess.created_by})`);
      } catch (emailErr) {
        console.error("Failed to send approval notification email:", emailErr.message);
      }
    }
  } catch (err) {
    console.error("Submit approval error:", err);
    res.status(500).json({ error: err.message });
  }
});

// Purge PDF data from signed/completed sessions older than 14 days (or past an
// explicit pdf_delete_after). Pending sessions keep their PDF indefinitely
// (customer hasn't responded yet). NOTE: nulling the BYTEA frees space for reuse
// inside Postgres but does NOT shrink the on-disk files — run VACUUM FULL
// approval_sessions once to actually return that space to the OS.
async function purgeOldApprovalPdfs() {
  if (!pool) return 0;
  // Purge the PDF blob from any NON-pending session older than 14 days. We use
  // COALESCE(completed_at, created_at) because completed_at is NULL on archived
  // / older sessions, which previously let them escape the purge forever (the
  // root cause of the DB bloat). Pending sessions keep their PDF (customer
  // hasn't responded yet). The pdf_delete_after branch handles the 24h-after-
  // archive fast path.
  const result = await pool.query(
    `UPDATE approval_sessions SET pdf_data = NULL, pdf_delete_after = NULL
     WHERE pdf_data IS NOT NULL AND (
       (status <> 'pending' AND COALESCE(completed_at, created_at) < NOW() - INTERVAL '14 days')
       OR (pdf_delete_after IS NOT NULL AND pdf_delete_after < NOW())
     )
     RETURNING id`
  );
  return result.rowCount;
}

app.post("/api/approval-sessions/cleanup", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const cleaned = await purgeOldApprovalPdfs();
    res.json({ success: true, cleaned });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// One-off disk reclaim: VACUUM FULL rewrites approval_sessions (+ its TOAST blob
// storage) into fresh files, returning dead space to the OS — the only way to
// actually shrink the on-disk size after purging PDFs. Takes an ACCESS EXCLUSIVE
// lock (approvals pause for the duration) and needs free disk ~= the live data
// size to write the new copy. Run after a purge, during a quiet period.
app.post("/api/approval-sessions/vacuum", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  const client = await pool.connect();
  try {
    await client.query("SET statement_timeout = 0"); // VACUUM FULL may take minutes
    const before = await client.query(`SELECT pg_size_pretty(pg_total_relation_size('approval_sessions')) AS s`);
    await client.query("VACUUM (FULL, ANALYZE) approval_sessions");
    const after = await client.query(`SELECT pg_size_pretty(pg_total_relation_size('approval_sessions')) AS s`);
    res.json({ success: true, before: before.rows[0].s, after: after.rows[0].s });
  } catch (err) {
    res.status(500).json({ error: err.message });
  } finally {
    client.release();
  }
});

// Public: serve a logo variant for the approval session so the
// customer-facing promo panel can overlay it onto promo item images.
// Variant 'dark', 'light', or 'primary' (fallback). For dark/light,
// falls back to primary if the requested variant wasn't uploaded.
app.get("/api/approval-sessions/:sessionId/promo-logo/:variant", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  const variant = req.params.variant;
  if (!['dark', 'light', 'primary', 'auto'].includes(variant)) {
    return res.status(400).json({ error: 'variant must be dark, light, primary or auto' });
  }
  try {
    const result = await pool.query(
      `SELECT primary_logo_data, primary_logo_mime,
              promo_logo_dark_data, promo_logo_dark_mime,
              promo_logo_light_data, promo_logo_light_mime
         FROM approval_sessions WHERE id = $1`,
      [req.params.sessionId]
    );
    if (result.rowCount === 0) return res.status(404).end();
    const row = result.rows[0];
    let data = null, mime = null;
    if (variant === 'dark' && row.promo_logo_dark_data) {
      data = row.promo_logo_dark_data; mime = row.promo_logo_dark_mime;
    } else if (variant === 'light' && row.promo_logo_light_data) {
      data = row.promo_logo_light_data; mime = row.promo_logo_light_mime;
    }
    // Fallback to primary if the dedicated variant wasn't uploaded.
    if (!data && row.primary_logo_data) {
      data = row.primary_logo_data; mime = row.primary_logo_mime;
    }
    if (!data) return res.status(404).end();
    res.setHeader("Content-Type", mime || "image/png");
    res.setHeader("Cache-Control", "public, max-age=3600");
    res.send(Buffer.from(data));
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Backwards-compatible primary endpoint.
app.get("/api/approval-sessions/:sessionId/primary-logo", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const result = await pool.query(
      `SELECT primary_logo_data, primary_logo_mime FROM approval_sessions WHERE id = $1`,
      [req.params.sessionId]
    );
    if (result.rowCount === 0 || !result.rows[0].primary_logo_data) {
      return res.status(404).end();
    }
    const { primary_logo_data, primary_logo_mime } = result.rows[0];
    res.setHeader("Content-Type", primary_logo_mime || "image/png");
    res.setHeader("Cache-Control", "public, max-age=3600");
    res.send(Buffer.from(primary_logo_data));
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Admin-only: allow setting/updating the primary logo on an existing
// session (so we can backfill or replace later if needed). Body:
// { primaryLogoBase64, primaryLogoMime }
app.post("/api/approval-sessions/:sessionId/primary-logo", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const { primaryLogoBase64, primaryLogoMime } = req.body || {};
    if (!primaryLogoBase64) return res.status(400).json({ error: "primaryLogoBase64 required" });
    const buf = Buffer.from(primaryLogoBase64, "base64");
    await pool.query(
      `UPDATE approval_sessions SET primary_logo_data = $1, primary_logo_mime = $2 WHERE id = $3`,
      [buf, primaryLogoMime || "image/png", req.params.sessionId]
    );
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Download signed PDF — overlays signature stamp on each logo box
app.get("/api/approval-sessions/:sessionId/download", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const { sessionId } = req.params;
    const result = await pool.query(
      `SELECT pdf_data, customer_name, order_number, approver_name, signature_data, submitter_ip, logo_positions FROM approval_sessions WHERE id = $1`,
      [sessionId]
    );
    if (result.rows.length === 0) return res.status(404).json({ error: "Session not found" });
    if (!result.rows[0].pdf_data) return res.status(410).json({ error: "PDF no longer available" });

    const { pdf_data, customer_name, order_number, approver_name, signature_data, submitter_ip, logo_positions } = result.rows[0];
    const filename = `${customer_name || "Customer"}-${order_number || "proof"}-Signed.pdf`;

    // Overlay signature stamp on each logo box
    let finalPdfBytes = pdf_data;
    if (approver_name || signature_data) {
      try {
        const pdfDoc = await PDFDocument.load(pdf_data);
        const pages = pdfDoc.getPages();
        const positions = typeof logo_positions === 'string' ? JSON.parse(logo_positions) : logo_positions;

        // Embed signature image if available
        let sigImage = null;
        if (signature_data) {
          try {
            const sigBase64 = signature_data.replace(/^data:image\/png;base64,/, '');
            const sigBytes = Buffer.from(sigBase64, 'base64');
            sigImage = await pdfDoc.embedPng(sigBytes);
          } catch {}
        }

        // Stamp dimensions and position — bottom-right of the product image area
        // Product image area: x:179, y:296, width:373, height:373
        const stampW = 150;
        const stampH = 50;
        const stampX = 179 + 373 - stampW; // right-aligned within image area
        const stampY = 296; // bottom of image area
        const borderW = 2;
        const yellow = rgb(0.95, 0.82, 0.08);
        const black = rgb(0, 0, 0);

        // Draw stamp once per page
        const stampedPages = new Set();
        for (const pos of (positions || [])) {
          const pageIdx = (pos.page || 1) - 1;
          if (pageIdx >= pages.length || stampedPages.has(pageIdx)) continue;
          stampedPages.add(pageIdx);
          const page = pages[pageIdx];

          // Yellow border rectangle
          page.drawRectangle({
            x: stampX, y: stampY, width: stampW, height: stampH,
            borderColor: yellow, borderWidth: borderW,
            color: rgb(1, 1, 1), opacity: 0.25,
          });

          // Signature image (top portion)
          if (sigImage) {
            const sigAreaH = stampH - 14;
            const sigDims = sigImage.scale(1);
            const sigScale = Math.min((stampW - 8) / sigDims.width, sigAreaH / sigDims.height);
            const sigW = sigDims.width * sigScale;
            const sigH = sigDims.height * sigScale;
            page.drawImage(sigImage, {
              x: stampX + (stampW - sigW) / 2,
              y: stampY + 14 + (sigAreaH - sigH) / 2,
              width: sigW, height: sigH,
            });
          }

          // Name (bottom-left) and IP (bottom-right)
          if (approver_name) {
            page.drawText(approver_name, {
              x: stampX + 4, y: stampY + 4, size: 6, color: black,
            });
          }
          if (submitter_ip) {
            const ipText = submitter_ip;
            const ipX = stampX + stampW - 4 - (ipText.length * 3.2);
            page.drawText(ipText, {
              x: ipX, y: stampY + 4, size: 6, color: black,
            });
          }
        }

        finalPdfBytes = await pdfDoc.save();
      } catch (stampErr) {
        console.error("Stamp overlay failed, serving unsigned PDF:", stampErr);
        // Fallback: serve original PDF without stamp
      }
    }

    res.setHeader("Content-Type", "application/pdf");
    res.setHeader("Content-Disposition", `attachment; filename="${filename}"`);
    res.send(Buffer.from(finalPdfBytes));

    // Mark for deletion in 24 hours
    await pool.query(`UPDATE approval_sessions SET pdf_delete_after = NOW() + INTERVAL '24 hours' WHERE id = $1`, [sessionId]);
  } catch (err) {
    console.error("Download signed PDF error:", err);
    res.status(500).json({ error: err.message });
  }
});

// Archive a session
app.put("/api/approval-sessions/:sessionId/archive", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const { sessionId } = req.params;
    await pool.query(
      `UPDATE approval_sessions SET status = 'archived' WHERE id = $1`,
      [sessionId]
    );
    res.json({ success: true });
  } catch (err) {
    console.error("Archive session error:", err);
    res.status(500).json({ error: err.message });
  }
});

// List sessions
// Append a resend event to the session's resend_log. Frontend calls
// this after a successful /api/whatsapp/send-proof or /api/proof/send-email
// triggered from the Approval History "Resend" button so the timeline
// metadata gets updated.
// Body: { channel: 'whatsapp' | 'email', recipient: string, sentBy?: string }
app.post("/api/approval-sessions/:sessionId/log-resend", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });
  try {
    const { sessionId } = req.params;
    const { channel, recipient, sentBy } = req.body || {};
    if (!channel || !recipient) {
      return res.status(400).json({ error: "channel and recipient required" });
    }
    if (!['whatsapp', 'email'].includes(channel)) {
      return res.status(400).json({ error: "channel must be 'whatsapp' or 'email'" });
    }
    const entry = { channel, recipient, sentBy: sentBy || null, ts: new Date().toISOString() };
    const r = await pool.query(
      `UPDATE approval_sessions
          SET resend_log = COALESCE(resend_log, '[]'::jsonb) || $1::jsonb
        WHERE id = $2
        RETURNING resend_log`,
      [JSON.stringify(entry), sessionId]
    );
    if (r.rowCount === 0) return res.status(404).json({ error: "session not found" });
    res.json({ success: true, resendLog: r.rows[0].resend_log });
  } catch (err) {
    console.error("[approval] log-resend failed:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// GET /api/proof-gate/email?user=harry - unread count of that person's inbox for the Mock Up
// Creator's approvals-first gate (Dec, 21 Oct 2026). Only the people listed here, and only a
// count: no mail is read. Graph refusing the mailbox comes back as ok:false so the page can
// fail open rather than lock someone out over a permissions problem.
const PROOF_GATE_MAILBOXES = { harry: "harry.b@tuffshop.co.uk" }; // harry@ does not exist in M365
app.get("/api/proof-gate/email", async (req, res) => {
  const box = PROOF_GATE_MAILBOXES[String(req.query.user || "").trim().toLowerCase()];
  if (!box) return res.status(404).json({ ok: false, error: "no gate mailbox for that user" });
  try {
    // Inbox plus its subfolders: rules file mail into those and Outlook still shows it as unread.
    // Flagged ones don't count: a flag means "this needs a proof" and it's on the Proof Required
    // list instead (Dec, 21 Oct).
    const n = await inboxUnreadDeep(box);
    let flaggedUnread = 0, flagged = [], unread = null, counted = [];
    try {
      const fm = await flaggedMessages(box);
      flaggedUnread = fm.filter((m) => !m.isRead && n.folderIds.has(m.folderId)).length;
      // Count message by message: an unread email is covered by a flag on itself OR on any email
      // in its conversation - Outlook's conversation view flags only the newest one, so a flagged
      // thread's older unread emails were still locking Harry out (3 Dec 2026).
      try {
        const flaggedConv = new Set(fm.map((m) => m.conversationId).filter(Boolean));
        const um = (await unreadMessages(box, n.unreadFolderIds)).filter((m) => n.folderIds.has(m.folderId));
        const open = um.filter((m) => !m.flagged && !(m.conversationId && flaggedConv.has(m.conversationId)));
        unread = open.length;
        counted = open.map((m) => ({ subject: m.subject.slice(0, 80), receivedAt: m.receivedAt, other: m.other, flagStatus: m.flagStatus, categories: m.categories, alsoToSales: m.alsoToSales }));
      } catch (e) { console.error("[proof-gate] unread list failed, using folder counts:", e.message); }
      // What the Proof Required list sees: each flag and the order number it found (null = none).
      flagged = fm.map((m) => {
        const hit = /\b(?:SO\s*-?\s*)?([45]\d{5})\b/i.exec(`${m.subject} ${m.preview}`);
        return { subject: m.subject.slice(0, 80), receivedAt: m.receivedAt, read: m.isRead, order: hit ? Number(hit[1]) : null };
      });
    } catch (e) { console.error("[proof-gate] flagged lookup failed:", e.message); flagged = { error: e.message }; }
    res.json({ ok: true, unread: unread ?? Math.max(0, n.unread - flaggedUnread), flaggedUnread, folders: n.folders, counted, flagged });
  } catch (e) {
    console.error("[proof-gate] inbox count failed:", e.message);
    res.json({ ok: false, error: e.status === 403 || e.status === 404 ? "mailbox access not granted" : e.message });
  }
});

app.get("/api/approval-sessions", async (req, res) => {
  if (!pool) return res.status(503).json({ error: "Database not configured" });

  try {
    const { orderNumber, includeArchived, search } = req.query;
    const searchTerm = (search || "").trim();
    let query = `SELECT id, order_number, customer_name, recipient_name, status, created_at, completed_at, opened_at, submitter_ip, approver_name, signature_data, created_by, resend_log, (pdf_data IS NOT NULL) AS has_pdf
                 FROM approval_sessions`;
    const conditions = [];
    const params = [];

    // A targeted lookup (explicit order number, or a search term) must see the
    // whole table, not just the recent window the list view loads. Archived is
    // never excluded here: the point of searching an order is to find it even
    // once it has been archived, which is exactly the case that used to come
    // back empty.
    const isLookup = Boolean(orderNumber) || Boolean(searchTerm);

    if (!includeArchived && !isLookup) {
      conditions.push(`status != 'archived'`);
    }
    if (orderNumber) {
      params.push(orderNumber);
      conditions.push(`order_number = $${params.length}`);
    }
    if (searchTerm) {
      params.push(`%${searchTerm}%`);
      const p = `$${params.length}`;
      conditions.push(
        `(order_number ILIKE ${p} OR customer_name ILIKE ${p} OR recipient_name ILIKE ${p})`
      );
    }
    if (conditions.length) {
      query += ` WHERE ${conditions.join(" AND ")}`;
    }

    // Active sessions BEFORE archived so the 200-row cap can never crowd out a
    // live approved/changes_requested/pending session behind a pile of archived
    // rows (the frontend "Needs attention" filter reads this list and was
    // under-counting because archived rows filled the window).
    // Lookups rank purely by recency — the archived-last ordering exists to stop
    // archived rows crowding live ones out of the 200-row list window, which is
    // irrelevant when the result set is already narrowed to a match.
    query += isLookup
      ? ` ORDER BY created_at DESC LIMIT 200`
      : ` ORDER BY (status = 'archived') ASC, created_at DESC LIMIT 200`;

    const result = await pool.query(query, params);

    // Fetch every session's items in one round trip. This was previously a
    // query per session (200 sessions = 201 queries).
    const sessionIds = result.rows.map((r) => r.id);
    const itemsBySession = new Map();
    if (sessionIds.length) {
      const itemsResult = await pool.query(
        `SELECT id, session_id, label, status, rejection_reason FROM approval_items
         WHERE session_id = ANY($1) ORDER BY position_index`,
        [sessionIds]
      );
      for (const row of itemsResult.rows) {
        if (!itemsBySession.has(row.session_id)) itemsBySession.set(row.session_id, []);
        itemsBySession.get(row.session_id).push({
          id: row.id,
          label: row.label,
          status: row.status,
          rejection_reason: row.rejection_reason,
        });
      }
    }

    const sessions = await Promise.all(
      result.rows.map(async (session) => {
        return {
          id: session.id,
          orderNumber: session.order_number,
          customerName: session.customer_name,
          recipientName: session.recipient_name,
          status: session.status,
          createdAt: session.created_at,
          completedAt: session.completed_at,
          openedAt: session.opened_at,
          submitterIp: session.submitter_ip,
          approverName: session.approver_name,
          signatureData: session.signature_data,
          createdBy: session.created_by,
          hasPdf: session.has_pdf,
          resendLog: session.resend_log || [],
          items: itemsBySession.get(session.id) || [],
        };
      })
    );

    res.json({ success: true, sessions });
  } catch (err) {
    console.error("List approval sessions error:", err);
    res.status(500).json({ error: err.message });
  }
});

// Auto-purge old proof PDFs so approval_sessions doesn't grow unbounded.
// Runs ~30s after boot, then every 12h. (Disk only shrinks after a one-off
// VACUUM FULL approval_sessions — nulling alone just frees space for reuse.)
if (pool) {
  const runPdfPurge = () =>
    purgeOldApprovalPdfs()
      .then((n) => { if (n > 0) console.log(`[approval-cleanup] purged PDF data from ${n} old session(s)`); })
      .catch((err) => console.error('[approval-cleanup] failed:', err.message));
  setTimeout(runPdfPurge, 30 * 1000);
  setInterval(runPdfPurge, 12 * 60 * 60 * 1000);
}

// Keep print_queue in sync with the operator's saved "Prints Needed" filter via
// the web session — cheap, so refresh on boot then every 10 min. (The webhook,
// if set up, gives instant updates between refreshes.)
if (BRIGHTPEARL_API_TOKEN && BRIGHTPEARL_ACCOUNT_ID) {
  setTimeout(() => refreshPrintQueueFromFilter().catch((e) => console.error('[print-queue] boot filter refresh failed:', e.message)), 60 * 1000);
  setInterval(() => refreshPrintQueueFromFilter().catch((e) => console.error('[print-queue] filter refresh failed:', e.message)), 10 * 60 * 1000);
}

// ── Quote chase ───────────────────────────────────────────────────
// Chases a customer three times about a quote sitting in "Quote sent", then
// hands the job to the salesperson who raised it. Scheduling, wording and the
// stage machine live in quoteChase.js (pure + tested); this owns the polling,
// the database, the sending and the customer-facing response page.
//
// Env:
//   QUOTE_CHASE_ENABLED   "true" to poll at all              (default off)
//   QUOTE_CHASE_DRY_RUN   "true" to STOP sending             (default off — SENDS)
//   QUOTE_CHASE_STATUS_ID "Quote sent" status id             (default 18)
//   QUOTE_CHASE_SENDER    From: address                      (default noreply@tuffshop.co.uk)
//   PUBLIC_BASE_URL       origin used in the customer links  (default the Render host)
//
// The first poll SEEDS every quote already in the status as `seeded = true` and
// never chases it. There were 126 of them at build time, 71 over a month old and
// the oldest 646 days — emailing that backlog would do real damage. Only quotes
// that enter the status after go-live get the sequence.
// Sportswear runs as a separate operation with its own follow-up, so its quotes
// are neither chased nor shown here.
//   18 Tuff Sportswear · 27 Tuff Sportswear - Hunslet · 30 Tuff Sportswear - Sandal
// On the channel rather than the salesperson: it keeps the odd non-sportswear
// quote a sportswear rep raises inside the chase (Keith Taylor had one on
// Telephone Sales worth £3,150), and it catches sportswear quotes whoever raises
// them, which a per-person list would miss as soon as the team changes.
const QUOTE_CHASE_EXCLUDED_CHANNELS = String(process.env.QUOTE_CHASE_EXCLUDE_CHANNEL_IDS || '18,27,30')
  .split(',').map((s) => parseInt(s.trim(), 10)).filter((n) => Number.isFinite(n));
// Postgres needs a non-empty array for = ANY(); 0 is never a real channel id.
const quoteExcludedChannelsParam = () => (QUOTE_CHASE_EXCLUDED_CHANNELS.length ? QUOTE_CHASE_EXCLUDED_CHANNELS : [0]);
const quoteChannelOf = (o) => (o && o.assignment && o.assignment.current && o.assignment.current.channelId) || 0;

// 18 "Quote sent" and 60 "Order Confirmation Sent" are both waiting-on-the-customer
// states, so both are chased. Kept as a list so adding another is config, not code.
const QUOTE_CHASE_STATUS_IDS = String(process.env.QUOTE_CHASE_STATUS_IDS || '18,60')
  .split(',').map((x) => parseInt(x.trim(), 10)).filter((n) => Number.isFinite(n));
const QUOTE_CHASE_STATUS_ID = QUOTE_CHASE_STATUS_IDS[0];   // kept for the note lookup default

// Adding a status brings its entire existing backlog with it — 195 orders sat in
// status 60 the day it was added. Those are not new quotes, and isFirstRun is only
// true on the very first poll ever, so without this they would insert UNSEEDED and
// become chaseable. Anything that entered its status before this moment is seeded,
// exactly as the first-ever poll does. Move the date forward only when deliberately
// adopting another backlog.
const QUOTE_CHASE_SEED_BEFORE = new Date(process.env.QUOTE_CHASE_SEED_BEFORE || '2026-09-11T09:00:00Z');
const QUOTE_CHASE_SENDER = process.env.QUOTE_CHASE_SENDER || 'noreply@tuffshop.co.uk';
// Dry run is now OFF by default — the chase sends for real. Flipped 2026-09-11
// at go-live. Set QUOTE_CHASE_DRY_RUN=true to put it back in logging-only mode;
// that is the emergency brake. The seeded backlog cannot be chased either way.
const quoteChaseDryRun = () => process.env.QUOTE_CHASE_DRY_RUN === 'true';
const quotePublicBase = () =>
  (process.env.PUBLIC_BASE_URL || 'https://server-backend-1i47.onrender.com').replace(/\/+$/, '');

// Refresh the bank-holiday list from gov.uk so nobody has to remember to extend
// the hardcoded one. Best-effort: on any failure the baked-in list stands, and
// setBankHolidays refuses an empty or malformed set, so a bad response cannot
// quietly reduce the schedule to weekends-only.
async function refreshBankHolidays() {
  try {
    const r = await fetch('https://www.gov.uk/bank-holidays.json', { signal: AbortSignal.timeout(15000) });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    const j = await r.json();
    const events = ((j['england-and-wales'] || {}).events || []).map((e) => e.date);
    const ok = setBankHolidays(events);
    console.log(ok
      ? `✅ Bank holidays refreshed from gov.uk (${events.length} dates to ${events[events.length - 1]})`
      : 'ℹ️  gov.uk returned no usable bank holidays — keeping the built-in list');
  } catch (e) {
    console.log(`ℹ️  Bank-holiday refresh failed (${e.message}) — keeping the built-in list`);
  }
}

async function initializeQuoteChaseTable() {
  if (!useDatabase) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS quote_chase (
        order_id BIGINT PRIMARY KEY,
        token TEXT UNIQUE NOT NULL,
        entered_status_at TIMESTAMPTZ NOT NULL,
        first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        seeded BOOLEAN NOT NULL DEFAULT FALSE,
        customer_name TEXT,
        company_name TEXT,
        customer_email TEXT,
        net_value NUMERIC(12,2),
        reference TEXT,
        salesperson_id BIGINT,
        salesperson_name TEXT,
        salesperson_email TEXT,
        stage INTEGER NOT NULL DEFAULT 0,
        last_chase_at TIMESTAMPTZ,
        handover_at TIMESTAMPTZ,
        responded_at TIMESTAMPTZ,
        response_action TEXT,
        response_reason TEXT,
        response_note TEXT,
        still_quote_sent BOOLEAN NOT NULL DEFAULT TRUE,
        last_checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
      CREATE INDEX IF NOT EXISTS idx_quote_chase_open
        ON quote_chase(still_quote_sent, seeded, responded_at);
    `);
    // Added after the table shipped, so CREATE TABLE IF NOT EXISTS alone would
    // not bring it to an existing deployment.
    await pool.query(`
      ALTER TABLE quote_chase ADD COLUMN IF NOT EXISTS stopped_at TIMESTAMPTZ;
      ALTER TABLE quote_chase ADD COLUMN IF NOT EXISTS stopped_by TEXT;
      ALTER TABLE quote_chase ADD COLUMN IF NOT EXISTS is_test BOOLEAN NOT NULL DEFAULT FALSE;
      -- Stamped by the one-off backlog refresh so re-running it cannot email anyone twice.
      ALTER TABLE quote_chase ADD COLUMN IF NOT EXISTS one_off_sent_at TIMESTAMPTZ;
      -- Which status the quote is sitting in: 18 "Quote sent" or 60 "Order
      -- Confirmation Sent". Both are tracked; the dashboard has to tell them apart.
      ALTER TABLE quote_chase ADD COLUMN IF NOT EXISTS status_id INTEGER;
      ALTER TABLE quote_chase ADD COLUMN IF NOT EXISTS response_via TEXT;
      ALTER TABLE quote_chase ADD COLUMN IF NOT EXISTS channel_id BIGINT;
      ALTER TABLE quote_chase ADD COLUMN IF NOT EXISTS channel_name TEXT;
      -- Customer's WhatsApp number (E.164 without +, as whatsapp_messages
      -- keys it) so the Quote Sent page can open a SALES-number chat per
      -- quote. phone_checked_at marks rows the back-fill has looked at, so
      -- "no phone on the order" is not re-fetched from Brightpearl every poll.
      ALTER TABLE quote_chase ADD COLUMN IF NOT EXISTS customer_phone TEXT;
      ALTER TABLE quote_chase ADD COLUMN IF NOT EXISTS phone_checked_at TIMESTAMPTZ;
      -- Stamped once the chase address has been re-read from Brightpearl, so a
      -- row is corrected to the delivery contact exactly once rather than being
      -- re-fetched on every pass.
      ALTER TABLE quote_chase ADD COLUMN IF NOT EXISTS email_checked_at TIMESTAMPTZ;
    `);
    console.log('✅ quote_chase table initialized');
  } catch (err) {
    console.error('❌ Error initializing quote_chase table:', err.message);
  }
}

// Staff contact -> name + email, cached for the life of the process. The
// salesperson is createdById: staffOwnerContactId is 0 on every quote on this
// account, so it cannot be used.
// Channel id -> name, fetched once per process. Only used to label rows on the
// dashboard; the exclusion itself matches on id, so a failed lookup here cannot
// let a sportswear quote through.
let quoteChannelNames = null;
async function quoteChannelMap() {
  if (quoteChannelNames) return quoteChannelNames;
  const map = {};
  try {
    for (const c of (await bpLive('GET', '/product-service/channel')) || []) map[c.id] = c.name;
  } catch (e) { console.error('[quote-chase] channel lookup failed:', e.message); }
  quoteChannelNames = map;
  return map;
}

const quoteStaffCache = new Map();
async function resolveSalesperson(contactId) {
  if (!contactId) return { name: '', email: '' };
  if (quoteStaffCache.has(contactId)) return quoteStaffCache.get(contactId);
  let out = { name: '', email: '' };
  try {
    const resp = await bpLive('GET', `/contact-service/contact/${contactId}`);
    const c = Array.isArray(resp) ? resp[0] : resp;
    if (c) {
      out = {
        name: [c.firstName, c.lastName].filter(Boolean).join(' ').replace(/\s+/g, ' ').trim(),
        email: ((((c.communication || {}).emails || {}).PRI) || {}).email || '',
      };
    }
  } catch (e) { console.error('[quote-chase] contact lookup failed:', e.message); }
  quoteStaffCache.set(contactId, out);
  return out;
}

// When the order actually entered "Quote sent". Brightpearl writes a note for
// every status change carrying the new status id, which is exact — updatedOn
// moves on any edit and would restart the clock every time someone touches the
// order. Falls back to updatedOn if no such note exists.
async function quoteEnteredStatusAt(order) {
  try {
    const notes = await bpLive('GET', `/order-service/order/${order.id}/note`);
    const hits = (notes || []).filter((n) => QUOTE_CHASE_STATUS_IDS.indexOf(n.orderStatusId) !== -1 && n.addedOn);
    if (hits.length) return new Date(hits[hits.length - 1].addedOn);
  } catch (e) { /* fall through */ }
  return new Date(order.updatedOn || order.createdOn || Date.now());
}

// Which status each live quote is in, filled by the sweep below. The order search
// already returns it, so recording it costs no extra call.
let QUOTE_CHASE_LIVE_STATUS = {};

// Sweeps every tracked status, not just one.
async function bpQuoteSentOrderIds() {
  const all = [];
  QUOTE_CHASE_LIVE_STATUS = {};
  for (const statusId of QUOTE_CHASE_STATUS_IDS) {
    const ids = await bpQuoteSentOrderIdsFor(statusId);
    ids.forEach((id) => { QUOTE_CHASE_LIVE_STATUS[id] = statusId; });
    all.push(...ids);
  }
  return [...new Set(all)].sort((a, b) => a - b);
}

async function bpQuoteSentOrderIdsFor(statusId) {
  const ids = [];
  let firstResult = 1;
  while (true) {
    const resp = await bpLive('GET',
      `/order-service/order-search?orderTypeId=1&orderStatusId=${statusId}` +
      `&pageSize=500&firstResult=${firstResult}`);
    const md = resp.metaData;
    const ix = {};
    md.columns.forEach((c, i) => { ix[c.name] = i; });
    const results = resp.results || [];
    results.forEach((r) => ids.push(r[ix.orderId]));
    const available = md.resultsAvailable || 0;
    const last = md.lastResult || (firstResult + results.length - 1);
    if (!results.length || last >= available) break;
    firstResult = last + 1;
  }
  return [...new Set(ids)].sort((a, b) => a - b);
}

function quoteResponseUrl(token) {
  return `${quotePublicBase()}/quote/${token}?e=1`;
}

async function sendQuoteMail({ to, replyTo, subject, html, text, force }) {
  if (quoteChaseDryRun() && !force) {
    console.log(`[quote-chase] DRY RUN — would email ${to} (reply-to ${replyTo || '-'}): ${subject}`);
    return { dryRun: true };
  }
  if (!process.env.SMTP_PASS) {
    console.error('[quote-chase] SMTP_PASS not configured, cannot send');
    return { skipped: true };
  }
  const transporter = nodemailer.createTransport({
    host: process.env.SMTP_SERVER || 'mail-eu.smtp2go.com',
    port: parseInt(process.env.SMTP_PORT || '2525'),
    secure: false,
    auth: { user: process.env.SMTP_USERNAME || 'tuffshop.co.uk', pass: process.env.SMTP_PASS },
  });
  await transporter.sendMail({
    from: `"Tuff Workwear" <${QUOTE_CHASE_SENDER}>`,
    to,
    ...(replyTo ? { replyTo } : {}),
    subject, html, ...(text ? { text } : {}),
  });
  return { sent: true };
}

// The number sales would WhatsApp for a quote. Prefer a UK mobile from either
// party field (the order's Telephone often holds the mobile — eBay and most
// hand-keyed orders), otherwise whatever is in Mobile if it normalises.
/**
 * Who to chase about a quote.
 *
 * The DELIVERY contact, falling back to the invoice one. On a sample of 40
 * recent orders the two matched 36 times — but where they differed, the
 * invoice address was finance and the delivery address was the person who
 * actually buys:
 *
 *   accounts.tissuemed@bd.com        vs  dan.jackson@bd.com
 *   accounts@partingtons.com         vs  buying@partingtons.com
 *   bradtool@bradfordtoolgroup.co.uk vs  michael.sheldon@bradfordtoolgroup.co.uk
 *
 * Chasing a quote into an accounts inbox is chasing somebody who cannot answer
 * it, and the chase email carries buttons that only the buyer can meaningfully
 * press.
 *
 * Deliberately ONE recipient, not both. Two people who can each press "go
 * ahead" is how you get two answers to the same question.
 */
function quoteChaseEmail(o) {
  const parties = (o && o.parties) || {};
  const delivery = String((parties.delivery && parties.delivery.email) || '').trim();
  const invoice = String((parties.customer && parties.customer.email) || '').trim();
  return delivery || invoice || '';
}

function quoteCustomerWhatsApp(cust) {
  if (!cust) return null;
  const m = ukMobileNumber(cust.mobileTelephone) || ukMobileNumber(cust.telephone);
  if (m) return normaliseWhatsAppNumber(m);
  return normaliseWhatsAppNumber(cust.mobileTelephone) || null;
}

/**
 * Quotes tracked before the switch to the delivery contact still hold the
 * invoice address, which on some accounts is finance rather than the buyer.
 * Re-read the open ones a batch at a time and correct them.
 *
 * Only quotes still in play: a quote already answered or stopped does not need
 * its address fixing, and rewriting it would muddy the record of who was
 * actually chased.
 */
async function backfillQuoteEmails() {
  if (!useDatabase || !BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return;
  const r = await pool.query(
    `SELECT order_id, customer_email FROM quote_chase
      WHERE still_quote_sent = TRUE AND responded_at IS NULL AND stopped_at IS NULL
        AND is_test = FALSE AND email_checked_at IS NULL
      ORDER BY entered_status_at DESC LIMIT 200`
  );
  if (!r.rowCount) return;
  const had = Object.fromEntries(r.rows.map((x) => [Number(x.order_id), x.customer_email || '']));
  // Brightpearl rejects a path id-set that is not ascending (CMNC-006).
  const ids = r.rows.map((x) => Number(x.order_id)).sort((a, b) => a - b);
  const orders = await bpLive('GET', `/order-service/order/${ids.join(',')}`) || [];
  let changed = 0;
  for (const o of orders) {
    const better = quoteChaseEmail(o);
    if (better && better.toLowerCase() !== String(had[o.id] || '').toLowerCase()) {
      changed++;
      console.log(`[quote-chase] SO${o.id} chase address corrected: ${had[o.id] || '(none)'} -> ${better}`);
    }
    await pool.query(
      // $2 cast for the same reason as QUOTE_RESPONSE_SQL: an uncast parameter
      // inside NULLIF has nothing to take its type from.
      `UPDATE quote_chase SET customer_email = COALESCE(NULLIF($2::text,''), customer_email), email_checked_at = NOW()
        WHERE order_id = $1`,
      [o.id, better]
    );
  }
  // Stamp any we could not read back, so they are not retried every pass.
  await pool.query(
    `UPDATE quote_chase SET email_checked_at = NOW() WHERE order_id = ANY($1::bigint[]) AND email_checked_at IS NULL`,
    [ids]
  );
  console.log(`[quote-chase] chase-address back-fill: ${ids.length} checked, ${changed} corrected to the delivery contact`);
}

// Rows inserted before customer_phone existed have no number. Fill them from
// Brightpearl a batch at a time, independent of QUOTE_CHASE_ENABLED, and stamp
// every row looked at so the ones with no phone are not fetched again.
async function backfillQuotePhones() {
  if (!useDatabase || !BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return;
  const r = await pool.query(
    `SELECT order_id FROM quote_chase
      WHERE phone_checked_at IS NULL AND still_quote_sent = TRUE AND is_test = FALSE
      ORDER BY entered_status_at DESC LIMIT 200`
  );
  if (!r.rowCount) return;
  // Brightpearl rejects a path id-set that is not ascending (CMNC-006), and the
  // SELECT above is newest-first — sort before building the URL.
  const ids = r.rows.map((x) => Number(x.order_id)).sort((a, b) => a - b);
  const orders = await bpLive('GET', `/order-service/order/${ids.join(',')}`) || [];
  const byId = {};
  for (const o of orders) byId[o.id] = quoteCustomerWhatsApp(o.parties && o.parties.customer);
  let found = 0;
  for (const id of ids) {
    const phone = byId[id] || null;
    if (phone) found++;
    await pool.query(
      `UPDATE quote_chase SET customer_phone = $2, phone_checked_at = NOW() WHERE order_id = $1`,
      [id, phone]
    );
  }
  console.log(`[quote-chase] phone back-fill: ${ids.length} row(s) checked, ${found} with a WhatsApp number`);
}

const quoteRowToView = (r) => ({
  orderId: Number(r.order_id),
  customerPhone: r.customer_phone || null,
  customerName: r.customer_name || '',
  companyName: r.company_name || '',
  customerEmail: r.customer_email || '',
  netValue: Number(r.net_value || 0),
  reference: r.reference || '',
  salespersonName: r.salesperson_name || '',
  salespersonEmail: r.salesperson_email || '',
  enteredStatusAt: r.entered_status_at,
});

// Bring quote_chase rows up to date with Brightpearl (total, reference, customer). Updates
// the passed rows in place and returns what changed. The id list MUST be ascending:
// Brightpearl 400s an unordered id-set (CMNC-006), and the first version of this sent
// them in table order - every poll then failed the refresh and skipped (8 Oct).
// A quote's "salesperson" is whoever created it in Brightpearl; web quotes are created by the
// website integration under the API account (Tim Banks), whose mailbox nobody reads. Such an
// address is never used for Reply-To or handover - callers fall back to sales@ (Dec, 9 Oct).
const SYSTEM_STAFF_EMAILS = String(process.env.BP_SYSTEM_EMAILS || 'tim@tuffshop.co.uk').toLowerCase().split(',').map((s) => s.trim()).filter(Boolean);
function staffEmail(email) {
  const e = String(email || '').trim();
  return e && !SYSTEM_STAFF_EMAILS.includes(e.toLowerCase()) ? e : null;
}

async function refreshQuoteChaseRows(rows) {
  const ids = [...new Set(rows.map((r) => Number(r.order_id)).filter(Boolean))].sort((a, b) => a - b);
  const updated = [];
  for (let i = 0; i < ids.length; i += 200) {
    const orders = await bpLive('GET', `/order-service/order/${ids.slice(i, i + 200).join(',')}`) || [];
    for (const o of orders) {
      const cust = (o.parties && o.parties.customer) || {};
      const fresh = {
        net_value: parseFloat((o.totalValue && o.totalValue.baseNet) || 0),
        reference: o.reference || '',
        customer_name: cust.contactName || cust.addressFullName || '',
        company_name: cust.companyName || '',
        customer_email: quoteChaseEmail(o),
      };
      const row = rows.find((r) => Number(r.order_id) === Number(o.id));
      if (!row) continue;
      if (!fresh.customer_email) delete fresh.customer_email;   // never blank an email we had
      const differs = (k) => (k === 'net_value' ? Math.abs(Number(row[k]) - fresh[k]) > 0.004 : String(row[k] ?? '') !== String(fresh[k] ?? ''));
      if (!Object.keys(fresh).some(differs)) continue;
      await pool.query(
        `UPDATE quote_chase SET net_value = $2, reference = $3, customer_name = $4, company_name = $5,
                customer_email = COALESCE($6, customer_email)
          WHERE order_id = $1`,
        [o.id, fresh.net_value, fresh.reference, fresh.customer_name, fresh.company_name, fresh.customer_email || null]);
      updated.push({ orderId: o.id, from: Number(row.net_value), to: fresh.net_value });
      Object.assign(row, fresh);
    }
  }
  return { checked: ids.length, updated };
}

async function pollQuoteChase() {
  if (!useDatabase || !BRIGHTPEARL_API_TOKEN || !BRIGHTPEARL_ACCOUNT_ID) return;
  if (process.env.QUOTE_CHASE_ENABLED !== 'true') return;

  const now = new Date();
  const channels = await quoteChannelMap();
  const liveIds = await bpQuoteSentOrderIds();

  // Anything we were tracking that has left the status is settled — stop chasing.
  await pool.query(
    `UPDATE quote_chase SET still_quote_sent = FALSE, last_checked_at = NOW()
      WHERE still_quote_sent = TRUE AND is_test = FALSE AND NOT (order_id = ANY($1::bigint[]))`,
    [liveIds.length ? liveIds : [0]]
  );

  // ...and anything that came BACK to the status must be un-hidden. Without this
  // the flag is one-way: a quote that leaves "Quote sent" and later returns is
  // never re-inserted either, because newIds filters against every known row
  // regardless of the flag — so it disappears from the dashboard permanently.
  // Found 2026-09-11: SO488214 had been back in the status for 17 hours, on a
  // channel that is not excluded, and was invisible.
  //
  // Deliberately does NOT touch seeded, stage, responded_at or stopped_at: a
  // quote returning to the status is the same quote, and resetting its history
  // would re-chase someone who has already answered.
  await pool.query(
    `UPDATE quote_chase SET still_quote_sent = TRUE, last_checked_at = NOW()
      WHERE still_quote_sent = FALSE AND is_test = FALSE AND order_id = ANY($1::bigint[])`,
    [liveIds.length ? liveIds : [0]]
  );

  // Refresh which status each tracked quote is in. One query per status, from the
  // map the sweep already built.
  for (const statusId of QUOTE_CHASE_STATUS_IDS) {
    const ids = Object.keys(QUOTE_CHASE_LIVE_STATUS)
      .filter((k) => QUOTE_CHASE_LIVE_STATUS[k] === statusId).map(Number);
    if (!ids.length) continue;
    await pool.query(
      `UPDATE quote_chase SET status_id = $2 WHERE order_id = ANY($1::bigint[]) AND is_test = FALSE`,
      [ids, statusId]
    );
  }

  // is_test rows must not count here. A single test-send inserts one, and if that
  // makes the table look non-empty the seeding branch never fires — the whole
  // backlog is then inserted unseeded and chased on the spot. That happened on
  // 2026-09-10; only QUOTE_CHASE_DRY_RUN stopped 97 emails going out.
  const known = await pool.query(`SELECT order_id FROM quote_chase WHERE is_test = FALSE`);
  const knownSet = new Set(known.rows.map((r) => Number(r.order_id)));
  const isFirstRun = knownSet.size === 0;
  const newIds = liveIds.filter((id) => !knownSet.has(id));

  // Insert anything new. On the very first run every open quote is the pre-existing
  // backlog, so it goes in seeded and is never emailed.
  if (newIds.length) {
    const batch = 200;
    for (let i = 0; i < newIds.length; i += batch) {
      const slice = newIds.slice(i, i + batch);
      const orders = await bpLive('GET', `/order-service/order/${slice.join(',')}`) || [];
      for (const o of orders) {
        if (QUOTE_CHASE_EXCLUDED_CHANNELS.includes(quoteChannelOf(o))) continue;   // sportswear, handled separately
        const cust = (o.parties && o.parties.customer) || {};
        const sp = await resolveSalesperson(o.createdById);
        const enteredAt = await quoteEnteredStatusAt(o);
        await pool.query(
          `INSERT INTO quote_chase
             (order_id, token, entered_status_at, seeded, status_id, customer_name, company_name,
              customer_email, net_value, reference, salesperson_id, salesperson_name, salesperson_email,
              channel_id, channel_name, customer_phone, phone_checked_at)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,NOW())
           ON CONFLICT (order_id) DO NOTHING`,
          [o.id, crypto.randomUUID(), enteredAt,
            isFirstRun || (enteredAt && enteredAt < QUOTE_CHASE_SEED_BEFORE),
           QUOTE_CHASE_LIVE_STATUS[o.id] || null,
           cust.contactName || cust.addressFullName || '', cust.companyName || '',
           quoteChaseEmail(o), parseFloat((o.totalValue && o.totalValue.baseNet) || 0),
           o.reference || '', o.createdById || null, sp.name, sp.email,
           quoteChannelOf(o) || null, channels[quoteChannelOf(o)] || null,
           quoteCustomerWhatsApp(cust)]
        );
      }
    }
    console.log(`[quote-chase] tracked ${newIds.length} new quote(s)${isFirstRun ? ' — SEEDED as backlog, will not be chased' : ''}`);
  }

  if (isFirstRun) return;   // never act on the seeding run

  const open = await pool.query(
    `SELECT * FROM quote_chase
      WHERE still_quote_sent = TRUE AND seeded = FALSE AND responded_at IS NULL
        AND stopped_at IS NULL AND is_test = FALSE AND stage <= $1
        AND NOT (COALESCE(channel_id, 0) = ANY($2::bigint[]))`,
    [QUOTE_CHASE_CONFIG.stageWorkingDays.length, quoteExcludedChannelsParam()]
  );

  // Re-read every open quote's total / reference / customer from Brightpearl before
  // anything is sent. These used to be captured once, when the quote first reached
  // Quote sent, and never again: SO494616 was edited down to "overalls only" two
  // hours after that, and chase 1 next day showed the ORIGINAL total - the customer
  // cancelled with "The quote has changed" (Dec, 8 Oct). A failed refresh skips this
  // poll: sending on stored figures is exactly the fault being fixed.
  try {
    const r = await refreshQuoteChaseRows(open.rows);
    if (r.updated.length) console.log(`[quote-chase] refreshed from Brightpearl: ${r.updated.map((u) => `SO${u.orderId} ${u.from}->${u.to}`).join(', ')}`);
  } catch (e) {
    console.error('[quote-chase] refreshing quote totals from Brightpearl failed, skipping this poll:', e.message);
    return;
  }

  // Has the customer already answered on WhatsApp? The chase emails carry the
  // sales number, so people reply there instead of clicking — and a chase sent
  // to somebody who has already written back is the worst thing this can do.
  //
  // One query for every phone in play rather than one per quote. Sales channel
  // only: a proof conversation is a different number and a different subject.
  const waReplyAt = new Map();
  try {
    const phones = [...new Set(open.rows.map((r) => r.customer_phone).filter(Boolean))];
    if (phones.length) {
      const wa = await pool.query(
        `SELECT peer_number, MAX(created_at) AS last_in
           FROM whatsapp_messages
          WHERE direction = 'in' AND channel = 'sales' AND peer_number = ANY($1::text[])
          GROUP BY peer_number`,
        [phones]
      );
      for (const w of wa.rows) waReplyAt.set(String(w.peer_number), w.last_in);
    }
  } catch (e) {
    // If this lookup fails we must NOT chase blind — a chase we cannot check is
    // exactly the one that annoys a customer who already replied.
    console.error('[quote-chase] WhatsApp reply check failed, skipping this poll:', e.message);
    return;
  }

  // One email per CUSTOMER, not per quote. Whoever holds several open quotes
  // would otherwise get one email each, every stage.
  const groups = groupQuotesForChase(open.rows.map((r) => ({
    ...quoteRowToView(r),
    stage: r.stage,
    waRepliedAt: r.customer_phone ? waReplyAt.get(String(r.customer_phone)) || null : null,
    row: r,
  })));

  // Circuit breaker. In steady state a poll chases a couple of customers. Dozens
  // at once means something upstream is wrong — a failed seed, a status rename, a
  // restored backup — and the right move is to refuse and shout, not to send. The
  // dry-run flag is not a safety net: it is meant to be turned off.
  const dueNow = groups.filter((gr) => decideAction({
    enteredStatusAt: gr.driver.enteredStatusAt, stage: gr.driver.stage,
    responded: !!gr.driver.row.responded_at, stopped: !!gr.driver.row.stopped_at,
    waRepliedAt: gr.driver.waRepliedAt,
    seeded: gr.driver.row.seeded, customerEmail: gr.driver.customerEmail,
    stillQuoteSent: gr.driver.row.still_quote_sent,
  }, now).action !== 'none').length;
  const maxBurst = parseInt(process.env.QUOTE_CHASE_MAX_BURST || '25', 10);
  if (dueNow > maxBurst) {
    console.error(`[quote-chase] REFUSING TO RUN: ${dueNow} customers are due at once (limit ${maxBurst}). ` +
      `This is what a failed seed looks like. Nothing sent. Inspect quote_chase, then either fix the rows ` +
      `or raise QUOTE_CHASE_MAX_BURST deliberately.`);
    return;
  }

  for (const group of groups) {
    const driver = group.driver;
    const decision = decideAction({
      enteredStatusAt: driver.enteredStatusAt,
      stage: driver.stage,
      responded: !!driver.row.responded_at,
      stopped: !!driver.row.stopped_at,
      waRepliedAt: driver.waRepliedAt,
      seeded: driver.row.seeded,
      customerEmail: driver.customerEmail,
      stillQuoteSent: driver.row.still_quote_sent,
    }, now);
    if (decision.action === 'none') continue;

    const ids = group.quotes.map((q) => q.orderId);
    try {
      if (decision.action === 'chase') {
        // Quotes already further along ride in the same email but keep their
        // stage — bumping them back would chase them a second time.
        const advancing = quotesToAdvance(group, decision.stage).map((q) => q.orderId);
        const mail = buildChaseEmail(group.quotes, decision.stage,
          (q) => quoteResponseUrl(q.row.token));
        await sendQuoteMail({
          to: driver.customerEmail, replyTo: staffEmail(driver.salespersonEmail) || undefined,
          subject: mail.subject, html: mail.html, text: mail.text,
        });
        await pool.query(
          `UPDATE quote_chase SET stage = $2, last_chase_at = NOW(), last_checked_at = NOW()
            WHERE order_id = ANY($1::bigint[])`,
          [advancing.length ? advancing : [0], decision.stage]
        );
        if (!quoteChaseDryRun()) {
          for (const id of advancing) {
            await postBpOrderNote(id, buildBpNote('chase', { stage: decision.stage, to: driver.customerEmail }));
          }
        }
        console.log(`[quote-chase] chase ${decision.stage} to ${driver.customerEmail} covering SO${ids.join(', SO')}`);
      } else if (decision.action === 'handover') {
        const mail = buildHandoverEmail(group.quotes);
        const to = staffEmail(driver.salespersonEmail) || process.env.QUOTE_CHASE_FALLBACK_TO || 'sales@tuffshop.co.uk';
        await sendQuoteMail({ to, subject: mail.subject, html: mail.html });
        await pool.query(
          `UPDATE quote_chase SET stage = $2, handover_at = NOW(), last_checked_at = NOW()
            WHERE order_id = ANY($1::bigint[])`,
          [ids, QUOTE_CHASE_CONFIG.stageWorkingDays.length + 1]
        );
        if (!quoteChaseDryRun()) {
          for (const id of ids) {
            await postBpOrderNote(id, buildBpNote('handover', { salespersonName: driver.salespersonName }));
          }
        }
        console.log(`[quote-chase] handover to ${to} covering SO${ids.join(', SO')}`);
      }
    } catch (e) {
      console.error(`[quote-chase] group ${group.key} failed:`, e.message);
    }
  }
}

// ---- Customer-facing response page ----
// A plain GET so it works from any email client. `action` pre-selects the button
// they pressed; cancel then asks for a reason, which is optional.
app.get('/quote/:token', async (req, res) => {
  if (!useDatabase) return res.status(503).send('Not configured');
  try {
    const q = await pool.query(`SELECT * FROM quote_chase WHERE token = $1`, [req.params.token]);
    if (q.rowCount === 0) {
      return res.status(404).send(quotePage('Link not recognised',
        '<p>This link is not valid. Please reply to the email instead.</p>'));
    }
    const r = q.rows[0];
    const action = String(req.query.action || '');
    const known = QUOTE_ACTIONS.some((a) => a.key === action);
    if (r.responded_at && !action) return res.send(quoteThanksPage(r));
    // A button press carries its action, so the answer is already known — record
    // it on arrival rather than asking the customer to confirm what they just
    // clicked. Nothing is recorded by this GET itself; see the page for why.
    if (known) return res.send(quoteAutoConfirmPage(r, action));
    return res.send(quoteFormPage(r, ''));
  } catch (e) {
    console.error('[quote-chase] response page failed:', e.message);
    res.status(500).send('Something went wrong.');
  }
});

app.post('/api/quote-chase/respond', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'Not configured' });
  try {
    const { token, action, reason, note } = req.body || {};
    if (!token || !action) return res.status(400).json({ error: 'token and action required' });
    if (!QUOTE_ACTIONS.some((a) => a.key === action)) return res.status(400).json({ error: 'unknown action' });
    if (reason && !QUOTE_CANCEL_REASONS.some((x) => x.key === reason)) return res.status(400).json({ error: 'unknown reason' });

    const q = await pool.query(`SELECT * FROM quote_chase WHERE token = $1`, [token]);
    if (q.rowCount === 0) return res.status(404).json({ error: 'not found' });
    const r = q.rows[0];

    const out = await recordQuoteResponse(r, { action, reason, note, via: (req.body || {}).via });
    // The page uses these to say what we actually hold, rather than thanking
    // them again as though something just happened.
    res.json({
      success: true,
      duplicate: !!(out && out.duplicate),
      heldAction: (out && out.heldAction) || null,
      heldLabel: (QUOTE_ACTIONS.find((a) => a.key === (out && out.heldAction)) || {}).label || null,
    });
  } catch (e) {
    console.error('[quote-chase] respond failed:', e.message);
    res.status(500).json({ error: e.message });
  }
});

// Record a customer's answer: store it, tell the salesperson, note it on the
// order. Shared by the scripted path, the no-script fallback and the full form,
// so all three behave identically.
//
// FIRST PRESS WINS. Customers press all four buttons to see what they do, and
// every press used to email the salesperson.
//
// So the first answer is the answer. A later press of anything — the same
// button or a different one — changes nothing and tells nobody. The customer is
// told we already have their answer and to reply if it was wrong, which is a
// human reading a sentence rather than four contradictory emails landing in a
// salesperson's inbox.
//
// ONE exception: after pressing Cancel the page asks "if you don't mind saying
// why", and that posts the SAME action carrying a reason or a note. That is not
// a second answer, it is detail on the first, and the customer had to type it
// deliberately — so it is accepted and does reach the salesperson. Losing the
// reason somebody took the trouble to write would be the wrong kind of strict.
//
// The UPDATE itself decides, rather than a read-then-check in JavaScript. Its
// WHERE matches only on a first answer or on added detail for the SAME action,
// so rowCount says whether this was news. That is also what makes a true
// double-click safe: Postgres re-evaluates the WHERE against the updated row
// after a concurrent write, so of two presses landing together only the first
// can come back as news.
// The UPDATE decides whether this answer is news, rather than a read-then-check
// in JavaScript: its WHERE matches only a FIRST answer, or added detail on the
// same answer. rowCount then says whether to email the salesperson. That also
// makes a genuine double-click safe, because Postgres re-evaluates the WHERE
// against the updated row after a concurrent write.
//
// Every parameter is cast. Without ::text on $3, "$3 IS NOT NULL" gives the
// planner nothing to infer a type from, and the whole statement fails to
// prepare with "could not determine data type of parameter $3" — so no answer
// could be recorded at all. It threw on the customer's click, not at boot,
// which is why it shipped: see quoteResponseSqlSelfCheck below.
const QUOTE_RESPONSE_SQL = `
  UPDATE quote_chase
     SET responded_at = COALESCE(responded_at, NOW()), response_action = $2::text,
         response_reason = COALESCE($3::text, response_reason),
         response_note = COALESCE(NULLIF($4::text,''), response_note),
         response_via = $5::text, last_checked_at = NOW()
   WHERE order_id = $1::bigint
     AND (responded_at IS NULL
          OR (response_action = $2::text
              AND ($3::text IS NOT NULL OR NULLIF($4::text,'') IS NOT NULL)
              AND (response_reason IS DISTINCT FROM $3::text
                   OR response_note IS DISTINCT FROM NULLIF($4::text,''))))`;

// Prove the statement parses at BOOT, not on a customer's click. order_id -1
// matches nothing, so this writes nothing and returns rowCount 0 — but Postgres
// still parses, type-checks and plans it, which is the half that was broken.
// A malformed query now fails in the deploy log instead of silently turning
// every "Go ahead" into "Sorry, we could not record that automatically."
async function quoteResponseSqlSelfCheck() {
  if (!useDatabase) return;
  try {
    await pool.query(QUOTE_RESPONSE_SQL, [-1, 'selfcheck', null, null, 'selfcheck']);
    console.log('[quote-chase] response SQL self-check ok');
  } catch (e) {
    console.error(`[quote-chase] RESPONSE SQL IS BROKEN — customers cannot answer a chase: ${e.message}`);
  }
}

async function recordQuoteResponse(r, { action, reason, note, via }) {
  const cleanNote = String(note || '').slice(0, 2000);
  const upd = await pool.query(QUOTE_RESPONSE_SQL,
    [r.order_id, action, reason || null, cleanNote || null, String(via || 'form').slice(0, 20)]
  );
  if (upd.rowCount === 0) {
    // Already answered. Note that they came back so the dashboard still shows
    // activity, but nobody is emailed and the recorded answer does not move.
    await pool.query(`UPDATE quote_chase SET last_checked_at = NOW() WHERE order_id = $1`, [r.order_id]);
    const held = r.response_action || '';
    console.log(`[quote-chase] SO${r.order_id} pressed "${action}" but "${held}" is already recorded — locked, nobody emailed`);
    return { duplicate: true, locked: true, heldAction: held };
  }

  const detail = { action, reason: reason || '', note: cleanNote, stage: r.stage };
  const mail = buildResponseEmail(quoteRowToView(r), detail);
  const to = r.salesperson_email || process.env.QUOTE_CHASE_FALLBACK_TO || 'sales@tuffshop.co.uk';
  await sendQuoteMail({ to, replyTo: r.customer_email || undefined, subject: mail.subject, html: mail.html, force: !!r.is_test });
  if (!quoteChaseDryRun() && !r.is_test) await postBpOrderNote(r.order_id, buildBpNote('response', detail));

  console.log(`[quote-chase] SO${r.order_id} answered "${action}"${reason ? ' / ' + reason : ''} via ${via || 'form'} -> ${to}`);
  return { duplicate: false };
}

// Send one real chase email to an internal address, so the whole customer path
// can be walked before this is ever pointed at a customer.
//
// Kept safe by construction rather than by being careful:
//   - recipient must be @tuffshop.co.uk, so it cannot reach a customer
//   - the row uses a synthetic order id, so no real quote is touched
//   - is_test rows are invisible to the poller and the dashboard, so one test
//     cannot flip the dashboard out of live-read or start a real sequence
//   - it never writes a Brightpearl note
// It is the only place that sends while QUOTE_CHASE_DRY_RUN is on, and only for
// the message it is explicitly asked to send.
app.post('/api/quote-chase/test-send', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'Not configured' });
  try {
    const to = String((req.body || {}).to || '').trim();
    if (!/^[^@\s]+@tuffshop\.co\.uk$/i.test(to)) {
      return res.status(400).json({ error: 'recipient must be an @tuffshop.co.uk address' });
    }
    // Cooldown. This endpoint fires a real email, which makes it tempting to use
    // as a readiness probe in a retry loop — I did exactly that and sent someone
    // three copies. One test per recipient per minute is plenty.
    const recent = await pool.query(
      `SELECT first_seen_at FROM quote_chase
        WHERE is_test = TRUE AND lower(customer_email) = lower($1)
          AND first_seen_at > NOW() - INTERVAL '60 seconds'
        ORDER BY first_seen_at DESC LIMIT 1`,
      [to]
    );
    if (recent.rowCount > 0) {
      return res.status(429).json({
        error: 'a test was already sent to that address in the last minute — wait a moment',
        lastSentAt: recent.rows[0].first_seen_at,
      });
    }

    const stage = Math.min(3, Math.max(1, parseInt((req.body || {}).stage, 10) || 1));
    const orderId = 900000000 + Math.floor(Math.random() * 8999999);
    const token = crypto.randomUUID();

    await pool.query(
      `INSERT INTO quote_chase
         (order_id, token, entered_status_at, seeded, is_test, customer_name, company_name,
          customer_email, net_value, reference, salesperson_id, salesperson_name, salesperson_email, stage)
       VALUES ($1,$2,NOW(),FALSE,TRUE,$3,$4,$5,$6,$7,NULL,$8,$9,$10)`,
      [orderId, token, (req.body || {}).customerName || 'Dec Clayton', 'Tuff Workwear Ltd (test)',
       to, (req.body || {}).netValue || 249.99, 'TEST-QUOTE-CHASE',
       (req.body || {}).salespersonName || 'Helen Jackson', to, stage - 1]
    );

    const view = { ...quoteRowToView((await pool.query(`SELECT * FROM quote_chase WHERE token=$1`, [token])).rows[0]) };
    // template:"refresh" proofs the one-off backlog email instead of a chase.
    const body = req.body || {};
    const mail = body.template === 'refresh'
      ? buildRefreshEmail([view], () => quoteResponseUrl(token))
      : buildChaseEmail([view], stage, () => quoteResponseUrl(token));
    await sendQuoteMail({ to, replyTo: to, subject: mail.subject, html: mail.html, text: mail.text, force: true });

    console.log(`[quote-chase] TEST chase ${stage} sent to ${to} (order ${orderId}, token ${token})`);
    res.json({
      success: true, orderId, token, stage,
      links: Object.fromEntries(QUOTE_ACTIONS.map((a) => [a.key, `${quoteResponseUrl(token)}&action=${a.key}`])),
      watch: `${quotePublicBase()}/api/quote-chase/test-status/${token}`,
    });
  } catch (e) {
    console.error('[quote-chase] test-send failed:', e.message);
    res.status(500).json({ error: e.message });
  }
});

// Watch a test row so the response can be seen landing without the dashboard.
app.get('/api/quote-chase/test-status/:token', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'Not configured' });
  try {
    const q = await pool.query(`SELECT * FROM quote_chase WHERE token = $1 AND is_test = TRUE`, [req.params.token]);
    if (q.rowCount === 0) return res.status(404).json({ error: 'no such test' });
    const r = q.rows[0];
    res.json({
      orderId: Number(r.order_id), sentTo: r.customer_email, stage: r.stage,
      respondedAt: r.responded_at, action: r.response_action,
      reason: r.response_reason, note: r.response_note, via: r.response_via,
    });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// Fallback for a browser with JavaScript off. A POST, so a link scanner still
// cannot trigger it — they fetch, they do not submit forms.
app.post('/quote/:token/confirm', async (req, res) => {
  if (!useDatabase) return res.status(503).send('Not configured');
  try {
    const action = String((req.body || {}).action || '');
    if (!QUOTE_ACTIONS.some((a) => a.key === action)) return res.status(400).send('Unknown action');
    const q = await pool.query(`SELECT * FROM quote_chase WHERE token = $1`, [req.params.token]);
    if (q.rowCount === 0) return res.status(404).send(quotePage('Link not recognised', '<p>Please reply to the email instead.</p>'));
    await recordQuoteResponse(q.rows[0], { action, reason: null, note: '', via: 'noscript' });
    res.send(quoteThanksPage(q.rows[0]));
  } catch (e) {
    console.error('[quote-chase] confirm failed:', e.message);
    res.status(500).send('Something went wrong.');
  }
});

// Stop chasing one quote by hand.
//
// Customers reply to the email far more often than they click a button, and
// those replies go to the salesperson's inbox — nothing tells this system. Left
// alone it would keep chasing someone who already answered, which is worse than
// not chasing at all. `stopped_at` is deliberately separate from `responded_at`
// so a manual stop never pollutes the "why do we lose quotes" reporting.

// ---- One-off refresh of the pre-existing backlog ----------------------------
//
// The chase never touches seeded quotes, by design — emailing a two-year-old
// quote would do real damage. That left a pile of genuinely recent quotes that
// nobody would ever follow up. This sends ONE message to each of those customers
// asking whether their quotes are still live, and then stops. It is not a chase
// and does not start one: the rows stay seeded.
//
// Safe by construction rather than by being careful:
//   - dry run unless `confirm` is exactly the phrase below, so a stray POST cannot send
//   - `one_off_sent_at` is stamped per quote, so re-running can never double-send
//   - `days` bounds it to recent quotes; the ancient backlog is excluded by age
//   - quotes with no customer email, already answered, stopped, or on an excluded
//     channel are filtered out in SQL, not in JS afterwards
//   - one email per CUSTOMER via the same grouping the chase uses
//   - a failure on one customer is recorded and the run continues
const ONE_OFF_CONFIRM = 'SEND THE ONE-OFF';

// Repair a failed seed: put every tracked quote back to "backlog, never chase".
//
// Needed because the first poll on 2026-09-10 ran with isFirstRun false — a
// test-send row made the table look non-empty — so 101 backlog quotes were
// inserted unseeded and immediately advanced to stage 1. Only dry run stopped
// them being emailed. The code bug is fixed above; this repairs the data.
//
// Deliberately not automatic: reseeding is destructive to a legitimately running
// sequence, so it takes the same explicit confirm phrase as the one-off.
app.post('/api/quote-chase/reseed', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'Not configured' });
  try {
    const body = req.body || {};
    const apply = body.confirm === 'RESEED THE BACKLOG';
    const before = await pool.query(
      `SELECT COUNT(*)::int AS rows,
              COUNT(*) FILTER (WHERE seeded)::int AS seeded,
              COUNT(*) FILTER (WHERE stage > 0)::int AS staged,
              COUNT(*) FILTER (WHERE last_chase_at IS NOT NULL)::int AS chased,
              COUNT(*) FILTER (WHERE responded_at IS NOT NULL)::int AS responded
         FROM quote_chase WHERE is_test = FALSE`
    );
    if (!apply) {
      return res.json({ dryRun: true, before: before.rows[0],
        hint: 'POST again with {"confirm":"RESEED THE BACKLOG"} to apply' });
    }
    // responded_at is left alone: a real customer answer is data, not chase state.
    const upd = await pool.query(
      `UPDATE quote_chase
          SET seeded = TRUE, stage = 0, last_chase_at = NULL, handover_at = NULL
        WHERE is_test = FALSE AND (seeded = FALSE OR stage > 0 OR last_chase_at IS NOT NULL)`
    );
    const after = await pool.query(
      `SELECT COUNT(*)::int AS rows,
              COUNT(*) FILTER (WHERE seeded)::int AS seeded,
              COUNT(*) FILTER (WHERE stage > 0)::int AS staged,
              COUNT(*) FILTER (WHERE last_chase_at IS NOT NULL)::int AS chased
         FROM quote_chase WHERE is_test = FALSE`
    );
    console.log(`[quote-chase] RESEED: ${upd.rowCount} row(s) returned to seeded backlog`);
    res.json({ applied: true, updated: upd.rowCount, before: before.rows[0], after: after.rows[0] });
  } catch (e) {
    console.error('[quote-chase] reseed failed:', e.message);
    res.status(500).json({ error: e.message });
  }
});

// Re-send the salesperson notification for responses that already happened.
//
// Needed because the customer-facing one-off went out while QUOTE_CHASE_DRY_RUN
// was still on. A customer response fires buildResponseEmail through sendQuoteMail
// with `force: !!r.is_test`, so for a real row it respects dry run — five customers
// replied on 2026-09-11 (including a call-back request) and every notification was
// logged instead of sent. The responses themselves were recorded correctly; only
// the pings were lost.
//
// `force: true` here on purpose: this exists precisely to send something dry run
// swallowed, so honouring dry run would defeat it. It writes no Brightpearl note —
// the note for a response is written once, when the response is recorded, and
// re-sending an email must not duplicate it.
// ---- Client diagnostics ------------------------------------------------------
//
// The Mockup Creator locks the whole browser tab intermittently — no clicks,
// devtools will not open, only a hard refresh recovers it — reportedly when a
// dragged logo is dropped. It had NO client-side error reporting of any kind, so
// every occurrence left no evidence anywhere and there was nothing to diagnose.
//
// A frozen main thread cannot send anything, so the browser side writes
// breadcrumbs to localStorage and uploads the previous session on the NEXT load
// when it never closed cleanly. The user's hard refresh is what delivers the
// report, and `kind = 'hang'` is that case.
//
// Deliberately unauthenticated and best-effort: it is fed by navigator.sendBeacon
// from a page that may be dying, so it cannot negotiate auth. It is therefore
// write-only, size-capped, and holds no customer data — breadcrumbs are step
// names, timings and heap sizes.
async function initializeClientLogTable() {
  if (!useDatabase) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS client_log (
        id BIGSERIAL PRIMARY KEY,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        kind TEXT NOT NULL,
        session_id TEXT,
        app_user TEXT,
        url TEXT,
        ua TEXT,
        heap_mb INTEGER,
        message TEXT,
        detail JSONB
      );
      CREATE INDEX IF NOT EXISTS idx_client_log_at ON client_log(created_at DESC);
    `);
  } catch (e) {
    console.error('[client-log] table init failed:', e.message);
  }
}

app.post('/api/client-log', express.json({ limit: '256kb' }), async (req, res) => {
  // Always 204, even on failure: the page is often mid-teardown and nothing good
  // comes of making it retry or surface an error to the user.
  res.status(204).end();
  if (!useDatabase) return;
  try {
    const b = req.body || {};
    const kind = String(b.kind || 'unknown').slice(0, 40);
    if (['hang', 'error', 'rejection', 'longtask'].indexOf(kind) === -1) return;
    await pool.query(
      `INSERT INTO client_log (kind, session_id, app_user, url, ua, heap_mb, message, detail)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
      [kind,
       String(b.sessionId || '').slice(0, 64),
       String(b.user || '').slice(0, 64),
       String(b.url || '').slice(0, 500),
       String(b.ua || '').slice(0, 300),
       Number.isFinite(b.heapMB) ? Math.round(b.heapMB) : null,
       String(b.message || '').slice(0, 1000),
       b.detail || null]
    );
    if (kind === 'hang' || kind === 'longtask') {
      console.warn(`[client-log] ${kind} from ${b.user || 'unknown'}: ${String(b.message || '').slice(0, 200)}`);
    }
  } catch (e) {
    console.error('[client-log] insert failed:', e.message);
  }
});

// Read them back. Defaults to the interesting kinds so a plain call is useful.
app.get('/api/client-log', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'Not configured' });
  try {
    const limit = Math.min(200, Math.max(1, parseInt(req.query.limit, 10) || 50));
    const kinds = String(req.query.kind || 'hang,error,rejection,longtask')
      .split(',').map((x) => x.trim()).filter(Boolean);
    const q = await pool.query(
      `SELECT id, created_at, kind, session_id, app_user, url, heap_mb, message, detail
         FROM client_log
        WHERE kind = ANY($1::text[])
        ORDER BY created_at DESC
        LIMIT $2`,
      [kinds, limit]
    );
    res.json({ count: q.rowCount, rows: q.rows });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
app.post('/api/quote-chase/resend-notifications', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'Not configured' });
  try {
    const body = req.body || {};
    const since = body.since ? new Date(body.since) : new Date(Date.now() - 24 * 3600 * 1000);
    if (isNaN(since.getTime())) return res.status(400).json({ error: 'since is not a date' });
    const apply = body.confirm === 'RESEND';

    const q = await pool.query(
      `SELECT * FROM quote_chase
        WHERE responded_at IS NOT NULL AND responded_at >= $1 AND is_test = FALSE
        ORDER BY responded_at ASC`,
      [since.toISOString()]
    );

    const plan = q.rows.map((r) => ({
      orderId: Number(r.order_id),
      customer: r.company_name || r.customer_name || '',
      action: r.response_action,
      to: r.salesperson_email || process.env.QUOTE_CHASE_FALLBACK_TO || 'sales@tuffshop.co.uk',
      salesperson: r.salesperson_name || '',
      respondedAt: r.responded_at,
    }));
    if (!apply) {
      return res.json({ dryRun: true, since: since.toISOString(), count: plan.length, plan,
        hint: 'POST again with {"confirm":"RESEND"} to send' });
    }

    let sent = 0, failed = 0;
    const results = [];
    for (const r of q.rows) {
      const detail = { action: r.response_action, reason: r.response_reason || '',
                       note: r.response_note || '', stage: r.stage };
      const mail = buildResponseEmail(quoteRowToView(r), detail);
      const to = r.salesperson_email || process.env.QUOTE_CHASE_FALLBACK_TO || 'sales@tuffshop.co.uk';
      try {
        await sendQuoteMail({ to, replyTo: r.customer_email || undefined,
          subject: mail.subject, html: mail.html, force: true });
        sent++;
        results.push({ orderId: Number(r.order_id), to, sent: true });
        await new Promise((d) => setTimeout(d, 300));
      } catch (e) {
        failed++;
        results.push({ orderId: Number(r.order_id), to, error: e.message });
        console.error(`[quote-chase] resend failed for SO${r.order_id}: ${e.message}`);
      }
    }
    console.log(`[quote-chase] resent ${sent} response notification(s), ${failed} failed`);
    res.json({ resent: sent, failed, since: since.toISOString(), results });
  } catch (e) {
    console.error('[quote-chase] resend-notifications failed:', e.message);
    res.status(500).json({ error: e.message });
  }
});
app.post('/api/quote-chase/one-off', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'Not configured' });
  try {
    const body = req.body || {};
    const days = Math.min(3650, Math.max(1, parseInt(body.days, 10) || 90));
    // A quote sent a few days ago does not want a robot chasing it — the
    // salesperson is very likely still mid-conversation. Floor of 7 days.
    const minAgeDays = Math.max(0, parseInt(body.minAgeDays, 10) || 7);
    const send = body.confirm === ONE_OFF_CONFIRM;
    const limit = Math.max(0, parseInt(body.limit, 10) || 0);

    const q = await pool.query(
      `SELECT * FROM quote_chase
        WHERE still_quote_sent = TRUE AND is_test = FALSE
          AND one_off_sent_at IS NULL
          AND responded_at IS NULL AND stopped_at IS NULL
          AND COALESCE(customer_email, '') <> ''
          AND entered_status_at >= NOW() - make_interval(days => $1)
          AND entered_status_at <= NOW() - make_interval(days => $3)
          AND NOT (COALESCE(channel_id, 0) = ANY($2::bigint[]))
        ORDER BY entered_status_at DESC`,
      [days, quoteExcludedChannelsParam(), minAgeDays]
    );

    let groups = groupQuotesForChase(q.rows.map((r) => ({ ...quoteRowToView(r), stage: r.stage, row: r })));
    const totalGroups = groups.length;
    if (limit) groups = groups.slice(0, limit);

    const results = [];
    let sent = 0, failed = 0;
    for (const group of groups) {
      const driver = group.driver;
      const ids = group.quotes.map((x) => x.orderId);
      const mail = buildRefreshEmail(group.quotes, (x) => quoteResponseUrl(x.row.token));
      const entry = {
        to: driver.customerEmail,
        company: driver.companyName || driver.customerName,
        quotes: ids,
        value: group.quotes.reduce((a, b) => a + Number(b.netValue || 0), 0),
        subject: mail.subject,
        replyTo: staffEmail(driver.salespersonEmail) || null,
      };
      if (!send) { results.push({ ...entry, wouldSend: true }); continue; }
      try {
        await sendQuoteMail({
          to: driver.customerEmail,
          replyTo: staffEmail(driver.salespersonEmail) || undefined,
          subject: mail.subject, html: mail.html, text: mail.text,
          force: true,           // the chase may still be in dry run; this is a deliberate one-off
        });
        await pool.query(
          `UPDATE quote_chase SET one_off_sent_at = NOW() WHERE order_id = ANY($1::bigint[])`,
          [ids]
        );
        for (const id of ids) {
          try { await postBpOrderNote(id, buildBpNote('one_off', { to: driver.customerEmail })); }
          catch (e) { /* a missing note must not undo a sent email */ }
        }
        sent++;
        results.push({ ...entry, sent: true });
        await new Promise((r2) => setTimeout(r2, 400));   // gentle on SMTP and on the BP note API
      } catch (e) {
        failed++;
        results.push({ ...entry, error: e.message });
        console.error(`[quote-chase] one-off failed for ${driver.customerEmail}: ${e.message}`);
      }
    }

    console.log(`[quote-chase] one-off ${send ? 'SEND' : 'DRY RUN'}: ${groups.length} customer(s), ${q.rowCount} quote(s), sent=${sent} failed=${failed}`);
    res.json({
      dryRun: !send,
      days,
      minAgeDays,
      window: `quotes aged ${minAgeDays}-${days} days`,
      quotes: q.rowCount,
      customers: totalGroups,
      customersThisRun: groups.length,
      totalValue: q.rows.reduce((a, b) => a + Number(b.net_value || 0), 0),
      sent, failed,
      results,
      ...(send ? {} : { hint: `POST again with {"confirm":"${ONE_OFF_CONFIRM}"} to actually send` }),
    });
  } catch (e) {
    console.error('[quote-chase] one-off failed:', e.message);
    res.status(500).json({ error: e.message });
  }
});

// Render the one-off email exactly as a given customer would receive it, without
// sending anything. Reviewing the real thing beats reviewing a description of it.
app.get('/api/quote-chase/one-off-preview', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'Not configured' });
  try {
    const days = Math.min(3650, Math.max(1, parseInt(req.query.days, 10) || 90));
    const minAgeDays = Math.max(0, parseInt(req.query.minAgeDays, 10) || 7);
    const wanted = String(req.query.email || '').trim().toLowerCase();
    const q = await pool.query(
      `SELECT * FROM quote_chase
        WHERE still_quote_sent = TRUE AND is_test = FALSE
          AND one_off_sent_at IS NULL
          AND responded_at IS NULL AND stopped_at IS NULL
          AND COALESCE(customer_email, '') <> ''
          AND entered_status_at >= NOW() - make_interval(days => $1)
          AND entered_status_at <= NOW() - make_interval(days => $3)
          AND NOT (COALESCE(channel_id, 0) = ANY($2::bigint[]))`,
      [days, quoteExcludedChannelsParam(), minAgeDays]
    );
    let groups = groupQuotesForChase(q.rows.map((r) => ({ ...quoteRowToView(r), stage: r.stage, row: r })));
    if (wanted) groups = groups.filter((g) => g.key === wanted);
    else groups.sort((a, b) => b.quotes.length - a.quotes.length);   // show the busiest by default
    if (!groups.length) return res.status(404).send('no matching customer in the one-off set');
    const mail = buildRefreshEmail(groups[0].quotes, (x) => quoteResponseUrl(x.row.token));
    res.set('Content-Type', 'text/html; charset=utf-8').send(
      `<p style="font:12px monospace;background:#f4f4f4;padding:10px;margin:0 0 16px;">` +
      `To: ${groups[0].driver.customerEmail} &nbsp;·&nbsp; Reply-To: ${groups[0].staffEmail(driver.salespersonEmail) || '-'}<br>` +
      `Subject: <strong>${mail.subject}</strong> &nbsp;·&nbsp; ${groups[0].quotes.length} quote(s)</p>` + mail.html
    );
  } catch (e) {
    res.status(500).send(e.message);
  }
});

app.post('/api/quote-chase/stop', async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'Not configured' });
  try {
    const { orderId, by, resume } = req.body || {};
    if (!orderId) return res.status(400).json({ error: 'orderId required' });
    const r = await pool.query(
      resume
        ? `UPDATE quote_chase SET stopped_at = NULL, stopped_by = NULL, last_checked_at = NOW()
            WHERE order_id = $1 RETURNING order_id`
        : `UPDATE quote_chase SET stopped_at = NOW(), stopped_by = $2, last_checked_at = NOW()
            WHERE order_id = $1 RETURNING order_id`,
      resume ? [orderId] : [orderId, String(by || '').slice(0, 120) || null]
    );
    if (r.rowCount === 0) {
      // Only tracked quotes can be stopped — a live-read row has no chase to stop.
      return res.status(404).json({ error: 'not tracked yet — nothing is chasing this quote' });
    }
    console.log(`[quote-chase] SO${orderId} ${resume ? 'resumed' : 'stopped'}${by ? ' by ' + by : ''}`);
    res.json({ success: true });
  } catch (e) {
    console.error('[quote-chase] stop failed:', e.message);
    res.status(500).json({ error: e.message });
  }
});

// Dashboard feed: everything currently in "Quote sent", backlog included so the
// quotes deliberately not being chased are still visible to work manually.
// Only the Sales Hub page reads this, and it is the whole quote pipeline with
// customer names and values in it — so it needs a signed-in person.
// GET /api/quote-chase/:orderId/chase-preview?stage=1 - the chase email for one quote, built
// from what quote_chase holds for it (i.e. what the customer was sent), beside the order's
// current total. Buttons are disabled so the preview cannot answer for the customer.
app.get('/api/quote-chase/:orderId/chase-preview', (req, res, next) => app.locals.requireHubUser(req, res, next), async (req, res) => {
  if (!useDatabase) return res.status(503).send('Not configured');
  try {
    const q = await pool.query(`SELECT * FROM quote_chase WHERE order_id = $1`, [Number(req.params.orderId)]);
    if (!q.rowCount) return res.status(404).send('That order was never tracked by the quote chase.');
    const r = q.rows[0];
    const stage = Math.min(Math.max(Number(req.query.stage) || Number(r.stage) || 1, 1), 3);
    const mail = buildChaseEmail([{ ...quoteRowToView(r), stage: r.stage }], stage, () => quoteResponseUrl(r.token));
    let now = '';
    try {
      const o = ((await bpLive('GET', `/order-service/order/${r.order_id}`)) || [])[0];
      if (o) now = `Brightpearl now: ${gbpText(o.totalValue && o.totalValue.baseNet)} + VAT, reference "${o.reference || ''}"`;
    } catch { /* preview still useful without it */ }
    const html = String(mail.html).replace(/href="[^"]*"/g, 'href="#" onclick="return false"');
    res.type('html').send(`<div style="font-family:Arial,sans-serif;background:#fff4e5;border:1px solid #f5c26b;padding:10px 14px;margin:0 0 14px;font-size:13px">
      <b>Preview of chase ${stage} for SO${r.order_id}</b> - as stored: ${gbpText(r.net_value)} + VAT, reference "${String(r.reference || '').replace(/</g, '&lt;')}",
      to ${String(r.customer_email || '').replace(/</g, '&lt;')}. ${now}<br>Subject: ${String(mail.subject).replace(/</g, '&lt;')}<br>
      Last chase sent: ${r.last_chase_at ? new Date(r.last_chase_at).toLocaleString('en-GB', { timeZone: 'Europe/London' }) : 'never'} (buttons disabled in this preview)</div>${html}`);
  } catch (e) { res.status(500).send('Preview failed: ' + e.message); }
});
const gbpText = (n) => '£' + (Number(n) || 0).toLocaleString('en-GB', { minimumFractionDigits: 2, maximumFractionDigits: 2 });

// POST /api/quote-chase/refresh - bring every tracked, still-open quote's total / reference /
// customer up to date from Brightpearl now. Sends nothing.
app.post('/api/quote-chase/refresh', (req, res, next) => app.locals.requireHubUser(req, res, next), async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'Not configured' });
  try {
    const q = await pool.query(`SELECT * FROM quote_chase WHERE still_quote_sent = TRUE AND is_test = FALSE`);
    res.json(await refreshQuoteChaseRows(q.rows));
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/api/quote-chase/list', (req, res, next) => app.locals.requireHubUser(req, res, next), async (req, res) => {
  if (!useDatabase) return res.status(503).json({ error: 'Not configured' });
  try {
    const q = await pool.query(
      `SELECT * FROM quote_chase
        WHERE still_quote_sent = TRUE AND is_test = FALSE
          AND NOT (COALESCE(channel_id, 0) = ANY($1::bigint[]))
        ORDER BY entered_status_at DESC`,
      [quoteExcludedChannelsParam()]
    );

    // Nothing tracked yet means the poller has never run. Showing an empty table
    // then would be wrong — the quotes exist, we just are not chasing them — so
    // read the status straight from Brightpearl instead. This keeps the "what is
    // on Quote Sent" view useful before the chase engine is ever switched on.
    //
    // Deliberately does NOT resolve each order's true status-entry time: that is
    // one note lookup per order (126+ calls) and far too slow for a page load.
    // updatedOn is close enough for an age column and is flagged as such.
    if (q.rowCount === 0 && BRIGHTPEARL_API_TOKEN && BRIGHTPEARL_ACCOUNT_ID) {   // q already excludes is_test
      const ids = await bpQuoteSentOrderIds();
      const orders = [];
      for (let i = 0; i < ids.length; i += 200) {
        orders.push(...(await bpLive('GET', `/order-service/order/${ids.slice(i, i + 200).join(',')}`) || []));
      }
      const quotes = [];
      for (const o of orders) {
        if (QUOTE_CHASE_EXCLUDED_CHANNELS.includes(quoteChannelOf(o))) continue;   // sportswear, handled separately
        const cust = (o.parties && o.parties.customer) || {};
        const sp = await resolveSalesperson(o.createdById);   // cached, ~10 distinct staff
        quotes.push({
          orderId: o.id,
          customerPhone: quoteCustomerWhatsApp(cust),
          customerName: cust.contactName || cust.addressFullName || '',
          companyName: cust.companyName || '',
          customerEmail: quoteChaseEmail(o),   // delivery contact, not accounts
          netValue: parseFloat((o.totalValue && o.totalValue.baseNet) || 0),
          reference: o.reference || '',
          salespersonName: sp.name,
          salespersonEmail: sp.email,
          enteredStatusAt: o.updatedOn || o.createdOn,
          seeded: true, stage: 0, stoppedAt: null, stoppedBy: null,
          lastChaseAt: null, handoverAt: null, respondedAt: null,
          responseAction: null, responseReason: null, responseNote: null,
        });
      }
      quotes.sort((a, b) => new Date(b.enteredStatusAt) - new Date(a.enteredStatusAt));
      return res.json({
        dryRun: quoteChaseDryRun(),
        enabled: process.env.QUOTE_CHASE_ENABLED === 'true',
        source: 'live',
        whatsapp: quoteWhatsAppMeta(),
        quotes: await attachSalesWhatsApp(quotes),
      });
    }

    res.json({
      dryRun: quoteChaseDryRun(),
      enabled: process.env.QUOTE_CHASE_ENABLED === 'true',
      source: 'tracked',
      whatsapp: quoteWhatsAppMeta(),
      quotes: await attachSalesWhatsApp(q.rows.map((r) => ({
        ...quoteRowToView(r),
        seeded: r.seeded,
        oneOffSentAt: r.one_off_sent_at,   // the one-off backlog email, not a chase
        statusId: r.status_id,
        statusName: r.status_id === 60 ? 'Order confirmation sent' : r.status_id === 18 ? 'Quote sent' : null,
        stoppedAt: r.stopped_at,
        stoppedBy: r.stopped_by,
        stage: r.stage,
        lastChaseAt: r.last_chase_at,
        handoverAt: r.handover_at,
        respondedAt: r.responded_at,
        responseAction: r.response_action,
        responseReason: r.response_reason,
        responseNote: r.response_note,
        responseVia: r.response_via,
      }))),
    });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// Sales Hub — "answer this customer email" endpoints. Kept in their own module
// because this file is edited by several sessions at once; dependencies are
// passed in rather than reached for, so the module stays testable.
// Who is using the Sales Hub. Identification only — every other /api/* route
// stays open, because the purchasing hub and the React app share this backend.
registerHubAuthRoutes(app, { pool, useDatabase });

registerSalesHubRoutes(app, {
  bpLive,
  postBpOrderNote,
  pool,
  useDatabase,
  resolveSalesperson,
});

// Accounts automation (test phase: BP test account only). See accounts/routes.js.
registerAccountsRoutes(app, { getPool: () => pool });

// Self-service returns: the public page at /returns (and returns.tuffshop.co.uk) plus
// the staff queue. See returnsRoutes.js.
registerReturnsRoutes(app, {
  bpLive,
  postBpOrderNote,
  pool: () => pool,
  useDatabase,
  rootDir: __dirname,
});

// Storage-unit picking list -> Bob on WhatsApp, weekdays 15:00 (off until PICKING_ENABLED=on).
registerPickingSheet(app, { getPool: () => pool, waPhoneNumberId });
registerSaleAlerts(app, { getPool: () => pool });   // STW sale-item emails; off unless SALE_ALERTS_ENABLED=review|live

// Weekly sales activity email (Webex calls + BP orders), Mondays. Off until CALL_REPORT_ENABLED=on.
registerCallReport(app, { getPool: () => pool, bpLive });

// Travelex/ASDA bulk-PO tracker: overlay data for the BP extension, warning emails + monthly report to Matt.
registerTravelexPo(app, { getPool: () => pool, bpLive });
registerShiptheoryExport(app, { getPool: () => pool, bpLive });
registerBpUsage(app, { getPool: () => pool });
registerOrderRules(app, { getPool: () => pool });   // BP automation-rule replacement: WATCH ONLY (logs what 8 rules would do, writes nothing to BP)

// Whether the SALES WhatsApp number is set up, so the dashboard can say why
// the chat buttons are missing instead of failing on click.
function quoteWhatsAppMeta() {
  return {
    salesConfigured: !!(process.env.WHATSAPP_TOKEN && process.env.WHATSAPP_SALES_PHONE_NUMBER_ID),
    templatesConfigured: !!process.env.WHATSAPP_WABA_ID,
  };
}

// One query for the whole page: per customer phone, the state of the SALES
// conversation (unread count, last message, whether the 24h reply window is
// open). Proof-number traffic is excluded by channel — a customer chatting
// about a proof must not look like a sales reply.
async function attachSalesWhatsApp(quotes) {
  const phones = [...new Set(quotes.map((q) => q.customerPhone).filter(Boolean))];
  const byPhone = {};
  if (useDatabase && phones.length) {
    try {
      const r = await pool.query(
        `SELECT m.peer_number,
                COUNT(*) FILTER (WHERE m.direction = 'in' AND m.read_at IS NULL) AS unread,
                MAX(m.created_at) AS last_at,
                MAX(m.created_at) FILTER (WHERE m.direction = 'in') AS last_in_at,
                (SELECT body FROM whatsapp_messages x
                  WHERE x.peer_number = m.peer_number AND x.channel = 'sales'
                  ORDER BY x.created_at DESC LIMIT 1) AS last_body,
                (SELECT direction FROM whatsapp_messages x
                  WHERE x.peer_number = m.peer_number AND x.channel = 'sales'
                  ORDER BY x.created_at DESC LIMIT 1) AS last_direction
           FROM whatsapp_messages m
          WHERE m.channel = 'sales' AND m.peer_number = ANY($1::text[])
          GROUP BY m.peer_number`,
        [phones]
      );
      const now = Date.now();
      for (const row of r.rows) {
        const lastIn = row.last_in_at ? new Date(row.last_in_at).getTime() : null;
        byPhone[row.peer_number] = {
          unread: Number(row.unread) || 0,
          lastAt: row.last_at,
          lastBody: row.last_body,
          lastDirection: row.last_direction,
          // When they last wrote TO US. The chase treats this as an answer, so
          // the dashboard has to show it or a quote just goes quiet with no
          // visible reason.
          lastInAt: row.last_in_at || null,
          windowOpen: lastIn ? lastIn + 24 * 3600 * 1000 > now : false,
        };
      }
    } catch (e) {
      console.error('[quote-chase] sales WhatsApp summary failed:', e.message);
    }
  }
  return quotes.map((q) => ({ ...q, whatsapp: (q.customerPhone && byPhone[q.customerPhone]) || null }));
}

const quoteEsc = (s) => String(s == null ? '' : s)
  .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');

function quotePage(title, body) {
  return `<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>${quoteEsc(title)}</title></head>
<body style="margin:0;background:#f4f6f8;font-family:Arial,sans-serif;color:#333;">
  <div style="max-width:560px;margin:40px auto;background:#fff;border-radius:8px;padding:28px 30px;box-shadow:0 1px 4px rgba(0,0,0,.08);">
    <h2 style="margin-top:0;color:#0073e6;">${quoteEsc(title)}</h2>
    ${body}
  </div></body></html>`;
}

function quoteThanksPage(r) {
  return quotePage('Thank you',
    `<p>We have your answer and ${quoteEsc(r.salesperson_name || 'your account manager')} has been told.</p>
     <p style="color:#777;font-size:13px;">Quote SO${r.order_id}. If that was a mistake, just reply to the email.</p>`);
}

// One click from the email, without a security appliance answering on the
// customer's behalf.
//
// Barracuda (which this domain sits behind) and Outlook Safe Links fetch every
// URL in an email to scan it, before the recipient has opened anything. If the
// link itself recorded the answer, the scanner would record it — "customer
// accepted" seconds after sending, from a robot, and the chase would stop.
//
// So the GET records nothing. It returns a page that POSTs the answer from
// JavaScript on load. Scanners fetch HTML; they do not run scripts, so they
// record nothing. A real browser records instantly and the customer sees only
// "thanks". <noscript> leaves a button for the rare person with JS off.
//
// Not bulletproof — a scanner driving a headless browser would still execute it —
// but it is the strongest signal available, and responses carry `via` so a flood
// of identical answers arriving in seconds would be recognisable.
function quoteAutoConfirmPage(r, action) {
  const label = (QUOTE_ACTIONS.find((a) => a.key === action) || {}).label || action;
  const reasons = QUOTE_CANCEL_REASONS.map((x) => `
    <label style="display:block;margin:5px 0;"><input type="radio" name="reason" value="${x.key}" style="margin-right:8px;">${quoteEsc(x.label)}</label>`).join('');

  return quotePage(`Quote SO${r.order_id}`, `
    <!-- Nothing is recorded until a person presses this.
         Email security scanners (Barracuda, Mimecast, Defender Safe Links)
         fetch every link in a message to check it, and the aggressive ones
         render the page with JavaScript. This page used to answer on load, so
         a scanner visiting all four buttons could record an answer — possibly
         "Cancel" — before the customer had even opened the email. A button
         that must be pressed is the one check those scanners do not pass. -->
    <div id="confirm">
      <p style="font-size:16px;margin-bottom:4px;">You chose <strong>${quoteEsc(label)}</strong></p>
      <p style="color:#777;font-size:13px;margin-top:0;">Quote SO${r.order_id}</p>
      <button id="confirmbtn" style="background:#0073e6;color:#fff;border:0;padding:14px 26px;border-radius:6px;font-size:16px;font-weight:bold;cursor:pointer;margin-top:10px;">
        Confirm
      </button>
      <p style="color:#777;font-size:13px;margin-top:14px;">One press is all we need &mdash; we will pass it to your account manager.</p>
    </div>

    <div id="working" style="display:none;">
      <p style="font-size:15px;">Recording your answer&hellip;</p>
      <p style="color:#777;font-size:13px;">${quoteEsc(label)} &middot; quote SO${r.order_id}</p>
    </div>

    <div id="done" style="display:none;">
      <p style="font-size:16px;"><strong>Thanks &mdash; that is logged.</strong></p>
      <p id="donetext">We have told ${quoteEsc(r.salesperson_name || 'your account manager')} that you chose
         &ldquo;${quoteEsc(label)}&rdquo; for quote SO${r.order_id}.</p>
      ${action === 'cancel' ? `
      <div id="extrawrap" style="margin:18px 0;padding:16px;background:#fafafa;border-radius:6px;">
        <div style="font-weight:bold;margin-bottom:6px;">If you don&#39;t mind saying why
          <span style="font-weight:normal;color:#777;">(optional)</span></div>
        <form id="extra">
          ${reasons}
          <textarea name="note" rows="3" placeholder="Anything else?"
            style="width:100%;box-sizing:border-box;margin-top:8px;padding:10px;border:1px solid #ccc;border-radius:6px;font-family:inherit;"></textarea>
          <button id="extrasend" type="submit" style="margin-top:10px;background:#0073e6;color:#fff;border:0;padding:11px 20px;border-radius:6px;font-weight:bold;cursor:pointer;">Send</button>
          <div id="extraerr" style="display:none;color:#c0392b;margin-top:8px;font-size:13px;">
            Sorry, that did not send. Please reply to the email instead.</div>
        </form>
      </div>
      <!-- Replaces the form outright rather than adding a note beside it: a small
           confirmation next to a still-visible form reads as "nothing happened". -->
      <div id="extradone" style="display:none;margin:18px 0;padding:16px;background:#eefaf0;border-left:4px solid #1e7b34;border-radius:6px;">
        <strong>Thanks for your feedback.</strong><br>
        <span style="color:#555;font-size:13px;">That has been passed on to
          ${quoteEsc(r.salesperson_name || 'your account manager')}.</span>
      </div>` : ''}
      <p style="color:#777;font-size:13px;">Changed your mind? Just reply to the email.</p>
    </div>

    <div id="failed" style="display:none;">
      <p>Sorry, we could not record that automatically.</p>
      <button id="retry" style="background:#0073e6;color:#fff;border:0;padding:12px 20px;border-radius:6px;font-weight:bold;cursor:pointer;">Try again</button>
      <p style="color:#777;font-size:13px;">Or reply to the email and we will sort it.</p>
    </div>

    <noscript>
      <p>Press the button to confirm: <strong>${quoteEsc(label)}</strong> for quote SO${r.order_id}.</p>
      <form method="POST" action="/quote/${quoteEsc(r.token)}/confirm">
        <input type="hidden" name="action" value="${quoteEsc(action)}">
        <button type="submit" style="background:#0073e6;color:#fff;border:0;padding:13px 22px;border-radius:6px;font-size:15px;font-weight:bold;cursor:pointer;">Confirm</button>
      </form>
    </noscript>

    <script>
      var TOKEN = ${JSON.stringify(r.token)}, ACTION = ${JSON.stringify(action)};
      function show(id){ ['confirm','working','done','failed'].forEach(function(x){
        var el=document.getElementById(x); if(el) el.style.display = (x===id?'block':'none'); }); }
      function send(){
        show('working');
        fetch('/api/quote-chase/respond', {
          method:'POST', headers:{'Content-Type':'application/json'},
          body: JSON.stringify({ token:TOKEN, action:ACTION, via:'click' })
        }).then(function(res){ if(!res.ok) throw new Error(); return res.json().catch(function(){ return {}; }); })
          .then(function(j){
            // First press wins. Say plainly what we hold — a different button
            // appearing to do nothing is what makes people press all of them.
            if (j && j.duplicate) {
              var t = document.getElementById('donetext');
              var held = j.heldLabel || 'your answer';
              if (t) t.textContent = 'We already have your answer for quote SO' +
                ${JSON.stringify(String(r.order_id))} + ': "' + held + '". ' +
                'That is what has gone to your account manager, and pressing another button will not change it. ' +
                'If it is wrong, just reply to the email and we will sort it.';
              // The cancel-reason box belongs to a fresh cancellation, not to
              // somebody revisiting an answer already given.
              var x = document.getElementById('extrawrap'); if (x) x.style.display = 'none';
            }
            show('done');
          })
          .catch(function(){ show('failed'); });
      }
      // NOT called on load. A scanner rendering this page must not be able to
      // answer for the customer.
      //
      // isTrusted is false for a click produced by script — which is how a
      // detonation sandbox that DOES interact with pages would press this. A
      // real finger or a keyboard Enter gives true. Cheap, and it costs a real
      // customer nothing.
      document.getElementById('confirmbtn').addEventListener('click', function(ev){
        if (ev && ev.isTrusted === false) return;
        send();
      });
      var retry=document.getElementById('retry'); if(retry) retry.addEventListener('click', send);
      var extra=document.getElementById('extra');
      if (extra) extra.addEventListener('submit', function(ev){
        ev.preventDefault();
        var btn=document.getElementById('extrasend');
        var err=document.getElementById('extraerr');
        var rs=extra.querySelector('input[name=reason]:checked');
        err.style.display='none';
        btn.disabled=true; btn.textContent='Sending…';
        fetch('/api/quote-chase/respond', {
          method:'POST', headers:{'Content-Type':'application/json'},
          body: JSON.stringify({ token:TOKEN, action:ACTION, via:'click',
            reason: rs?rs.value:null, note: extra.note.value })
        }).then(function(res){
          if(!res.ok) throw new Error();
          document.getElementById('extrawrap').style.display='none';
          document.getElementById('extradone').style.display='block';
        }).catch(function(){
          btn.disabled=false; btn.textContent='Send';
          err.style.display='block';
        });
      });
    </script>`);
}

function quoteFormPage(r, preselect) {
  const actions = QUOTE_ACTIONS.map((a) => `
    <label style="display:block;margin:8px 0;padding:12px 14px;border:2px solid ${a.key === preselect ? '#0073e6' : '#ddd'};border-radius:6px;cursor:pointer;">
      <input type="radio" name="action" value="${a.key}" ${a.key === preselect ? 'checked' : ''} style="margin-right:8px;">
      ${quoteEsc(a.label)}</label>`).join('');
  const reasons = QUOTE_CANCEL_REASONS.map((x) => `
    <label style="display:block;margin:5px 0;"><input type="radio" name="reason" value="${x.key}" style="margin-right:8px;">${quoteEsc(x.label)}</label>`).join('');

  return quotePage(`Quote SO${r.order_id}`, `
    <form id="f">
      <p>How would you like to proceed?</p>
      ${actions}
      <div id="reasons" style="display:${preselect === 'cancel' ? 'block' : 'none'};margin:14px 0;padding:14px;background:#fafafa;border-radius:6px;">
        <div style="font-weight:bold;margin-bottom:6px;">If you don&#39;t mind saying why <span style="font-weight:normal;color:#777;">(optional)</span></div>
        ${reasons}
      </div>
      <div style="margin:14px 0;">
        <div style="font-weight:bold;margin-bottom:6px;">Anything else? <span style="font-weight:normal;color:#777;">(optional)</span></div>
        <textarea name="note" rows="3" style="width:100%;box-sizing:border-box;padding:10px;border:1px solid #ccc;border-radius:6px;font-family:inherit;"></textarea>
      </div>
      <button type="submit" style="background:#0073e6;color:#fff;border:0;padding:13px 22px;border-radius:6px;font-size:15px;font-weight:bold;cursor:pointer;">Send</button>
      <p id="err" style="color:#c0392b;display:none;">Sorry, that did not save. Please reply to the email instead.</p>
    </form>
    <script>
      var f=document.getElementById('f');
      f.addEventListener('change',function(){
        var a=f.querySelector('input[name=action]:checked');
        document.getElementById('reasons').style.display=(a&&a.value==='cancel')?'block':'none';
      });
      f.addEventListener('submit',function(ev){
        ev.preventDefault();
        var a=f.querySelector('input[name=action]:checked');
        if(!a){return;}
        var rs=f.querySelector('input[name=reason]:checked');
        fetch('/api/quote-chase/respond',{method:'POST',headers:{'Content-Type':'application/json'},
          body:JSON.stringify({token:${JSON.stringify(r.token)},action:a.value,
            reason:(a.value==='cancel'&&rs)?rs.value:null,note:f.note.value})})
          .then(function(res){ if(!res.ok) throw new Error(); location.href=location.pathname; })
          .catch(function(){ document.getElementById('err').style.display='block'; });
      });
    </script>`);
}

initializeQuoteChaseTable();
initializeClientLogTable();
refreshBankHolidays();
setInterval(() => refreshBankHolidays(), 7 * 24 * 60 * 60 * 1000);
if (process.env.QUOTE_CHASE_ENABLED === 'true' && BRIGHTPEARL_API_TOKEN && BRIGHTPEARL_ACCOUNT_ID) {
  setTimeout(() => pollQuoteChase().catch((e) => console.error('Initial quote-chase run failed:', e.message)), 4 * 60 * 1000);
  setInterval(() => pollQuoteChase().catch((e) => console.error('Quote-chase poll failed:', e.message)), 30 * 60 * 1000);
  console.log(`✅ Quote-chase poller scheduled (every 30 min, first run +4min). Dry-run ${quoteChaseDryRun() ? 'ON' : 'OFF'}.`);
} else {
  console.log('ℹ️  Quote-chase poller idle (set QUOTE_CHASE_ENABLED=true to start).');
}
// Fill customer_phone on quote rows tracked before the column existed: 200 per
// pass, so the backlog is done within a few passes and then it is a no-op.
// Deliberately NOT gated on QUOTE_CHASE_ENABLED — the Quote Sent page shows
// tracked rows (and their WhatsApp buttons) whether or not the chase runs.
if (BRIGHTPEARL_API_TOKEN && BRIGHTPEARL_ACCOUNT_ID) {
  // Offset from the phone back-fill so the two are not hitting Brightpearl at
  // the same moment.
  setTimeout(() => backfillQuoteEmails().catch((e) => console.error('Quote chase-address back-fill failed:', e.message)), 6 * 60 * 1000);
  setInterval(() => backfillQuoteEmails().catch((e) => console.error('Quote chase-address back-fill failed:', e.message)), 30 * 60 * 1000);
  setTimeout(() => backfillQuotePhones().catch((e) => console.error('Quote phone back-fill failed:', e.message)), 5 * 60 * 1000);
  setInterval(() => backfillQuotePhones().catch((e) => console.error('Quote phone back-fill failed:', e.message)), 30 * 60 * 1000);
}

// Not gated on BRIGHTPEARL creds or QUOTE_CHASE_ENABLED: a chase already sent
// can still be answered whether or not the sender is running, so the statement
// that records the answer must be checked on every boot.
setTimeout(() => quoteResponseSqlSelfCheck(), 10 * 1000);

app.listen(PORT, () => {
  console.log(`✅ SFTP Proxy running on port ${PORT}`);
});






































