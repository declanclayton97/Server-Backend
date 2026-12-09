// Helpers for the incoming email: strip the signature / boilerplate so parsers only
// see what the sender actually wrote.

// The first line matching any of these ends the useful text. Our own signature starts
// with "--" or the Christmas-hours banner; forwarded chains start with "From:".
const CUT_MARKERS = [
  /^--\s*$/,
  /^christmas\s*&\s*new year opening hours/i,
  /^from:\s/i,
  /^-{2,}\s*original message/i,
  /^sent from my (iphone|ipad|android)/i,
  /^this email and any attachments/i,
];

export function messageText(body) {
  const out = [];
  for (const raw of String(body || '').split(/\r?\n/)) {
    const line = raw.trim();
    if (CUT_MARKERS.some(re => re.test(line))) break;
    out.push(line);
  }
  return out.join('\n').replace(/\n{3,}/g, '\n\n').trim();
}

// "£39", "39.00", "£1,234.56" -> number (first money-looking value).
export function firstAmount(text) {
  const m = String(text).match(/£\s*([0-9][0-9,]*(?:\.[0-9]{1,2})?)/) || String(text).match(/\b([0-9][0-9,]*\.[0-9]{2})\b/);
  return m ? Number(m[1].replace(/,/g, '')) : null;
}

// UK dates: 8/12/26, 08/12/2026, 8.12.2026 -> "2026-12-08".
export function firstUkDate(text) {
  const m = String(text).match(/\b(\d{1,2})[\/.\-](\d{1,2})[\/.\-](\d{2}|\d{4})\b/);
  if (!m) return null;
  let [, d, mo, y] = m; if (y.length === 2) y = '20' + y;
  const iso = `${y}-${mo.padStart(2, '0')}-${d.padStart(2, '0')}`;
  return Number.isNaN(Date.parse(iso)) ? null : iso;
}

export const round2 = n => Math.round(n * 100) / 100;
