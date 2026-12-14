// PayPal anomalies -> Brightpearl bank-statement matching (video "reconcile paypal", 11 Dec 2026).
//
// After the anomalies file is imported to bank account 1245, each statement line has to be paired
// with a Brightpearl transaction. BP offers candidates (score x/10) but often more than one with the
// same amount - Stacey picks the one whose ORDER NUMBER / REFERENCE matches the line. This is that
// rule, kept pure so it can be tested; the screen driver feeds it lines + candidates.
//
// line:      { ref, amount, direction: 'in'|'out', date }   ref = order number (deposits) or
//            refund/credit id (withdrawals) or free text (e.g. GOOGLE)
// candidate: { id, kind, orderId, reference, amount, direction, date, score }
//            kind e.g. 'unmatched-receipt', 'unmatched-payment', 'unpaid-invoice'
//
// Result: { action: 'match', candidate } only when exactly ONE candidate has the same amount and
// direction AND carries the line's reference (as its order id or inside its reference text).
// Anything else -> { action: 'person', reason } - never a guess.

const pennies = v => Math.round(Number(v || 0) * 100);
const norm = s => String(s ?? '').trim().toLowerCase();
const ALLOCATE_KINDS = new Set(['unpaid-invoice']);   // would CREATE an allocation, not match - never automatic

function refMatches(lineRef, c) {
  const ref = norm(lineRef);
  if (!ref) return false;
  if (norm(c.orderId) === ref) return true;
  // whole-token match inside the reference text: "PayPal: hjdrbah4 SI-427797", "GOOGLE Invoice ID 35..."
  return norm(c.reference).split(/[^a-z0-9-]+/).includes(ref);
}

export function pickMatch(line, candidates = []) {
  if (!line || !line.ref) return { action: 'person', reason: 'statement line has no reference' };
  const sameMoney = candidates.filter(c =>
    pennies(c.amount) === pennies(line.amount) && (!c.direction || !line.direction || c.direction === line.direction));
  const fits = sameMoney.filter(c => refMatches(line.ref, c) && !ALLOCATE_KINDS.has(c.kind));
  if (fits.length === 1) return { action: 'match', candidate: fits[0] };
  if (fits.length > 1) return { action: 'person', reason: `${fits.length} Brightpearl transactions carry ${line.ref} for ${money(line.amount)}` };
  if (sameMoney.length) return { action: 'person', reason: `${sameMoney.length} transaction(s) for ${money(line.amount)} but none carry ${line.ref}` };
  return { action: 'person', reason: `nothing in Brightpearl for ${line.ref} ${money(line.amount)}` };
}

// Offsetting pairs that are left alone (the 9 Dec 196-/197- 2.00 in + 2.00 out): same amount,
// opposite direction, same day, no order reference.
export function offsettingPairs(lines) {
  const out = [];
  const free = lines.filter(l => !/^\d+$/.test(String(l.ref || '').trim()));
  const used = new Set();
  for (const a of free) for (const b of free) {
    if (a === b || used.has(a) || used.has(b)) continue;
    if (a.direction === 'in' && b.direction === 'out' && pennies(a.amount) === pennies(b.amount) && String(a.date).slice(0, 10) === String(b.date).slice(0, 10)) {
      out.push([a, b]); used.add(a); used.add(b);
    }
  }
  return out;
}

const money = v => `£${(pennies(v) / 100).toFixed(2)}`;

// Run the rule over a whole statement: what would be matched, what goes to a person.
export function planMatches(lines, candidatesFor) {
  const pairs = offsettingPairs(lines);
  const paired = new Set(pairs.flat());
  const match = [], person = [];
  for (const line of lines) {
    if (paired.has(line)) continue;
    const r = pickMatch(line, candidatesFor(line));
    (r.action === 'match' ? match : person).push({ line, ...r });
  }
  return { match, person, leftAlone: pairs };
}
