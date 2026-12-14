import test from 'node:test';
import assert from 'node:assert/strict';
import { pickMatch, planMatches } from './bankMatch.js';

const line = (ref, amount, direction = 'in', date = '2026-12-10') => ({ ref, amount, direction, date });

test('510654: picks the receipt for the order, not the June invoice with the same amount', () => {
  const r = pickMatch(line('510654', 118.99), [
    { id: 'a', kind: 'unmatched-receipt', orderId: '510654', reference: 'PayPal: hjdrbah4 SI-427797', amount: 118.99, direction: 'in', score: 7 },
    { id: 'b', kind: 'unpaid-invoice', orderId: '468899', reference: 'SI-392883', amount: 118.99, direction: 'in', score: 1 },
  ]);
  assert.equal(r.action, 'match');
  assert.equal(r.candidate.id, 'a');
});

test('two receipts for the same order and amount -> person', () => {
  const c = { kind: 'unmatched-receipt', orderId: '510100', reference: '', amount: 10, direction: 'in' };
  const r = pickMatch(line('510100', 10), [{ ...c, id: 1 }, { ...c, id: 2 }]);
  assert.equal(r.action, 'person');
  assert.match(r.reason, /2 Brightpearl transactions/);
});

test('same amount but a different order -> person, never a guess', () => {
  const r = pickMatch(line('510200', 50), [{ id: 1, kind: 'unmatched-receipt', orderId: '510999', reference: 'PayPal: x', amount: 50, direction: 'in' }]);
  assert.equal(r.action, 'person');
  assert.match(r.reason, /none carry 510200/);
});

test('a penny out is not a match', () => {
  const r = pickMatch(line('510300', 20.01), [{ id: 1, kind: 'unmatched-receipt', orderId: '510300', amount: 20, direction: 'in' }]);
  assert.equal(r.action, 'person');
});

test('withdrawal matches on a reference inside the text (GOOGLE)', () => {
  const r = pickMatch(line('GOOGLE', 1.59, 'out'), [{ id: 9, kind: 'unmatched-payment', reference: 'GOOGLE Invoice ID 3504000383', amount: 1.59, direction: 'out' }]);
  assert.equal(r.action, 'match');
});

test('refund id matches the payment carrying it', () => {
  const r = pickMatch(line('132683', 137.95, 'out'), [{ id: 4, kind: 'unmatched-payment', orderId: '132683', amount: 137.95, direction: 'out' }]);
  assert.equal(r.action, 'match');
});

test('an unpaid invoice alone is never auto-allocated', () => {
  const r = pickMatch(line('468899', 118.99), [{ id: 1, kind: 'unpaid-invoice', orderId: '468899', amount: 118.99, direction: 'in' }]);
  assert.equal(r.action, 'person');
});

test('the 2.00 in/out pair is left alone, the rest planned', () => {
  const lines = [line('196-ZfkN5', 2, 'in', '2026-12-09'), line('197-Z_lzk', 2, 'out', '2026-12-09'), line('510891', 117.95)];
  const plan = planMatches(lines, l => l.ref === '510891' ? [{ id: 1, kind: 'unmatched-receipt', orderId: '510891', amount: 117.95, direction: 'in' }] : []);
  assert.equal(plan.leftAlone.length, 1);
  assert.equal(plan.match.length, 1);
  assert.equal(plan.person.length, 0);
});
