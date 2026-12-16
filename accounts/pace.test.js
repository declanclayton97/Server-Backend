import test from 'node:test';
import assert from 'node:assert/strict';
import { paced } from './pace.js';

test('calls are spaced at least gapMs apart, one at a time', async () => {
  const at = [];
  const bp = paced({ get: async () => { at.push(Date.now()); } }, { gapMs: 60 });
  await Promise.all([bp.get(), bp.get(), bp.get()]);
  assert.equal(at.length, 3);
  assert.ok(at[1] - at[0] >= 55 && at[2] - at[1] >= 55, JSON.stringify(at));
});
