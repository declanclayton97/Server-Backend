// Brightpearl allows ~200 API calls a minute for the WHOLE account, shared by every service
// (Tuff-WMS, purchasing, the website apps...). Accounts jobs are never urgent, so they walk:
// at most one call every GAP_MS (default 1.5s = 40 a minute, a fifth of the budget), one at a
// time. Wrap any { get, post, put, patch, del, search } client with paced() before a job uses it.
const sleep = ms => new Promise(r => setTimeout(r, ms));

export function paced(bp, { gapMs = 1500 } = {}) {
  let chain = Promise.resolve();
  let last = 0;
  const wrap = fn => (...args) => {
    const run = chain.then(async () => {
      const wait = last + gapMs - Date.now();
      if (wait > 0) await sleep(wait);
      last = Date.now();
      return fn(...args);
    });
    chain = run.catch(() => {});   // one failed call doesn't stall the queue
    return run;
  };
  const out = { ...bp };
  for (const k of ['get', 'post', 'put', 'patch', 'del', 'search']) if (typeof bp[k] === 'function') out[k] = wrap(bp[k].bind(bp));
  return out;
}
