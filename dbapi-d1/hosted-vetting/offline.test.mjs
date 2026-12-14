// Real local binding tests. No Cloudflare API, deployment, credentials or remote DB.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createRequire } from 'node:module';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
const HERE = dirname(fileURLToPath(import.meta.url));
const require = createRequire(join(HERE, '../emulator/package.json'));
const { Miniflare } = require('miniflare');
const root = process.env.D1_HOSTED_OFFLINE_STAGE;
assert.ok(root, 'build offline glue and set D1_HOSTED_OFFLINE_STAGE');
const secret = 'a'.repeat(64), sha = 'b'.repeat(40), run = 'offline-synthetic-run';

async function fixture(options = {}) {
  const mf = new Miniflare({
    modules: true, modulesRoot: root,
    modulesRules: [
      { type: 'ESModule', include: ['**/*.js'], fallthrough: true },
      { type: 'CompiledWasm', include: ['**/*.wasm'] },
    ],
    scriptPath: join(root, 'index.js'), compatibilityDate: '2025-10-01',
    host: '127.0.0.1', cf: false, d1Persist: false,
    // Deny all Worker egress, including accidental new fetch calls.
    outboundService() { throw Error('offline-egress-forbidden'); },
    bindings: { INVOCATION_SECRET: secret, RUN_ID: run, BUILD_SHA: sha,
      EXPIRES: String(Math.floor(Date.now() / 1000) + (options.expired ? -1 : 600)) },
    d1Databases: options.missing ? {} : { DB: '00000000-0000-0000-0000-000000000001' },
  });
  return mf;
}
function request(mf, edits = {}, method = 'POST') {
  return mf.dispatchFetch('http://localhost/', { method, headers: {
    'x-vet-secret': secret, 'x-vet-run': run, 'x-vet-sha': sha, 'x-vet-phase': 'run', ...edits,
  } });
}
test('real WASM authorization refuses before missing binding access', async () => {
  const mf = await fixture({ missing: true });
  try {
    for (const edits of [{ 'x-vet-secret': '' }, { 'x-vet-secret': 'c'.repeat(64) },
      { 'x-vet-run': 'other' }, { 'x-vet-sha': 'c'.repeat(40) }, { 'x-vet-phase': 'other' }]) {
      const response = await request(mf, edits);
      assert.equal(response.status, 403);
      assert.deepEqual(await response.json(), { stage: 'refused' });
    }
    // Readiness uses no invocation headers and there is deliberately no DB.
    // A refusal here proves the real WASM initialized before authorization.
    const ready = await mf.dispatchFetch('http://localhost/', { method: 'GET' });
    assert.equal(ready.status, 403);
    assert.deepEqual(await ready.json(), { stage: 'refused' });
  } finally { await mf.dispose(); }
  const expired = await fixture({ expired: true, missing: true });
  try { assert.equal((await request(expired)).status, 403); }
  finally { await expired.dispose(); }
});
test('missing sentinel fails closed and never emits provider text', async () => {
  const mf = await fixture();
  try {
    const response = await request(mf);
    assert.equal(response.status, 409);
    const result = await response.json();
    assert.equal(result.stage, 'quarantine');
    assert.equal(result.db_settled, undefined);
    assert.equal(result.statements, 1);
    assert.ok(!JSON.stringify(result).includes('SQLITE'));
  } finally { await mf.dispose(); }
});
test('real shared probe, precise budget, empty header, one-use claim and cleanup', async () => {
  const mf = await fixture();
  try {
    const db = await mf.getD1Database('DB');
    await db.exec("CREATE TABLE rs_db_vet_sentinel (scratch TEXT PRIMARY KEY, run TEXT, cleaned INTEGER DEFAULT 0)");
    await db.prepare("INSERT INTO rs_db_vet_sentinel (scratch) VALUES ('rs-db-exclusive')").run();
    const response = await request(mf);
    const result = await response.json();
    assert.equal(response.status, 200, JSON.stringify(result));
    assert.equal(result.complete, true);
    assert.equal(result.revision, sha);
    assert.equal(result.run_id, run);
    assert.equal(result.db_settled, true);
    assert.equal(result.statements, 12);
    assert.deepEqual((await db.prepare("SELECT name FROM sqlite_schema WHERE name='probe_people'").all()).results, []);
    const cleanup = await request(mf, { 'x-vet-phase': 'cleanup' });
    assert.equal(cleanup.status, 200);
    assert.equal((await cleanup.json()).statements, 4);
    // Negative invocations below are offline-only: the operator never sends these.
    const replay = await request(mf);
    assert.equal(replay.status, 409);
    assert.equal((await replay.json()).statements, 2);
    assert.equal((await request(mf, { 'x-vet-phase': 'cleanup' })).status, 409);
  } finally { await mf.dispose(); }
});
test('actual JS budget facade charges batch members before dispatch', async () => {
  // Evaluate the production facade without WASM imports to inject dispatch doubles.
  const source = readFileSync(join(HERE, 'index.js'), 'utf8');
  const facade = source.slice(source.indexOf('export function budgetBinding'), source.indexOf('export default'))
    .replace('export function', 'function');
  const { budgetBinding } = new Function(`${facade}; return { budgetBinding };`)();
  let dispatches = 0;
  const statement = { bind() { return this; }, async run() { dispatches++; return {}; },
    async raw() { dispatches++; return [['n'], [1]]; } };
  const db = { prepare() { return statement; }, async batch(items) { dispatches += items.length; return []; } };
  const { binding, counts } = budgetBinding(db, 3);
  const first = binding.prepare('fixed'), second = binding.prepare('fixed').bind(1);
  await binding.batch([first, second]);
  assert.equal(counts.statements, 2);
  assert.equal(dispatches, 2);
  await first.raw();
  assert.equal(counts.statements, 3);
  await assert.rejects(() => second.run(), /budget/);
  assert.equal(dispatches, 3);
  const b = budgetBinding(db, 1);
  await assert.rejects(() => b.binding.batch([b.binding.prepare('fixed'), b.binding.prepare('fixed')]), /budget/);
  assert.equal(b.counts.statements, 0);
  assert.equal(dispatches, 3);
});
