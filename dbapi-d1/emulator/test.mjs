import assert from 'node:assert/strict';
import { Miniflare } from 'miniflare';
import { networkInterfaces } from 'node:os';

// Fail even if a caller accidentally drops the launcher isolation flags.
assert.ok(['docker', 'unshare'].includes(process.env.D1_ISOLATION_MODE));
assert.ok(Object.values(networkInterfaces()).flat().every((address) => address.internal),
  'only loopback interfaces may be present');

const root = process.env.D1_GLUE_DIR;
assert.ok(root, 'D1_GLUE_DIR must point to generated Worker modules');
const mf = new Miniflare({
  modules: true,
  modulesRoot: root,
  modulesRules: [
    { type: 'ESModule', include: ['**/*.js'], fallthrough: true },
    { type: 'CompiledWasm', include: ['**/*.wasm'] },
  ],
  scriptPath: `${root}/index.js`,
  compatibilityDate: '2025-10-01',
  host: '127.0.0.1',
  cf: false,
  bindings: { NEGATIVE_CASE: process.env.D1_NEGATIVE_CASE || '' },
  d1Databases: process.env.D1_NEGATIVE_CASE === 'missing-binding' ? {} :
    { DB: '00000000-0000-0000-0000-000000000001' },
  d1Persist: false,
});
try {
  const response = await mf.dispatchFetch('http://localhost/');
  if (response.status !== 200) console.error('Worker failed:', await response.clone().text());
  assert.equal(response.status, 200);
  const result = await response.json();
  assert.equal(result.result, 'binding-exercised');
  assert.equal(result.shared, 'schema-model:ddl=2,batch=2,pager=1,models=2,rejections=4,down=2');
  assert.equal(result.realBindingProbes, 2);
  assert.equal(result.bindingPrepares, 7);
  assert.equal(result.bindingBatches, 1);
  console.log('D1_REAL_BINDING_OK probes=2 prepares=7 batches=1');
  console.log('D1_SCHEMA_MODEL_OK ddl=2 batch=2 pager=1 models=2 rejections=4 down=2');
} finally {
  await mf.dispose();
}
