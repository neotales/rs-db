import init, { authorize, hosted_probe } from './glue/d1_hosted_vetting.js';
import wasm from './glue/d1_hosted_vetting_bg.wasm';

// A binding facade charges actual dispatches, not prepares. batch() charges every
// statement, including statements prepared before the batch is dispatched.
export function budgetBinding(db, limit) {
  const counts = { statements: 0, rows_read: null, rows_written: null };
  const charge = n => {
    if (!Number.isInteger(n) || n < 1 || counts.statements + n > limit) throw Error('budget');
    counts.statements += n;
  };
  const observe = result => {
    const results = Array.isArray(result) ? result : [result];
    for (const r of results) for (const k of ['rows_read', 'rows_written']) {
      if (Number.isSafeInteger(r?.meta?.[k])) counts[k] = (counts[k] ?? 0) + r.meta[k];
    }
    return result;
  };
  const unwrap = new WeakMap();
  function wrap(statement) {
    const wrapped = {
      bind(...args) { return wrap(statement.bind(...args)); },
      async raw(options) { charge(1); return statement.raw(options); },
      async run() { charge(1); return observe(await statement.run()); },
      async all() { charge(1); return observe(await statement.all()); },
    };
    unwrap.set(wrapped, statement);
    return wrapped;
  }
  return { counts, binding: {
    prepare(sql) { return wrap(db.prepare(sql)); },
    async batch(statements) {
      charge(statements.length);
      return observe(await db.batch(statements.map(s => unwrap.get(s))));
    },
  } };
}

export default { async fetch(request, env) {
  let counts = { statements: 0, rows_read: null, rows_written: null };
  try {
    await init({ module_or_path: wasm });
    if (!authorize(request.method, request.headers.get('x-vet-secret') ?? '', env.INVOCATION_SECRET ?? '',
      request.headers.get('x-vet-run') ?? '', env.RUN_ID ?? '',
      request.headers.get('x-vet-sha') ?? '', env.BUILD_SHA ?? '',
      Number(env.EXPIRES), Date.now() / 1000))
      return Response.json({ stage: 'refused' }, { status: 403 });
    const phase = request.headers.get('x-vet-phase');
    if (phase !== 'run' && phase !== 'cleanup')
      return Response.json({ stage: 'refused' }, { status: 403 });
    // Nothing above this point accesses the binding.
    const metered = budgetBinding(env.DB, phase === 'run' ? 12 : 4);
    const db = metered.binding;
    counts = metered.counts;
    // Rust owns sentinel checks, atomic one-use claims and the fixed smoke/cleanup
    // program. The facade is the outer budget guard, including batch members.
    await hosted_probe(db, env.RUN_ID, phase === 'cleanup');
    return Response.json({ revision: env.BUILD_SHA, run_id: env.RUN_ID,
      stage: phase, complete: true, db_settled: true,
      metadata_complete: false, ...counts });
  } catch {
    // A rejected write remains uncertain even after this handler unwinds.
    // NEVER attach db_settled to this generic quarantine response.
    return Response.json({ stage: 'quarantine', complete: false, ...counts }, { status: 409 });
  }
} };
