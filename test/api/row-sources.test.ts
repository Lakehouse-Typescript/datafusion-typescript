import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, Field, SessionContext, defineTable, notNull } from '../../src/index.ts';

for (const mode of ['sync', 'async', 'pages']) {
  test(`${mode} sources can refill the same row, date, list, map and binary view`, async () => {
    const ctx = new SessionContext({ settings: { 'execution.batch_size': 3 } });
    const schema = { id: notNull(D.Int32), at: D.Timestamp('Millisecond'), data: D.Binary, list: D.List(D.Int32),
      tags: D.Map(D.Utf8, D.List(D.Int32)), detail: D.Struct([new Field('value', D.Int32, false)]) };
    let reads = 0;
    const row = { id: 0, at: new Date(0), data: Uint8Array.of(9, 0, 9).subarray(1, 2), list: Int32Array.of(0),
      tags: new Map([['x', [0]]]), detail: { get value() { reads++; return row.id; }, get other() { throw new Error('unused'); } } };
    function* source() {
      for (let i = 1; i <= 7; i++) {
        row.id = row.data[0] = row.list[0] = row.tags.get('x')![0] = i;
        row.at.setTime(i);
        yield mode === 'pages' ? [row] : row;
      }
    }
    const df = ctx.fromTable(defineTable({ schema, scan: mode === 'async' ? async function* () { yield* source(); } : source }));
    assert.deepEqual(await df.toRows(), Array.from({ length: 7 }, (_, j) => {
      const i = j + 1;
      return { id: i, at: new Date(i), data: Uint8Array.of(i), list: [i], tags: new Map([['x', [i]]]), detail: { value: i } };
    }));
    assert.equal(reads, 7);
    assert.equal(await df.count(), 7);
    assert.equal(reads, 7);
  });

  test(`${mode} sources stop at an exact limit and close once`, async () => {
    const ctx = new SessionContext();
    let pulls = 0, closes = 0;
    const signals: AbortSignal[] = [];
    function* source() {
      try {
        pulls++;
        const row = { id: 1, get other(): number { throw new Error('unused column'); } };
        yield mode === 'pages' ? [row, { get id(): number { throw new Error('unused row'); } }] : row;
        throw new Error('extra pull');
      } finally { closes++; }
    }
    const df = ctx.fromTable(defineTable({
      schema: { id: D.Int32, other: D.Int32 },
      scan({ signal, limit }) {
        assert.equal(limit, 1);
        signals.push(signal);
        return mode === 'async' ? (async function* () { yield* source(); })() : source();
      },
    }));
    assert.deepEqual(await df.select('id').first(), { id: 1 });
    assert.equal(pulls, 1);
    assert.equal(closes, 1);
    assert.equal(signals[0]?.aborted, true);
    assert.deepEqual(await df.limit(0).toRows(), []);
    assert.equal(pulls, 1);
  });
}

test('offsets, filters and mixed pages and batches keep their proper bounds', async () => {
  const ctx = new SessionContext({ settings: { 'execution.batch_size': 2 } });
  const [batch] = await ctx.fromRows([{ id: 3 }, { id: 4 }], { id: D.Int32 }).collect();
  const limits: (number | null)[] = [];
  let reads = 0;
  ctx.register('t', defineTable({
    schema: { id: D.Int32 },
    *scan({ limit }) {
      limits.push(limit);
      yield [];
      yield [{ id: 0 }, { id: 1 }, { id: 2 }];
      yield batch!;
      reads++;
      yield { id: 5 };
    },
  }));
  assert.deepEqual(await ctx.sql('SELECT id FROM t LIMIT 2 OFFSET 2').toRows(), [{ id: 2 }, { id: 3 }]);
  assert.equal(reads, 0);
  assert.deepEqual(await ctx.sql('SELECT id FROM t WHERE id > 4 LIMIT 1').toRows(), [{ id: 5 }]);
  assert.deepEqual(limits, [4, null]);
  assert.equal(reads, 1);
});

test('inference and encoding share one read of each getter, including nested values', async () => {
  const ctx = new SessionContext();
  let id = 0, nested = 0, holder = 0, cell = 0;
  const df = ctx.fromRows([{ get id() { return ++id; }, detail: { get x() { return ++nested; } } }]);
  assert.deepEqual(await df.toRows(), [{ id: 1, detail: { x: 1 } }]);
  for (const explicit of [true, false]) {
    const values: number[] = [];
    Object.defineProperty(values, 0, { get() { return ++cell; } });
    const cols = { get value() { holder++; return values; } };
    const frame = explicit ? ctx.fromColumns(cols, { value: notNull(D.Int32) }) : ctx.fromColumns(cols);
    assert.deepEqual(await frame.toRows(), [{ value: explicit ? 1 : 2 }]);
  }
  assert.deepEqual([id, nested, holder, cell], [1, 1, 2, 2]);
});

test('late columns, null parents and special names survive chunk boundaries', async () => {
  const ctx = new SessionContext();
  const rows = Array.from({ length: 8193 }, (_, i) => i < 8192 ? { n: i, detail: null } : { n: 0.5, detail: { ['__proto__']: 7 }, constructor: 'last' });
  const df = ctx.fromRows(rows);
  assert.deepEqual(await df.first(), { n: 0, detail: null, constructor: null });
  assert.deepEqual(await df.filter((r) => r.n.eq(0.5)).toRows(), [rows.at(-1)]);
  const t = D.Struct([new Field('constructor', D.Int32, false)]);
  assert.deepEqual(await ctx.fromRows([{ t: null }, { t: { constructor: 3 } }], { t }).toRows(), [{ t: null }, { t: { constructor: 3 } }]);
});

test('cancellation during a page stops before reading the next value', async () => {
  const ctx = new SessionContext(), c = new AbortController(), reason = new Error('enough');
  let extra = 0, closed = 0;
  const df = ctx.fromTable(defineTable({
    schema: { id: D.Int32 },
    *scan() {
      try { yield [{ get id() { c.abort(reason); return 1; } }, { get id() { extra++; return 2; } }]; }
      finally { closed++; }
    },
  }));
  await assert.rejects(df.toRows({ signal: c.signal }), (e) => e === reason);
  assert.equal(extra, 0);
  assert.equal(closed, 1);
});

test('a delayed next row preserves the value already yielded', async () => {
  const ctx = new SessionContext();
  let resume!: () => void;
  const next = new Promise<void>((resolve) => { resume = resolve; });
  const df = ctx.fromTable(defineTable({
    schema: { value: D.Int32 }, unbounded: true,
    async *scan() {
      const row = { value: 1 };
      yield row;
      row.value = 2;
      await next;
      yield row;
    },
  }));
  const rows = df.rows();
  try { assert.deepEqual((await rows.next()).value, { value: 1 }); }
  finally { resume(); }
  assert.deepEqual((await rows.next()).value, { value: 2 });
  assert.equal((await rows.next()).done, true);
});

test('each indexed row is read once, even when every slot shares a scratch object', async () => {
  const ctx = new SessionContext();
  for (const explicit of [true, false]) {
    let reads = 0;
    const row = { id: 0, label: '', bytes: Uint8Array.of(0) }, rows: (typeof row)[] = [];
    for (let i = 0; i < 3; i++) Object.defineProperty(rows, i, { get() {
      row.id = row.bytes[0] = ++reads;
      row.label = 'v' + row.id;
      return row;
    } });
    const df = explicit ? ctx.fromRows(rows, { id: D.Int32, label: D.Utf8, bytes: D.Binary }) : ctx.fromRows(rows);
    assert.deepEqual(await df.toRows(), [1, 2, 3].map((id) => ({ id, label: 'v' + id, bytes: Uint8Array.of(id) })));
    assert.equal(reads, 3);
  }
});
