"""Answers queries with the real Apache DataFusion. Reads requests as lines of JSON; answers with a line of JSON and the bytes it announces."""
import sys, json, io, os
import pyarrow as pa
import datafusion as df

inp, out = sys.stdin.buffer, sys.stdout.buffer
tables, contexts = {}, {}

def shuffled(parts):
    rows = [b.slice(i, 1) for p in parts for b in p for i in range(b.num_rows)][::-1]
    return [rows[k::3] or parts[0][:1] for k in range(3)] if rows else parts

def context(cfg):
    key = json.dumps(cfg, sort_keys=True)
    if key not in contexts:
        c = df.SessionConfig()
        for k, v in cfg.items():
            if k != 'shuffle': c = c.set('datafusion.' + k, v if isinstance(v, str) else json.dumps(v))
        x = df.SessionContext(c)
        for name, parts in tables.items():
            if any(b.num_rows > 0 for q in parts for b in q): x.register_record_batches(name, shuffled(parts) if 'shuffle' in cfg else parts); continue
            # A table without batches: functions of constants would also run for an empty one.
            x.register_record_batches('no_rows', parts)
            x.sql(f'CREATE TABLE {name} AS SELECT * FROM no_rows WHERE false').collect()
            x.deregister_table('no_rows')
        contexts[key] = x
    return contexts[key]

def reply(head, *bodies):
    head['sizes'] = [len(b) for b in bodies]
    out.write(json.dumps(head).encode() + b'\n')
    for b in bodies: out.write(b)
    out.flush()

def stream(schema, batches):
    s = io.BytesIO()
    with pa.ipc.new_stream(s, schema) as w:
        for b in batches: w.write_batch(b)
    return s.getvalue()

for line in inp:
    r = json.loads(line)
    try:
        if r['op'] == 'table':
            parts = []
            for n in r['sizes']:
                rd = pa.ipc.open_stream(inp.read(n)); parts.append(list(rd) or [pa.RecordBatch.from_pylist([], schema=rd.schema)])
            for p in parts:
                for b in p: b.validate(full=True)
            tables[r['name']] = parts
            contexts.clear()
            reply({})
        elif r['op'] == 'reset':
            contexts.clear(); reply({})
        else:
            x = context(r['cfg'])
            for s in r['before']: x.sql(s).collect()
            d = x.sql(r['sql'])
            schema, batches = d.schema(), d.collect()
            reply({'rows': sum(b.num_rows for b in batches)}, schema.serialize().to_pybytes(), stream(batches[0].schema if batches else schema, batches))
    except BaseException as e:
        reply({'error': str(e), 'type': type(e).__name__})
