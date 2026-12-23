"""Answers queries with the real Apache DataFusion, and writes and describes files. Reads requests as lines of JSON; answers with a line of JSON and the bytes it announces."""
import sys, json, io, os
import pyarrow as pa, pyarrow.parquet as pq
import datafusion as df

inp, out = sys.stdin.buffer, sys.stdout.buffer
tables, contexts, setup = {}, {}, []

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
        for s in setup: x.sql(s).collect()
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

def write(r):
    """Writes a table with pyarrow, whose files differ from those of the two engines."""
    schema = tables[r['name']][0][0].schema
    t = pa.Table.from_batches([b for p in tables[r['name']] for b in p], schema).select(r['columns'])
    os.makedirs(os.path.dirname(r['path']), exist_ok=True)
    # pyarrow cannot write a part of a column of views.
    plain = {pa.string_view(): pa.string(), pa.binary_view(): pa.binary()}
    if r['format'] == 'parquet' or r['options'].get('rows'): t = t.cast(pa.schema([f.with_type(plain.get(f.type, f.type)) for f in t.schema]))
    if r['format'] == 'parquet': return pq.write_table(t, r['path'], **r['options'])
    o = pa.ipc.IpcWriteOptions(compression=r['options'].get('compression'))
    with (pa.ipc.new_file if r['format'] == 'arrow' else pa.ipc.new_stream)(r['path'], t.schema, options=o) as w: w.write_table(t, r['options'].get('rows'))

def describe(path):
    """What is in the footer of a Parquet file, or the schema and the batches of an Arrow file."""
    if path.endswith('.arrow'):
        with pa.ipc.open_file(path) as f: return {'schema': f.schema.to_string(show_schema_metadata=True), 'batches': [f.get_batch(i).num_rows for i in range(f.num_record_batches)]}
    f = pq.ParquetFile(path); m = f.metadata
    def column(c):
        s = c.statistics
        # Arrow 60.2, in the Python package, leaves RLE out for columns without levels. This engine writes what 60.1 does.
        return {'path': c.path_in_schema, 'type': c.physical_type, 'codec': c.compression, 'encodings': sorted({*c.encodings, 'RLE'}), 'values': c.num_values, 'index': [c.has_column_index, c.has_offset_index],
                'stats': None if s is None else {'nulls': s.null_count, 'distinct': s.distinct_count, 'min': repr(s.min_raw) if s.has_min_max else None, 'max': repr(s.max_raw) if s.has_min_max else None}}
    return {'schema': str(f.schema).split('\n', 1)[1], 'arrow': f.schema_arrow.to_string(show_schema_metadata=True), 'version': m.format_version, 'groups': [[m.row_group(i).num_rows, [column(m.row_group(i).column(j)) for j in range(m.num_columns)]] for i in range(m.num_row_groups)]}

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
        elif r['op'] == 'setup':
            setup = r['sql']; contexts.clear(); reply({})
        elif r['op'] == 'write':
            write(r); reply({})
        elif r['op'] == 'describe':
            reply({}, json.dumps(describe(r['path'])).encode())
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
