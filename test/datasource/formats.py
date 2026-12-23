"""Answers of the real DataFusion for files, for the tests in this directory. Needs the Python package `datafusion`.

formats.py fixtures            runs the cases in test/fixtures/{csv,json,avro}/expected.json again and rewrites their answers
formats.py csv|json|avro S N   prints N random cases made from seed S
formats.py copy                reads a list of {input, output, format, options} and copies Arrow streams to files
"""
import json, os, random, struct, sys, tempfile, uuid
import datafusion, pyarrow.ipc

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'fixtures')
TMP = tempfile.mkdtemp()

def context():
    c = datafusion.SessionContext(datafusion.SessionConfig().with_target_partitions(1))
    c.sql('set datafusion.sql_parser.map_string_types_to_utf8view = false')
    return c

def options_sql(options):
    return 'options (' + ', '.join("'format.%s' '%s'" % (k, v.replace("'", "''")) for k, v in options.items()) + ')' if options else ''

def show(df):
    """The table that `show` prints, which comes from Rust and so passes by sys.stdout."""
    with tempfile.TemporaryFile() as f:
        sys.stdout.flush()
        old = os.dup(1)
        os.dup2(f.fileno(), 1)
        try: df.show(1000000)
        finally:
            sys.stdout.flush()
            os.dup2(old, 1)
            os.close(old)
        f.seek(0)
        text = f.read().decode()
        return text[text.index('\n') + 1:] if text.startswith('DataFrame()') else text

def answer(fmt, case):
    """Adds the answer to a case: its schema and table, or an error."""
    case = {k: v for k, v in case.items() if k in ('file', 'data', 'latin1', 'columns', 'options')}
    path = os.path.join(ROOT, fmt, case['file']) if 'file' in case else os.path.join(TMP, 'x.' + fmt)
    path = os.path.abspath(path)
    if 'data' in case:
        with open(path, 'wb') as f: f.write(case['data'].encode('latin1' if case.get('latin1') else 'utf8'))
    text = lambda e: str(e).replace('DataFusion error: ', '').replace(path, 'FILE').replace(path[1:], 'FILE').replace('file://', '')
    c = context()
    columns = '(' + case['columns'] + ')' if 'columns' in case else ''
    try: c.sql("create external table t %s stored as %s location '%s' %s" % (columns, fmt, path, options_sql(case.get('options', {}))))
    except BaseException as e: return {**case, 'inferError': text(e)}
    case['schema'] = [[b.column(i)[k].as_py() for i in range(3)] for b in c.sql('describe t').collect() for k in range(b.num_rows)]
    try: return {**case, 'table': show(c.sql('select * from t'))}
    except BaseException as e: return {**case, 'error': text(e)}

def random_csv(R):
    def odd():
        r = R.random()
        if r < .3: return R.choice(['', '1', '-3', '+4', '007', '9223372036854775807', '9223372036854775808', '1.5', '.5', '5.', '1e3', 'NaN', 'inf', '-inf', '1e400', '0.1234567890123456789'])
        if r < .45: return R.choice(['true', 'FALSE', 't', 'yes'])
        if r < .6: return R.choice(['2020-01-02', '2020-02-30', '2020-1-2', '2020-01-02T03:04:05', '2020-01-02 03:04:05.123', '2020-01-02T03:04:05.123456789', '2020-01-02T03:04:05Z', '2020-01-02T25:04:05'])
        if r < .8: return R.choice(['a', 'hello world', ' x ', '\u00e9', '\u65e5\u672c', 'NULL', 'x\ty'])
        return R.choice(['"q"', '"a,b"', '"a""b"', '"a\nb"', '""', '"x"y', 'a"b', '"a\\"b"', '"unterminated', '\\', 'a\\,b'])
    n = lambda: R.randrange(-10 ** R.randint(1, 18), 10 ** R.randint(1, 18))
    date = lambda: '20%02d-%02d-%02d' % (R.randrange(100), R.randint(1, 12), R.randint(1, 28))
    kinds = [R.choice([lambda: str(n()), lambda: repr(n() / 1000), lambda: R.choice(['true', 'false']), date, lambda: date() + 'T%02d:00:07' % R.randrange(24) + R.choice(['', '.5', '.123456', 'Z']), lambda: R.choice(['a', 'bb', '"c,d"', '"e""f"', '"g\nh"', '\u00e9']), odd]) for _ in range(R.randint(1, 4))]
    rows = []
    for _ in range(R.randint(0, R.choice([4, 30]))):
        row = ['' if R.random() < .1 else odd() if R.random() < .02 else k() for k in kinds]
        if R.random() < .02: row = row + ['zz'] if R.random() < .5 else row[:-1] or ['']
        rows.append(','.join(row))
        if R.random() < .04: rows.append(R.choice(['', '#c,"']))
    header, nl = R.random() < .8, R.choice(['\n', '\n', '\r\n'])
    data = ((','.join('c%d' % i for i in range(len(kinds))) + nl if header else '') + nl.join(rows) + R.choice(['', nl])).encode()
    if R.random() < .02 and data: i = R.randrange(len(data)); data = data[:i] + b'\xff' + data[i:]
    options = {'has_header': str(header).lower()}
    for p, k, v in [(.2, 'escape', '\\'), (.3, 'comment', '#'), (.15, 'truncated_rows', 'true'), (.1, 'null_regex', '^NULL$|^$'), (.2, 'schema_infer_max_rec', R.choice('013'))]:
        if R.random() < p: options[k] = v
    return data, options

def random_json(R):
    strings = ['', 'a', 'Z\u00fcrich', '\u65e5\u672c\u8a9e', 'with "quotes"', 'back\\slash', 'tab\there', '\U0001f600', '2020-01-02', 'true', '12']
    def value(kind):
        if R.random() < .15: return None
        if kind == 's': return R.choice([None, True, False, R.randrange(-5, 50), R.randrange(-2 ** 63, 2 ** 64), round(R.uniform(-10, 10), 3), 1e300, 1e-7, -0.0, R.choice(strings)])
        if kind == 'i': return R.randrange(-1000, 1000)
        if kind == 'f': return R.choice([R.randrange(10), round(R.uniform(-10, 10), 3)])
        if kind == 't': return R.choice(strings)
        if kind == 'b': return R.random() < .5
        if kind[0] == 'L': return [value(kind[1:]) for _ in range(R.randrange(4))]
        return {k: value(x) for k, x in zip('xyz', kind[1:]) if R.random() < .85}
    def text(v):
        ascii, ws = R.random() < .5, lambda: R.choice(['', '', '', ' ', '\t'])
        if isinstance(v, dict): return '{' + ws() + (',' + ws()).join(json.dumps(k, ensure_ascii=ascii) + ws() + ':' + ws() + text(x) for k, x in v.items()) + ws() + '}'
        if isinstance(v, list): return '[' + ws() + (ws() + ',' + ws()).join(map(text, v)) + ws() + ']'
        return json.dumps(v, ensure_ascii=ascii)
    fields = [(R.choice(['a', 'b', 'c', 'key 1', '\u00fc', '1']), R.choice(['i', 'f', 't', 'b', 's', 'Li', 'Lt', 'LLi', 'Oit', 'OiOtb', 'LOib', 'Ls', 'Lf'])) for _ in range(R.randrange(1, 5))]
    rows = [text({n: value(t) for n, t in R.sample(fields, len(fields)) if R.random() < .9}) for _ in range(R.choice([0, 1, 3, 10]))]
    array, options = R.random() < .3, {}
    data = bytearray(('[' + ', '.join(rows) + ']\n' if array else R.choice(['\n', '\r\n', '\n\n']).join(rows)).encode())
    if R.random() < .35 and data:
        i = R.randrange(len(data))
        data[i:R.choice([i, i + 1, len(data)])] = R.choice([b'', b',', b'"', b'{', b'}', b'[', b']', b'x', b'1', b'.', b'-', b'\\', b'\\u12', b'\\ud83d', b'\n', b'\xff', b'null', b'e5', b'\x01'])
    if array: options['newline_delimited'] = 'false'
    if R.random() < .2: options['schema_infer_max_rec'] = R.choice('012')
    return bytes(data), options

def zigzag(n):
    n, out = (n << 1) ^ (n >> 63), bytearray()
    while n > 127: out.append(n & 127 | 128); n >>= 7
    return bytes(out) + bytes([n])
sized = lambda b: zigzag(len(b)) + b

def random_avro(R):
    names = iter(range(1000))
    def node(depth):
        """An Avro type and a function that makes an encoded random value."""
        kind = R.choice(['boolean', 'int', 'long', 'float', 'double', 'bytes', 'string', 'date', 'timestamp', 'decimal', 'enum', 'fixed', 'duration', 'uuid'] + ['array', 'map', 'record', 'optional', 'optional'] * (depth < 3))
        name = 'n%d' % next(names)
        if kind == 'date': return {'type': 'int', 'logicalType': 'date'}, lambda: zigzag(R.randrange(-9999, 30000))
        if kind == 'timestamp': return {'type': 'long', 'logicalType': R.choice(['timestamp-micros', 'local-timestamp-millis', 'timestamp-nanos'])}, lambda: zigzag(R.randrange(-10 ** 15, 10 ** 15))
        if kind == 'decimal':
            p = R.choice([5, 20, 38, 60])
            def number(): v = R.randrange(-10 ** p + 1, 10 ** p) // 10 ** R.randrange(p); return sized(v.to_bytes(v.bit_length() // 8 + 1 + R.randrange(2), 'big', signed=True))
            return {'type': 'bytes', 'logicalType': 'decimal', 'precision': p, 'scale': 2}, number
        if kind == 'enum': return {'type': 'enum', 'name': name, 'symbols': ['A', 'B', 'Cc']}, lambda: zigzag(R.randrange(3))
        if kind == 'fixed': size = R.randrange(1, 9); return {'type': 'fixed', 'name': name, 'size': size}, lambda: R.randbytes(size)
        if kind == 'duration': return {'type': 'fixed', 'name': name, 'size': 12, 'logicalType': 'duration'}, lambda: struct.pack('<III', R.randrange(99), R.randrange(99), R.randrange(2 ** 32))
        if kind == 'uuid': return {'type': 'string', 'logicalType': 'uuid'}, lambda: sized(str(uuid.UUID(int=R.getrandbits(128))).encode())
        if kind in ('array', 'map'):
            t, make = node(depth + 1)
            def items():
                body = [(b'' if kind == 'array' else sized(b'k%d' % i)) + make() for i in range(R.randrange(4))]
                return (zigzag(len(body)) + b''.join(body) if body else b'') + zigzag(0)
            return {'type': kind, 'items' if kind == 'array' else 'values': t}, items
        if kind == 'record':
            fields = [node(depth + 1) for _ in range(R.randrange(1, 4))]
            return {'type': 'record', 'name': name, 'fields': [{'name': 'f%d' % i, 'type': t} for i, (t, _) in enumerate(fields)]}, lambda: b''.join(make() for _, make in fields)
        if kind == 'optional':
            t, make = node(depth + 1)
            null = R.randrange(2)
            if isinstance(t, list): return t, make
            return ['null', t] if null == 0 else [t, 'null'], lambda: zigzag(null) if R.randrange(3) == 0 else zigzag(1 - null) + make()
        return kind, {
            'boolean': lambda: bytes([R.randrange(2)]), 'int': lambda: zigzag(R.randrange(-2 ** 31, 2 ** 31) >> R.randrange(32)), 'long': lambda: zigzag(R.randrange(-2 ** 63, 2 ** 63) >> R.randrange(64)),
            'float': lambda: struct.pack('<f', R.randrange(9999) / 8), 'double': lambda: struct.pack('<d', R.random()), 'bytes': lambda: sized(R.randbytes(R.randrange(9))), 'string': lambda: sized(R.choice(['', 'a', 'Z\u00fcrich', '\u65e5\u672c\u8a9e x', 'a string of more than sixteen bytes, %d' % R.randrange(99)]).encode()),
        }[kind]
    fields, sync = [node(0) for _ in range(R.randrange(1, 6))], R.randbytes(16)
    schema = {'type': 'record', 'name': 'r', 'fields': [{'name': 'c%d' % i, 'type': t} for i, (t, _) in enumerate(fields)]}
    out = b'Obj\1' + zigzag(1) + sized(b'avro.schema') + sized(json.dumps(schema).encode()) + zigzag(0) + sync
    for _ in range(R.randrange(4)):
        n = R.randrange(1, 30)
        out += zigzag(n) + sized(b''.join(make() for _ in range(n) for _, make in fields)) + sync
    return out, {}

mode = sys.argv[1]
if mode == 'fixtures':
    for fmt in ('csv', 'json', 'avro'):
        path = os.path.join(ROOT, fmt, 'expected.json')
        with open(path) as f: cases = json.load(f)
        with open(path, 'w') as f: f.write('[\n' + ',\n'.join(json.dumps(answer(fmt, c), ensure_ascii=False) for c in cases) + '\n]\n')
elif mode == 'copy':
    for job in json.load(sys.stdin):
        c = context()
        with pyarrow.ipc.open_stream(job['input']) as r: c.register_record_batches('t', [list(r)])
        c.sql("copy t to '%s' stored as %s %s" % (job['output'], job['format'], options_sql(job['options']))).collect()
else:
    R, make = random.Random(int(sys.argv[2])), {'csv': random_csv, 'json': random_json, 'avro': random_avro}[mode]
    cases = []
    for _ in range(int(sys.argv[3])):
        data, options = make(R)
        cases.append(answer(mode, {'data': data.decode('latin1'), 'latin1': True, 'options': options}))
    json.dump(cases, sys.stdout)
