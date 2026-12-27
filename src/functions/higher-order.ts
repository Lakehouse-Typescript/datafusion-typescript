/* Functions that run a lambda over the elements of a list. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, Field, typeToString, type DataType, type ListType } from '../arrow/datatype.ts';
import { Scalar, Vector, elementField, toVector, type Datum } from '../arrow/vector.ts';
import { execErr, planErr } from '../util/errors.ts';
import { fromLists } from './array.ts';
import { checkCount, lists } from './array-math.ts';
import type { FieldOrLambda, HigherOrderFunction, LambdaArg } from './types.ts';

const isListArg = (t: DataType): t is ListType => t.kind === 'List' || t.kind === 'LargeList';
function listArg(name: string, a: FieldOrLambda | undefined): Field {
  if (a === undefined || !('field' in a)) throw planErr(`${name} expects a value as first argument`);
  if (!isListArg(a.field.type)) throw planErr(`${name} expected a list as first argument, got ${typeToString(a.field.type)}`);
  return a.field;
}
function lambdaResult(name: string, a: FieldOrLambda | undefined): Field {
  if (a === undefined || !('lambda' in a)) throw planErr(`${name} expects a value followed by a lambda`);
  return a.lambda;
}

/** The elements of all rows end to end, and what the lambda gives for each (null when it did not run). Elements of null rows never reach the lambda. */
interface Run { readonly offsets: Int32Array; readonly elements: Vector; readonly valid: Uint8Array | null; readonly list: Vector; readonly result: Datum | null }
function run(d: Datum, lambda: LambdaArg, n: number, predicate: boolean): Run {
  const l = lists(d, n), list = fromLists(d.type, l), offsets = list.offsets!, elements = list.children[0]!, total = elements.length;
  // A predicate runs even without elements, to find out whether it gives a boolean.
  if (total === 0 && !(predicate && list.nullCount < n)) return { offsets, elements, valid: l.valid, list, result: null };
  const rows = new Int32Array(total);
  for (let i = 0; i < n; i++) rows.fill(i, offsets[i], offsets[i + 1]);
  return { offsets, elements, valid: l.valid, list, result: lambda.evaluate([elements], total, rows) };
}
/** 1 where the predicate holds, 0 where it does not and 2 where it is null. */
function outcomes(name: string, r: Run): Uint8Array {
  const out = new Uint8Array(r.elements.length), p = r.result;
  if (p === null) return out;
  if (p.type.kind !== 'Boolean') throw execErr(`${name} lambda must return boolean, got ${typeToString(p.type)}`);
  if (p instanceof Scalar) return out.fill(p.value === null ? 2 : p.value === true ? 1 : 0);
  const v = p.plain(), d = v.data as Uint8Array, ok = v.validity;
  for (let i = 0; i < out.length; i++) out[i] = ok !== null && ok[i] === 0 ? 2 : d[i]!;
  return out;
}

function listLambda(name: string, aliases: readonly string[], description: string, predicate: boolean, returnField: (list: Field, lambda: Field) => Field, finish: (r: Run, n: number, t: DataType) => Vector): HigherOrderFunction {
  return {
    name, aliases, volatility: 'immutable', args: ['value', 'lambda'],
    coerceValueTypes(types) {
      if (types.length !== 1) throw planErr(`${name} function requires 1 value arguments, got ${types.length}`);
      const t = types[0]!;
      switch (t.kind) {
        case 'List': case 'LargeList': return [t];
        case 'ListView': case 'FixedSizeList': return [D.List(t.item)];
        case 'LargeListView': return [D.LargeList(t.item)];
        case 'Null': return [D.List(D.Null)];
        default: throw planErr(`${name} expected a list as first argument, got ${typeToString(t)}`);
      }
    },
    lambdaParameters: (values) => [[elementField(listArg(name, values[0] && { field: values[0] }).type)]],
    returnField(args) { checkCount(name, args, 2); return returnField(listArg(name, args[0]), lambdaResult(name, args[1])); },
    invoke(args, ctx) {
      checkCount(name, args, 2);
      const [list, lambda] = args as [Datum, LambdaArg];
      return finish(run(list, lambda, ctx.n, predicate), ctx.n, ctx.returnType);
    },
    doc: { description, syntax: `${name}(array, x -> expression)`, section: 'Array Functions' },
  };
}

export const higherOrderFunctions: readonly HigherOrderFunction[] = [
  listLambda('array_transform', ['list_transform'], 'Applies a lambda to every element of a list and lists the results.', false,
    (list, lambda) => { const item = new Field('item', lambda.type, lambda.nullable); return new Field('', list.type.kind === 'LargeList' ? D.LargeList(item) : D.List(item), list.nullable); },
    (r, _, t) => Vector.list(t, r.offsets, r.result === null ? Vector.empty(elementField(t).type) : toVector(r.result, r.elements.length), r.valid)),
  listLambda('array_filter', ['list_filter'], 'Keeps the elements of a list for which a lambda gives true.', true,
    (list) => new Field('', list.type, list.nullable),
    (r, n, t) => {
      const hit = outcomes('array_filter', r), offsets = new Int32Array(n + 1), idx = new Int32Array(hit.length);
      let k = 0;
      for (let i = 0; i < n; i++) { for (let p = r.offsets[i]!, e = r.offsets[i + 1]!; p < e; p++) if (hit[p] === 1) idx[k++] = p; offsets[i + 1] = k; }
      return k === hit.length ? r.list : Vector.list(t, offsets, r.elements.take(idx.subarray(0, k)), r.valid);
    }),
  listLambda('array_first', ['list_first'], 'The first element of a list for which a lambda gives true, or null.', true,
    (list) => elementField(list.type).withName('').withNullable(true),
    (r, n) => {
      const hit = outcomes('array_first', r), idx = new Int32Array(n);
      for (let i = 0; i < n; i++) { let p = r.offsets[i]!; const e = r.offsets[i + 1]!; while (p < e && hit[p] !== 1) p++; idx[i] = p < e ? p : -1; }
      return r.elements.take(idx, true);
    }),
  listLambda('array_any_match', ['any_match', 'list_any_match'], 'Returns true on the first match. Otherwise, a null predicate result gives null and all-false results give false.', true,
    (list, lambda) => new Field('', D.Boolean, list.nullable || lambda.nullable),
    (r, n) => {
      const hit = outcomes('array_any_match', r), out = new Uint8Array(n), valid = r.valid?.slice() ?? new Uint8Array(n).fill(1);
      for (let i = 0; i < n; i++) {
        let nulls = 0;
        for (let p = r.offsets[i]!, e = r.offsets[i + 1]!; p < e; p++) if (hit[p] === 1) { out[i] = 1; break; } else nulls |= hit[p]!;
        if (out[i] === 0 && nulls !== 0) valid[i] = 0;
      }
      return new Vector(D.Boolean, n, out, valid);
    }),
];
