// DataFusion prints sqlparser-rs's syntax tree when a lambda appears outside a higher-order function.
import { debugStr } from '../arrow/datatype.ts';
import type { Ident, SqlExpr, SqlValue } from './ast.ts';
import type { Token } from './lexer.ts';

type Lambda = Extract<SqlExpr, { k: 'lambda' }>;
// Keep locations out of comparisons between otherwise identical expressions.
const locations = new WeakMap<Ident | SqlExpr, { token: Token; text: string }>();
const syntax = new WeakMap<Lambda, { many: boolean; keyword: boolean }>();
export function locateLambdaPart(part: Ident | SqlExpr, token: Token, sql: string): void {
  locations.set(part, { token, text: sql.slice(token.start, token.end) });
}
export function lambdaSyntax(lambda: Lambda, many: boolean, keyword: boolean): void {
  syntax.set(lambda, { many, keyword });
}
function span(part: Ident | SqlExpr): string {
  const loc = locations.get(part);
  if (!loc) return 'Span(Location(0,0)..Location(0,0))';
  const { token: { line, col }, text } = loc;
  let endLine = line, endCol = col;
  for (const ch of text) if (ch === '\n') { endLine++; endCol = 1; } else endCol++;
  return `Span(Location(${line},${col})..Location(${endLine},${endCol}))`;
}
function ident(id: Ident, part: Ident | SqlExpr): string {
  const quote = id.quote === null ? 'None' : `Some('${id.quote}')`;
  return `Ident { value: ${debugStr(id.value)}, quote_style: ${quote}, span: ${span(part)} }`;
}
function value(v: SqlValue): string {
  switch (v.k) {
    case 'number': return `Number(${debugStr(v.text)}, ${v.long})`;
    case 'bool': return `Boolean(${v.value})`;
    case 'null': return 'Null';
    case 'string': return `SingleQuotedString(${debugStr(v.text)})`;
    case 'dqString': return `DoubleQuotedString(${debugStr(v.text)})`;
    default: return debugStr(v.text);
  }
}
const operators: Readonly<Record<string, string>> = {
  '+': 'Plus', '-': 'Minus', '*': 'Multiply', '/': 'Divide', '%': 'Modulo', '||': 'StringConcat',
  '=': 'Eq', '!=': 'NotEq', '<>': 'NotEq', '>': 'Gt', '>=': 'GtEq', '<': 'Lt', '<=': 'LtEq',
  AND: 'And', OR: 'Or', NOT: 'Not', XOR: 'Xor',
};
export function debugLambda(e: SqlExpr): string {
  switch (e.k) {
    case 'lambda': {
      const form = syntax.get(e), params = e.params.map((p) => `LambdaFunctionParameter { name: ${ident(p, p)}, data_type: None }`);
      const list = form?.many || params.length !== 1 ? `Many([${params.join(', ')}])` : `One(${params[0]})`;
      return `Lambda(LambdaFunction { params: ${list}, body: ${debugLambda(e.body)}, syntax: ${form?.keyword ? 'LambdaKeyword' : 'Arrow'} })`;
    }
    case 'ident': return `Identifier(${ident(e.id, e)})`;
    case 'value': return `Value(ValueWithSpan { value: ${value(e.value)}, span: ${span(e)} })`;
    case 'binary': return `BinaryOp { left: ${debugLambda(e.left)}, op: ${operators[e.op] ?? e.op}, right: ${debugLambda(e.right)} }`;
    case 'unary': return `UnaryOp { op: ${operators[e.op] ?? e.op}, expr: ${debugLambda(e.expr)} }`;
    case 'nested': return `Nested(${debugLambda(e.expr)})`;
    default: return e.k;
  }
}
