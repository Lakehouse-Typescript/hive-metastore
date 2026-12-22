import { fail } from './common.js';
import { regularExpression } from './regular-expression.js';

type Token = { kind: 'name' | 'string' | 'number' | 'symbol'; value: string };
type Row = Record<string, unknown>;
type Expression = (row: Row) => unknown;

function invalid(): never {
  return fail('MetaException', 'Invalid or unsupported property expression');
}

function tokenize(source: string): Token[] {
  if (source.length > 8192) return invalid();
  const tokens: Token[] = [];
  for (let pos = 0; pos < source.length;) {
    const c = source[pos]!;
    if (/\s/.test(c)) { pos++; continue; }
    if (c === "'" || c === '"') {
      let value = '', closed = false;
      pos++;
      while (pos < source.length) {
        const ch = source[pos++]!;
        if (ch === c) { closed = true; break; }
        if (ch === '\\') {
          if (pos === source.length) return invalid();
          const next = source[pos++]!;
          const escapes: Record<string, string> = { n: '\n', r: '\r', t: '\t', '\\': '\\', "'": "'", '"': '"' };
          value += escapes[next] ?? '\\' + next;
        } else value += ch;
      }
      if (!closed) return invalid();
      tokens.push({ kind: 'string', value });
    } else {
      const rest = source.slice(pos);
      const number = /^(?:\d+(?:\.\d+)?)(?:[eE][-+]?\d+)?[lLdDfF]?/.exec(rest)?.[0];
      const name = /^[a-zA-Z_$][a-zA-Z_$\d]*/.exec(rest)?.[0];
      const symbol = /^(?:===|!==|==|!=|<=|>=|=~|!~|=\^|!\^|=\$|!\$|&&|\|\||\?\?|\?\.|[()[\]{}.,:?!<>+*/%\-])/.exec(rest)?.[0];
      const value = number ?? name ?? symbol;
      if (!value) return invalid();
      tokens.push({ kind: number ? 'number' : name ? 'name' : 'symbol', value });
      pos += value.length;
    }
    if (tokens.length > 512) return invalid();
  }
  return tokens;
}

function size(value: unknown): number {
  if (typeof value === 'string' || Array.isArray(value)) return value.length;
  if (value instanceof Set || value instanceof Map) return value.size;
  if (value && typeof value === 'object') return Object.keys(value).length;
  return 0;
}

function numeric(value: unknown): number | undefined {
  if (typeof value === 'number') return value;
  if (typeof value === 'boolean') return Number(value);
  if (typeof value !== 'string' || !value.trim() || value.length > 128) return undefined;
  const number = Number(value);
  return Number.isFinite(number) ? number : undefined;
}

function equal(a: unknown, b: unknown, strict = false): boolean {
  if (a === b) return true;
  if (strict || a == null || b == null) return false;
  if (typeof a === 'number' || typeof b === 'number' || typeof a === 'boolean' || typeof b === 'boolean') {
    const x = numeric(a), y = numeric(b);
    return x !== undefined && y !== undefined && x === y;
  }
  return false;
}

function order(a: unknown, b: unknown): number | undefined {
  if (a == null || b == null) return undefined;
  if (typeof a === 'string' && typeof b === 'string') return a < b ? -1 : a > b ? 1 : 0;
  const x = numeric(a), y = numeric(b);
  return x === undefined || y === undefined ? undefined : x < y ? -1 : x > y ? 1 : 0;
}

const aliases: Record<string, string> = { and: '&&', or: '||', eq: '==', ne: '!=', lt: '<', le: '<=', gt: '>', ge: '>=', div: '/', mod: '%' };
const precedence: Record<string, number> = {
  '??': 1, '||': 2, '&&': 3, '==': 4, '!=': 4, '===': 4, '!==': 4,
  '=~': 4, '!~': 4, '=^': 4, '!^': 4, '=$': 4, '!$': 4,
  '<': 5, '<=': 5, '>': 5, '>=': 5, '+': 6, '-': 6, '*': 7, '/': 7, '%': 7,
};

function binary(op: string, left: Expression, right: Expression): Expression {
  if (op === '&&') return row => Boolean(left(row)) && Boolean(right(row));
  if (op === '||') return row => Boolean(left(row)) || Boolean(right(row));
  if (op === '??') return row => left(row) ?? right(row);
  return row => {
    const a = left(row), b = right(row);
    switch (op) {
      case '==': return equal(a, b);
      case '!=': return !equal(a, b);
      case '===': return equal(a, b, true);
      case '!==': return !equal(a, b, true);
      case '<': case '<=': case '>': case '>=': {
        const c = order(a, b);
        return c !== undefined && (op === '<' ? c < 0 : op === '<=' ? c <= 0 : op === '>' ? c > 0 : c >= 0);
      }
      case '=^': case '!^': case '=$': case '!$': {
        const result = typeof a === 'string' && typeof b === 'string' &&
          (op.endsWith('^') ? a.startsWith(b) : a.endsWith(b));
        return op.startsWith('!') ? !result : result;
      }
      case '=~': case '!~': {
        let result = false;
        if (typeof a === 'string' && typeof b === 'string') result = regularExpression(b)(a);
        else if (Array.isArray(b)) result = b.some(v => equal(a, v));
        else if (b instanceof Set) result = [...b].some(v => equal(a, v));
        else if (b && typeof b === 'object' && a != null) result = Object.hasOwn(b, String(a));
        return op === '!~' ? !result : result;
      }
      case '+':
        if (typeof a === 'string' || typeof b === 'string') {
          const value = String(a ?? '') + String(b ?? '');
          if (value.length > 65536) return invalid();
          return value;
        }
        return (numeric(a) ?? 0) + (numeric(b) ?? 0);
      default: {
        const x = numeric(a), y = numeric(b);
        if (x === undefined || y === undefined) return null;
        if (op === '-') return x - y;
        if (op === '*') return x * y;
        if (!y) return null;
        return op === '/' ? x / y : x % y;
      }
    }
  };
}

// Property expressions are read-only and use a bounded set of operators.
export function propertyExpression(source: string): Expression {
  const tokens = tokenize(source);
  if (!tokens.length) return () => true;
  let pos = 0, depth = 0;
  const accept = (s: string): boolean => {
    const token = tokens[pos];
    if (!token || token.kind === 'string' || token.value !== s) return false;
    pos++;
    return true;
  };
  const expect = (s: string): void => { if (!accept(s)) invalid(); };
  const literal = (v: unknown): Expression => () => v;
  const primary = (): Expression => {
    if (++depth > 32) return invalid();
    try {
      if (accept('!') || accept('not')) { const arg = primary(); return row => !arg(row); }
      if (accept('-')) { const arg = primary(); return row => -(numeric(arg(row)) ?? 0); }
      if (accept('+')) { const arg = primary(); return row => numeric(arg(row)) ?? null; }
      if (accept('(')) { const value = expression(); expect(')'); return value; }
      if (accept('[')) {
        const values: Expression[] = [];
        if (!accept(']')) {
          do { if (tokens[pos]?.value === ']') break; values.push(expression()); } while (accept(','));
          expect(']');
        }
        return row => values.map(value => value(row));
      }
      if (accept('{')) {
        const entries: Array<[Expression, Expression | undefined]> = [];
        if (!accept('}')) {
          do {
            if (tokens[pos]?.value === '}') break;
            const key = expression();
            entries.push([key, accept(':') ? expression() : undefined]);
          } while (accept(','));
          expect('}');
        }
        return row => entries.every(([, v]) => !v)
          ? new Set(entries.map(([k]) => k(row)))
          : Object.fromEntries(entries.map(([k, v]) => [String(k(row)), v?.(row)]));
      }
      const token = tokens[pos++];
      if (!token) return invalid();
      if (token.kind === 'string') return literal(token.value);
      if (token.kind === 'number') {
        const value = Number(token.value.replace(/[lLdDfF]$/, ''));
        if (!Number.isFinite(value)) return invalid();
        return literal(value);
      }
      if (token.kind !== 'name') return invalid();
      if (token.value === 'true') return literal(true);
      if (token.value === 'false') return literal(false);
      if (token.value === 'null') return literal(null);
      if ((token.value === 'empty' || token.value === 'size') && accept('(')) {
        const arg = expression(); expect(')');
        return token.value === 'empty' ? row => size(arg(row)) === 0 : row => size(arg(row));
      }
      const path = [token.value];
      while (accept('.') || accept('?.')) {
        const part = tokens[pos++];
        if (!part || part.kind !== 'name') return invalid();
        path.push(part.value);
      }
      return row => {
        const name = path.join('.');
        if (Object.hasOwn(row, name)) return row[name];
        let value: unknown = row;
        for (const part of path) {
          if (!value || typeof value !== 'object' || !Object.hasOwn(value, part)) return null;
          value = (value as Row)[part];
        }
        return value ?? null;
      };
    } finally { depth--; }
  };
  const expression = (minimum = 1): Expression => {
    if (++depth > 32) return invalid();
    try {
      let left = primary();
      for (;;) {
        const token = tokens[pos];
        if (!token || token.kind === 'string') break;
        const op = Object.hasOwn(aliases, token.value) ? aliases[token.value]! : token.value;
        const level = Object.hasOwn(precedence, op) ? precedence[op] : undefined;
        if (level === undefined || level < minimum) break;
        pos++;
        left = binary(op, left, expression(level + 1));
      }
      return left;
    } finally { depth--; }
  };
  const result = expression();
  if (pos !== tokens.length) return invalid();
  return result;
}
