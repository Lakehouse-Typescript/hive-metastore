import { fail } from './common.js';
import { type Budget, expressionBudget, regularExpression } from './regular-expression.js';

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

/** An operator that cannot be applied to its operands. The row then does not match. */
class EvaluationError extends Error {}
function unsuitable(): never { throw new EvaluationError('Unsuitable operand'); }

// Integers are bigint and floating-point values are number, as Long and Double are separate types in JEXL.
const minimumLong = -(1n << 63n), maximumLong = (1n << 63n) - 1n;
const isLong = (value: bigint): boolean => value >= minimumLong && value <= maximumLong;

function size(value: unknown): bigint {
  if (typeof value === 'string' || Array.isArray(value)) return BigInt(value.length);
  if (value instanceof Set || value instanceof Map) return BigInt(value.size);
  return 0n;
}

function empty(value: unknown): boolean {
  if (value == null || Number.isNaN(value)) return true;
  if (typeof value === 'number' || typeof value === 'bigint') return Number(value) === 0;
  return typeof value !== 'boolean' && size(value) === 0n;
}

/** Formats a value the way Java does, such as 10.0 and 1.0E10. */
export function propertyText(value: unknown): string {
  if (typeof value !== 'number' || !Number.isFinite(value)) return String(value);
  if (value === 0) return Object.is(value, -0) ? '-0.0' : '0.0';
  const plain = Math.abs(value) >= 1e-3 && Math.abs(value) < 1e7;
  const [digits = '', exponent] = (plain ? String(value) : value.toExponential()).split('e');
  return (digits.includes('.') ? digits : digits + '.0') + (exponent === undefined ? '' : 'E' + Number(exponent));
}

function truth(value: unknown): boolean {
  if (value == null) return unsuitable();
  if (typeof value === 'string') return value !== '' && value !== 'false';
  if (typeof value === 'number') return !Number.isNaN(value) && value !== 0;
  return value !== false && value !== 0n;
}

function toDouble(value: unknown): number {
  if (typeof value === 'number') return value;
  if (typeof value === 'bigint' || typeof value === 'boolean') return Number(value);
  if (typeof value !== 'string') return unsuitable();
  const source = value.trim();
  if (!source) return NaN;
  if (/^[+-]?(?:NaN|Infinity)$/.test(source)) return Number(source.replace(/^[+-]NaN$/, 'NaN'));
  if (!/^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?[fFdD]?$/.test(source)) return unsuitable();
  return Number(source.replace(/[fFdD]$/, ''));
}

function toLong(value: unknown): bigint {
  if (typeof value === 'bigint') return value;
  if (value === '') return 0n;
  const number = toDouble(value);
  return Number.isInteger(number) ? BigInt(number) : unsuitable();
}

function toInteger(value: unknown): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'boolean') return value ? 1n : 0n;
  if (typeof value === 'number') return Number.isFinite(value) ? BigInt(Math.trunc(value)) : unsuitable();
  if (typeof value !== 'string') return unsuitable();
  return /^[+-]?\d{1,128}$/.test(value) ? BigInt(value.replace('+', '')) : toLong(value);
}

function order(a: unknown, b: unknown): number {
  const sort = <T>(x: T, y: T): number => x < y ? -1 : x > y ? 1 : 0;
  if (Array.isArray(a) || Array.isArray(b) || a !== null && typeof a === 'object' || b !== null && typeof b === 'object') return unsuitable();
  try {
    if (typeof a === 'bigint' && !isLong(a) || typeof b === 'bigint' && !isLong(b)) return sort(toInteger(a), toInteger(b));
  } catch (error) { if (!(error instanceof EvaluationError)) throw error; }
  if (typeof a === 'number' || typeof b === 'number') {
    const x = toDouble(a), y = toDouble(b);
    if (Number.isNaN(x) || Number.isNaN(y)) return Number.isNaN(x) ? Number.isNaN(y) ? 0 : -1 : 1;
    return sort(x, y);
  }
  try {
    if (typeof a === 'bigint' || typeof b === 'bigint') return sort(toLong(a), toLong(b));
  } catch (error) { if (!(error instanceof EvaluationError)) throw error; }
  if (typeof a === 'boolean' && typeof b === 'boolean') return Number(a) - Number(b);
  // Text that is not a number is compared as text.
  return sort(propertyText(a), propertyText(b));
}

function equal(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (a == null || b == null) return false;
  if (typeof a === 'boolean' || typeof b === 'boolean') return truth(a) === truth(b);
  if (typeof a === 'object' || typeof b === 'object') return false;
  return order(a, b) === 0;
}

function arithmetic(op: string, a: unknown, b: unknown): unknown {
  if (a == null || b == null) return unsuitable();
  if (op === '+' && (typeof a === 'string' || typeof b === 'string')) {
    const value = propertyText(a) + propertyText(b);
    return value.length > 65536 ? invalid() : value;
  }
  const floating = (value: unknown): boolean => typeof value === 'number' ||
    typeof value === 'string' && /^[+-]?\d*(?:\.\d*(?:[eE][+-]?\d+)?|[eE][+-]?\d+)$/.test(value);
  if (floating(a) || floating(b)) {
    const x = toDouble(a), y = toDouble(b);
    if (op === '+') return x + y;
    if (op === '-') return x - y;
    if (op === '*') return x * y;
    if (y === 0) return unsuitable();
    return op === '/' ? x / y : x % y;
  }
  const x = toInteger(a), y = toInteger(b);
  if (op === '+') return x + y;
  if (op === '-') return x - y;
  if (op === '*') return x.toString().length + y.toString().length > 4096 ? invalid() : x * y;
  if (y === 0n) return unsuitable();
  if (op === '/') return x / y;
  if (typeof a === 'bigint' && typeof b === 'bigint' && isLong(a) && isLong(b)) return x % y;
  // Java's BigInteger.mod is never negative.
  return y < 0n ? unsuitable() : (x % y + y) % y;
}

function contains(container: unknown, value: unknown, budget: Budget): boolean {
  if (container == null || value == null) return container == null && value == null;
  if (typeof container === 'string') return regularExpression(container, budget)(propertyText(value));
  if (Array.isArray(container)) return container.includes(value);
  if (container instanceof Set || container instanceof Map) return container.has(value);
  return equal(value, container);
}

function affix(value: unknown, part: unknown, start: boolean): boolean {
  if (value == null || part == null) return value == null && part == null;
  if (typeof value !== 'string') return equal(value, part);
  return start ? value.startsWith(propertyText(part)) : value.endsWith(propertyText(part));
}

const aliases: Record<string, string> = {
  and: '&&', or: '||', eq: '==', ne: '!=', lt: '<', le: '<=', gt: '>', ge: '>=', div: '/', mod: '%',
};
const precedence: Record<string, number> = {
  '??': 1, '||': 2, '&&': 3, '==': 4, '!=': 4, '===': 4, '!==': 4,
  '=~': 4, '!~': 4, '=^': 4, '!^': 4, '=$': 4, '!$': 4,
  '<': 5, '<=': 5, '>': 5, '>=': 5, '+': 6, '-': 6, '*': 7, '/': 7, '%': 7,
};

function binary(op: string, left: Expression, right: Expression, budget: Budget): Expression {
  if (op === '&&') return row => truth(left(row)) && truth(right(row));
  if (op === '||') return row => truth(left(row)) || truth(right(row));
  if (op === '??') return row => left(row) ?? right(row);
  return row => {
    const a = left(row), b = right(row);
    switch (op) {
      case '==': return equal(a, b);
      case '!=': return !equal(a, b);
      case '===': return a === b;
      case '!==': return a !== b;
      case '<': return a != null && b != null && order(a, b) < 0;
      case '>': return a != null && b != null && order(a, b) > 0;
      case '<=': return a === b || a != null && b != null && order(a, b) <= 0;
      case '>=': return a === b || a != null && b != null && order(a, b) >= 0;
      case '=^': return affix(a, b, true);
      case '!^': return !affix(a, b, true);
      case '=$': return affix(a, b, false);
      case '!$': return !affix(a, b, false);
      case '=~': return contains(b, a, budget);
      case '!~': return !contains(b, a, budget);
      default: return arithmetic(op, a, b);
    }
  };
}

function startsOperand(token: Token | undefined): boolean {
  return token !== undefined && (token.kind === 'symbol' ? ['(', '[', '{', '-', '+', '!'].includes(token.value)
    : token.kind !== 'name' || !Object.hasOwn(aliases, token.value));
}

// Property expressions are read-only and use a bounded set of operators.
export function propertyExpression(source: string, budget = expressionBudget()): Expression {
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
      if (accept('!') || accept('not')) { const arg = primary(); return row => !truth(arg(row)); }
      if (accept('-') || accept('+')) {
        const negative = tokens[pos - 1]!.value === '-', arg = primary();
        return row => {
          const value = arg(row);
          if (typeof value === 'boolean') return negative ? !value : value;
          if (typeof value !== 'number' && typeof value !== 'bigint') return unsuitable();
          return negative ? -value : value;
        };
      }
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
        let map = false;
        if (accept(':')) { map = true; expect('}'); }
        else if (!accept('}')) {
          do {
            if (tokens[pos]?.value === '}') break;
            const key = expression();
            entries.push([key, accept(':') ? expression() : undefined]);
          } while (accept(','));
          expect('}');
        }
        return row => !map && entries.every(([, v]) => !v)
          ? new Set(entries.map(([k]) => k(row)))
          : new Map(entries.map(([k, v]) => [k(row), v?.(row)]));
      }
      const token = tokens[pos++];
      if (!token) return invalid();
      if (token.kind === 'string') return literal(token.value);
      if (token.kind === 'number') {
        if (/^\d+[lL]?$/.test(token.value)) return literal(BigInt(token.value.replace(/[lL]$/, '')));
        const value = Number(token.value.replace(/[lLdDfF]$/, ''));
        if (!Number.isFinite(value)) return invalid();
        return literal(value);
      }
      if (token.kind !== 'name') return invalid();
      if (token.value === 'true') return literal(true);
      if (token.value === 'false') return literal(false);
      if (token.value === 'null') return literal(null);
      if ((token.value === 'empty' || token.value === 'size') && startsOperand(tokens[pos])) {
        const arg = primary();
        return token.value === 'empty' ? row => empty(arg(row)) : row => size(arg(row));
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
  const expression = (): Expression => {
    const condition = operation(1);
    if (!accept('?')) return condition;
    const test = (value: unknown): boolean => value != null && truth(value);
    if (accept(':')) {
      const otherwise = expression();
      return row => { const value = condition(row); return test(value) ? value : otherwise(row); };
    }
    const then = expression();
    expect(':');
    const otherwise = expression();
    return row => test(condition(row)) ? then(row) : otherwise(row);
  };
  const operation = (minimum: number): Expression => {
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
        left = binary(op, left, operation(level + 1), budget);
      }
      return left;
    } finally { depth--; }
  };
  const result = expression();
  if (pos !== tokens.length) return invalid();
  return result;
}

/** Selects the rows for which the expression is true. A row with unsuitable values does not match. */
export function propertyPredicate(source: string): (row: Row) => boolean {
  const expression = propertyExpression(source);
  return row => {
    try { return expression(row) === true; }
    catch (error) {
      if (error instanceof EvaluationError) return false;
      throw error;
    }
  };
}
