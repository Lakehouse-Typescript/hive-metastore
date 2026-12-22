import { fail } from './common.js';
import { regularExpression } from './regular-expression.js';

type Token = { kind: 'word' | 'string' | 'number' | 'symbol'; value: string };
type Scalar = string | number | bigint | boolean | null;
export interface FilterField { value: Scalar; numeric?: boolean }
type Row = Record<string, FilterField>;
type Predicate = (row: Row) => boolean;

function invalid(message: string): never { return fail('MetaException', 'Invalid filter: ' + message); }

function tokenize(input: string): Token[] {
  if (input.length > 16384) invalid('expression is too long');
  const tokens: Token[] = [];
  let i = 0;
  while (i < input.length) {
    const ch = input[i]!;
    if (/\s/.test(ch)) { i++; continue; }
    if (ch === "'" || ch === '"') {
      const quote = ch;
      let value = '';
      let closed = false;
      i++;
      while (i < input.length) {
        const c = input[i++]!;
        if (c === quote) {
          if (input[i] === quote) { value += quote; i++; }
          else { closed = true; break; }
        } else if (c === '\\' && i < input.length) {
          value += input[i++]!;
        } else value += c;
      }
      if (!closed) invalid('unterminated string');
      tokens.push({ kind: 'string', value });
    } else {
      const rest = input.slice(i);
      const number = /^[-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?/.exec(rest)?.[0];
      const word = /^[a-zA-Z_][a-zA-Z_\d.]*/.exec(rest)?.[0];
      const symbol = /^(?:<=|>=|<>|!=|==|[=<>(),])/.exec(rest)?.[0];
      if (number) { tokens.push({ kind: 'number', value: number }); i += number.length; }
      else if (word) { tokens.push({ kind: 'word', value: word }); i += word.length; }
      else if (symbol) { tokens.push({ kind: 'symbol', value: symbol }); i += symbol.length; }
      else invalid('unexpected character at ' + i);
    }
    if (tokens.length > 1024) invalid('too many tokens');
  }
  return tokens;
}

function decimal(value: Scalar): { coefficient: bigint; scale: number } | undefined {
  if (value === null || typeof value === 'boolean') return undefined;
  const match = /^([-+]?)(\d+)(?:\.(\d*))?(?:[eE]([-+]?\d+))?$/.exec(String(value));
  if (!match) return undefined;
  const fraction = match[3] ?? '';
  const scale = fraction.length - Number(match[4] ?? 0);
  if (Math.abs(scale) > 1000 || (match[2]!.length + fraction.length) > 1000) return undefined;
  return { coefficient: BigInt((match[1] === '-' ? '-' : '') + match[2] + fraction), scale };
}

function compare(left: Scalar, right: Scalar, numeric: boolean): number | undefined {
  if (left === null || right === null) return undefined;
  if (numeric) {
    const a = decimal(left), b = decimal(right);
    if (!a || !b) return undefined;
    const scale = Math.max(a.scale, b.scale);
    const x = a.coefficient * 10n ** BigInt(scale - a.scale);
    const y = b.coefficient * 10n ** BigInt(scale - b.scale);
    return x < y ? -1 : x > y ? 1 : 0;
  }
  const x = String(left), y = String(right);
  return x < y ? -1 : x > y ? 1 : 0;
}

export function sqlLike(value: string, pattern: string): boolean {
  // Match SQL wildcards without evaluating a user-supplied regular expression.
  const characters = Array.from(value), tokens = Array.from(pattern);
  let i = 0, j = 0, star = -1, checkpoint = 0;
  while (i < characters.length) {
    const c = tokens[j], escaped = c === '\\' && j + 1 < tokens.length;
    if (escaped && tokens[j + 1] === characters[i]) { i++; j += 2; }
    else if (c === '%') { star = j++; checkpoint = i; }
    else if (!escaped && (c === '_' || c === characters[i])) { i++; j++; }
    else if (star >= 0) { j = star + 1; i = ++checkpoint; }
    else return false;
  }
  while (tokens[j] === '%') j++;
  return j === tokens.length;
}

export function compileFilter(input: string, allowed?: Set<string>, regexLike = false): Predicate {
  const tokens = tokenize(input);
  if (!tokens.length) return () => true;
  let position = 0, depth = 0;
  const peek = (value: string): boolean => tokens[position]?.value.toUpperCase() === value &&
    tokens[position]?.kind !== 'string';
  const consume = (value: string): boolean => {
    if (!peek(value)) return false;
    position++;
    return true;
  };
  const expect = (value: string): void => { if (!consume(value)) invalid('expected ' + value); };
  const literal = (): Scalar => {
    const token = tokens[position++];
    if (!token) return invalid('expected a value');
    if (token.kind === 'string' || token.kind === 'number') return token.value;
    if (token.kind === 'word' && token.value.toUpperCase() === 'TRUE') return true;
    if (token.kind === 'word' && token.value.toUpperCase() === 'FALSE') return false;
    if (token.kind === 'word' && token.value.toUpperCase() === 'NULL') return null;
    return invalid('expected a quoted string or number');
  };
  const primary = (): Predicate => {
    if (++depth > 32) invalid('expression is too deeply nested');
    try {
      if (consume('NOT')) {
        const inner = primary();
        return row => !inner(row);
      }
      if (consume('(')) {
        const inner = disjunction();
        expect(')');
        return inner;
      }
      const name = tokens[position++];
      if (!name || name.kind !== 'word') return invalid('expected a field name');
      const field = name.value.toLowerCase();
      if (allowed && !allowed.has(field)) return invalid('unknown field ' + field);
      if (consume('IS')) {
        const negate = consume('NOT');
        expect('NULL');
        return row => (row[field]?.value == null) !== negate;
      }
      const negate = consume('NOT');
      if (consume('IN')) {
        expect('(');
        const values = [literal()];
        while (consume(',')) values.push(literal());
        expect(')');
        return row => values.some(v => compare(row[field]?.value ?? null, v, row[field]?.numeric ?? false) === 0) !== negate;
      }
      if (consume('BETWEEN')) {
        const lower = literal();
        expect('AND');
        const upper = literal();
        return row => {
          const f = row[field], a = compare(f?.value ?? null, lower, f?.numeric ?? false);
          const b = compare(f?.value ?? null, upper, f?.numeric ?? false);
          return (a !== undefined && b !== undefined && a >= 0 && b <= 0) !== negate;
        };
      }
      if (consume('LIKE')) {
        const pattern = literal();
        if (typeof pattern !== 'string') return invalid('LIKE requires a string');
        const matches = regexLike ? regularExpression(pattern) : (value: string) => sqlLike(value, pattern);
        return row => row[field]?.value != null && matches(String(row[field]!.value)) !== negate;
      }
      if (negate) return invalid('unexpected NOT');
      const op = tokens[position++]?.value;
      if (!op || !['=', '==', '!=', '<>', '<', '<=', '>', '>='].includes(op)) return invalid('invalid operator');
      const right = literal();
      return row => {
        const f = row[field];
        const comparison = compare(f?.value ?? null, right, f?.numeric ?? false);
        if (comparison === undefined) return false;
        switch (op) {
          case '=': case '==': return comparison === 0;
          case '!=': case '<>': return comparison !== 0;
          case '<': return comparison < 0;
          case '<=': return comparison <= 0;
          case '>': return comparison > 0;
          default: return comparison >= 0;
        }
      };
    } finally { depth--; }
  };
  const conjunction = (): Predicate => {
    let result = primary();
    while (consume('AND')) {
      const left = result, right = primary();
      result = row => left(row) && right(row);
    }
    return result;
  };
  const disjunction = (): Predicate => {
    let result = conjunction();
    while (consume('OR')) {
      const left = result, right = conjunction();
      result = row => left(row) || right(row);
    }
    return result;
  };
  const predicate = disjunction();
  if (position !== tokens.length) invalid('unexpected token ' + tokens[position]!.value);
  return predicate;
}
