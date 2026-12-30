import { fail } from './common.js';
import { regularExpression } from './regular-expression.js';

type Token = { kind: 'word' | 'identifier' | 'string' | 'number' | 'symbol'; value: string };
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
    if (ch === '`') {
      const end = input.indexOf('`', i + 1);
      if (end < 0) invalid('unterminated identifier');
      tokens.push({ kind: 'identifier', value: input.slice(i + 1, end) });
      i = end + 1;
    } else if (ch === "'" || ch === '"') {
      const quote = ch;
      let value = '';
      let closed = false;
      i++;
      while (i < input.length) {
        const c = input[i++]!;
        if (c === quote) {
          if (input[i] === quote) { value += quote; i++; }
          else { closed = true; break; }
        } else if (c === '\\' && i < input.length - 1) {
          // Hive lets a backslash protect a quote but keeps it in the value.
          value += c + input[i++]!;
        } else value += c;
      }
      if (!closed) invalid('unterminated string');
      tokens.push({ kind: 'string', value });
    } else {
      const rest = input.slice(i);
      const date = /^\d{4}-\d{2}-\d{2}(?: \d{2}:\d{2}:\d{2}(?:\.\d+)?)?(?![\w.-])/.exec(rest)?.[0];
      const number = /^[-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?/.exec(rest)?.[0];
      const word = /^[a-zA-Z_][a-zA-Z_\d.]*/.exec(rest)?.[0];
      const symbol = /^(?:<=|>=|<>|!=|==|[=<>(),])/.exec(rest)?.[0];
      if (date) { tokens.push({ kind: 'string', value: date }); i += date.length; }
      else if (number) { tokens.push({ kind: 'number', value: number }); i += number.length; }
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

/** Partition LIKE patterns arrive as SQL patterns or, from Spark and older clients, with .* for any text. */
function partitionLike(value: string, pattern: string): boolean {
  const alternatives = [pattern, pattern.replaceAll('\\', '\\\\')];
  return alternatives.some(like => sqlLike(value, like) || like.includes('.*') && sqlLike(value, like.replaceAll('.*', '%')));
}

const operators = ['=', '==', '!=', '<>', '<', '<=', '>', '>='];
const reversed: Record<string, string> = { '<': '>', '<=': '>=', '>': '<', '>=': '<=' };

export function compileFilter(
  input: string, allowed?: Set<string>, regexLike = false, used?: Set<string>,
): Predicate {
  const tokens = tokenize(input);
  if (!tokens.length) return () => true;
  let position = 0, depth = 0;
  const peek = (value: string): boolean => tokens[position]?.value.toUpperCase() === value &&
    tokens[position]?.kind !== 'string' && tokens[position]?.kind !== 'identifier';
  const consume = (value: string): boolean => {
    if (!peek(value)) return false;
    position++;
    return true;
  };
  const expect = (value: string): void => { if (!consume(value)) invalid('expected ' + value); };
  const typedLiteral = (): boolean => /^(date|timestamp)$/i.test(tokens[position]?.value ?? '') &&
    tokens[position]?.kind === 'word' && tokens[position + 1]?.kind === 'string';
  const literal = (): Scalar => {
    if (typedLiteral()) position++;
    const token = tokens[position++];
    if (!token) return invalid('expected a value');
    if (token.kind === 'string' || token.kind === 'number') return token.value;
    if (token.kind === 'word' && token.value.toUpperCase() === 'TRUE') return true;
    if (token.kind === 'word' && token.value.toUpperCase() === 'FALSE') return false;
    if (token.kind === 'word' && token.value.toUpperCase() === 'NULL') return null;
    return invalid('expected a quoted string or number');
  };
  const fieldName = (): string => {
    const name = tokens[position++];
    if (!name || name.kind !== 'word' && name.kind !== 'identifier') return invalid('expected a field name');
    const field = name.value.toLowerCase();
    if (allowed && !allowed.has(field)) return invalid('unknown field ' + field);
    used?.add(field);
    return field;
  };
  const equal = (row: Row, field: string, value: Scalar): boolean =>
    compare(row[field]?.value ?? null, value, row[field]?.numeric ?? false) === 0;
  // Reads (a, b) IN ((1, 2), (3, 4)), with or without the STRUCT keyword Hive prints.
  const tupleMembership = (): Predicate | undefined => {
    let end = position + (peek('STRUCT') ? 1 : 0);
    if (tokens[end]?.kind !== 'symbol' || tokens[end]?.value !== '(') return undefined;
    do {
      if (!['word', 'identifier'].includes(tokens[end + 1]?.kind ?? '')) return undefined;
      end += 2;
    } while (tokens[end]?.value === ',');
    const next = tokens[end + 1];
    if (tokens[end]?.value !== ')' || next?.kind !== 'word' || !/^(in|not)$/i.test(next.value)) return undefined;
    consume('STRUCT');
    expect('(');
    const fields = [fieldName()];
    while (consume(',')) fields.push(fieldName());
    expect(')');
    const negate = consume('NOT');
    expect('IN');
    expect('(');
    const rows: Scalar[][] = [];
    do {
      const grouped = consume('STRUCT') ? (expect('('), true) : consume('(');
      if (!grouped && fields.length > 1) invalid('expected (');
      const values = [literal()];
      if (grouped) { while (consume(',')) values.push(literal()); expect(')'); }
      if (values.length !== fields.length) invalid('expected ' + fields.length + ' values');
      rows.push(values);
    } while (consume(','));
    expect(')');
    return row => rows.some(values => values.every((value, index) => equal(row, fields[index]!, value))) !== negate;
  };
  const comparison = (field: string, op: string, right: Scalar): Predicate => row => {
    const f = row[field];
    const order = compare(f?.value ?? null, right, f?.numeric ?? false);
    if (order === undefined) return false;
    switch (op) {
      case '=': case '==': return order === 0;
      case '!=': case '<>': return order !== 0;
      case '<': return order < 0;
      case '<=': return order <= 0;
      case '>': return order > 0;
      default: return order >= 0;
    }
  };
  const primary = (): Predicate => {
    if (++depth > 32) invalid('expression is too deeply nested');
    try {
      if (consume('NOT')) {
        const inner = primary();
        return row => !inner(row);
      }
      const membership = tupleMembership();
      if (membership) return membership;
      if (consume('(')) {
        const inner = disjunction();
        expect(')');
        return inner;
      }
      if (['string', 'number'].includes(tokens[position]?.kind ?? '') || typedLiteral()) {
        const left = literal(), op = tokens[position++]?.value ?? '';
        if (!operators.includes(op)) return invalid('invalid operator');
        return comparison(fieldName(), reversed[op] ?? op, left);
      }
      const field = fieldName();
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
        return row => values.some(value => equal(row, field, value)) !== negate;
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
        const matches = regexLike ? regularExpression(pattern) : (value: string) => partitionLike(value, pattern);
        return row => row[field]?.value != null && matches(String(row[field]!.value)) !== negate;
      }
      if (negate) return invalid('unexpected NOT');
      const op = tokens[position++]?.value ?? '';
      if (!operators.includes(op)) return invalid('invalid operator');
      return comparison(field, op, literal());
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
