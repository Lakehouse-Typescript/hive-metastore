import { fail } from './common.js';

/** Tests one character by its code point, as Java also matches characters outside the basic multilingual plane. */
type Test = (code: number) => boolean;
type Character = { test: Test; literal?: number };
type Node =
  | { kind: 'character'; test: Test }
  | { kind: 'start' | 'end' }
  | { kind: 'sequence' | 'choice'; children: Node[] }
  | { kind: 'repeat'; child: Node; min: number; max: number };

/** The work that the expressions of one request may share before they are refused. */
export type Budget = { steps: number };
export const expressionBudget = (): Budget => ({ steps: 10_000_000 });

const maximumInstructions = 20_000;

function invalid(): never { return fail('MetaException', 'Unsupported or invalid regular expression'); }
function tooComplex(): never { return fail('MetaException', 'The regular expression is too complex'); }

const digit: Test = c => c >= 48 && c <= 57;
const word: Test = c => c >= 97 && c <= 122 || c >= 65 && c <= 90 || c >= 48 && c <= 57 || c === 95;
const space: Test = c => c === 32 || c >= 9 && c <= 13;
const lineEnd: Test = c => c === 10 || c === 13 || c === 0x85 || c === 0x2028 || c === 0x2029;
const not = (test: Test): Test => c => !test(c);
const classes: Record<string, Test> = { d: digit, w: word, s: space, D: not(digit), W: not(word), S: not(space) };
const controls: Record<string, string> = { n: '\n', r: '\r', t: '\t', f: '\f' };

function parse(expression: string): Node {
  const pattern = Array.from(expression);
  if (pattern.length > 1024) return invalid();
  let pos = 0, depth = 0;
  const literal = (value: string): Character => {
    const code = value.codePointAt(0)!;
    return { literal: code, test: c => c === code };
  };
  const escaped = (): Character => {
    const c = pattern[pos++];
    if (c === undefined) return invalid();
    if (classes[c]) return { test: classes[c]! };
    if (/^[a-zA-Z0-9]$/.test(c) && !controls[c]) return invalid();
    return literal(controls[c] ?? c);
  };
  const classCharacter = (): Character => {
    const c = pattern[pos++];
    // Java reads these as nested classes and intersections.
    if (c === undefined || c === '[' || c === '&' && pattern[pos] === '&') return invalid();
    return c === '\\' ? escaped() : literal(c);
  };
  const atom = (): Node => {
    const c = pattern[pos++];
    if (c === undefined) return invalid();
    if (c === '(') {
      if (++depth > 32) return invalid();
      if (pattern[pos] === '?' && pattern[pos + 1] === ':') pos += 2;
      else if (pattern[pos] === '?') return invalid();
      const child = choice();
      if (pattern[pos++] !== ')') return invalid();
      depth--;
      return child;
    }
    if (c === '^' || c === '$') return { kind: c === '^' ? 'start' : 'end' };
    if (c === '.') return { kind: 'character', test: not(lineEnd) };
    if (c === '\\') return { kind: 'character', test: escaped().test };
    if (c === '[') {
      const negate = pattern[pos] === '^';
      if (negate) pos++;
      const tests: Test[] = [];
      while (pos < pattern.length && (pattern[pos] !== ']' || !tests.length)) {
        const first = classCharacter();
        if (pattern[pos] === '-' && pattern[pos + 1] !== ']') {
          pos++;
          const last = classCharacter();
          if (first.literal === undefined || last.literal === undefined || first.literal > last.literal) return invalid();
          const a = first.literal, b = last.literal;
          tests.push(code => code >= a && code <= b);
        } else tests.push(first.test);
      }
      if (!tests.length || pattern[pos++] !== ']') return invalid();
      return { kind: 'character', test: code => tests.some(test => test(code)) !== negate };
    }
    if ('*+?{|)'.includes(c)) return invalid();
    return { kind: 'character', test: literal(c).test };
  };
  const sequence = (): Node => {
    const children: Node[] = [];
    while (pos < pattern.length && pattern[pos] !== ')' && pattern[pos] !== '|') {
      let child = atom();
      const quantifier = pattern[pos];
      let min: number | undefined, max: number | undefined;
      if (quantifier === '*' || quantifier === '+' || quantifier === '?') {
        pos++;
        min = quantifier === '+' ? 1 : 0;
        max = quantifier === '?' ? 1 : Infinity;
      } else if (quantifier === '{') {
        const match = /^\{(\d+)(?:,(\d*)?)?\}/.exec(pattern.slice(pos, pos + 16).join(''));
        if (!match) return invalid();
        pos += match[0].length;
        min = Number(match[1]);
        max = match[0].includes(',') ? (match[2] ? Number(match[2]) : Infinity) : min;
        if (min > 1000 || max !== Infinity && max > 1000 || max < min) return invalid();
      }
      if (min !== undefined && max !== undefined) {
        child = { kind: 'repeat', child, min, max };
        if (pattern[pos] === '?') pos++;
      }
      children.push(child);
    }
    return { kind: 'sequence', children };
  };
  const choice = (): Node => {
    const children = [sequence()];
    while (pattern[pos] === '|') { pos++; children.push(sequence()); }
    return children.length === 1 ? children[0]! : { kind: 'choice', children };
  };
  const root = choice();
  if (pos !== pattern.length) return invalid();
  return root;
}

/** Each instruction tests a character or an anchor, or continues at one or two other instructions. */
type Program = { tests: Array<Test | 'start' | 'end' | undefined>; next: number[]; other: number[] };

function compile(root: Node): Program {
  const tests: Program['tests'] = [], next: number[] = [], other: number[] = [];
  const add = (test: Program['tests'][number]): number => {
    if (tests.length >= maximumInstructions) return tooComplex();
    next.push(tests.length + 1);
    other.push(-1);
    return tests.push(test) - 1;
  };
  const emit = (node: Node): void => {
    if (node.kind === 'character') add(node.test);
    else if (node.kind === 'start' || node.kind === 'end') add(node.kind);
    else if (node.kind === 'sequence') node.children.forEach(emit);
    else if (node.kind === 'choice') {
      const exits: number[] = [];
      node.children.forEach((child, index) => {
        const last = index === node.children.length - 1, branch = last ? -1 : add(undefined);
        emit(child);
        if (last) return;
        exits.push(add(undefined));
        other[branch] = tests.length;
      });
      for (const exit of exits) next[exit] = tests.length;
    } else if (node.kind === 'repeat') {
      for (let count = 0; count < node.min; count++) emit(node.child);
      const branches: number[] = [];
      if (node.max === Infinity) {
        const branch = add(undefined);
        emit(node.child);
        next[add(undefined)] = branch;
        branches.push(branch);
      } else for (let count = node.min; count < node.max; count++) {
        branches.push(add(undefined));
        emit(node.child);
      }
      for (const branch of branches) other[branch] = tests.length;
    }
  };
  emit(root);
  return { tests, next, other };
}

/** Follows every way to match at once, so the time grows with the length of the value and never exponentially. */
export function regularExpression(expression: string, budget = expressionBudget()): (value: string) => boolean {
  const { tests, next, other } = compile(parse(expression));
  // The state after the last instruction is the match.
  const match = tests.length, visited = new Int32Array(match + 1), open = new Int32Array(2 * match + 2);
  let states = new Int32Array(match + 1), following = new Int32Array(match + 1), generation = 0;
  return value => {
    const codes = Array.from(value, character => character.codePointAt(0)!), length = codes.length;
    // Simple expressions can read any number of values. The shared budget covers the extra work of complex ones.
    let allowance = length * 32 + 64;
    const atEnd = (at: number): boolean => at === length ||
      at === length - 1 && lineEnd(codes[at]!) && !(codes[at] === 10 && codes[at - 1] === 13) ||
      at === length - 2 && codes[at] === 13 && codes[at + 1] === 10;
    const follow = (target: Int32Array, found: number, from: number, at: number): number => {
      let size = 0;
      open[size++] = from;
      while (size) {
        const state = open[--size]!;
        if (visited[state] === generation) continue;
        visited[state] = generation;
        if (--allowance < 0 && --budget.steps < 0) return tooComplex();
        const test = tests[state];
        if (state === match || typeof test === 'function') target[found++] = state;
        else if (test === undefined || (test === 'start' ? at === 0 : atEnd(at))) {
          open[size++] = next[state]!;
          if (other[state]! >= 0) open[size++] = other[state]!;
        }
      }
      return found;
    };
    const begin = (): void => {
      if (++generation === 0x7fffffff) { visited.fill(0); generation = 1; }
    };
    begin();
    let count = follow(states, 0, 0, 0);
    for (let at = 0; at < length && count; at++) {
      let found = 0;
      begin();
      for (let index = 0; index < count; index++) {
        const state = states[index]!, test = tests[state];
        if (typeof test === 'function' && test(codes[at]!)) found = follow(following, found, next[state]!, at + 1);
      }
      [states, following, count] = [following, states, found];
    }
    return states.subarray(0, count).includes(match);
  };
}
