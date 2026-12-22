import { fail } from './common.js';

type Character = { test: (value: string) => boolean; literal?: string };
type Node =
  | { kind: 'character'; character: Character }
  | { kind: 'start' | 'end' }
  | { kind: 'sequence' | 'choice'; children: Node[] }
  | { kind: 'repeat'; child: Node; min: number; max: number };

function invalid(): never { return fail('MetaException', 'Unsupported or invalid regular expression'); }

// Evaluate the regular language as sets of positions, so nested repetitions stay bounded.
export function regularExpression(pattern: string): (value: string) => boolean {
  if (pattern.length > 1024) return invalid();
  let pos = 0, depth = 0;
  const literal = (value: string): Character => ({ literal: value, test: c => c === value });
  const escaped = (): Character => {
    const c = pattern[pos++];
    if (c === undefined) return invalid();
    const classes: Record<string, (s: string) => boolean> = {
      d: s => /[0-9]/.test(s), w: s => /[a-zA-Z0-9_]/.test(s), s: s => /\s/.test(s),
      D: s => !/[0-9]/.test(s), W: s => !/[a-zA-Z0-9_]/.test(s), S: s => !/\s/.test(s),
    };
    if (classes[c]) return { test: classes[c]! };
    const controls: Record<string, string> = { n: '\n', r: '\r', t: '\t', f: '\f' };
    if (/[a-zA-Z0-9]/.test(c) && !controls[c]) return invalid();
    return literal(controls[c] ?? c);
  };
  const classCharacter = (): Character => {
    const c = pattern[pos++];
    if (c === undefined) return invalid();
    return c === '\\' ? escaped() : literal(c);
  };
  const atom = (): Node => {
    const c = pattern[pos++];
    if (c === undefined) return invalid();
    if (c === '(') {
      if (++depth > 32) return invalid();
      if (pattern.slice(pos, pos + 2) === '?:') pos += 2;
      else if (pattern[pos] === '?') return invalid();
      const child = choice();
      if (pattern[pos++] !== ')') return invalid();
      depth--;
      return child;
    }
    if (c === '^' || c === '$') return { kind: c === '^' ? 'start' : 'end' };
    if (c === '.') return { kind: 'character', character: { test: s => !/[\n\r\u0085\u2028\u2029]/.test(s) } };
    if (c === '\\') return { kind: 'character', character: escaped() };
    if (c === '[') {
      const negate = pattern[pos] === '^';
      if (negate) pos++;
      const tests: Array<(s: string) => boolean> = [];
      while (pos < pattern.length && (pattern[pos] !== ']' || !tests.length)) {
        const first = classCharacter();
        if (pattern[pos] === '-' && pattern[pos + 1] !== ']') {
          pos++;
          const last = classCharacter();
          if (first.literal === undefined || last.literal === undefined || first.literal > last.literal) return invalid();
          const a = first.literal, b = last.literal;
          tests.push(s => s >= a && s <= b);
        } else tests.push(first.test);
      }
      if (!tests.length || pattern[pos++] !== ']') return invalid();
      return { kind: 'character', character: { test: s => tests.some(test => test(s)) !== negate } };
    }
    if ('*+?{}|)'.includes(c)) return invalid();
    return { kind: 'character', character: literal(c) };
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
        const match = /^\{(\d+)(?:,(\d*)?)?\}/.exec(pattern.slice(pos));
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
  return value => {
    if (value.length > 65536) return invalid();
    let work = 0;
    const memo = new Map<Node, Map<number, Set<number>>>();
    const match = (node: Node, start: number): Set<number> => {
      if (++work > 2_000_000) return invalid();
      let entries = memo.get(node);
      if (!entries) { entries = new Map(); memo.set(node, entries); }
      const cached = entries.get(start);
      if (cached) return cached;
      const result = new Set<number>();
      if (node.kind === 'character') {
        if (start < value.length && node.character.test(value[start]!)) result.add(start + 1);
      } else if (node.kind === 'start') { if (start === 0) result.add(start); }
      else if (node.kind === 'end') { if (start === value.length) result.add(start); }
      else if (node.kind === 'choice') {
        for (const child of node.children) for (const end of match(child, start)) result.add(end);
      } else if (node.kind === 'sequence') {
        let positions = new Set([start]);
        for (const child of node.children) {
          const next = new Set<number>();
          for (const p of positions) for (const end of match(child, p)) next.add(end);
          positions = next;
          if (!positions.size) break;
        }
        for (const p of positions) result.add(p);
      } else if (node.kind === 'repeat') {
        let positions = new Set([start]);
        for (let count = 0; count < node.min; count++) {
          const next = new Set<number>();
          for (const p of positions) for (const end of match(node.child, p)) next.add(end);
          positions = next;
          if (!positions.size) break;
        }
        for (const p of positions) result.add(p);
        let remaining = node.max - node.min;
        while (positions.size && remaining-- > 0) {
          const next = new Set<number>();
          for (const p of positions) for (const end of match(node.child, p)) {
            if (!result.has(end)) { result.add(end); next.add(end); }
          }
          positions = next;
        }
      } else return invalid();
      entries.set(start, result);
      return result;
    };
    return match(root, 0).has(value.length);
  };
}
