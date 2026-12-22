import test from 'node:test';
import assert from 'node:assert/strict';
import { sqlLike } from '../dist/service/filter.js';

test('SQL wildcards match characters and literal percent signs', () => {
  for (const [value, pattern, expected] of [
    ['%rate', '%', true],
    ['%rate', '%te', true],
    ['😀', '_', true],
    ['😀', '__', false],
    ['a%b', '%\\%%', true],
    ['a_b', 'a\\_b', true],
    ['axb', 'a\\_b', false],
    ['\\x', '\\%', false],
    ['', '%%', true],
  ]) assert.equal(sqlLike(value, pattern), expected, JSON.stringify([value, pattern]));
});
