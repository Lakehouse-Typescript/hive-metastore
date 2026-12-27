import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  MetastoreError, isMetastoreError,
} from 'hive-metastore/errors';
import { isMetastoreError as fromRoot } from 'hive-metastore';

test('isMetastoreError matches the public class and type', () => {
  assert.equal(fromRoot, isMetastoreError);
  const error = new MetastoreError('NoSuchObjectException', 'Missing table');
  assert.ok(isMetastoreError(error));
  assert.ok(isMetastoreError(error, 'NoSuchObjectException'));
  assert.ok(isMetastoreError(error, 'different', 'NoSuchObjectException'));
  assert.equal(isMetastoreError(error, 'different'), false);
  assert.equal(isMetastoreError({ type: 'NoSuchObjectException' }), false);
  assert.equal(isMetastoreError(null), false);
});
