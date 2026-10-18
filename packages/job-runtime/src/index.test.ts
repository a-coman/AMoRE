import assert from 'node:assert/strict';
import { it } from 'node:test';
import { stableJobId } from './index.js';
it('uses stable distinct UUIDs for retried family jobs', () => {
  assert.equal(stableJobId('parent', 'subset'), stableJobId('parent', 'subset'));
  assert.notEqual(stableJobId('parent', 'subset'), stableJobId('parent', 'inverse'));
  assert.match(stableJobId('parent', 'subset'), /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
});
