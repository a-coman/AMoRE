import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ApiError, createApiClient } from './client.js';

for (const status of [400, 404, 503]) {
  test(`preserves HTTP status ${status}`, async () => {
    const client = createApiClient({ baseUrl: 'https://example.com', fetch: async () => new Response('failure', { status }) });
    await assert.rejects(client.getSession('id'), (error: unknown) => {
      assert.ok(error instanceof ApiError);
      assert.equal(error.status, status);
      assert.equal(error.path, '/sessions/id');
      return true;
    });
  });
}
test('preserves network failures', async () => {
  const failure = new TypeError('connection failed');
  const client = createApiClient({ baseUrl: 'https://example.com', fetch: async () => { throw failure; } });
  await assert.rejects(client.getSession('id'), error => error === failure);
});
