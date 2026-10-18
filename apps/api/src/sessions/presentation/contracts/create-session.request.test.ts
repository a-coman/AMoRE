import 'reflect-metadata';
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { validate } from 'class-validator';
import { CreateSessionRequest } from './create-session.request.js';

test('rejects unsupported generation and oracle settings', async () => {
  const request = Object.assign(new CreateSessionRequest(), {
    url: 'https://example.com',
    generateCount: 2,
    weakOracle: true,
  });
  assert.deepEqual(
    (await validate(request)).map((error) => error.property).sort(),
    ['generateCount', 'weakOracle'],
  );
  request.generateCount = 1;
  request.weakOracle = false;
  assert.deepEqual(await validate(request), []);
});
