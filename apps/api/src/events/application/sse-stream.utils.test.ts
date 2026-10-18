import assert from 'node:assert/strict';
import { it } from 'node:test';
import { Observable, Subscriber } from 'rxjs';
import { closeSseStream, pollSse } from './sse-stream.utils.js';

it('completes the observable after the final SSE message', () => {
  const subscriber = new Subscriber();
  closeSseStream(subscriber);
  assert.equal(subscriber.closed, true);
});
it('does not schedule another poll after cancelling an in-flight query', async () => {
  let resolve!: (value: { events: never[]; terminal: false }) => void;
  let calls = 0;
  const stream = new Observable((subscriber) =>
    pollSse(
      subscriber,
      async () => {
        calls++;
        return new Promise((done) => {
          resolve = done;
        });
      },
      { intervalMs: 1, timeoutMs: 1000 },
    ),
  );
  const subscription = stream.subscribe();
  subscription.unsubscribe();
  resolve({ events: [], terminal: false });
  await new Promise((done) => setTimeout(done, 15));
  assert.equal(calls, 1);
});
