import type { MessageEvent } from '@nestjs/common';
import type { Subscriber } from 'rxjs';

export function closeSseStream(
  subscriber: Subscriber<MessageEvent>,
  reason: 'complete' | 'timeout' = 'complete',
): void {
  if (subscriber.closed) return;
  subscriber.next({ data: { type: 'stream.end', reason } });
  subscriber.complete();
}

/** One poll in flight; cancellation also covers an unfinished first query. */
export function pollSse<T extends object>(
  subscriber: Subscriber<MessageEvent>,
  poll: () => Promise<{ events: T[]; terminal: boolean } | null>,
  options: { intervalMs: number; timeoutMs: number },
): () => void {
  let cancelled = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const started = Date.now();
  const tick = async () => {
    if (cancelled || subscriber.closed) return;
    try {
      const result = await poll();
      if (cancelled || subscriber.closed) return;
      if (!result) {
        closeSseStream(subscriber);
        return;
      }
      for (const event of result.events) subscriber.next({ data: event });
      if (cancelled || subscriber.closed) return;
      if (result.terminal) {
        closeSseStream(subscriber);
        return;
      }
      if (Date.now() - started >= options.timeoutMs) {
        closeSseStream(subscriber, 'timeout');
        return;
      }
      timer = setTimeout(() => {
        void tick();
      }, options.intervalMs);
    } catch (error) {
      if (!cancelled && !subscriber.closed) subscriber.error(error);
    }
  };
  void tick();
  return () => {
    cancelled = true;
    clearTimeout(timer);
  };
}
