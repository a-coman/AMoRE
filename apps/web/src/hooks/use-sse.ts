'use client';

import { useEffect, useEffectEvent } from 'react';
import { subscribeSessionEvents, subscribeMrVersionEvents } from '@metamorph/api-client/sse';
import type { SessionEvent, MrVersionEvent } from '@metamorph/api-client';
import { baseUrl } from '@/lib/api';

export type SseConnectionState = 'connecting' | 'connected' | 'error' | 'closed';
type StreamEvent = { type: string; reason?: 'complete' | 'timeout' };
type Callbacks = { onOpen?: () => void; onError?: (error: Event) => void };
type StreamFactory<T> = (config: { baseUrl: string }, id: string,
  onEvent: (event: T) => void, callbacks?: Callbacks) => EventSource;
type Options = { onConnectionChange?: (state: SseConnectionState) => void; reconnectKey?: number };

function useEventStream<T extends StreamEvent>(id: string | null, connect: StreamFactory<T>,
  onEvent: (event: T) => void, options?: Options) {
  const receive = useEffectEvent(onEvent);
  const connectionChanged = useEffectEvent((state: SseConnectionState) => options?.onConnectionChange?.(state));
  const reconnectKey = options?.reconnectKey ?? 0;
  useEffect(() => {
    if (!id) return;
    connectionChanged('connecting');
    let intentionallyClosed = false;
    const source = connect({ baseUrl }, id, (event) => {
      if (event.type === 'stream.end') {
        if (event.reason === 'timeout') {
          // The server closes the response; EventSource reconnects with a fresh snapshot.
          connectionChanged('connecting');
          return;
        }
        intentionallyClosed = true; source.close(); connectionChanged('closed');
        return;
      }
      receive(event);
    }, {
      onOpen: () => connectionChanged('connected'),
      onError: () => { if (!intentionallyClosed) connectionChanged('error'); },
    });
    return () => { intentionallyClosed = true; source.close(); };
  }, [id, connect, reconnectKey]);
}

export function useSessionEvents(sessionId: string | null, onEvent: (event: SessionEvent) => void, options?: Options) {
  useEventStream(sessionId, subscribeSessionEvents, onEvent, options);
}
export function useMrVersionEvents(mrVersionId: string | null, onEvent: (event: MrVersionEvent) => void, options?: Options) {
  useEventStream(mrVersionId, subscribeMrVersionEvents, onEvent, options);
}
