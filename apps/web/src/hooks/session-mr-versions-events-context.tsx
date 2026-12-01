'use client';

import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useEffectEvent,
  useRef,
  useState,
  type ReactNode,
} from 'react';
import { useMrVersionEvents, type SseConnectionState } from '@/hooks/use-sse';
import type { MrVersionEvent, SessionMrVersionSummaryDto } from '@metamorph/api-client';

export type SessionMrVersionEvent = MrVersionEvent & {
  mrVersionId: string;
};

type SessionMrVersionsEventHandler = (event: SessionMrVersionEvent) => void;

type SessionMrVersionsEventsContextValue = {
  subscribe: (handler: SessionMrVersionsEventHandler) => () => void;
  connectionState: SseConnectionState;
};

const SessionMrVersionsEventsContext =
  createContext<SessionMrVersionsEventsContextValue | null>(null);

const MAX_BUFFERED_EVENTS = 200;

const LIVE_MR_STATUSES = new Set(['exploring']);

function MrVersionStreamSubscriber({
  mrVersionId,
  onEvent,
  onState,
}: {
  mrVersionId: string;
  onEvent: (event: MrVersionEvent, mrVersionId: string) => void;
  onState: (id: string, state: SseConnectionState) => void;
}) {
  useMrVersionEvents(mrVersionId, (event) => onEvent(event, mrVersionId), {
    onConnectionChange: (state) => onState(mrVersionId, state),
  });
  return null;
}

export function SessionMrVersionsEventsProvider({
  mrVersions,
  children,
}: {
  mrVersions: SessionMrVersionSummaryDto[];
  children: ReactNode;
}) {
  const subscribersRef = useRef(new Set<SessionMrVersionsEventHandler>());
  const bufferRef = useRef<SessionMrVersionEvent[]>([]);
  const [connections, setConnections] = useState<Record<string, SseConnectionState>>({});
  const onState = useCallback((id: string, state: SseConnectionState) => {
    setConnections((previous) => previous[id] === state ? previous : { ...previous, [id]: state });
  }, []);

  const activeMrIds = mrVersions
    .filter((mr) => LIVE_MR_STATUSES.has(mr.status))
    .map((mr) => mr.id);

  const broadcast = useCallback((event: MrVersionEvent, mrVersionId: string) => {
    const tagged: SessionMrVersionEvent = { ...event, mrVersionId };
    bufferRef.current.push(tagged);
    if (bufferRef.current.length > MAX_BUFFERED_EVENTS) {
      bufferRef.current.shift();
    }

    for (const handler of subscribersRef.current) {
      handler(tagged);
    }
  }, []);

  const subscribe = useCallback((handler: SessionMrVersionsEventHandler) => {
    subscribersRef.current.add(handler);
    for (const event of bufferRef.current) {
      handler(event);
    }
    return () => {
      subscribersRef.current.delete(handler);
    };
  }, []);

  const states = activeMrIds.map((id) => connections[id] ?? 'connecting');
  const connectionState: SseConnectionState = states.length === 0 ? 'closed'
    : states.includes('error') ? 'error' : states.includes('connecting') ? 'connecting'
    : states.includes('connected') ? 'connected' : 'closed';

  return (
    <SessionMrVersionsEventsContext.Provider
      value={{ subscribe, connectionState }}
    >
      {activeMrIds.map((mrVersionId) => (
        <MrVersionStreamSubscriber
          key={mrVersionId}
          mrVersionId={mrVersionId}
          onEvent={broadcast}
          onState={onState}
        />
      ))}
      {children}
    </SessionMrVersionsEventsContext.Provider>
  );
}

export function useSubscribeSessionMrVersionsEvents(
  handler: SessionMrVersionsEventHandler,
) {
  const ctx = useContext(SessionMrVersionsEventsContext);
  if (!ctx) {
    throw new Error(
      'useSubscribeSessionMrVersionsEvents requires SessionMrVersionsEventsProvider',
    );
  }

  const receive = useEffectEvent(handler);
  const subscribe = ctx.subscribe;

  useEffect(() => {
    return subscribe((event) => receive(event));
  }, [subscribe]);
}
