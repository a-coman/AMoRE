import { Injectable, MessageEvent, NotFoundException } from '@nestjs/common';
import type { MrVersionEvent } from '@metamorph/api-client';
import { MrVersionStatus } from '../../../../generated/prisma/enums.js';
import { PrismaService } from '../../../shared/infrastructure/prisma/prisma.service.js';
import {
  TracePathQuery,
  type TraceInfo,
} from '../../infrastructure/trace-path.query.js';
import { from, Observable, switchMap } from 'rxjs';
import { pollSse } from '../sse-stream.utils.js';

const STREAM_TIMEOUT_MS = 30 * 60 * 1000;
const POLL_INTERVAL_MS = 1000;

@Injectable()
export class MrVersionEventsService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly tracePathQuery: TracePathQuery,
  ) {}

  stream(mrVersionId: string): Observable<MessageEvent> {
    return from(this.assertMrVersionExists(mrVersionId)).pipe(
      switchMap(() => this.createStream(mrVersionId)),
    );
  }

  private async assertMrVersionExists(mrVersionId: string): Promise<void> {
    const mrVersion = await this.prisma.mrVersion.findUnique({
      where: { id: mrVersionId },
      select: { id: true },
    });
    if (!mrVersion) {
      throw new NotFoundException(`MR version ${mrVersionId} not found`);
    }
  }

  private createStream(mrVersionId: string): Observable<MessageEvent> {
    return new Observable((subscriber) => {
      let lastStatus: string | null = null;
      const seenCheckpointIds = new Set<string>();
      let lastRunState = new Map<string, string>();

      const poll = async () => {
        const mrVersion = await this.prisma.mrVersion.findUnique({
          where: { id: mrVersionId },
          select: {
            status: true,
            runs: {
              select: {
                id: true,
                status: true,
                job: { select: { status: true } },
                verdictStrict: true,
                attempt: true,
                createdAt: true,
                finishedAt: true,
              },
              orderBy: { createdAt: 'desc' },
            },
            explorationCheckpoints: {
              where: { id: { notIn: [...seenCheckpointIds] } },
              select: {
                id: true,
                mrVersionId: true,
                phase: true,
                sequence: true,
                snapshotId: true,
                stepsJson: true,
                verdict: true,
                rationale: true,
                llmCallId: true,
                createdAt: true,
              },
              orderBy: { sequence: 'asc' },
            },
          },
        });

        if (!mrVersion) {
          return null;
        }

        type TimestampedEvent = { event: MrVersionEvent; timestamp: Date };
        const timestampedEvents: TimestampedEvent[] = [];
        const runState = new Map<string, string>();

        if (lastStatus !== mrVersion.status) {
          timestampedEvents.push({
            event: { type: 'status.changed', status: mrVersion.status },
            timestamp: new Date(),
          });
        }
        lastStatus = mrVersion.status;

        const snapshotIdsForTrace: string[] = [];
        for (const checkpoint of mrVersion.explorationCheckpoints) {
          if (!seenCheckpointIds.has(checkpoint.id)) {
            snapshotIdsForTrace.push(checkpoint.snapshotId);
          }
        }

        const traceInfoMap =
          snapshotIdsForTrace.length > 0
            ? await this.tracePathQuery.resolveBySnapshotIds(
                snapshotIdsForTrace,
              )
            : new Map<string, TraceInfo>();

        for (const checkpoint of mrVersion.explorationCheckpoints) {
          if (!seenCheckpointIds.has(checkpoint.id)) {
            seenCheckpointIds.add(checkpoint.id);
            const traceInfo = traceInfoMap.get(checkpoint.snapshotId);
            timestampedEvents.push({
              event: {
                type: 'checkpoint.created',
                checkpoint: {
                  ...checkpoint,
                  mrVersionId: checkpoint.mrVersionId,
                  llmCallId: checkpoint.llmCallId ?? null,
                  tracePath: traceInfo?.path ?? null,
                  traceArtifactId: traceInfo?.artifactId ?? null,
                },
              },
              timestamp: checkpoint.createdAt,
            });
          }
        }

        for (const run of mrVersion.runs) {
          const key = `${run.status}:${run.verdictStrict ?? ''}:${run.job?.status ?? ''}`;
          runState.set(run.id, key);

          {
            const previous = lastRunState.get(run.id);
            if (previous !== key) {
              timestampedEvents.push({
                event: {
                  type: 'run.updated',
                  run: { ...run, jobStatus: run.job?.status },
                },
                timestamp: run.createdAt,
              });
            }
          }
        }
        lastRunState = runState;

        timestampedEvents.sort(
          (a, b) => a.timestamp.getTime() - b.timestamp.getTime(),
        );
        const events = timestampedEvents.map((te) => te.event);

        // Draft approval and later replays can create work on the same MR.
        // Keep watching those transitions until timeout; only failed exploration is terminal.
        const terminal =
          mrVersion.status === MrVersionStatus.exploration_failed;

        return { events, terminal };
      };

      return pollSse(subscriber, poll, {
        intervalMs: POLL_INTERVAL_MS,
        timeoutMs: STREAM_TIMEOUT_MS,
      });
    });
  }
}
