import { Injectable, MessageEvent, NotFoundException } from '@nestjs/common';
import type { SessionEvent } from '@metamorph/api-client';
import { JobType } from '../../../../generated/prisma/enums.js';
import { PrismaService } from '../../../shared/infrastructure/prisma/prisma.service.js';
import { from, Observable, switchMap } from 'rxjs';
import { pollSse } from '../sse-stream.utils.js';
import {
  mapLlmCallDto,
  mapProbeDto,
  mapScreenshotDto,
  mapLlmCallStatus,
} from '../mappers/session-event.mapper.js';
import { buildJobAttributionContext } from '../mappers/explore-job-attribution.js';

const STREAM_TIMEOUT_MS = 30 * 60 * 1000;
const POLL_INTERVAL_MS = 1000;

@Injectable()
export class SessionEventsService {
  constructor(private readonly prisma: PrismaService) {}

  stream(sessionId: string): Observable<MessageEvent> {
    return from(this.assertSessionExists(sessionId)).pipe(
      switchMap(() => this.createStream(sessionId)),
    );
  }

  private async assertSessionExists(sessionId: string): Promise<void> {
    const session = await this.prisma.session.findUnique({
      where: { id: sessionId },
      select: { id: true },
    });
    if (!session) {
      throw new NotFoundException(`Session ${sessionId} not found`);
    }
  }

  private createStream(sessionId: string): Observable<MessageEvent> {
    return new Observable((subscriber) => {
      let lastJobState = new Map<string, string>();
      let lastMrStatus = new Map<string, string>();
      let lastLlmState = new Map<string, string>();
      let lastProbeState = new Map<string, string>();
      const seenScreenshotIds = new Set<string>();
      const seenMrIds = new Set<string>();
      let lastControlStatus: string | null = null;
      let initialized = false;
      let callWatermark = new Date(0);
      let pollCount = 0;
      const snapshotsByJob = new Map<string, { id: string }>();

      const poll = async () => {
        const reconcile = pollCount++ % 30 === 0;
        const since = reconcile
          ? new Date(0)
          : new Date(callWatermark.getTime() - 5000);
        const nextWatermark = new Date();
        const session = await this.prisma.session.findUnique({
          where: { id: sessionId },
          select: {
            controlStatus: true,
            controlStatusChangedAt: true,
            jobs: {
              select: {
                id: true,
                type: true,
                status: true,
                mrVersionId: true,
                payload: true,
                createdAt: true,
                startedAt: true,
                finishedAt: true,
                errorMessage: true,
                llmCalls: {
                  where: { updatedAt: { gte: since } },
                  select: {
                    id: true,
                    jobId: true,
                    mrVersionId: true,
                    purpose: true,
                    model: true,
                    promptVersion: true,
                    systemPrompt: true,
                    userPrompt: true,
                    userPromptImages: true,
                    tokensIn: true,
                    tokensOut: true,
                    latencyMs: true,
                    responseJson: true,
                    createdAt: true,
                    completedAt: true,
                    updatedAt: true,
                  },
                  orderBy: { createdAt: 'asc' },
                },
              },
              orderBy: { createdAt: 'asc' },
            },
            mrVersions: {
              select: {
                id: true,
                status: true,
                createdAt: true,
                mrDefinition: {
                  select: { transformFamily: true },
                },
              },
              orderBy: { createdAt: 'desc' },
            },
            pageSnapshots: {
              where: { id: { notIn: [...seenScreenshotIds] } },
              select: {
                id: true,
                jobId: true,
                url: true,
                createdAt: true,
                annotatedScreenshotId: true,
                rawScreenshotId: true,
              },
              orderBy: { createdAt: 'asc' },
            },
          },
        });

        if (!session) {
          return null;
        }

        type TimestampedEvent = { event: SessionEvent; timestamp: Date };
        const timestampedEvents: TimestampedEvent[] = [];
        const jobState = new Map<string, string>();
        const mrState = new Map<string, string>();
        const probeState = new Map<string, string>();
        const llmState = new Map(lastLlmState);
        const probeJobIds = new Set(
          session.jobs
            .filter((job) => job.type === JobType.probe)
            .map((job) => job.id),
        );
        for (const snapshot of session.pageSnapshots) {
          if (snapshot.jobId) snapshotsByJob.set(snapshot.jobId, snapshot);
        }

        const mrFamilies = new Map(
          session.mrVersions.map((mr) => [
            mr.id,
            mr.mrDefinition.transformFamily,
          ]),
        );
        const attributionContext = buildJobAttributionContext(
          session.jobs,
          mrFamilies,
        );

        if (!initialized || lastControlStatus !== session.controlStatus) {
          timestampedEvents.push({
            event: {
              type: 'session.control_changed',
              controlStatus: session.controlStatus,
              changedAt: (
                session.controlStatusChangedAt ?? new Date()
              ).toISOString(),
            },
            timestamp: session.controlStatusChangedAt ?? new Date(),
          });
        }
        lastControlStatus = session.controlStatus;

        for (const job of session.jobs) {
          const key = `${job.type}:${job.status}`;
          jobState.set(job.id, key);

          const previous = lastJobState.get(job.id);
          const isNewOrChanged = previous !== key;

          if (isNewOrChanged) {
            const summary = {
              id: job.id,
              type: job.type,
              status: job.status,
              mrVersionId: job.mrVersionId,
              createdAt: job.createdAt,
              startedAt: job.startedAt,
              finishedAt: job.finishedAt,
              errorMessage: job.errorMessage,
            };
            timestampedEvents.push({
              event: { type: 'job.updated', job: summary },
              timestamp: job.finishedAt ?? job.startedAt ?? job.createdAt,
            });
          }

          if (job.type === JobType.probe) {
            const probeKey = `${job.status}:${job.errorMessage ?? ''}`;
            probeState.set(job.id, probeKey);

            const prevProbe = lastProbeState.get(job.id);
            if (prevProbe !== probeKey) {
              const outputSnapshot = snapshotsByJob.get(job.id);
              const probe = mapProbeDto(
                {
                  job,
                  outputSnapshotId: outputSnapshot?.id ?? null,
                },
                attributionContext,
              );
              timestampedEvents.push({
                event: { type: 'probe.status', probe },
                timestamp: job.createdAt,
              });
            }
          }

          for (const llmCall of job.llmCalls) {
            const llmKey = this.llmStateKey(llmCall);
            llmState.set(llmCall.id, llmKey);
            const prevLlm = lastLlmState.get(llmCall.id);
            if (prevLlm !== llmKey) {
              const llmCallDto = mapLlmCallDto(llmCall, attributionContext);
              timestampedEvents.push({
                event: { type: 'llm.status', llmCall: llmCallDto },
                timestamp: llmCallDto.updatedAt,
              });
            }
          }
        }

        for (const mr of session.mrVersions) {
          mrState.set(mr.id, mr.status);

          if (!seenMrIds.has(mr.id)) {
            timestampedEvents.push({
              event: {
                type: 'mr.created',
                mr: {
                  id: mr.id,
                  status: mr.status,
                  transformFamily: mr.mrDefinition.transformFamily,
                },
              },
              timestamp: mr.createdAt,
            });
            seenMrIds.add(mr.id);
          } else if (initialized) {
            const previous = lastMrStatus.get(mr.id);
            if (previous !== mr.status) {
              timestampedEvents.push({
                event: {
                  type: 'mr.status_changed',
                  mrVersionId: mr.id,
                  status: mr.status,
                },
                timestamp: new Date(),
              });
            }
          }
        }

        for (const snapshot of session.pageSnapshots) {
          if (!seenScreenshotIds.has(snapshot.id)) {
            seenScreenshotIds.add(snapshot.id);
            const artifactId =
              snapshot.annotatedScreenshotId ?? snapshot.rawScreenshotId;
            const isProbeOutput =
              snapshot.jobId !== null && probeJobIds.has(snapshot.jobId);
            if (artifactId && !isProbeOutput) {
              const screenshot = mapScreenshotDto(snapshot);
              if (screenshot) {
                timestampedEvents.push({
                  event: { type: 'screenshot.captured', screenshot },
                  timestamp: snapshot.createdAt,
                });
              }
            }
          }
        }

        timestampedEvents.sort(
          (a, b) => a.timestamp.getTime() - b.timestamp.getTime(),
        );
        const events = timestampedEvents.map((te) => te.event);

        lastJobState = jobState;
        lastMrStatus = mrState;
        lastProbeState = probeState;
        lastLlmState = llmState;
        initialized = true;

        callWatermark = nextWatermark;
        // Keep control and future jobs observable, including while the session is paused.
        return { events, terminal: false };
      };
      return pollSse(subscriber, poll, {
        intervalMs: POLL_INTERVAL_MS,
        timeoutMs: STREAM_TIMEOUT_MS,
      });
    });
  }

  private llmStateKey(llmCall: {
    responseJson: unknown;
    updatedAt: Date;
    tokensIn: number | null;
    tokensOut: number | null;
    latencyMs: number | null;
  }): string {
    return [
      llmCall.updatedAt.toISOString(),
      mapLlmCallStatus(llmCall.responseJson),
      llmCall.tokensIn,
      llmCall.tokensOut,
      llmCall.latencyMs,
      llmCall.responseJson === null ? 'null' : 'set',
    ].join(':');
  }
}
