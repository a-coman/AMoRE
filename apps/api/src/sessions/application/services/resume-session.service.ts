import { Injectable } from '@nestjs/common';
import type { DomainError, Either } from '@metamorph/utils';
import { left, right } from '@metamorph/utils';
import {
  JobStatus,
  JobType,
  SessionControlStatus,
} from '../../../../generated/prisma/enums.js';
import { PrismaService } from '../../../shared/infrastructure/prisma/prisma.service.js';
import {
  SessionNotFoundError,
  SessionNotResumableError,
} from '../../domain/errors/session.errors.js';
import { JobMessagePublisherPort } from '../ports/job-message-publisher.port.js';

type ResumableSession = {
  id: string;
  url: string;
  jobs: {
    id: string;
    type: JobType;
    mrVersionId: string | null;
    payload: unknown;
    startedAt: Date | null;
    runs: { id: string }[];
  }[];
};

export type ResumeSessionResult = {
  controlStatus: SessionControlStatus;
  jobId: string;
  jobType: JobType;
};

@Injectable()
export class ResumeSessionService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly jobMessagePublisher: JobMessagePublisherPort,
  ) {}

  async resume(
    sessionId: string,
  ): Promise<Either<DomainError, ResumeSessionResult>> {
    const prepared = await this.prisma.$transaction<
      Either<DomainError, ResumableSession>
    >(async (tx) => {
      await tx.$queryRaw`SELECT id FROM sessions WHERE id=${sessionId}::uuid FOR UPDATE`;
      const session = await tx.session.findUnique({
        where: { id: sessionId },
        select: {
          id: true,
          url: true,
          controlStatus: true,
          jobs: {
            where: { status: JobStatus.paused },
            orderBy: { updatedAt: 'desc' },
            select: {
              id: true,
              type: true,
              mrVersionId: true,
              payload: true,
              startedAt: true,
              runs: {
                select: { id: true },
                take: 1,
                orderBy: { createdAt: 'desc' },
              },
            },
          },
        },
      });

      if (!session) {
        return left(new SessionNotFoundError(sessionId));
      }

      if (session.controlStatus !== SessionControlStatus.paused) {
        return left(
          new SessionNotResumableError(
            sessionId,
            `control status is ${session.controlStatus}`,
          ),
        );
      }

      const pausedJob = session.jobs[0];
      if (!pausedJob) {
        return left(
          new SessionNotResumableError(sessionId, 'no paused job found'),
        );
      }

      for (const job of session.jobs) {
        const status =
          job.type === JobType.explore && job.startedAt
            ? JobStatus.waiting
            : JobStatus.queued;
        await tx.job.update({
          where: { id: job.id },
          data: { status, finishedAt: null, errorMessage: null },
        });
      }
      await tx.session.update({
        where: { id: sessionId },
        data: {
          controlStatus: SessionControlStatus.active,
          controlStatusChangedAt: new Date(),
        },
      });
      return right(session);
    });
    if (prepared.isLeft()) return left(prepared.value);
    const session = prepared.value;
    // All jobs are restored before any message is sent. Durable delivery retries broker failures.
    const publications = await Promise.allSettled(
      session.jobs.map((job) => this.publishPausedJob(session, job)),
    );
    const failed = publications.flatMap((result, index) =>
      result.status === 'rejected' ? [session.jobs[index]!] : [],
    );
    if (failed.length > 0) {
      await this.prisma.$transaction(async (tx) => {
        await tx.$queryRaw`SELECT id FROM sessions WHERE id=${sessionId}::uuid FOR UPDATE`;
        await tx.job.updateMany({
          where: { id: { in: failed.map((job) => job.id) } },
          data: { status: JobStatus.paused },
        });
        await tx.session.update({
          where: { id: sessionId },
          data: {
            controlStatus: SessionControlStatus.pausing,
            controlStatusChangedAt: new Date(),
          },
        });
      });
      return left(
        new SessionNotResumableError(
          sessionId,
          'Some jobs could not be resumed; pause is being restored',
        ),
      );
    }
    return right({
      controlStatus: SessionControlStatus.active,
      jobId: session.jobs[0]!.id,
      jobType: session.jobs[0]!.type,
    });
  }

  private async publishPausedJob(
    session: { id: string; url: string },
    job: {
      id: string;
      type: JobType;
      mrVersionId: string | null;
      payload: unknown;
      startedAt: Date | null;
      runs: { id: string }[];
    },
  ): Promise<void> {
    switch (job.type) {
      case JobType.discover:
        await this.jobMessagePublisher.publishDiscoverJob({
          jobId: job.id,
          sessionId: session.id,
          url: session.url,
        });
        return;

      case JobType.explore:
        if (job.startedAt) {
          await this.jobMessagePublisher.publishExploreUserResume({
            jobId: job.id,
            sessionId: session.id,
            exploreJobId: job.id,
          });
        } else {
          const payload = job.payload as { page_snapshot_id?: string };
          if (!payload.page_snapshot_id) {
            throw new Error('Explore job missing page_snapshot_id');
          }
          await this.jobMessagePublisher.publishExploreJob({
            jobId: job.id,
            sessionId: session.id,
            pageSnapshotId: payload.page_snapshot_id,
            url: session.url,
          });
        }
        return;

      case JobType.probe: {
        if (!job.mrVersionId) {
          throw new Error('Probe job missing mrVersionId');
        }
        await this.jobMessagePublisher.publishProbeJob({
          jobId: job.id,
          sessionId: session.id,
          mrVersionId: job.mrVersionId,
          payload: job.payload as Record<string, unknown>,
        });
        return;
      }

      case JobType.execute_pair: {
        const runId = job.runs[0]?.id;
        if (!job.mrVersionId || !runId) {
          throw new Error('Execute pair job missing mrVersionId or run');
        }
        await this.jobMessagePublisher.publishExecutePairJob({
          jobId: job.id,
          sessionId: session.id,
          mrVersionId: job.mrVersionId,
          runId,
          url: session.url,
        });
        return;
      }

      default:
        throw new Error(`Cannot resume job type ${job.type}`);
    }
  }
}
