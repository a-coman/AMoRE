import { Injectable } from '@nestjs/common';
import type { DomainError, Either } from '@metamorph/utils';
import { left, right } from '@metamorph/utils';
import { SessionControlStatus } from '../../../../generated/prisma/enums.js';
import { PrismaService } from '../../../shared/infrastructure/prisma/prisma.service.js';
import {
  SessionNotFoundError,
  SessionNotPausableError,
} from '../../domain/errors/session.errors.js';

export type PauseSessionResult = { controlStatus: SessionControlStatus };

@Injectable()
export class PauseSessionService {
  constructor(private readonly prisma: PrismaService) {}
  async pause(
    sessionId: string,
  ): Promise<Either<DomainError, PauseSessionResult>> {
    return this.prisma.$transaction(async (tx) => {
      await tx.$queryRaw`SELECT id FROM sessions WHERE id=${sessionId}::uuid FOR UPDATE`;
      const session = await tx.session.findUnique({ where: { id: sessionId } });
      if (!session) return left(new SessionNotFoundError(sessionId));
      if (session.controlStatus !== 'active')
        return left(
          new SessionNotPausableError(
            sessionId,
            `control status is ${session.controlStatus}`,
          ),
        );
      const activeJobs = await tx.job.count({
        where: {
          sessionId,
          status: { in: ['pending_enqueue', 'queued', 'running', 'waiting'] },
        },
      });
      if (activeJobs === 0)
        return left(
          new SessionNotPausableError(sessionId, 'no active work to pause'),
        );
      await tx.job.updateMany({
        where: {
          sessionId,
          status: { in: ['pending_enqueue', 'queued', 'waiting'] },
        },
        data: { status: 'paused', finishedAt: new Date() },
      });
      const running = await tx.job.count({
        where: { sessionId, status: 'running' },
      });
      const controlStatus = running === 0 ? 'paused' : 'pausing';
      await tx.session.update({
        where: { id: sessionId },
        data: { controlStatus, controlStatusChangedAt: new Date() },
      });
      return right({ controlStatus });
    });
  }
}
