import {
  JOB_PLAYWRIGHT_PROBE,
  RABBITMQ_EXCHANGE_DEFAULT,
  type PlaywrightProbeJobMessage,
} from '@metamorph/contracts';
import type { SlotStep } from '@metamorph/core';
import { JobStatus as PrismaJobStatus, JobType as PrismaJobType } from '../../../../../api/generated/prisma/enums.js';
import { getJobRuntime, stableJobId } from '@metamorph/job-runtime';
import { prisma } from '../../../shared/infrastructure/prisma/prisma-client.js';
import type { ExplorePhase } from '../graph/explore-state.js';

type PublishProbeInput = {
  sessionId: string;
  mrVersionId: string;
  exploreJobId: string;
  phase: ExplorePhase;
  inventorySnapshotId: string;
  resumeUrl: string;
};

export class ProbeJobPublisher {

  constructor(
    _rabbitUrl: string,
    _exchange = process.env.RABBITMQ_EXCHANGE ?? RABBITMQ_EXCHANGE_DEFAULT,
  ) {
  }

  async publishIncremental(input: PublishProbeInput & {
    validatedPrefix: SlotStep[];
    probeSteps: SlotStep[];
    planLlmCallId?: string;
    cycleIteration?: number;
  }): Promise<string> {
    return this.publish({
      ...input,
      mode: 'incremental' as const,
      validatedPrefix: input.validatedPrefix,
      probeSteps: input.probeSteps,
    });
  }

  async publishSmokeReplay(input: PublishProbeInput & {
    replaySteps: SlotStep[];
    planLlmCallId?: string;
    cycleIteration?: number;
  }): Promise<string> {
    return this.publish({
      ...input,
      mode: 'smoke_replay' as const,
      validatedPrefix: [],
      probeSteps: input.replaySteps,
    });
  }

  async publishPrefixSync(input: PublishProbeInput & {
    validatedPrefix: SlotStep[];
    cycleIteration?: number;
  }): Promise<string> {
    return this.publish({
      ...input,
      mode: 'prefix_sync' as const,
      validatedPrefix: input.validatedPrefix,
      probeSteps: [],
    });
  }

  /** @deprecated Use publishIncremental */
  async publish(input: PublishProbeInput & {
    mode?: 'incremental' | 'smoke_replay' | 'prefix_sync';
    validatedPrefix: SlotStep[];
    probeSteps: SlotStep[];
    planLlmCallId?: string;
    cycleIteration?: number;
  }): Promise<string> {
    const mode = input.mode ?? 'incremental';

    const id = stableJobId(input.exploreJobId, JSON.stringify([input.phase, mode,
      input.inventorySnapshotId, input.cycleIteration, input.validatedPrefix, input.probeSteps]));
    const job = await prisma.job.upsert({ where: { id }, update: {},
      create: {
        id,
        sessionId: input.sessionId,
        mrVersionId: input.mrVersionId,
        type: PrismaJobType.probe,
        status: PrismaJobStatus.queued,
        payload: {
          explore_job_id: input.exploreJobId,
          phase: input.phase,
          inventory_snapshot_id: input.inventorySnapshotId,
          mode,
          validated_prefix: input.validatedPrefix,
          probe_steps: input.probeSteps,
          resume_url: input.resumeUrl,
          ...(input.planLlmCallId ? { plan_llm_call_id: input.planLlmCallId } : {}),
          ...(input.cycleIteration !== undefined
            ? { cycle_iteration: input.cycleIteration }
            : {}),
        },
      },
    });

      const message: PlaywrightProbeJobMessage = {
        job_id: job.id,
        session_id: input.sessionId,
        type: 'probe',
        mr_version_id: input.mrVersionId,
        payload: {
          mode,
          explore_job_id: input.exploreJobId,
          phase: input.phase,
          inventory_snapshot_id: input.inventorySnapshotId,
          validated_prefix: input.validatedPrefix,
          probe_steps: input.probeSteps,
          resume_url: input.resumeUrl,
          ...(input.planLlmCallId ? { plan_llm_call_id: input.planLlmCallId } : {}),
          ...(input.cycleIteration !== undefined
            ? { cycle_iteration: input.cycleIteration }
            : {}),
        },
      };

    await getJobRuntime().publish(JOB_PLAYWRIGHT_PROBE, message);

    return job.id;
  }
}
