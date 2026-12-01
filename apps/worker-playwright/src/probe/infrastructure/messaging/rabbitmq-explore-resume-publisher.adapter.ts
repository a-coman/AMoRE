import {
  JOB_LLM_EXPLORE_RESUME,
  RABBITMQ_EXCHANGE_DEFAULT,
  type LlmExploreResumeMessage,
} from '@metamorph/contracts';
import { getJobRuntime } from '@metamorph/job-runtime';
import {
  ExploreResumePublisherPort,
  type PublishedProbeFailureContext,
} from '../../application/ports/explore-resume-publisher.port.js';

export class RabbitMqExploreResumePublisherAdapter extends ExploreResumePublisherPort {

  constructor(
    _url: string,
    _exchange = process.env.RABBITMQ_EXCHANGE ?? RABBITMQ_EXCHANGE_DEFAULT,
  ) {
    super();
  }

  async publishExploreResume(input: {
    exploreJobId: string;
    sessionId: string;
    probeJobId: string;
    snapshotId: string | null;
    probeStatus: 'ok' | 'failed';
    error?: string;
    failureContext?: PublishedProbeFailureContext;
  }): Promise<void> {
      const message: LlmExploreResumeMessage = {
        job_id: input.exploreJobId,
        session_id: input.sessionId,
        type: 'explore_resume',
        explore_job_id: input.exploreJobId,
        payload: {
          probe_job_id: input.probeJobId,
          snapshot_id: input.snapshotId,
          probe_status: input.probeStatus,
          error: input.error,
          ...(input.failureContext
            ? { failure_context: input.failureContext }
            : {}),
        },
      };

    await getJobRuntime().publish(JOB_LLM_EXPLORE_RESUME, message);
  }
}
