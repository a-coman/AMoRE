import {
  JOB_LLM_EXPLORE,
  RABBITMQ_EXCHANGE_DEFAULT,
  type LlmExploreJobMessage,
} from '@metamorph/contracts';
import { getJobRuntime } from '@metamorph/job-runtime';
import { LlmJobPublisherPort } from '../../application/ports/llm-job-publisher.port.js';

export class RabbitMqLlmPublisherAdapter extends LlmJobPublisherPort {

  constructor(
    _url: string,
    _exchange = process.env.RABBITMQ_EXCHANGE ?? RABBITMQ_EXCHANGE_DEFAULT,
  ) {
    super();
  }

  async publishExploreJob(input: {
    jobId: string;
    sessionId: string;
    pageSnapshotId: string;
    url: string;
    transformFamily: string;
  }): Promise<void> {
      const message: LlmExploreJobMessage = {
        job_id: input.jobId,
        session_id: input.sessionId,
        type: 'explore',
        page_snapshot_id: input.pageSnapshotId,
        payload: { url: input.url },
      };

    await getJobRuntime().publish(JOB_LLM_EXPLORE, message);
  }
}
