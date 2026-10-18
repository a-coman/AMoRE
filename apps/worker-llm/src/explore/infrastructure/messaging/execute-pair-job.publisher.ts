import {
  JOB_PLAYWRIGHT_EXECUTE_PAIR,
  RABBITMQ_EXCHANGE_DEFAULT,
  type PlaywrightExecutePairJobMessage,
} from '@metamorph/contracts';
import type { ExecutePairJobMessagePayload } from '@metamorph/mr-promotion';
import { getJobRuntime } from '@metamorph/job-runtime';

export class ExecutePairJobPublisher {

  constructor(
    _rabbitUrl: string,
    _exchange = process.env.RABBITMQ_EXCHANGE ?? RABBITMQ_EXCHANGE_DEFAULT,
  ) {
  }

  async publish(payload: ExecutePairJobMessagePayload): Promise<void> {
      const message: PlaywrightExecutePairJobMessage = {
        job_id: payload.jobId,
        session_id: payload.sessionId,
        type: 'execute_pair',
        mr_version_id: payload.mrVersionId,
        payload: {
          url: payload.url,
          run_id: payload.runId,
        },
      };

    await getJobRuntime().publish(JOB_PLAYWRIGHT_EXECUTE_PAIR, message);
  }
}
