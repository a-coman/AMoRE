import { getJobRuntime } from '@metamorph/job-runtime';
import { Injectable } from '@nestjs/common';
import {
  JOB_LLM_EXPLORE_USER_RESUME,
  JOB_PLAYWRIGHT_DISCOVER,
  JOB_PLAYWRIGHT_EXECUTE_PAIR,
  JOB_PLAYWRIGHT_PROBE,
  JOB_LLM_EXPLORE,
  type LlmExploreUserResumeMessage,
  type LlmExploreJobMessage,
  type PlaywrightDiscoverJobMessage,
  type PlaywrightExecutePairJobMessage,
  type PlaywrightProbeJobMessage,
} from '@metamorph/contracts';
import {
  DiscoverJobMessagePayload,
  ExecutePairJobMessagePayload,
  ExploreUserResumeMessagePayload,
  ExploreJobMessagePayload,
  JobMessagePublisherPort,
  ProbeJobMessagePayload,
} from '../../../sessions/application/ports/job-message-publisher.port.js';

@Injectable()
export class RabbitMqJobPublisherAdapter implements JobMessagePublisherPort {

  async publishDiscoverJob(payload: DiscoverJobMessagePayload): Promise<void> {

    const message: PlaywrightDiscoverJobMessage = {
      job_id: payload.jobId,
      session_id: payload.sessionId,
      type: 'discover',
      mr_version_id: null,
      payload: { url: payload.url },
    };

    await getJobRuntime().publish(JOB_PLAYWRIGHT_DISCOVER, message);
  }

  async publishExecutePairJob(
    payload: ExecutePairJobMessagePayload,
  ): Promise<void> {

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

  async publishProbeJob(payload: ProbeJobMessagePayload): Promise<void> {

    const message: PlaywrightProbeJobMessage = {
      job_id: payload.jobId,
      session_id: payload.sessionId,
      type: 'probe',
      mr_version_id: payload.mrVersionId,
      payload: payload.payload as PlaywrightProbeJobMessage['payload'],
    };

    await getJobRuntime().publish(JOB_PLAYWRIGHT_PROBE, message);
  }

  async publishExploreUserResume(
    payload: ExploreUserResumeMessagePayload,
  ): Promise<void> {

    const message: LlmExploreUserResumeMessage = {
      job_id: payload.jobId,
      session_id: payload.sessionId,
      type: 'explore_user_resume',
      explore_job_id: payload.exploreJobId,
    };

    await getJobRuntime().publish(JOB_LLM_EXPLORE_USER_RESUME, message);
  }

  async publishExploreJob(payload: ExploreJobMessagePayload): Promise<void> {

    const message: LlmExploreJobMessage = {
      job_id: payload.jobId,
      session_id: payload.sessionId,
      type: 'explore',
      page_snapshot_id: payload.pageSnapshotId,
      payload: { url: payload.url },
    };

    await getJobRuntime().publish(JOB_LLM_EXPLORE, message);
  }
}
