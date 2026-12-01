import type { Channel, ConsumeMessage } from 'amqplib';
import { ReliableConsumer } from '@metamorph/job-runtime';
import { setTimeout as delay } from 'node:timers/promises';
import {
  QUEUE_LLM,
  llmJobMessageSchema,
  resolveLlmConcurrency,
} from '@metamorph/contracts';
import { ExploreJobService } from '../../application/services/explore-job.service.js';
import {
  JobNotFoundError,
  JobNotRunnableError,
  JobPausedError,
} from '../../domain/errors/explore.errors.js';

export type LlmExploreSubscriberConfig = {
  url: string;
};

export class LlmExploreSubscriber {
  private readonly consumer: ReliableConsumer;

  constructor(
    private readonly exploreJobService: ExploreJobService,
    config: LlmExploreSubscriberConfig,
  ) {
    this.consumer = new ReliableConsumer({ url: config.url, queue: QUEUE_LLM, concurrency: resolveLlmConcurrency(process.env) },
      (message, channel) => this.handleMessage(message, channel));
  }

  async start(): Promise<void> { await this.consumer.start(); }
  async stop(): Promise<void> { await this.consumer.stop(); await this.exploreJobService.close(); }

  private async handleMessage(message: ConsumeMessage | null, channel: Channel): Promise<void> {
    if (!message) {
      return;
    }

    let raw: unknown;
    try { raw = JSON.parse(message.content.toString()); }
    catch { channel.nack(message, false, false); return; }
    try {
      const parsed = llmJobMessageSchema.safeParse(raw);

      if (!parsed.success) {
        console.error('Invalid LLM job message — sending to DLQ');
        channel.nack(message, false, false);
        return;
      }

      const result =
        parsed.data.type === 'explore'
          ? await this.exploreJobService.run(parsed.data.job_id)
          : parsed.data.type === 'explore_user_resume'
            ? await this.exploreJobService.resumeFromUserPause(
                parsed.data.explore_job_id,
              )
            : await this.exploreJobService.resume(parsed.data.explore_job_id, {
              probe_job_id: parsed.data.payload.probe_job_id,
              snapshot_id: parsed.data.payload.snapshot_id,
              probe_status: parsed.data.payload.probe_status,
              error: parsed.data.payload.error,
              failureContext: parsed.data.payload.failure_context
                ? {
                    failedStep: parsed.data.payload.failure_context.failed_step,
                    failedStepIndex:
                      parsed.data.payload.failure_context.failed_step_index,
                    failedBatchIndex:
                      parsed.data.payload.failure_context.failed_batch_index,
                    failedBatchSize:
                      parsed.data.payload.failure_context.failed_batch_size,
                    urlBeforeFailure:
                      parsed.data.payload.failure_context.url_before_failure,
                    screenshotBeforeSnapshotId:
                      parsed.data.payload.failure_context
                        .screenshot_before_snapshot_id,
                  }
                : undefined,
            });

      if (result.isRight()) {
        channel.ack(message);
        return;
      }

      const error = result.value;
      if (error instanceof JobNotRunnableError || error instanceof JobPausedError) {
        console.warn(error.errorMessage);
        channel.ack(message);
        return;
      }

      if (error instanceof JobNotFoundError) {
        console.warn(error.errorMessage);
        channel.nack(message, false, false);
        return;
      }

      console.error(error.errorMessage);
      channel.ack(message);
    } catch (error) {
      const messageText =
        error instanceof Error ? error.message : 'Unknown consumer error';
      console.error(`Transient explore consumer error: ${messageText}`);
      await delay(1000);
      channel.nack(message, false, true);
    }
  }
}
