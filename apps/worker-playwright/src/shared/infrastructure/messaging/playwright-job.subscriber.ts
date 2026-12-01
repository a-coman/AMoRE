import type { Channel, ConsumeMessage } from 'amqplib';
import { ReliableConsumer } from '@metamorph/job-runtime';
import { setTimeout as delay } from 'node:timers/promises';
import {
  QUEUE_PLAYWRIGHT,
  playwrightJobMessageSchema,
  resolvePlaywrightConcurrency,
} from '@metamorph/contracts';
import type { DiscoverJobService } from '../../../discovery/application/services/discover-job.service.js';
import {
  JobNotFoundError,
  JobNotRunnableError,
  JobPausedError,
} from '../../../discovery/domain/errors/discovery.errors.js';
import type { ExecutePairJobService } from '../../../execute-pair/application/services/execute-pair-job.service.js';
import {
  ExecutePairJobNotFoundError,
  ExecutePairJobNotRunnableError,
} from '../../../execute-pair/domain/errors/execute-pair.errors.js';
import type { ProbeJobService } from '../../../probe/application/services/probe-job.service.js';
import {
  ProbeJobNotFoundError,
  ProbeJobNotRunnableError,
  ProbeJobPausedError,
} from '../../../probe/domain/errors/probe.errors.js';
import {
  ExecutePairJobPausedError,
} from '../../../execute-pair/domain/errors/execute-pair.errors.js';

export type PlaywrightJobSubscriberConfig = {
  url: string;
};

export class PlaywrightJobSubscriber {
  private readonly consumer: ReliableConsumer;

  constructor(
    private readonly discoverJobService: DiscoverJobService,
    private readonly executePairJobService: ExecutePairJobService,
    private readonly probeJobService: ProbeJobService,
    config: PlaywrightJobSubscriberConfig,
  ) {
    this.consumer = new ReliableConsumer({ url: config.url, queue: QUEUE_PLAYWRIGHT, concurrency: resolvePlaywrightConcurrency(process.env) },
      (message, channel) => this.handleMessage(message, channel));
  }

  async start(): Promise<void> { await this.consumer.start(); }
  async stop(): Promise<void> { await this.consumer.stop();  }

  private async handleMessage(message: ConsumeMessage | null, channel: Channel): Promise<void> {
    if (!message) {
      return;
    }

    let raw: unknown;
    try { raw = JSON.parse(message.content.toString()); }
    catch { channel.nack(message, false, false); return; }
    try {
      const parsed = playwrightJobMessageSchema.safeParse(raw);

      if (!parsed.success) {
        console.error('Invalid playwright job message — sending to DLQ');
        channel.nack(message, false, false);
        return;
      }

      const result =
        parsed.data.type === 'discover'
          ? await this.discoverJobService.run(parsed.data.job_id)
          : parsed.data.type === 'execute_pair'
            ? await this.executePairJobService.run(parsed.data.job_id)
            : await this.probeJobService.run(parsed.data.job_id);

      if (result.isRight()) {
        channel.ack(message);
        return;
      }

      const error = result.value;
      if (
        error instanceof JobNotRunnableError ||
        error instanceof ExecutePairJobNotRunnableError ||
        error instanceof ProbeJobNotRunnableError ||
        error instanceof JobPausedError ||
        error instanceof ProbeJobPausedError ||
        error instanceof ExecutePairJobPausedError
      ) {
        console.warn(error.errorMessage);
        channel.ack(message);
        return;
      }

      if (
        error instanceof JobNotFoundError ||
        error instanceof ExecutePairJobNotFoundError ||
        error instanceof ProbeJobNotFoundError
      ) {
        console.warn(error.errorMessage);
        channel.nack(message, false, false);
        return;
      }

      console.error(error.errorMessage);
      channel.ack(message);
    } catch (error) {
      const messageText =
        error instanceof Error ? error.message : 'Unknown consumer error';
      console.error(`Transient playwright consumer error: ${messageText}`);
      await delay(1000);
      channel.nack(message, false, true);
    }
  }
}
