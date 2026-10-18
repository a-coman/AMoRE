import {
  Injectable,
  type OnModuleInit,
  type OnModuleDestroy,
} from '@nestjs/common';
import { getJobRuntime } from '@metamorph/job-runtime';
@Injectable()
export class JobRuntimeService implements OnModuleInit, OnModuleDestroy {
  onModuleInit(): void {
    getJobRuntime().start();
  }
  async onModuleDestroy(): Promise<void> {
    await getJobRuntime().stop();
  }
}
