import assert from 'node:assert/strict';
import { test } from 'node:test';
import { MrVersionEventsService } from './mr-version-events.service.js';
import type { PrismaService } from '../../../shared/infrastructure/prisma/prisma.service.js';
import type { TracePathQuery } from '../../infrastructure/trace-path.query.js';

for (const status of ['draft_pending_hitl', 'approved']) {
  test(`keeps ${status} MR streams open for approval or later replays`, async () => {
    const prisma = {
      mrVersion: {
        findUnique: () =>
          Promise.resolve({
            id: 'mr',
            status,
            explorationCheckpoints: [],
            runs:
              status === 'approved'
                ? [
                    {
                      id: 'run',
                      status: 'completed',
                      verdictStrict: 'pass',
                      attempt: 1,
                      createdAt: new Date(),
                      finishedAt: new Date(),
                    },
                  ]
                : [],
          }),
      },
    } as unknown as PrismaService;
    const service = new MrVersionEventsService(prisma, {} as TracePathQuery);
    const events: string[] = [];
    const subscription = service
      .stream('mr')
      .subscribe((event) => events.push((event.data as { type: string }).type));
    try {
      await new Promise((resolve) => setTimeout(resolve, 20));
      assert(events.includes('status.changed'));
      assert(!events.includes('stream.end'));
      assert.equal(subscription.closed, false);
      if (status === 'approved') assert(events.includes('run.updated'));
    } finally {
      subscription.unsubscribe();
    }
  });
}

test('notifies again when artifact persistence finishes after the verdict', async () => {
  let jobStatus = 'running';
  const prisma = {
    mrVersion: {
      findUnique: () =>
        Promise.resolve({
          id: 'mr',
          status: 'approved',
          explorationCheckpoints: [],
          runs: [
            {
              id: 'run',
              status: 'completed',
              verdictStrict: 'pass',
              attempt: 1,
              createdAt: new Date(),
              finishedAt: new Date(),
              job: { status: jobStatus },
            },
          ],
        }),
    },
  } as unknown as PrismaService;
  const updates: string[] = [];
  const subscription = new MrVersionEventsService(prisma, {} as TracePathQuery)
    .stream('mr')
    .subscribe((event) => {
      const data = event.data as { type: string; run?: { jobStatus?: string } };
      if (data.type === 'run.updated') updates.push(data.run!.jobStatus!);
    });
  try {
    await new Promise((resolve) => setTimeout(resolve, 20));
    jobStatus = 'done';
    await new Promise((resolve) => setTimeout(resolve, 1100));
    assert.deepEqual(updates, ['running', 'done']);
  } finally {
    subscription.unsubscribe();
  }
});
