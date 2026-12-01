import assert from 'node:assert/strict';
import { it } from 'node:test';
import { PauseSessionService } from './pause-session.service.js';
import { ResumeSessionService } from './resume-session.service.js';
import type { PrismaService } from '../../../shared/infrastructure/prisma/prisma.service.js';
import type { JobMessagePublisherPort } from '../ports/job-message-publisher.port.js';

it('pauses idle jobs together and resumes every family before publishing', async () => {
  const jobs = [
    {
      id: 'explore',
      type: 'explore',
      status: 'waiting',
      startedAt: new Date(),
      payload: {},
      mrVersionId: 'mr',
      runs: [],
    },
    {
      id: 'discover',
      type: 'discover',
      status: 'queued',
      startedAt: null,
      payload: {},
      mrVersionId: null,
      runs: [],
    },
  ];
  let controlStatus = 'active';
  type Filter = { status?: string | { in: string[] }; id?: { in: string[] } };
  const matches = (job: (typeof jobs)[number], where: Filter) =>
    (!where.status ||
      (typeof where.status === 'string'
        ? job.status === where.status
        : where.status.in.includes(job.status))) &&
    (!where.id || where.id.in.includes(job.id));
  const db = {
    $queryRaw: async () => [],
    session: {
      findUnique: async () => ({
        id: 's',
        url: 'https://example.com',
        controlStatus,
        jobs: jobs.filter((j) => j.status === 'paused'),
      }),
      update: async ({ data }: { data: { controlStatus: string } }) => {
        controlStatus = data.controlStatus;
      },
    },
    job: {
      count: async ({ where }: { where: Filter }) =>
        jobs.filter((j) => matches(j, where)).length,
      updateMany: async ({
        where,
        data,
      }: {
        where: Filter;
        data: { status: string };
      }) => {
        const selected = jobs.filter((j) => matches(j, where));
        for (const job of selected) job.status = data.status;
        return { count: selected.length };
      },
      update: async ({
        where,
        data,
      }: {
        where: { id: string };
        data: { status: string };
      }) => {
        jobs.find((j) => j.id === where.id)!.status = data.status;
      },
    },
    $transaction: async <T>(fn: (tx: unknown) => Promise<T>) => fn(db),
  };
  const prisma = db as unknown as PrismaService;
  const paused = await new PauseSessionService(prisma).pause('s');
  assert(paused.isRight());
  assert.equal(controlStatus, 'paused');
  assert.deepEqual(
    jobs.map((j) => j.status),
    ['paused', 'paused'],
  );
  const sent: string[] = [];
  const publish = async (payload: { jobId: string }) => {
    assert.equal(controlStatus, 'active');
    assert(!jobs.some((j) => j.status === 'paused'));
    sent.push(payload.jobId);
  };
  const publisher = {
    publishDiscoverJob: publish,
    publishExploreUserResume: publish,
  } as unknown as JobMessagePublisherPort;
  const resumed = await new ResumeSessionService(prisma, publisher).resume('s');
  assert(resumed.isRight());
  assert.deepEqual(sent.sort(), ['discover', 'explore']);
  assert.deepEqual(
    jobs.map((j) => j.status),
    ['waiting', 'queued'],
  );
});
