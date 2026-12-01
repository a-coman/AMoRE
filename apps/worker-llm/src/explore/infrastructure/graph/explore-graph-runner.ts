import { Command } from '@langchain/langgraph';
import type { TransformFamily } from '@metamorph/core';
import { PostgresSaver } from '@langchain/langgraph-checkpoint-postgres';
import pg from 'pg';
import { DEFAULT_EXPLORE_STATE, type ProbeResumeValue } from '../graph/explore-state.js';
import { EMPTY_BATCH_LOG } from '../graph/batch-log.js';
import { buildExploreGraph, type ExploreGraphDeps } from '../graph/explore-graph.js';
import {
  interpretExploreGraphOutcome,
  type GraphStateSnapshot,
} from './explore-graph-outcome.js';

export class ExploreGraphRunner {
  private compiled: ReturnType<ReturnType<typeof buildExploreGraph>['compile']> | null = null;
  private pool: pg.Pool | null = null;
  private checkpointer: PostgresSaver | null = null;
  private setupPromise: Promise<void> | null = null;

  constructor(private readonly deps: ExploreGraphDeps) {}

  async setup(): Promise<void> {
    const databaseUrl = process.env.DATABASE_URL;
    if (!databaseUrl) {
      throw new Error('DATABASE_URL is required for LangGraph checkpointer');
    }

    this.pool = new pg.Pool({ connectionString: databaseUrl });
    this.checkpointer = new PostgresSaver(this.pool);
    await this.checkpointer.setup();

    const graph = buildExploreGraph(this.deps);
    this.compiled = graph.compile({ checkpointer: this.checkpointer });
  }

  // `start`/`resume` can be called concurrently when RabbitMQ prefetch > 1.
  // Share the first setup promise so we do not create multiple pg.Pools or
  // overwrite the compiled graph during cold start.
  private async ensureCompiled() {
    if (this.compiled) {
      return this.compiled;
    }

    if (!this.setupPromise) {
      this.setupPromise = (async () => {
        await this.setup();
        if (!this.compiled) {
          throw new Error('Explore graph setup completed without compiled graph');
        }
      })().catch((error) => {
        this.setupPromise = null;
        throw error;
      });
    }

    await this.setupPromise;
    return this.compiled!;
  }

  async close(): Promise<void> { await this.pool?.end(); }

  async recover(input: Parameters<ExploreGraphRunner['start']>[0]) {
    const graph = await this.ensureCompiled();
    const state = await graph.getState(this.threadConfig(input.exploreJobId));
    if (!state.values?.initialSnapshotId) return this.start(input);
    return this.resumeFromUserPause(input.exploreJobId);
  }

  private threadConfig(exploreJobId: string) {
    return { configurable: { thread_id: exploreJobId } };
  }

  async start(input: {
    exploreJobId: string;
    sessionId: string;
    sessionUrl: string;
    pageSnapshotId: string;
    transformFamily: TransformFamily;
  }): Promise<{ status: 'completed' | 'interrupted' | 'failed' | 'paused'; mrVersionId?: string; reason?: string }> {
    const graph = await this.ensureCompiled();
    const config = this.threadConfig(input.exploreJobId);

    const initialState = {
      ...DEFAULT_EXPLORE_STATE,
      sessionId: input.sessionId,
      sessionUrl: input.sessionUrl,
      exploreJobId: input.exploreJobId,
      transformFamily: input.transformFamily,
      mrVersionId: '',
      initialSnapshotId: input.pageSnapshotId,
      currentSnapshotId: input.pageSnapshotId,
      checkpointSequence: 0,
      batchLog: EMPTY_BATCH_LOG,
      lastExecutedSteps: [],
      smokeGatePassed: false,
      awaitingSmokeReplay: false,
      smokeRecoveryAttempts: 0,
      maxSmokeRecoveryAttempts: 2,
      anchorRecoveryAttempts: 0,
      maxAnchorRecoveryAttempts: 2,
    };

    const result = (await graph.invoke(initialState, config)) as Record<string, unknown>;
    return this.interpretResult(result, config);
  }

  async resume(
    exploreJobId: string,
    resumeValue: ProbeResumeValue,
  ): Promise<{ status: 'completed' | 'interrupted' | 'failed' | 'paused'; mrVersionId?: string; reason?: string }> {
    const graph = await this.ensureCompiled();
    const config = this.threadConfig(exploreJobId);

    const state = await graph.getState(config);
    const pendingId = state.values?.pendingPrefixSyncJobId ?? state.values?.pendingProbeJobId;
    if (pendingId !== resumeValue.probe_job_id) return this.interpretResult(state.values ?? {}, config);
    const result = (await graph.invoke(
      new Command({ resume: resumeValue }),
      config,
    )) as Record<string, unknown>;

    return this.interpretResult(result, config);
  }

  async resumeFromUserPause(
    exploreJobId: string,
  ): Promise<{ status: 'completed' | 'interrupted' | 'failed' | 'paused'; mrVersionId?: string; reason?: string }> {
    const graph = await this.ensureCompiled();
    const config = this.threadConfig(exploreJobId);

    const state = await graph.getState(config);
    const interruptions = state.tasks.flatMap((task) => task.interrupts ?? []);
    const userPause = interruptions.some((item) => (item.value as { reason?: string })?.reason === 'user_pause');
    const pendingId = state.values?.pendingPrefixSyncJobId ?? state.values?.pendingProbeJobId;
    if (!userPause && pendingId && interruptions.length > 0) {
      const result = await this.deps.explorationRepo.loadProbeResult(pendingId);
      if (result) return this.resume(exploreJobId, result);
      return this.interpretResult(state.values ?? {}, config);
    }
    const result = (await graph.invoke(userPause ? new Command({ resume: true }) : null, config)) as Record<string, unknown>;
    const outcome = await this.interpretResult(result, config, exploreJobId);
    // A recovered dispatch may have completed its probe before the graph checkpoint was saved.
    if (outcome.status === 'interrupted') {
      const next = await graph.getState(config);
      const nextId = next.values?.pendingPrefixSyncJobId ?? next.values?.pendingProbeJobId;
      if (nextId) {
        const saved = await this.deps.explorationRepo.loadProbeResult(nextId);
        if (saved) return this.resume(exploreJobId, saved);
      }
    }
    return outcome;
  }

  private async interpretResult(
    result: Record<string, unknown>,
    config: { configurable: { thread_id: string } },
    _exploreJobId?: string,
  ): Promise<{
    status: 'completed' | 'interrupted' | 'failed' | 'paused';
    mrVersionId?: string;
    reason?: string;
  }> {
    const graph = await this.ensureCompiled();
    const snapshot = (await graph.getState(config)) as GraphStateSnapshot;
    return interpretExploreGraphOutcome(result, snapshot);
  }
}
