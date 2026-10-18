import { createHash, randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import amqplib, { type ChannelModel, type ConfirmChannel } from 'amqplib';

export function stableJobId(parentId: string, family: string): string {
  const hex = createHash('sha256').update(`${parentId}:${family}`).digest('hex');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-4${hex.slice(13, 16)}-a${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
}

export async function withAdvisoryLock<T>(pool: Pick<pg.Pool, 'connect'>, key: string, work: () => Promise<T>): Promise<T> {
  const client = await pool.connect();
  let lost: Error | undefined;
  const onError = (error: Error) => { lost = error; };
  client.on('error', onError);
  try {
    for (;;) {
      const result = await client.query<{ locked: boolean }>(
        'SELECT pg_try_advisory_lock(hashtextextended($1, 0)) AS locked', [key],
      );
      if (result.rows[0]?.locked) break;
      await delay(250);
      if (lost) throw lost;
    }
    const result = await work();
    if (lost) throw lost;
    return result;
  } finally {
    if (!lost) await client.query('SELECT pg_advisory_unlock(hashtextextended($1, 0))', [key]).catch(() => undefined);
    client.removeListener('error', onError);
    client.release(lost);
  }
}

type OutboxRow = { id: string; routing_key: string; body: Record<string, unknown> };
type RecoverableJob = { id: string; session_id: string; mr_version_id: string | null; type: string;
  status: string; payload: Record<string, unknown>; url: string; run_id: string | null;
  snapshot_id: string | null; error_message: string | null };

/** Durable delivery shared by the API and both workers. Duplicate delivery is expected. */
export class JobRuntime {
  private readonly pool: pg.Pool;
  private readonly lockPool: pg.Pool;
  private polling: Promise<void> | null = null;
  private connection: ChannelModel | null = null;
  private channel: ConfirmChannel | null = null;
  private connecting: Promise<ConfirmChannel> | null = null;
  private timer?: ReturnType<typeof setTimeout>;
  private flushing: Promise<void> | null = null;
  private stopped = false;
  private lastRecovery = 0;
  private readonly returned = new Map<string, Error>();

  constructor(private readonly config: { databaseUrl: string; rabbitUrl: string; exchange: string }) {
    this.pool = new pg.Pool({ connectionString: config.databaseUrl, max: 4 });
    this.lockPool = new pg.Pool({ connectionString: config.databaseUrl, max: 16 });
    this.lockPool.on('error', (error) => console.error('Job lock connection error:', error.message));
    this.pool.on('error', (error) => console.error('Job runtime database error:', error.message));
  }

  exclusive<T>(jobId: string, work: () => Promise<T>): Promise<T> {
    return withAdvisoryLock(this.lockPool, `job:${jobId}`, async () => {
      try {
        // A held lock proves no other worker owns this abandoned running attempt.
        await this.pool.query(`UPDATE jobs SET attempt=attempt+1,updated_at=NOW() WHERE id=$1 AND status='running'`, [jobId]);
        await this.pool.query(`UPDATE jobs SET status='failed',finished_at=NOW(),updated_at=NOW(),error_message='Worker recovery attempts exhausted'
          WHERE id=$1 AND status='running' AND attempt>max_attempts`, [jobId]);
        await this.pool.query(`UPDATE runs SET status='failed',finished_at=NOW(),input_bundle='{"error":"Worker recovery attempts exhausted"}'::jsonb
          WHERE job_id=$1 AND status IN ('pending','running') AND EXISTS (SELECT 1 FROM jobs WHERE id=$1 AND status='failed')`, [jobId]);
        await this.pool.query(`UPDATE mr_versions SET status='exploration_failed',exploration_failure_reason='Worker recovery attempts exhausted',updated_at=NOW()
          WHERE id=(SELECT mr_version_id FROM jobs WHERE id=$1 AND type='explore' AND status='failed') AND status='exploring'`, [jobId]);
        return await work();
      }
      finally {
        const client = await this.pool.connect();
        try {
          await client.query('BEGIN');
          const session = await client.query<{ session_id: string }>(
            'SELECT s.id AS session_id FROM sessions s JOIN jobs j ON j.session_id=s.id WHERE j.id=$1 FOR UPDATE OF s', [jobId]);
          if (session.rows[0]) {
            const id = session.rows[0].session_id;
            await client.query(`UPDATE jobs SET status='paused',finished_at=NOW(),updated_at=NOW() WHERE session_id=$1
              AND status IN ('pending_enqueue','queued','waiting') AND EXISTS (SELECT 1 FROM sessions WHERE id=$1 AND control_status='pausing')`, [id]);
            await client.query(`UPDATE sessions SET control_status='paused',control_status_changed_at=NOW(),updated_at=NOW() WHERE id=$1
              AND control_status='pausing' AND NOT EXISTS (SELECT 1 FROM jobs WHERE session_id=$1 AND status='running')`, [id]);
          }
          await client.query('COMMIT');
        } catch (error) { await client.query('ROLLBACK').catch(() => undefined); console.error('Pause reconciliation deferred:', error); }
        finally { client.release(); }
      }
    });
  }

  async publish(routingKey: string, body: Record<string, unknown>, key?: string): Promise<void> {
    let dedupeKey = key;
    const probeId = (body.payload as Record<string, unknown> | undefined)?.probe_job_id;
    const generation = await this.pool.query<{ generation: string }>(
        `SELECT COALESCE(control_status_changed_at::text, 'initial') AS generation FROM sessions WHERE id=$1`,
        [body.session_id],
    );
    const generationKey = body.recover_promotion ? 'promotion' : probeId ? 'result' : generation.rows[0]?.generation ?? 'initial';
    if (!dedupeKey) {
      dedupeKey = `${routingKey}:${String(probeId ?? body.job_id)}:${generationKey}`;
    }
    await this.pool.query(
      `INSERT INTO job_message_outbox (id,deduplication_key,routing_key,body,source_job_id,generation)
       VALUES ($1,$2,$3,$4::jsonb,$5,$6) ON CONFLICT (deduplication_key) DO NOTHING`,
      [randomUUID(), dedupeKey, routingKey, JSON.stringify(body), probeId ?? body.job_id, generationKey],
    );
    // A broker outage must not turn a completed probe into an execution failure.
    await this.flush().catch((error: unknown) => console.error('Outbox delivery deferred:', error));
  }

  start(): void {
    if (this.timer || this.polling) return;
    this.stopped = false;
    const tick = async () => {
      try {
        if (Date.now() - this.lastRecovery > 30_000) {
          await this.recover(); this.lastRecovery = Date.now();
        }
        await this.flush();
      } catch (error) { console.error('Job outbox retry failed:', error); }
      if (!this.stopped) { this.timer = setTimeout(() => { this.timer = undefined; this.polling = tick().finally(() => { this.polling = null; }); }, 2000); this.timer.unref(); }
    };
    this.polling = tick().finally(() => { this.polling = null; });
  }

  async stop(): Promise<void> {
    this.stopped = true;
    clearTimeout(this.timer);
    await this.polling?.catch(() => undefined);
    await this.flushing?.catch(() => undefined);
    await this.channel?.close().catch(() => undefined);
    await this.connection?.close().catch(() => undefined);
    await Promise.all([this.pool.end(), this.lockPool.end()]);
  }

  /** Repair the narrow gap between an older job insert and creation of its outbox entry. */
  private async recover(): Promise<void> {
    const result = await this.pool.query<RecoverableJob>(
      `SELECT j.id,j.session_id,j.mr_version_id,j.type,j.status,j.payload,j.error_message,s.url,
        (SELECT id FROM runs WHERE job_id=j.id ORDER BY created_at DESC LIMIT 1) AS run_id,
        (SELECT id FROM page_snapshots WHERE job_id=j.id ORDER BY created_at DESC LIMIT 1) AS snapshot_id
       FROM jobs j JOIN sessions s ON s.id=j.session_id
       WHERE s.control_status='active' AND j.updated_at < NOW()-INTERVAL '30 seconds'
        AND (j.status IN ('queued','pending_enqueue','enqueue_failed') OR (j.type='probe' AND j.status IN ('done','failed'))
          OR (j.type='explore' AND j.status IN ('done','failed') AND s.mode='auto'
            AND EXISTS (SELECT 1 FROM mr_versions m WHERE m.id=j.mr_version_id AND m.status IN ('draft_pending_hitl','approved'))
            AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.mr_version_id=j.mr_version_id)))
        AND NOT EXISTS (SELECT 1 FROM job_message_outbox o WHERE o.source_job_id=j.id AND o.generation=
          CASE WHEN j.type='explore' AND j.status IN ('done','failed') THEN 'promotion' WHEN j.type='probe' AND j.status IN ('done','failed') THEN 'result' ELSE COALESCE(s.control_status_changed_at::text,'initial') END)
       ORDER BY j.created_at LIMIT 200`,
    );
    for (const job of result.rows) {
      let type = job.type;
      let body: Record<string, unknown> = {
        job_id: job.id, session_id: job.session_id, type, mr_version_id: job.mr_version_id,
      };
      let routing = `job.${type === 'explore' ? 'llm' : 'playwright'}.${type}`;
      if (type === 'probe' && (job.status === 'done' || job.status === 'failed')) {
        type = 'explore_resume'; routing = 'job.llm.explore_resume';
        body = { job_id: job.payload.explore_job_id, session_id: job.session_id, type,
          explore_job_id: job.payload.explore_job_id, payload: {
            probe_job_id: job.id, snapshot_id: job.snapshot_id,
            probe_status: job.status === 'done' ? 'ok' : 'failed', error: job.error_message ?? undefined,
          } };
      } else if (type === 'explore') {
        if (job.status === 'done' || job.status === 'failed') body.recover_promotion = true;
        body.page_snapshot_id = job.payload.page_snapshot_id;
        body.payload = { url: job.url, transform_family: job.payload.transform_family };
      } else if (type === 'probe') body.payload = job.payload;
      else if (type === 'execute_pair') body.payload = { url: job.url, run_id: job.run_id };
      else if (type === 'discover') body.payload = { url: job.url };
      else continue;
      if (job.status === 'pending_enqueue' || job.status === 'enqueue_failed') await this.pool.query(`UPDATE jobs SET status='queued', updated_at=NOW() WHERE id=$1 AND status IN ('pending_enqueue','enqueue_failed')`, [job.id]);
      await this.publish(routing, body);
    }
  }

  flush(): Promise<void> {
    if (this.flushing) return this.flushing;
    this.flushing = this.deliver().finally(() => { this.flushing = null; });
    return this.flushing;
  }

  private async deliver(): Promise<void> {
    const token = randomUUID();
    const picked = await this.pool.query<OutboxRow>(
      `WITH pending AS (
         SELECT id FROM job_message_outbox WHERE published_at IS NULL AND next_attempt_at <= NOW()
          AND (claim_expires_at IS NULL OR claim_expires_at < NOW())
         ORDER BY created_at FOR UPDATE SKIP LOCKED LIMIT 20
       ) UPDATE job_message_outbox o SET claim_token=$1,claim_expires_at=NOW()+INTERVAL '60 seconds'
         FROM pending WHERE o.id=pending.id RETURNING o.id,o.routing_key,o.body`, [token],
    );
    for (const row of picked.rows) {
      try {
        await this.pool.query(`UPDATE jobs SET status='queued',updated_at=NOW() WHERE id=$1 AND status IN ('pending_enqueue','enqueue_failed')`, [row.body.job_id]);
        const channel = await this.getChannel();
        await new Promise<void>((resolve, reject) => {
          const deadline = setTimeout(() => reject(new Error('RabbitMQ confirmation timed out')), 10_000);
          // false means backpressure: the message was still accepted into the channel buffer.
          channel.publish(this.config.exchange, row.routing_key, Buffer.from(JSON.stringify(row.body)),
            { persistent: true, mandatory: true, contentType: 'application/json', messageId: row.id },
            (error: unknown) => {
              clearTimeout(deadline);
              const returned = this.returned.get(row.id); this.returned.delete(row.id);
              if (error || returned) reject(error ?? returned); else resolve();
            });
        });
        await this.pool.query(`UPDATE job_message_outbox SET published_at=NOW(),claim_token=NULL,claim_expires_at=NULL,last_error=NULL WHERE id=$1 AND claim_token=$2`, [row.id, token]);
      } catch (error) {
        await this.pool.query(`UPDATE job_message_outbox SET attempts=attempts+1,last_error=$3,claim_token=NULL,claim_expires_at=NULL,
          next_attempt_at=NOW()+INTERVAL '5 seconds' WHERE id=$1 AND claim_token=$2`, [row.id, token, String(error)]);
      }
    }
  }

  private async getChannel(): Promise<ConfirmChannel> {
    if (this.channel) return this.channel;
    if (this.connecting) return this.connecting;
    this.connecting = (async () => {
      const connection = await amqplib.connect(this.config.rabbitUrl, { timeout: 10_000 });
      connection.on('error', (error: Error) => console.error('Outbox broker error:', error.message));
      connection.on('close', () => { if (this.connection === connection) { this.connection = null; this.channel = null; } });
      const channel = await connection.createConfirmChannel();
      channel.on('error', (error: Error) => console.error('Outbox channel error:', error.message));
      channel.on('close', () => { if (this.channel === channel) this.channel = null; });
      channel.on('return', (message) => { this.returned.set(message.properties.messageId, new Error('RabbitMQ message has no route')); });
      this.connection = connection; this.channel = channel;
      return channel;
    })().finally(() => { this.connecting = null; });
    return this.connecting;
  }
}

let runtime: JobRuntime | undefined;
export function getJobRuntime(): JobRuntime {
  if (runtime) return runtime;
  const { DATABASE_URL, RABBITMQ_URL } = process.env;
  if (!DATABASE_URL || !RABBITMQ_URL) throw new Error('DATABASE_URL and RABBITMQ_URL are required');
  runtime = new JobRuntime({ databaseUrl: DATABASE_URL, rabbitUrl: RABBITMQ_URL,
    exchange: process.env.RABBITMQ_EXCHANGE ?? 'metamorph.topic' });
  return runtime;
}

export { ReliableConsumer } from './reliable-consumer.js';
