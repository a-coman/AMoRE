import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import amqplib from 'amqplib';
import { JobRuntime } from '../src/index.ts';

// Run only against an isolated, disposable database and broker.
if (process.env.ALLOW_RUNTIME_INTEGRATION !== 'true') throw new Error('Set ALLOW_RUNTIME_INTEGRATION=true for disposable services');
const databaseUrl = process.env.DATABASE_URL;
const rabbitUrl = process.env.RABBITMQ_URL;
const exchange = `audit-${randomUUID()}`;
const pool = new pg.Pool({ connectionString: databaseUrl });
const connection = await amqplib.connect(rabbitUrl);
const channel = await connection.createChannel();
const { queue } = await channel.assertQueue('', { exclusive: true });
await channel.assertExchange(exchange, 'topic', { durable: true });
await channel.bindQueue(queue, exchange, 'job.playwright.discover');
const runtime = new JobRuntime({ databaseUrl, rabbitUrl, exchange });
const offline = new JobRuntime({ databaseUrl, rabbitUrl: 'amqp://127.0.0.1:1', exchange });
const sessionId = randomUUID(), jobId = randomUUID();
try {
  await pool.query(`INSERT INTO sessions (id,url,updated_at) VALUES ($1,'https://example.com',NOW())`, [sessionId]);
  await pool.query(`INSERT INTO jobs (id,session_id,type,status,updated_at) VALUES ($1,$2,'discover','queued',NOW())`, [jobId,sessionId]);
  const message = { job_id: jobId, session_id: sessionId, type: 'discover', mr_version_id: null, payload: { url: 'https://example.com' } };
  await runtime.publish('job.playwright.discover', message);
  let delivered = await channel.get(queue);
  assert(delivered); assert.equal(JSON.parse(delivered.content).job_id, jobId); channel.ack(delivered);
  await runtime.publish('job.playwright.discover', message);
  assert.equal(await channel.get(queue), false);
  console.log('Confirmed delivery and deduplication passed');
  const orphanId = randomUUID();
  await pool.query(`INSERT INTO jobs (id,session_id,type,status,updated_at) VALUES ($1,$2,'discover','queued',NOW()-INTERVAL '1 minute')`, [orphanId,sessionId]);
  await runtime.recover();
  delivered = await channel.get(queue);
  assert(delivered); assert.equal(JSON.parse(delivered.content).job_id, orphanId); channel.ack(delivered);
  console.log('Orphaned job recovery passed');

  let releaseFirst; let secondStarted = false;
  const gate = new Promise(resolve => { releaseFirst = resolve; });
  const first = runtime.exclusive(jobId, () => gate);
  await new Promise(resolve => setTimeout(resolve,100));
  const second = runtime.exclusive(jobId, async () => { secondStarted = true; });
  await new Promise(resolve => setTimeout(resolve,100));
  assert.equal(secondStarted, false); releaseFirst(); await Promise.all([first,second]);
  assert.equal(secondStarted, true);
  console.log('PostgreSQL job exclusion passed');

  const deferredId = randomUUID();
  const deferred = { ...message, job_id: deferredId };
  await offline.publish('job.playwright.discover', deferred);
  let row = (await pool.query('SELECT * FROM job_message_outbox WHERE source_job_id=$1', [deferredId])).rows[0];
  assert.equal(row.published_at,null); assert.equal(row.attempts,1);
  await pool.query('UPDATE job_message_outbox SET next_attempt_at=NOW() WHERE source_job_id=$1',[deferredId]);
  await runtime.flush(); delivered=await channel.get(queue); assert(delivered);channel.ack(delivered);
  row=(await pool.query('SELECT * FROM job_message_outbox WHERE source_job_id=$1',[deferredId])).rows[0];assert(row.published_at);
  console.log('Broker outage and durable retry passed');

  const unroutedId=randomUUID();
  await runtime.publish('unrouted', {...message,job_id:unroutedId});
  row=(await pool.query('SELECT * FROM job_message_outbox WHERE source_job_id=$1',[unroutedId])).rows[0];
  assert.equal(row.published_at,null);assert.match(row.last_error,/no route/);
  console.log('Unroutable message rejection passed');

  await pool.query(`UPDATE sessions SET control_status='pausing' WHERE id=$1`,[sessionId]);
  await runtime.exclusive(jobId,async()=>{});
  assert.equal((await pool.query('SELECT control_status FROM sessions WHERE id=$1',[sessionId])).rows[0].control_status,'paused');
  assert.equal((await pool.query('SELECT status FROM jobs WHERE id=$1',[jobId])).rows[0].status,'paused');
  console.log('Pause barrier reconciliation passed');
} finally {
  await Promise.all([runtime.stop(),offline.stop()]);
  await pool.query('DELETE FROM job_message_outbox WHERE body->>\'session_id\'=$1',[sessionId]);
  await pool.query('DELETE FROM sessions WHERE id=$1',[sessionId]);
  await pool.end(); await channel.deleteExchange(exchange);await connection.close();
}
