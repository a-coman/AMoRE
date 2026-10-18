export enum JobStatus {
  pending_enqueue = 'pending_enqueue',
  queued = 'queued',
  running = 'running',
  waiting = 'waiting',
  done = 'done',
  failed = 'failed',
  enqueue_failed = 'enqueue_failed',
  paused = 'paused',
}
