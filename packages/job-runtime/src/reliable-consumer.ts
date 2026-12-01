import amqplib, { type Channel, type ChannelModel, type ConsumeMessage } from 'amqplib';

/** Reconnects transport and drains active deliveries before closing their channel. */
export class ReliableConsumer {
  private connection: ChannelModel | null = null;
  private channel: Channel | null = null;
  private tag: string | null = null;
  private readonly active = new Set<Promise<void>>();
  private stopped = false;
  private reconnect?: ReturnType<typeof setTimeout>;
  private connecting: Promise<void> | null = null;

  constructor(private readonly config: { url: string; queue: string; concurrency: number },
    private readonly handle: (message: ConsumeMessage, channel: Channel) => Promise<void>) {}

  start(): Promise<void> {
    this.stopped = false;
    if (this.connecting) return this.connecting;
    this.connecting = this.connect().catch((error: unknown) => { console.error('Consumer connection deferred:', error); this.scheduleReconnect(); }).finally(() => { this.connecting = null; });
    return this.connecting;
  }

  private async connect(): Promise<void> {
    const connection = await amqplib.connect(this.config.url, { timeout: 10_000 });
    connection.on('error', (error: Error) => console.error('Consumer connection error:', error.message));
    connection.on('close', () => {
      if (this.connection !== connection) return;
      this.connection = null; this.channel = null; this.tag = null;
      this.scheduleReconnect();
    });
    this.connection = connection;
    const channel = await connection.createChannel();
    channel.on('error', (error: Error) => console.error('Consumer channel error:', error.message));
    channel.on('close', () => {
      if (this.channel === channel) { this.channel = null; this.tag = null; this.scheduleReconnect(); }
    });
    this.channel = channel;
    await channel.prefetch(this.config.concurrency);
    const { consumerTag } = await channel.consume(this.config.queue, (message) => {
      if (!message) { this.scheduleReconnect(); return; }
      const task = this.handle(message, channel).catch((error: unknown) => {
        console.error('Delivery interrupted:', error);
        try { channel.nack(message, false, true); } catch { /* Closed channels redeliver automatically. */ }
      }).finally(() => { this.active.delete(task); });
      this.active.add(task);
    });
    this.tag = consumerTag;
    clearTimeout(this.reconnect); this.reconnect = undefined;
  }

  private scheduleReconnect(): void {
    if (this.stopped || this.reconnect) return;
    this.reconnect = setTimeout(() => {
      this.reconnect = undefined;
      void (async () => {
        const previous = this.connection;
        this.connection = null; this.channel = null; this.tag = null;
        await previous?.close().catch(() => undefined);
        if (!this.stopped) await this.start();
      })().catch((error: unknown) => { console.error('Consumer reconnect deferred:', error); this.scheduleReconnect(); });
    }, 2000);
  }

  async stop(): Promise<void> {
    this.stopped = true; clearTimeout(this.reconnect);
    await this.connecting?.catch(() => undefined);
    if (this.channel && this.tag) await this.channel.cancel(this.tag).catch(() => undefined);
    await Promise.allSettled(this.active);
    await this.channel?.close().catch(() => undefined);
    await this.connection?.close().catch(() => undefined);
    this.channel = null; this.connection = null; this.tag = null;
  }
}
