import type { WebSocket } from 'ws';
import type Redis from 'ioredis';
import { TELEMETRY_CHANNEL, type JobService } from './job_service';
import type { TelemetryEvent } from '../types';

export class TelemetryHub {
  private readonly clients = new Set<WebSocket>();
  private timer: NodeJS.Timeout | null = null;
  private subscriber: Redis | null = null;

  constructor(
    private readonly jobService: JobService,
    private readonly intervalMs = 500
  ) {}

  addClient(socket: WebSocket): void {
    this.clients.add(socket);

    socket.on('close', () => {
      this.clients.delete(socket);
    });

    socket.on('error', () => {
      this.clients.delete(socket);
    });

    void this.sendInitialSnapshot(socket);
  }

  async attachSubscriber(subscriber: Redis): Promise<void> {
    this.subscriber = subscriber;
    await subscriber.subscribe(TELEMETRY_CHANNEL);
    subscriber.on('message', (_channel, message) => {
      this.broadcastRaw(message);
    });
  }

  startMetricsLoop(): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      if (this.clients.size === 0) return;
      void this.emitMetricsSnapshot();
    }, this.intervalMs);
  }

  async stop(): Promise<void> {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
    if (this.subscriber) {
      await this.subscriber.unsubscribe(TELEMETRY_CHANNEL);
      this.subscriber.disconnect();
      this.subscriber = null;
    }
    for (const client of this.clients) {
      client.close();
    }
    this.clients.clear();
  }

  private async sendInitialSnapshot(socket: WebSocket): Promise<void> {
    try {
      const snapshot = await this.jobService.getMetrics();
      const recentJobs = await this.jobService.listJobs(30);
      const event: TelemetryEvent = {
        type: 'metrics:snapshot',
        timestamp: new Date().toISOString(),
        data: { ...snapshot, recentJobs },
      };
      if (socket.readyState === 1) {
        socket.send(JSON.stringify(event));
      }
    } catch {
      // Ignore transient error on initial snapshot
    }
  }

  private async emitMetricsSnapshot(): Promise<void> {
    try {
      const snapshot = await this.jobService.getMetrics();
      const event: TelemetryEvent = {
        type: 'metrics:snapshot',
        timestamp: new Date().toISOString(),
        data: snapshot as unknown as Record<string, unknown>,
      };
      this.broadcastRaw(JSON.stringify(event));
    } catch {
      // Avoid crashing metrics loop on transient DB/Redis blips
    }
  }

  private broadcastRaw(payload: string): void {
    for (const client of this.clients) {
      if (client.readyState === 1) {
        client.send(payload);
      }
    }
  }
}
