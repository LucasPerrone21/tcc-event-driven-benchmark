import {
  Inject,
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import {
  EVENT_BUS_CONSUMER,
  EventBusConsumer,
  EventMessage,
  TOPICS,
  TelemetryRawEvent,
} from '@tcc/event-bus';
import { InfluxRepository, PersistedTelemetryItem } from '../repositories/influx.repository';
import { PostgresRepository } from '../repositories/postgres.repository';
import { utcNowMicroseconds } from '../utils/time.util';

export interface PersistenceCounters {
  received_from_bus: number;
  persisted: number;
  acked: number;
  nacked: number;
}

function emptyPersistenceCounters(): PersistenceCounters {
  return {
    received_from_bus: 0,
    persisted: 0,
    acked: 0,
    nacked: 0,
  };
}

@Injectable()
export class PersistenceService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(PersistenceService.name);
  private readonly batchSize = Number(process.env.BATCH_SIZE ?? 50);
  private readonly flushIntervalMs = Number(
    process.env.BATCH_FLUSH_INTERVAL_MS ?? 200,
  );
  private buffer: Array<EventMessage<TelemetryRawEvent>> = [];
  private flushTimer: NodeJS.Timeout | null = null;
  private flushing = false;
  private totalCounters: PersistenceCounters = emptyPersistenceCounters();
  private readonly runCounters = new Map<string, PersistenceCounters>();
  private flushCount = 0;
  private totalFlushDurationMs = 0;

  constructor(
    @Inject(EVENT_BUS_CONSUMER)
    private readonly consumer: EventBusConsumer,
    private readonly influx: InfluxRepository,
    private readonly postgres: PostgresRepository,
  ) {}

  private getOrCreateRunCounters(runId: string): PersistenceCounters {
    let counters = this.runCounters.get(runId);
    if (!counters) {
      if (this.runCounters.size >= 100) {
        const oldestKey = this.runCounters.keys().next().value;
        if (oldestKey !== undefined) {
          this.runCounters.delete(oldestKey);
        }
      }
      counters = emptyPersistenceCounters();
      this.runCounters.set(runId, counters);
    }
    return counters;
  }

  private increment(key: keyof PersistenceCounters, runId?: string): void {
    this.totalCounters[key]++;
    if (runId) {
      this.getOrCreateRunCounters(runId)[key]++;
    }
  }

  getMetrics(runId?: string): {
    total: PersistenceCounters;
    run?: PersistenceCounters;
    run_id?: string;
    pending_in_buffer: number;
    flush_count: number;
    avg_flush_duration_ms: number;
  } {
    const base = {
      pending_in_buffer: this.buffer.length,
      flush_count: this.flushCount,
      avg_flush_duration_ms:
        this.flushCount > 0
          ? Number((this.totalFlushDurationMs / this.flushCount).toFixed(2))
          : 0,
      total: { ...this.totalCounters },
    };

    if (runId) {
      return {
        ...base,
        run_id: runId,
        run: { ...(this.runCounters.get(runId) ?? emptyPersistenceCounters()) },
      };
    }

    return base;
  }

  resetMetrics(): void {
    this.totalCounters = emptyPersistenceCounters();
    this.runCounters.clear();
    this.flushCount = 0;
    this.totalFlushDurationMs = 0;
  }

  async onModuleInit(): Promise<void> {
    this.flushTimer = setInterval(() => {
      void this.flush();
    }, this.flushIntervalMs);

    await this.consumer.subscribe<TelemetryRawEvent>(
      TOPICS.TELEMETRY_RAW,
      async (message) => {
        await this.enqueue(message);
      },
      {
        groupId: 'persistence-service',
        prefetch: this.batchSize,
      },
    );

    this.logger.log(
      `persistence-service subscribed to "${TOPICS.TELEMETRY_RAW}" (batchSize=${this.batchSize}, flushIntervalMs=${this.flushIntervalMs})`,
    );
  }

  async onModuleDestroy(): Promise<void> {
    if (this.flushTimer) {
      clearInterval(this.flushTimer);
      this.flushTimer = null;
    }
    await this.flush();
  }

  async enqueue(message: EventMessage<TelemetryRawEvent>): Promise<void> {
    this.increment('received_from_bus', message.payload.run_id);
    this.buffer.push(message);
    if (this.buffer.length >= this.batchSize) {
      await this.flush();
    }
  }

  async flush(): Promise<void> {
    if (this.flushing || this.buffer.length === 0) {
      return;
    }

    this.flushing = true;
    const batch = this.buffer;
    this.buffer = [];
    const flushPerfStart = performance.now();

    try {
      const flushStartedAt = utcNowMicroseconds();

      await this.postgres.upsertSensors(
        batch.map((msg) => ({
          ...msg.payload,
          timestamps: {
            ...msg.payload.timestamps,
            flush_started_at: flushStartedAt,
          },
        })),
      );

      const persistedAt = utcNowMicroseconds();
      const items: PersistedTelemetryItem[] = batch.map((msg) => ({
        event: {
          ...msg.payload,
          timestamps: {
            ...msg.payload.timestamps,
            flush_started_at: flushStartedAt,
            persisted_at: persistedAt,
          },
        },
        persistedAt,
      }));

      await this.influx.writeBatch(items);

      for (const msg of batch) {
        this.increment('persisted', msg.payload.run_id);
      }

      await Promise.all(batch.map((msg) => msg.ack()));

      for (const msg of batch) {
        this.increment('acked', msg.payload.run_id);
      }

      this.flushCount++;
      this.totalFlushDurationMs += performance.now() - flushPerfStart;
    } catch (err) {
      this.logger.error(
        `Failed to persist batch of ${batch.length} events: ${err instanceof Error ? err.message : String(err)}`,
      );
      for (const msg of batch) {
        this.increment('nacked', msg.payload.run_id);
      }
      await Promise.allSettled(batch.map((msg) => msg.nack(true)));
    } finally {
      this.flushing = false;
    }
  }
}
