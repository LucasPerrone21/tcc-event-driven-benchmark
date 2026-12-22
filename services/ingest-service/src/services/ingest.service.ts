import { Inject, Injectable, Logger } from '@nestjs/common';
import {
  EVENT_BUS_PUBLISHER,
  EventBusPublisher,
  TOPICS,
  TelemetryRawEvent,
} from '@tcc/event-bus';
import { plainToInstance } from 'class-transformer';
import { validateSync } from 'class-validator';
import { randomUUID } from 'crypto';
import { TelemetryPayloadDto } from '../dto/telemetry-payload.dto';
import { utcNowMicroseconds } from '../utils/time.util';
import { DeduplicationService } from './deduplication.service';

export interface IngestCounters {
  received: number;
  discarded_invalid_json: number;
  discarded_invalid_schema: number;
  discarded_duplicate: number;
  published_to_bus: number;
  publish_errors: number;
}

export interface IngestResult {
  accepted: boolean;
  reason?: 'invalid_json' | 'invalid_schema' | 'duplicate';
  event?: TelemetryRawEvent;
}

function emptyCounters(): IngestCounters {
  return {
    received: 0,
    discarded_invalid_json: 0,
    discarded_invalid_schema: 0,
    discarded_duplicate: 0,
    published_to_bus: 0,
    publish_errors: 0,
  };
}

@Injectable()
export class IngestService {
  private readonly logger = new Logger(IngestService.name);
  private totalCounters: IngestCounters = emptyCounters();
  private readonly runCounters = new Map<string, IngestCounters>();

  constructor(
    @Inject(EVENT_BUS_PUBLISHER)
    private readonly publisher: EventBusPublisher,
    private readonly deduplication: DeduplicationService,
  ) {}

  private getOrCreateRunCounters(runId: string): IngestCounters {
    let counters = this.runCounters.get(runId);
    if (!counters) {
      if (this.runCounters.size >= 100) {
        const oldestKey = this.runCounters.keys().next().value;
        if (oldestKey !== undefined) {
          this.runCounters.delete(oldestKey);
        }
      }
      counters = emptyCounters();
      this.runCounters.set(runId, counters);
    }
    return counters;
  }

  private increment(key: keyof IngestCounters, runId?: string): void {
    this.totalCounters[key]++;
    if (runId) {
      this.getOrCreateRunCounters(runId)[key]++;
    }
  }

  getMetrics(runId?: string): {
    total: IngestCounters;
    run?: IngestCounters;
    run_id?: string;
  } {
    if (runId) {
      return {
        run_id: runId,
        run: { ...(this.runCounters.get(runId) ?? emptyCounters()) },
        total: { ...this.totalCounters },
      };
    }
    return { total: { ...this.totalCounters } };
  }

  resetMetrics(): void {
    this.totalCounters = emptyCounters();
    this.runCounters.clear();
  }

  async processRawMessage(rawPayload: Buffer | string): Promise<IngestResult> {
    let parsed: unknown;
    try {
      const text =
        typeof rawPayload === 'string'
          ? rawPayload
          : rawPayload.toString('utf-8');
      parsed = JSON.parse(text);
    } catch {
      this.increment('received');
      this.increment('discarded_invalid_json');
      this.logger.warn('Discarding malformed JSON telemetry message');
      return { accepted: false, reason: 'invalid_json' };
    }

    const dto = plainToInstance(TelemetryPayloadDto, parsed);
    const runId = typeof dto?.run_id === 'string' && dto.run_id.length > 0 ? dto.run_id : undefined;
    this.increment('received', runId);

    const errors = validateSync(dto, {
      whitelist: true,
      forbidNonWhitelisted: false,
    });

    const sensorCreatedAt = dto.sensor_created_at ?? dto.timestamp;
    if (errors.length > 0 || !sensorCreatedAt) {
      this.increment('discarded_invalid_schema', runId);
      this.logger.warn('Discarding telemetry message with invalid schema');
      return { accepted: false, reason: 'invalid_schema' };
    }

    const dedupKey = dto.message_id
      ? `msg:${dto.sensor_id}:${dto.message_id}`
      : `ts:${dto.sensor_id}:${sensorCreatedAt}`;

    if (this.deduplication.isDuplicate(dedupKey)) {
      this.increment('discarded_duplicate', runId);
      this.logger.debug(`Duplicate telemetry ignored (${dedupKey})`);
      return { accepted: false, reason: 'duplicate' };
    }

    const event: TelemetryRawEvent = {
      event_id: randomUUID(),
      ...(runId ? { run_id: runId } : {}),
      sensor_id: dto.sensor_id,
      type: dto.type,
      value: dto.value,
      unit: dto.unit,
      timestamps: {
        sensor_created_at: sensorCreatedAt,
        ingested_at: utcNowMicroseconds(),
      },
    };

    try {
      await this.publisher.publish(TOPICS.TELEMETRY_RAW, event, {
        key: event.sensor_id,
      });
      this.increment('published_to_bus', runId);
    } catch (err) {
      this.increment('publish_errors', runId);
      throw err;
    }

    return { accepted: true, event };
  }
}
