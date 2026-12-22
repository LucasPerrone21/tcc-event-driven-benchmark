import { Controller, Get, Post, Query } from '@nestjs/common';
import { IngestService } from './services/ingest.service';

@Controller('metrics')
export class MetricsController {
  constructor(private readonly ingestService: IngestService) {}

  @Get()
  getMetrics(@Query('run_id') runId?: string) {
    return {
      service: 'ingest-service',
      driver: process.env.EVENT_BUS_DRIVER ?? 'redis',
      ...this.ingestService.getMetrics(runId),
    };
  }

  @Post('reset')
  resetMetrics() {
    this.ingestService.resetMetrics();
    return { status: 'ok', service: 'ingest-service' };
  }
}
