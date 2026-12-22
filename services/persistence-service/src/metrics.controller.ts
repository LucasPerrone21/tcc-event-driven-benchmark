import { Controller, Get, Post, Query } from '@nestjs/common';
import { PersistenceService } from './services/persistence.service';

@Controller('metrics')
export class MetricsController {
  constructor(private readonly persistenceService: PersistenceService) {}

  @Get()
  getMetrics(@Query('run_id') runId?: string) {
    return {
      service: 'persistence-service',
      driver: process.env.EVENT_BUS_DRIVER ?? 'redis',
      ...this.persistenceService.getMetrics(runId),
    };
  }

  @Post('reset')
  resetMetrics() {
    this.persistenceService.resetMetrics();
    return { status: 'ok', service: 'persistence-service' };
  }
}
