import { InfluxDB } from '@influxdata/influxdb-client';
import { execFile } from 'child_process';
import { randomUUID } from 'crypto';
import * as fs from 'fs';
import mqtt, { MqttClient } from 'mqtt';
import * as path from 'path';
import { promisify } from 'util';

const execFileAsync = promisify(execFile);

interface BenchmarkConfig {
  runId: string;
  driver: string;
  sensors: number;
  connections: number;
  qos: 0 | 1;
  rate: number;
  durationSec: number;
  mqttUrl: string;
  influxUrl: string;
  influxToken: string;
  influxOrg: string;
  influxBucket: string;
  ingestUrl: string;
  persistenceUrl: string;
  settleSec: number;
}

interface IngestMetricsResponse {
  run?: {
    received: number;
    discarded_invalid_json: number;
    discarded_invalid_schema: number;
    discarded_duplicate: number;
    published_to_bus: number;
    publish_errors: number;
  };
}

interface PersistenceMetricsResponse {
  pending_in_buffer: number;
  flush_count: number;
  avg_flush_duration_ms: number;
  run?: {
    received_from_bus: number;
    persisted: number;
    acked: number;
    nacked: number;
  };
}

interface ContainerStatSample {
  timestamp: string;
  name: string;
  cpuPercent: number;
  memUsageRaw: string;
  memPercent: number;
}

interface LatencyStats {
  count: number;
  minMs: number;
  meanMs: number;
  p50Ms: number;
  p95Ms: number;
  p99Ms: number;
  maxMs: number;
}

function parseArgs(argv: string[]): BenchmarkConfig {
  const getArg = (name: string, fallback: string): string => {
    const idx = argv.indexOf(`--${name}`);
    return idx !== -1 && idx + 1 < argv.length ? argv[idx + 1] : fallback;
  };

  const qosRaw = Number(getArg('qos', '1'));
  const qos: 0 | 1 = qosRaw === 0 ? 0 : 1;

  const defaultRunId = `run-${Date.now()}-${randomUUID().slice(0, 8)}`;

  return {
    runId: getArg('run-id', defaultRunId),
    driver: getArg('driver', process.env.EVENT_BUS_DRIVER ?? 'redis'),
    sensors: Math.max(1, Number(getArg('sensors', '20'))),
    connections: Math.max(1, Number(getArg('connections', '10'))),
    qos,
    rate: Math.max(1, Number(getArg('rate', '200'))),
    durationSec: Math.max(1, Number(getArg('duration', '20'))),
    mqttUrl: getArg('mqtt-url', process.env.MQTT_URL ?? 'mqtt://localhost:1883'),
    influxUrl: getArg(
      'influx-url',
      process.env.INFLUXDB_URL ?? 'http://localhost:8086',
    ),
    influxToken: getArg(
      'influx-token',
      process.env.INFLUXDB_TOKEN ?? 'tcc-super-secret-token',
    ),
    influxOrg: getArg('influx-org', process.env.INFLUXDB_ORG ?? 'tcc-ufba'),
    influxBucket: getArg(
      'influx-bucket',
      process.env.INFLUXDB_BUCKET ?? 'telemetry',
    ),
    ingestUrl: getArg(
      'ingest-url',
      process.env.INGEST_URL ?? 'http://localhost:3001',
    ),
    persistenceUrl: getArg(
      'persistence-url',
      process.env.PERSISTENCE_URL ?? 'http://localhost:3002',
    ),
    settleSec: Math.max(0, Number(getArg('settle', '3'))),
  };
}

function utcNowMicroseconds(): string {
  const nowMs = performance.timeOrigin + performance.now();
  const wholeMs = Math.floor(nowMs);
  const subMsMicros = Math.floor((nowMs - wholeMs) * 1000)
    .toString()
    .padStart(3, '0');
  const iso = new Date(wholeMs).toISOString();
  return `${iso.slice(0, -1)}${subMsMicros}Z`;
}

async function sampleDockerStats(): Promise<ContainerStatSample[]> {
  try {
    const { stdout } = await execFileAsync('docker', [
      'stats',
      '--no-stream',
      '--format',
      '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}',
    ]);
    const now = new Date().toISOString();
    return stdout
      .trim()
      .split(/\r?\n/)
      .filter((line) => line.startsWith('tcc-'))
      .map((line) => {
        const [name, cpuStr, memUsageRaw, memPctStr] = line.split('|');
        return {
          timestamp: now,
          name,
          cpuPercent: parseFloat(cpuStr.replace('%', '')) || 0,
          memUsageRaw: memUsageRaw.trim(),
          memPercent: parseFloat(memPctStr.replace('%', '')) || 0,
        };
      });
  } catch {
    return [];
  }
}

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(
    sorted.length - 1,
    Math.max(0, Math.ceil((p / 100) * sorted.length) - 1),
  );
  return sorted[idx];
}

async function fetchJson<T>(url: string): Promise<T | null> {
  try {
    const res = await fetch(url);
    if (!res.ok) return null;
    return (await res.json()) as T;
  } catch {
    return null;
  }
}

async function queryInfluxLatency(
  cfg: BenchmarkConfig,
  startIso: string,
  stopIso: string,
): Promise<LatencyStats> {
  const client = new InfluxDB({ url: cfg.influxUrl, token: cfg.influxToken });
  const queryApi = client.getQueryApi(cfg.influxOrg);

  const fluxQuery = `
    from(bucket: "${cfg.influxBucket}")
      |> range(start: ${startIso}, stop: ${stopIso})
      |> filter(fn: (r) => r._measurement == "telemetry" and r._field == "e2e_latency_ms" and r.run_id == "${cfg.runId}")
      |> keep(columns: ["_value"])
  `;

  const values: number[] = [];
  await new Promise<void>((resolve, reject) => {
    queryApi.queryRows(fluxQuery, {
      next(row, tableMeta) {
        const obj = tableMeta.toObject(row);
        if (typeof obj._value === 'number') {
          values.push(obj._value);
        }
      },
      error: reject,
      complete: resolve,
    });
  });

  if (values.length === 0) {
    return {
      count: 0,
      minMs: 0,
      meanMs: 0,
      p50Ms: 0,
      p95Ms: 0,
      p99Ms: 0,
      maxMs: 0,
    };
  }

  values.sort((a, b) => a - b);
  const sum = values.reduce((acc, v) => acc + v, 0);

  return {
    count: values.length,
    minMs: Number(values[0].toFixed(2)),
    meanMs: Number((sum / values.length).toFixed(2)),
    p50Ms: Number(percentile(values, 50).toFixed(2)),
    p95Ms: Number(percentile(values, 95).toFixed(2)),
    p99Ms: Number(percentile(values, 99).toFixed(2)),
    maxMs: Number(values[values.length - 1].toFixed(2)),
  };
}

async function main(): Promise<void> {
  const cfg = parseArgs(process.argv.slice(2));

  console.log('=== TCC Load Benchmark ===');
  console.log(
    `Run ID: ${cfg.runId} | Driver: ${cfg.driver} | Sensors: ${cfg.sensors} | Connections: ${cfg.connections} | QoS: ${cfg.qos} | Target rate: ${cfg.rate} msg/s | Duration: ${cfg.durationSec}s`,
  );

  const clients: MqttClient[] = await Promise.all(
    Array.from({ length: cfg.connections }, (_, i) =>
      mqtt.connectAsync(cfg.mqttUrl, {
        clientId: `tcc-bench-${process.pid}-${i}`,
      }),
    ),
  );

  const statSamples: ContainerStatSample[] = [];
  let sampling = true;
  const statsLoop = (async () => {
    while (sampling) {
      const batch = await sampleDockerStats();
      statSamples.push(...batch);
      await new Promise((r) => setTimeout(r, 1000));
    }
  })();

  const startTime = new Date();
  const startIso = startTime.toISOString();
  const totalMessages = cfg.rate * cfg.durationSec;
  const tickMs = 20;
  const msgsPerTick = Math.max(1, Math.round((cfg.rate * tickMs) / 1000));

  let sent = 0;
  const endTargetMs = Date.now() + cfg.durationSec * 1000;

  while (Date.now() < endTargetMs && sent < totalMessages) {
    const tickStart = Date.now();
    const promises: Promise<unknown>[] = [];

    for (let i = 0; i < msgsPerTick && sent < totalMessages; i++) {
      const client = clients[sent % clients.length];
      const sensorIdx = (sent % cfg.sensors) + 1;
      const sensorId = `sensor-${String(sensorIdx).padStart(3, '0')}`;
      const topic = `sensors/${sensorId}/telemetry`;
      const payload = JSON.stringify({
        run_id: cfg.runId,
        message_id: randomUUID(),
        sensor_id: sensorId,
        type: 'temperature',
        value: Number((22 + Math.random() * 10).toFixed(2)),
        unit: 'C',
        sensor_created_at: utcNowMicroseconds(),
      });

      if (cfg.qos === 0) {
        client.publish(topic, payload, { qos: 0 });
      } else {
        promises.push(client.publishAsync(topic, payload, { qos: 1 }));
      }
      sent++;
    }

    if (promises.length > 0) {
      await Promise.all(promises);
    }

    const elapsed = Date.now() - tickStart;
    if (elapsed < tickMs) {
      await new Promise((r) => setTimeout(r, tickMs - elapsed));
    }
  }

  const publishElapsedSec = (Date.now() - startTime.getTime()) / 1000;
  console.log(
    `Published ${sent} messages in ${publishElapsedSec.toFixed(2)}s (${(sent / publishElapsedSec).toFixed(1)} msg/s). Waiting ${cfg.settleSec}s for persistence...`,
  );

  await new Promise((r) => setTimeout(r, cfg.settleSec * 1000));
  sampling = false;
  await statsLoop;
  await Promise.all(clients.map((c) => c.endAsync()));

  const stopIso = new Date().toISOString();
  const [latency, ingestMetrics, persistenceMetrics] = await Promise.all([
    queryInfluxLatency(cfg, startIso, stopIso),
    fetchJson<IngestMetricsResponse>(
      `${cfg.ingestUrl}/metrics?run_id=${encodeURIComponent(cfg.runId)}`,
    ),
    fetchJson<PersistenceMetricsResponse>(
      `${cfg.persistenceUrl}/metrics?run_id=${encodeURIComponent(cfg.runId)}`,
    ),
  ]);

  const containerSummary: Record<
    string,
    { avgCpuPct: number; maxCpuPct: number; avgMemPct: number }
  > = {};
  for (const s of statSamples) {
    if (!containerSummary[s.name]) {
      containerSummary[s.name] = { avgCpuPct: 0, maxCpuPct: 0, avgMemPct: 0 };
    }
  }
  for (const name of Object.keys(containerSummary)) {
    const rows = statSamples.filter((s) => s.name === name);
    const cpuSum = rows.reduce((a, r) => a + r.cpuPercent, 0);
    const memSum = rows.reduce((a, r) => a + r.memPercent, 0);
    const maxCpu = Math.max(...rows.map((r) => r.cpuPercent));
    containerSummary[name] = {
      avgCpuPct: Number((cpuSum / rows.length).toFixed(2)),
      maxCpuPct: Number(maxCpu.toFixed(2)),
      avgMemPct: Number((memSum / rows.length).toFixed(2)),
    };
  }

  const unpersistedPct =
    sent > 0 ? Number((((sent - latency.count) / sent) * 100).toFixed(2)) : 0;

  const funnel = {
    publishedByGenerator: sent,
    ingestReceived: ingestMetrics?.run?.received ?? null,
    ingestDiscardedInvalidJson: ingestMetrics?.run?.discarded_invalid_json ?? null,
    ingestDiscardedInvalidSchema: ingestMetrics?.run?.discarded_invalid_schema ?? null,
    ingestDiscardedDuplicate: ingestMetrics?.run?.discarded_duplicate ?? null,
    forwardedToBus: ingestMetrics?.run?.published_to_bus ?? null,
    ingestPublishErrors: ingestMetrics?.run?.publish_errors ?? null,
    persistenceReceived: persistenceMetrics?.run?.received_from_bus ?? null,
    persistencePersisted: persistenceMetrics?.run?.persisted ?? null,
    persistenceAcked: persistenceMetrics?.run?.acked ?? null,
    persistenceNacked: persistenceMetrics?.run?.nacked ?? null,
    persistencePendingInBuffer: persistenceMetrics?.pending_in_buffer ?? null,
    persistenceAvgFlushDurationMs: persistenceMetrics?.avg_flush_duration_ms ?? null,
    influxPersistedCount: latency.count,
    unpersistedAfterSettle: sent - latency.count,
  };

  const report = {
    runId: cfg.runId,
    timestamp: startIso,
    driver: cfg.driver,
    sensors: cfg.sensors,
    connections: cfg.connections,
    qos: cfg.qos,
    targetRateMsgS: cfg.rate,
    durationSec: cfg.durationSec,
    publishedCount: sent,
    persistedCount: latency.count,
    unpersistedPct,
    lossPct: unpersistedPct,
    actualPublishThroughputMsgS: Number((sent / publishElapsedSec).toFixed(2)),
    funnel,
    latency,
    containers: containerSummary,
  };

  console.log('\n=== Benchmark Summary ===');
  console.table({
    'Run ID': cfg.runId,
    Driver: cfg.driver,
    Connections: cfg.connections,
    QoS: cfg.qos,
    Published: sent,
    Persisted: latency.count,
    'Unpersisted (%)': unpersistedPct,
    'Mean (ms)': latency.meanMs,
    'P50 (ms)': latency.p50Ms,
    'P95 (ms)': latency.p95Ms,
    'P99 (ms)': latency.p99Ms,
    'Max (ms)': latency.maxMs,
  });

  console.log('\n=== Message Funnel ===');
  console.table(funnel);

  if (Object.keys(containerSummary).length > 0) {
    console.log('\n=== Container Resources ===');
    console.table(containerSummary);
  }

  const resultsDir = path.resolve(__dirname, '..', 'results');
  fs.mkdirSync(resultsDir, { recursive: true });

  const safeTs = startIso.replace(/[:.]/g, '-');
  const jsonPath = path.join(resultsDir, `${cfg.driver}-${cfg.runId}-${safeTs}.json`);
  fs.writeFileSync(jsonPath, JSON.stringify(report, null, 2), 'utf-8');

  const csvHeader =
    'run_id,timestamp,driver,sensors,connections,qos,target_rate,duration_s,published,ingest_received,ingest_dedup_discarded,forwarded_to_bus,persistence_received,persisted,unpersisted_pct,publish_msg_s,min_ms,mean_ms,p50_ms,p95_ms,p99_ms,max_ms\n';
  let csvPath = path.join(resultsDir, 'summary.csv');
  if (fs.existsSync(csvPath)) {
    const firstLine = fs.readFileSync(csvPath, 'utf-8').split(/\r?\n/, 1)[0] ?? '';
    if (!firstLine.startsWith('run_id,')) {
      csvPath = path.join(resultsDir, 'summary-v2.csv');
    }
  }

  const csvRow = [
    cfg.runId,
    startIso,
    cfg.driver,
    cfg.sensors,
    cfg.connections,
    cfg.qos,
    cfg.rate,
    cfg.durationSec,
    sent,
    funnel.ingestReceived ?? '',
    funnel.ingestDiscardedDuplicate ?? '',
    funnel.forwardedToBus ?? '',
    funnel.persistenceReceived ?? '',
    latency.count,
    unpersistedPct,
    report.actualPublishThroughputMsgS,
    latency.minMs,
    latency.meanMs,
    latency.p50Ms,
    latency.p95Ms,
    latency.p99Ms,
    latency.maxMs,
  ].join(',') + '\n';

  if (!fs.existsSync(csvPath)) {
    fs.writeFileSync(csvPath, csvHeader + csvRow, 'utf-8');
  } else {
    fs.appendFileSync(csvPath, csvRow, 'utf-8');
  }

  console.log(`\nSaved JSON report: ${jsonPath}`);
  console.log(`Appended CSV summary: ${csvPath}`);
}

main().catch((err) => {
  console.error('Benchmark failed:', err);
  process.exit(1);
});
