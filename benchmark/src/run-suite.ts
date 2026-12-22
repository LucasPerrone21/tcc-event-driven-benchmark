import { execFile, spawn } from 'child_process';
import * as fs from 'fs';
import * as path from 'path';
import { promisify } from 'util';

const execFileAsync = promisify(execFile);

type DriverName = 'redis' | 'rabbitmq' | 'kafka';
type ScenarioKey = 'A' | 'B' | 'C';

interface ScenarioDef {
  key: ScenarioKey;
  label: string;
  sensors: number;
  connections: number;
  qos: 0 | 1;
  rate: number;
  durationSec: number;
  settleSec: number;
}

interface SuiteConfig {
  drivers: DriverName[];
  scenarios: ScenarioKey[];
  reps: number;
  settleOverride?: number;
  skipWarmup: boolean;
  skipBuild: boolean;
}

interface RunReport {
  runId: string;
  driver: string;
  durationSec: number;
  publishedCount: number;
  persistedCount: number;
  unpersistedPct: number;
  actualPublishThroughputMsgS: number;
  latency: {
    count: number;
    minMs: number;
    meanMs: number;
    p50Ms: number;
    p95Ms: number;
    p99Ms: number;
    maxMs: number;
  };
  containers: Record<
    string,
    { avgCpuPct: number; maxCpuPct: number; avgMemPct: number }
  >;
}

interface MeanStd {
  mean: number;
  sd: number;
}

const SCENARIOS: Record<ScenarioKey, ScenarioDef> = {
  A: {
    key: 'A',
    label: 'Nominal',
    sensors: 100,
    connections: 10,
    qos: 1,
    rate: 500,
    durationSec: 30,
    settleSec: 3,
  },
  B: {
    key: 'B',
    label: 'Elevada',
    sensors: 500,
    connections: 20,
    qos: 1,
    rate: 1500,
    durationSec: 60,
    settleSec: 3,
  },
  C: {
    key: 'C',
    label: 'Saturacao',
    sensors: 1000,
    connections: 30,
    qos: 0,
    rate: 5000,
    durationSec: 60,
    settleSec: 3,
  },
};

function parseArgs(argv: string[]): SuiteConfig {
  const getArg = (name: string, fallback?: string): string | undefined => {
    const idx = argv.indexOf(`--${name}`);
    return idx !== -1 && idx + 1 < argv.length ? argv[idx + 1] : fallback;
  };

  const driversRaw = (getArg('drivers', 'redis,rabbitmq,kafka') ?? '')
    .split(',')
    .map((s) => s.trim().toLowerCase())
    .filter((s): s is DriverName =>
      s === 'redis' || s === 'rabbitmq' || s === 'kafka',
    );

  const scenariosRaw = (getArg('scenarios', 'A,B,C') ?? '')
    .split(',')
    .map((s) => s.trim().toUpperCase())
    .filter((s): s is ScenarioKey => s === 'A' || s === 'B' || s === 'C');

  const settleArg = getArg('settle');

  return {
    drivers: driversRaw.length > 0 ? driversRaw : ['redis', 'rabbitmq', 'kafka'],
    scenarios: scenariosRaw.length > 0 ? scenariosRaw : ['A', 'B', 'C'],
    reps: Math.max(1, Number(getArg('reps', '5'))),
    settleOverride: settleArg !== undefined ? Math.max(0, Number(settleArg)) : undefined,
    skipWarmup: argv.includes('--skip-warmup'),
    skipBuild: argv.includes('--skip-build'),
  };
}

function meanAndStd(values: number[]): MeanStd {
  if (values.length === 0) return { mean: 0, sd: 0 };
  const mean = values.reduce((a, b) => a + b, 0) / values.length;
  if (values.length === 1) return { mean: Number(mean.toFixed(2)), sd: 0 };
  const variance =
    values.reduce((acc, v) => acc + (v - mean) ** 2, 0) / (values.length - 1);
  return {
    mean: Number(mean.toFixed(2)),
    sd: Number(Math.sqrt(variance).toFixed(2)),
  };
}

async function runCommand(
  cmd: string,
  args: string[],
  cwd: string,
): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const child = spawn(cmd, args, { cwd, stdio: 'inherit' });
    child.on('error', reject);
    child.on('close', (code) => {
      if (code === 0) resolve();
      else reject(new Error(`${cmd} ${args.join(' ')} exited with code ${code}`));
    });
  });
}

async function waitForHealth(url: string, timeoutMs = 120_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url);
      if (res.ok) return;
    } catch {
      // retry
    }
    await new Promise((r) => setTimeout(r, 1500));
  }
  throw new Error(`Timed out waiting for healthcheck at ${url}`);
}

async function resetStackForDriver(
  repoRoot: string,
  driver: DriverName,
): Promise<void> {
  const composeArgs = [
    'compose',
    '-f',
    'docker-compose.base.yml',
    '-f',
    `docker-compose.${driver}.yml`,
  ];
  await runCommand('docker', [...composeArgs, 'down', '-v', '--remove-orphans'], repoRoot);
  await runCommand('docker', [...composeArgs, 'up', '-d'], repoRoot);
  await waitForHealth('http://localhost:3001/health');
  await waitForHealth('http://localhost:3002/health');
  // Pequena margem para estabilizar assinaturas MQTT e do barramento
  await new Promise((r) => setTimeout(r, 2000));
}

async function executeBenchmarkRun(
  benchmarkRoot: string,
  params: {
    runId: string;
    driver: DriverName;
    sensors: number;
    connections: number;
    qos: 0 | 1;
    rate: number;
    durationSec: number;
    settleSec: number;
  },
): Promise<RunReport> {
  const args = [
    'dist/run-benchmark.js',
    '--run-id',
    params.runId,
    '--driver',
    params.driver,
    '--sensors',
    String(params.sensors),
    '--connections',
    String(params.connections),
    '--qos',
    String(params.qos),
    '--rate',
    String(params.rate),
    '--duration',
    String(params.durationSec),
    '--settle',
    String(params.settleSec),
  ];

  await runCommand('node', args, benchmarkRoot);

  const resultsDir = path.join(benchmarkRoot, 'results');
  const files = fs
    .readdirSync(resultsDir)
    .filter((f) => f.endsWith('.json') && f.includes(params.runId));

  if (files.length === 0) {
    throw new Error(`JSON report not found for runId=${params.runId}`);
  }

  const reportPath = path.join(resultsDir, files[0]);
  return JSON.parse(fs.readFileSync(reportPath, 'utf-8')) as RunReport;
}

async function main(): Promise<void> {
  const cfg = parseArgs(process.argv.slice(2));
  const benchmarkRoot = path.resolve(__dirname, '..');
  const repoRoot = path.resolve(benchmarkRoot, '..');
  const suiteTs = new Date().toISOString().replace(/[:.]/g, '-');

  console.log('=== TCC Benchmark Suite ===');
  console.log(
    `Drivers: ${cfg.drivers.join(', ')} | Scenarios: ${cfg.scenarios.join(', ')} | Reps: ${cfg.reps}`,
  );

  const aggregatedRows: Array<Record<string, string | number>> = [];
  const suiteDetails: unknown[] = [];

  for (const driver of cfg.drivers) {
    const composeArgs = [
      'compose',
      '-f',
      'docker-compose.base.yml',
      '-f',
      `docker-compose.${driver}.yml`,
    ];

    if (!cfg.skipBuild) {
      console.log(`\n>>> Building Docker images for driver: ${driver}`);
      await runCommand('docker', [...composeArgs, 'build'], repoRoot);
    }

    for (const scenarioKey of cfg.scenarios) {
      const s = SCENARIOS[scenarioKey];
      const settleSec = cfg.settleOverride ?? s.settleSec;
      const runs: RunReport[] = [];

      for (let rep = 1; rep <= cfg.reps; rep++) {
        console.log(
          `\n>>> [${driver.toUpperCase()}] Scenario ${s.key} (${s.label}) - Rep ${rep}/${cfg.reps}`,
        );
        await resetStackForDriver(repoRoot, driver);

        if (!cfg.skipWarmup) {
          const warmupRunId = `warmup-${suiteTs}-${driver}-${s.key}-r${rep}`;
          console.log(`>>> Warm-up (${warmupRunId})...`);
          await executeBenchmarkRun(benchmarkRoot, {
            runId: warmupRunId,
            driver,
            sensors: 50,
            connections: 5,
            qos: 1,
            rate: 200,
            durationSec: 5,
            settleSec: 2,
          });
        }

        const runId = `suite-${suiteTs}-${driver}-${s.key}-r${rep}`;
        const report = await executeBenchmarkRun(benchmarkRoot, {
          runId,
          driver,
          sensors: s.sensors,
          connections: s.connections,
          qos: s.qos,
          rate: s.rate,
          durationSec: s.durationSec,
          settleSec,
        });
        runs.push(report);
      }

      const persistedThroughput = meanAndStd(
        runs.map((r) => r.persistedCount / r.durationSec),
      );
      const publishThroughput = meanAndStd(
        runs.map((r) => r.actualPublishThroughputMsgS),
      );
      const unpersistedPct = meanAndStd(runs.map((r) => r.unpersistedPct));
      const meanMs = meanAndStd(runs.map((r) => r.latency.meanMs));
      const p50Ms = meanAndStd(runs.map((r) => r.latency.p50Ms));
      const p95Ms = meanAndStd(runs.map((r) => r.latency.p95Ms));
      const p99Ms = meanAndStd(runs.map((r) => r.latency.p99Ms));
      const maxMs = meanAndStd(runs.map((r) => r.latency.maxMs));

      const brokerContainer = `tcc-${driver}`;
      const brokerCpu = meanAndStd(
        runs.map((r) => r.containers[brokerContainer]?.avgCpuPct ?? 0),
      );
      const brokerRam = meanAndStd(
        runs.map((r) => r.containers[brokerContainer]?.avgMemPct ?? 0),
      );

      const row = {
        driver,
        scenario: s.key,
        scenario_label: s.label,
        reps: cfg.reps,
        persisted_msg_s_mean: persistedThroughput.mean,
        persisted_msg_s_sd: persistedThroughput.sd,
        publish_msg_s_mean: publishThroughput.mean,
        publish_msg_s_sd: publishThroughput.sd,
        unpersisted_pct_mean: unpersistedPct.mean,
        unpersisted_pct_sd: unpersistedPct.sd,
        mean_ms_mean: meanMs.mean,
        mean_ms_sd: meanMs.sd,
        p50_ms_mean: p50Ms.mean,
        p50_ms_sd: p50Ms.sd,
        p95_ms_mean: p95Ms.mean,
        p95_ms_sd: p95Ms.sd,
        p99_ms_mean: p99Ms.mean,
        p99_ms_sd: p99Ms.sd,
        max_ms_mean: maxMs.mean,
        max_ms_sd: maxMs.sd,
        broker_cpu_pct_mean: brokerCpu.mean,
        broker_cpu_pct_sd: brokerCpu.sd,
        broker_ram_pct_mean: brokerRam.mean,
        broker_ram_pct_sd: brokerRam.sd,
      };

      aggregatedRows.push(row);
      suiteDetails.push({
        driver,
        scenario: s.key,
        runIds: runs.map((r) => r.runId),
        stats: row,
      });
    }

    await execFileAsync('docker', [...composeArgs, 'down', '-v', '--remove-orphans'], {
      cwd: repoRoot,
    });
  }

  const resultsDir = path.join(benchmarkRoot, 'results');
  fs.mkdirSync(resultsDir, { recursive: true });

  const jsonOut = path.join(resultsDir, `suite-${suiteTs}.json`);
  fs.writeFileSync(jsonOut, JSON.stringify(suiteDetails, null, 2), 'utf-8');

  if (aggregatedRows.length > 0) {
    const headers = Object.keys(aggregatedRows[0]);
    const csvLines = [
      headers.join(','),
      ...aggregatedRows.map((r) => headers.map((h) => r[h]).join(',')),
    ];
    const csvOut = path.join(resultsDir, `suite-${suiteTs}-stats.csv`);
    fs.writeFileSync(csvOut, csvLines.join('\n') + '\n', 'utf-8');
    console.log(`\nSaved aggregated CSV stats: ${csvOut}`);
  }

  console.log('\n=== Suite Aggregated Summary (Mean +/- SD) ===');
  console.table(
    aggregatedRows.map((r) => ({
      Driver: r.driver,
      Scenario: r.scenario,
      'Persisted (msg/s)': `${r.persisted_msg_s_mean} +/- ${r.persisted_msg_s_sd}`,
      'Mean (ms)': `${r.mean_ms_mean} +/- ${r.mean_ms_sd}`,
      'P99 (ms)': `${r.p99_ms_mean} +/- ${r.p99_ms_sd}`,
      'Unpersisted (%)': `${r.unpersisted_pct_mean} +/- ${r.unpersisted_pct_sd}`,
    })),
  );
  console.log(`Saved suite JSON: ${jsonOut}`);
}

main().catch((err) => {
  console.error('Suite failed:', err);
  process.exit(1);
});
