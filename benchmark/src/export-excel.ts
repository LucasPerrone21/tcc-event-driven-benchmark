import * as fs from 'fs';
import * as path from 'path';
import * as zlib from 'zlib';

type CellValue = string | number | null | undefined;

interface SheetInput {
  name: string;
  headers: string[];
  rows: CellValue[][];
}

interface RunJson {
  runId?: string;
  timestamp?: string;
  driver?: string;
  sensors?: number;
  connections?: number;
  qos?: number;
  targetRateMsgS?: number;
  durationSec?: number;
  publishedCount?: number;
  persistedCount?: number;
  unpersistedPct?: number;
  lossPct?: number;
  actualPublishThroughputMsgS?: number;
  funnel?: {
    publishedByGenerator?: number;
    ingestReceived?: number | null;
    ingestDiscardedInvalidJson?: number | null;
    ingestDiscardedInvalidSchema?: number | null;
    ingestDiscardedDuplicate?: number | null;
    forwardedToBus?: number | null;
    ingestPublishErrors?: number | null;
    persistenceReceived?: number | null;
    persistencePersisted?: number | null;
    persistenceAcked?: number | null;
    persistenceNacked?: number | null;
    persistencePendingInBuffer?: number | null;
    persistenceAvgFlushDurationMs?: number | null;
    influxPersistedCount?: number;
    unpersistedAfterSettle?: number;
  };
  latency?: {
    count?: number;
    minMs?: number;
    meanMs?: number;
    p50Ms?: number;
    p95Ms?: number;
    p99Ms?: number;
    maxMs?: number;
  };
  containers?: Record<
    string,
    { avgCpuPct?: number; maxCpuPct?: number; avgMemPct?: number }
  >;
}

// --- Minimal dependency-free OOXML (.xlsx) + ZIP writer ---

const CRC_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let k = 0; k < 8; k++) {
      c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    }
    table[i] = c >>> 0;
  }
  return table;
})();

function crc32(buf: Buffer): number {
  let c = 0xffffffff;
  for (let i = 0; i < buf.length; i++) {
    c = CRC_TABLE[(c ^ buf[i]) & 0xff] ^ (c >>> 8);
  }
  return (c ^ 0xffffffff) >>> 0;
}

function buildZip(files: Array<{ name: string; data: Buffer }>): Buffer {
  const localParts: Buffer[] = [];
  const centralParts: Buffer[] = [];
  let offset = 0;

  for (const file of files) {
    const nameBuf = Buffer.from(file.name, 'utf-8');
    const crc = crc32(file.data);
    const compressed = zlib.deflateRawSync(file.data);

    const localHeader = Buffer.alloc(30);
    localHeader.writeUInt32LE(0x04034b50, 0);
    localHeader.writeUInt16LE(20, 4);
    localHeader.writeUInt16LE(0, 6);
    localHeader.writeUInt16LE(8, 8); // deflate
    localHeader.writeUInt16LE(0, 10);
    localHeader.writeUInt16LE(0, 12);
    localHeader.writeUInt32LE(crc, 14);
    localHeader.writeUInt32LE(compressed.length, 18);
    localHeader.writeUInt32LE(file.data.length, 22);
    localHeader.writeUInt16LE(nameBuf.length, 26);
    localHeader.writeUInt16LE(0, 28);

    localParts.push(localHeader, nameBuf, compressed);

    const centralHeader = Buffer.alloc(46);
    centralHeader.writeUInt32LE(0x02014b50, 0);
    centralHeader.writeUInt16LE(20, 4);
    centralHeader.writeUInt16LE(20, 6);
    centralHeader.writeUInt16LE(0, 8);
    centralHeader.writeUInt16LE(8, 10);
    centralHeader.writeUInt16LE(0, 12);
    centralHeader.writeUInt16LE(0, 14);
    centralHeader.writeUInt32LE(crc, 16);
    centralHeader.writeUInt32LE(compressed.length, 20);
    centralHeader.writeUInt32LE(file.data.length, 24);
    centralHeader.writeUInt16LE(nameBuf.length, 28);
    centralHeader.writeUInt16LE(0, 30);
    centralHeader.writeUInt16LE(0, 32);
    centralHeader.writeUInt16LE(0, 34);
    centralHeader.writeUInt16LE(0, 36);
    centralHeader.writeUInt32LE(0, 38);
    centralHeader.writeUInt32LE(offset, 42);

    centralParts.push(centralHeader, nameBuf);
    offset += localHeader.length + nameBuf.length + compressed.length;
  }

  const centralDir = Buffer.concat(centralParts);
  const eocd = Buffer.alloc(22);
  eocd.writeUInt32LE(0x06054b50, 0);
  eocd.writeUInt16LE(0, 4);
  eocd.writeUInt16LE(0, 6);
  eocd.writeUInt16LE(files.length, 8);
  eocd.writeUInt16LE(files.length, 10);
  eocd.writeUInt32LE(centralDir.length, 12);
  eocd.writeUInt32LE(offset, 16);
  eocd.writeUInt16LE(0, 20);

  return Buffer.concat([...localParts, centralDir, eocd]);
}

function xmlEscape(s: string): string {
  return s
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function colLetter(colIdxZeroBased: number): string {
  let n = colIdxZeroBased + 1;
  let out = '';
  while (n > 0) {
    const rem = (n - 1) % 26;
    out = String.fromCharCode(65 + rem) + out;
    n = Math.floor((n - 1) / 26);
  }
  return out;
}

function buildWorksheetXml(sheet: SheetInput): string {
  const allRows: CellValue[][] = [sheet.headers, ...sheet.rows];
  const colWidths = sheet.headers.map((h, cIdx) => {
    let maxLen = h.length;
    for (const row of sheet.rows) {
      const val = row[cIdx];
      if (val !== null && val !== undefined) {
        const len = String(val).length;
        if (len > maxLen) maxLen = len;
      }
    }
    return Math.min(45, Math.max(10, maxLen + 3));
  });

  const colsXml = colWidths
    .map(
      (w, idx) =>
        `<col min="${idx + 1}" max="${idx + 1}" width="${w}" customWidth="1"/>`,
    )
    .join('');

  const rowsXml = allRows
    .map((row, rIdx) => {
      const isHeader = rIdx === 0;
      const cellsXml = row
        .map((val, cIdx) => {
          if (val === null || val === undefined || val === '') return '';
          const ref = `${colLetter(cIdx)}${rIdx + 1}`;
          const styleAttr = isHeader ? ' s="1"' : '';
          if (typeof val === 'number' && Number.isFinite(val)) {
            return `<c r="${ref}"${styleAttr}><v>${val}</v></c>`;
          }
          return `<c r="${ref}" t="inlineStr"${styleAttr}><is><t>${xmlEscape(String(val))}</t></is></c>`;
        })
        .join('');
      return `<row r="${rIdx + 1}">${cellsXml}</row>`;
    })
    .join('');

  return `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetViews>
    <sheetView tabSelected="1" workbookViewId="0">
      <pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/>
    </sheetView>
  </sheetViews>
  <cols>${colsXml}</cols>
  <sheetData>${rowsXml}</sheetData>
</worksheet>`;
}

function writeXlsx(sheets: SheetInput[], outputPath: string): void {
  const sheetOverrides = sheets
    .map(
      (_, i) =>
        `<Override PartName="/xl/worksheets/sheet${i + 1}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>`,
    )
    .join('');

  const contentTypes = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
  <Default Extension="xml" ContentType="application/xml"/>
  <Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
  <Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>
  ${sheetOverrides}
</Types>`;

  const rootRels = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>`;

  const workbookSheets = sheets
    .map(
      (s, i) =>
        `<sheet name="${xmlEscape(s.name.slice(0, 31))}" sheetId="${i + 1}" r:id="rId${i + 1}"/>`,
    )
    .join('');

  const workbook = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets>${workbookSheets}</sheets>
</workbook>`;

  const workbookRels = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  ${sheets
    .map(
      (_, i) =>
        `<Relationship Id="rId${i + 1}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet${i + 1}.xml"/>`,
    )
    .join('')}
  <Relationship Id="rId${sheets.length + 1}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>
</Relationships>`;

  const styles = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <fonts count="2">
    <font><sz val="11"/><name val="Calibri"/></font>
    <font><b/><sz val="11"/><color rgb="FFFFFFFF"/><name val="Calibri"/></font>
  </fonts>
  <fills count="3">
    <fill><patternFill patternType="none"/></fill>
    <fill><patternFill patternType="gray125"/></fill>
    <fill><patternFill patternType="solid"><fgColor rgb="FF1F4E78"/></patternFill></fill>
  </fills>
  <borders count="1">
    <border><left/><right/><top/><bottom/><diagonal/></border>
  </borders>
  <cellStyleXfs count="1">
    <xf numFmtId="0" fontId="0" fillId="0" borderId="0"/>
  </cellStyleXfs>
  <cellXfs count="2">
    <xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>
    <xf numFmtId="0" fontId="1" fillId="2" borderId="0" xfId="0" applyFont="1" applyFill="1"/>
  </cellXfs>
</styleSheet>`;

  const files: Array<{ name: string; data: Buffer }> = [
    { name: '[Content_Types].xml', data: Buffer.from(contentTypes, 'utf-8') },
    { name: '_rels/.rels', data: Buffer.from(rootRels, 'utf-8') },
    { name: 'xl/workbook.xml', data: Buffer.from(workbook, 'utf-8') },
    { name: 'xl/_rels/workbook.xml.rels', data: Buffer.from(workbookRels, 'utf-8') },
    { name: 'xl/styles.xml', data: Buffer.from(styles, 'utf-8') },
  ];

  sheets.forEach((s, i) => {
    files.push({
      name: `xl/worksheets/sheet${i + 1}.xml`,
      data: Buffer.from(buildWorksheetXml(s), 'utf-8'),
    });
  });

  fs.writeFileSync(outputPath, buildZip(files));
}

// --- Benchmark JSON aggregation ---

function scenarioFromRun(r: RunJson): { scenario: string; rep: number | string } {
  const runId = r.runId ?? '';
  const match = runId.match(/-(A|B|C)-r(\d+)$/);
  if (match) {
    return { scenario: match[1], rep: Number(match[2]) };
  }
  if (r.targetRateMsgS === 500) return { scenario: 'A', rep: '' };
  if (r.targetRateMsgS === 1500) return { scenario: 'B', rep: '' };
  if (r.targetRateMsgS === 5000) return { scenario: 'C', rep: '' };
  return { scenario: 'Outro', rep: '' };
}

function meanAndSd(nums: number[]): { mean: number; sd: number } {
  if (nums.length === 0) return { mean: 0, sd: 0 };
  const mean = nums.reduce((a, b) => a + b, 0) / nums.length;
  if (nums.length === 1) return { mean: Number(mean.toFixed(2)), sd: 0 };
  const variance =
    nums.reduce((acc, v) => acc + (v - mean) ** 2, 0) / (nums.length - 1);
  return {
    mean: Number(mean.toFixed(2)),
    sd: Number(Math.sqrt(variance).toFixed(2)),
  };
}

function main(): void {
  const resultsDir = path.resolve(__dirname, '..', 'results');
  if (!fs.existsSync(resultsDir)) {
    throw new Error(`Results directory not found: ${resultsDir}`);
  }

  const jsonFiles = fs
    .readdirSync(resultsDir)
    .filter(
      (f) =>
        f.endsWith('.json') &&
        !f.startsWith('suite-') &&
        !f.includes('warmup-'),
    )
    .sort();

  const runs: Array<RunJson & { scenario: string; rep: number | string; file: string }> = [];

  for (const file of jsonFiles) {
    const raw = JSON.parse(
      fs.readFileSync(path.join(resultsDir, file), 'utf-8'),
    ) as RunJson;
    if (!raw || typeof raw.driver !== 'string' || !raw.latency) continue;
    const { scenario, rep } = scenarioFromRun(raw);
    runs.push({ ...raw, scenario, rep, file });
  }

  if (runs.length === 0) {
    throw new Error('No official run JSON files found in benchmark/results.');
  }

  runs.sort((a, b) => {
    const d = (a.driver ?? '').localeCompare(b.driver ?? '');
    if (d !== 0) return d;
    const s = a.scenario.localeCompare(b.scenario);
    if (s !== 0) return s;
    return Number(a.rep || 0) - Number(b.rep || 0);
  });

  // 1. Summary sheet (Mean +/- SD by driver + scenario)
  const groups = new Map<string, typeof runs>();
  for (const r of runs) {
    const key = `${r.driver}|${r.scenario}`;
    const list = groups.get(key) ?? [];
    list.push(r);
    groups.set(key, list);
  }

  const summaryHeaders = [
    'Driver',
    'Cenário',
    'Repetições',
    'Vazão Persistida Média (msg/s)',
    'Vazão Persistida DP',
    'Vazão Publicação Média (msg/s)',
    'Vazão Publicação DP',
    'Não Persistidas Média (%)',
    'Não Persistidas DP (%)',
    'Latência Média (ms)',
    'Latência Média DP',
    'P50 Média (ms)',
    'P50 DP',
    'P95 Média (ms)',
    'P95 DP',
    'P99 Média (ms)',
    'P99 DP',
    'Máx Média (ms)',
    'Broker CPU Média (%)',
    'Broker CPU DP',
    'Broker RAM Média (%)',
    'Broker RAM DP',
    'Ingest CPU Média (%)',
    'Persist CPU Média (%)',
    'Influx CPU Média (%)',
    'Postgres CPU Média (%)',
  ];

  const summaryRows: CellValue[][] = [];
  for (const [, list] of groups) {
    const first = list[0];
    const driver = first.driver ?? '';
    const brokerName = `tcc-${driver}`;
    const persistedTput = meanAndSd(
      list.map((r) => (r.persistedCount ?? 0) / Math.max(1, r.durationSec ?? 1)),
    );
    const pubTput = meanAndSd(list.map((r) => r.actualPublishThroughputMsgS ?? 0));
    const unpersisted = meanAndSd(
      list.map((r) => r.unpersistedPct ?? r.lossPct ?? 0),
    );
    const latMean = meanAndSd(list.map((r) => r.latency?.meanMs ?? 0));
    const latP50 = meanAndSd(list.map((r) => r.latency?.p50Ms ?? 0));
    const latP95 = meanAndSd(list.map((r) => r.latency?.p95Ms ?? 0));
    const latP99 = meanAndSd(list.map((r) => r.latency?.p99Ms ?? 0));
    const latMax = meanAndSd(list.map((r) => r.latency?.maxMs ?? 0));
    const brokerCpu = meanAndSd(
      list.map((r) => r.containers?.[brokerName]?.avgCpuPct ?? 0),
    );
    const brokerRam = meanAndSd(
      list.map((r) => r.containers?.[brokerName]?.avgMemPct ?? 0),
    );
    const ingestCpu = meanAndSd(
      list.map((r) => r.containers?.['tcc-ingest-service']?.avgCpuPct ?? 0),
    );
    const persistCpu = meanAndSd(
      list.map((r) => r.containers?.['tcc-persistence-service']?.avgCpuPct ?? 0),
    );
    const influxCpu = meanAndSd(
      list.map((r) => r.containers?.['tcc-influxdb']?.avgCpuPct ?? 0),
    );
    const postgresCpu = meanAndSd(
      list.map((r) => r.containers?.['tcc-postgres']?.avgCpuPct ?? 0),
    );

    summaryRows.push([
      driver,
      first.scenario,
      list.length,
      persistedTput.mean,
      persistedTput.sd,
      pubTput.mean,
      pubTput.sd,
      unpersisted.mean,
      unpersisted.sd,
      latMean.mean,
      latMean.sd,
      latP50.mean,
      latP50.sd,
      latP95.mean,
      latP95.sd,
      latP99.mean,
      latP99.sd,
      latMax.mean,
      brokerCpu.mean,
      brokerCpu.sd,
      brokerRam.mean,
      brokerRam.sd,
      ingestCpu.mean,
      persistCpu.mean,
      influxCpu.mean,
      postgresCpu.mean,
    ]);
  }

  // 2. All official runs sheet
  const runsHeaders = [
    'Run ID',
    'Timestamp',
    'Driver',
    'Cenário',
    'Rep',
    'Sensores',
    'Conexões',
    'QoS',
    'Taxa Alvo (msg/s)',
    'Duração (s)',
    'Publicadas',
    'Persistidas',
    'Vazão Persistida (msg/s)',
    'Vazão Publicação (msg/s)',
    'Não Persistidas (%)',
    'Mín (ms)',
    'Média (ms)',
    'P50 (ms)',
    'P95 (ms)',
    'P99 (ms)',
    'Máx (ms)',
    'Broker CPU (%)',
    'Broker Pico CPU (%)',
    'Broker RAM (%)',
    'Influx CPU (%)',
  ];

  const runsRows: CellValue[][] = runs.map((r) => {
    const driver = r.driver ?? '';
    const broker = r.containers?.[`tcc-${driver}`];
    const influx = r.containers?.['tcc-influxdb'];
    const persistedTput = Number(
      ((r.persistedCount ?? 0) / Math.max(1, r.durationSec ?? 1)).toFixed(2),
    );
    return [
      r.runId ?? r.file,
      r.timestamp ?? '',
      driver,
      r.scenario,
      r.rep,
      r.sensors ?? null,
      r.connections ?? null,
      r.qos ?? null,
      r.targetRateMsgS ?? null,
      r.durationSec ?? null,
      r.publishedCount ?? null,
      r.persistedCount ?? null,
      persistedTput,
      r.actualPublishThroughputMsgS ?? null,
      r.unpersistedPct ?? r.lossPct ?? null,
      r.latency?.minMs ?? null,
      r.latency?.meanMs ?? null,
      r.latency?.p50Ms ?? null,
      r.latency?.p95Ms ?? null,
      r.latency?.p99Ms ?? null,
      r.latency?.maxMs ?? null,
      broker?.avgCpuPct ?? null,
      broker?.maxCpuPct ?? null,
      broker?.avgMemPct ?? null,
      influx?.avgCpuPct ?? null,
    ];
  });

  // 3. Funnel sheet
  const funnelHeaders = [
    'Run ID',
    'Driver',
    'Cenário',
    'Rep',
    'Publicadas Gerador',
    'Ingest Recebidas',
    'Desc. JSON Inválido',
    'Desc. Schema Inválido',
    'Desc. Duplicadas',
    'Encaminhadas Barramento',
    'Erros Publicação Barramento',
    'Persistence Recebidas',
    'Persistence Persistidas',
    'Persistence ACK',
    'Persistence NACK',
    'Pendentes Buffer',
    'Flush Médio (ms)',
    'InfluxDB Persistidas',
    'Não Persistidas (Janela)',
  ];

  const funnelRows: CellValue[][] = runs.map((r) => [
    r.runId ?? r.file,
    r.driver ?? '',
    r.scenario,
    r.rep,
    r.funnel?.publishedByGenerator ?? r.publishedCount ?? null,
    r.funnel?.ingestReceived ?? null,
    r.funnel?.ingestDiscardedInvalidJson ?? null,
    r.funnel?.ingestDiscardedInvalidSchema ?? null,
    r.funnel?.ingestDiscardedDuplicate ?? null,
    r.funnel?.forwardedToBus ?? null,
    r.funnel?.ingestPublishErrors ?? null,
    r.funnel?.persistenceReceived ?? null,
    r.funnel?.persistencePersisted ?? null,
    r.funnel?.persistenceAcked ?? null,
    r.funnel?.persistenceNacked ?? null,
    r.funnel?.persistencePendingInBuffer ?? null,
    r.funnel?.persistenceAvgFlushDurationMs ?? null,
    r.funnel?.influxPersistedCount ?? r.persistedCount ?? null,
    r.funnel?.unpersistedAfterSettle ?? null,
  ]);

  // 4. Container resources sheet
  const containerHeaders = [
    'Run ID',
    'Driver',
    'Cenário',
    'Rep',
    'Contêiner',
    'CPU Média (%)',
    'CPU Pico (%)',
    'RAM Média (%)',
  ];

  const containerRows: CellValue[][] = [];
  for (const r of runs) {
    const containers = r.containers ?? {};
    for (const [name, stats] of Object.entries(containers)) {
      containerRows.push([
        r.runId ?? r.file,
        r.driver ?? '',
        r.scenario,
        r.rep,
        name,
        stats.avgCpuPct ?? null,
        stats.maxCpuPct ?? null,
        stats.avgMemPct ?? null,
      ]);
    }
  }

  const outPath = path.join(resultsDir, 'benchmark-analise.xlsx');
  writeXlsx(
    [
      { name: 'Resumo Estatistico', headers: summaryHeaders, rows: summaryRows },
      { name: 'Rodadas Oficiais', headers: runsHeaders, rows: runsRows },
      { name: 'Funil Mensagens', headers: funnelHeaders, rows: funnelRows },
      { name: 'Recursos Conteineres', headers: containerHeaders, rows: containerRows },
    ],
    outPath,
  );

  console.log(`Excel generated: ${outPath}`);
  console.log(`Official runs exported: ${runs.length}`);
}

main();
