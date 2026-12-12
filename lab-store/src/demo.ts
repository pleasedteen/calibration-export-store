/**
 * 一键复跑：正常整理轮 + 异常退出恢复轮（自带确定性数据，无需外部依赖）
 *
 * 用法：npm run demo
 * 可选环境变量：NORMAL_PORT / CRASH_PORT 覆盖默认端口
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtemp, rm as rmrf } from 'node:fs/promises';
import * as os from 'node:os';
import * as path from 'node:path';
import { Client, waitHealthy } from './client.js';
import { PLAN, keyOf, makeValue, digestBuffers } from './data.js';
import { dirTotalBytes } from './common.js';

const SERVER_ENTRY = path.join(import.meta.dirname, 'server.js');
const PAGE_SIZE = 8; // 每页 8 条 = 1.6 MiB
const BATCH = 8;     // 每批 8 条 = 1.6 MiB（一批整体生效）
const BATCH_COUNT = PLAN.keys / BATCH;

interface RoundResult {
  name: string;
  dataDir: string;
  bytesOnDisk: number;
  files: Array<{ file: string; bytes: number }>;
}

function log(section: string, msg: string): void {
  console.log(`${'─'.repeat(72)}\n[${section}] ${msg}`);
}

async function freshDataDir(tag: string): Promise<string> {
  return mkdtemp(path.join(os.tmpdir(), `labstore-${tag}-`));
}

function spawnServer(dataDir: string, port: number, env: NodeJS.ProcessEnv = {}) {
  const logs: string[] = [];
  const child = spawn(process.execPath, [SERVER_ENTRY, dataDir, String(port)], {
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child.stdout.on('data', (d: Buffer) => logs.push(d.toString()));
  child.stderr.on('data', (d: Buffer) => logs.push(d.toString()));
  child.on('exit', (code: number | null) => { logs.push(`[child] 退出码 ${code}`); });
  return { child, logs };
}

async function stopServer(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null) return;
  child.kill('SIGTERM');
  await new Promise<void>((resolve) => {
    const t = setTimeout(() => { child.kill('SIGKILL'); resolve(); }, 3000);
    child.on('exit', () => { clearTimeout(t); resolve(); });
  });
}

async function fillDataset(c: Client, version: 1 | 2, label: string): Promise<{ batches: number; seqEnd: number }> {
  const batches: Promise<unknown>[] = [];
  let count = 0;
  for (let i = 0; i < PLAN.keys; i += BATCH) {
    const pairs = [];
    for (let j = i; j < Math.min(i + BATCH, PLAN.keys); j++) {
      pairs.push({ key: keyOf(j), value: makeValue(j, version) });
    }
    batches.push(c.batch(pairs, `${label}-batch-${count}`));
    count++;
  }
  await Promise.all(batches);
  return { batches: count, seqEnd: (await c.health()).seq };
}

/**
 * 并发读一致性（写入与后台整理重叠期间）：
 *  - 每个键的内容只能是 v1 或 v2 二者之一，绝不可能出现第三种值（半批/撕裂值）；
 *  - 同一读返回单一 generation，且观测到的 generation 单调不减；
 *  - 压测期间必须同时观测到「全 v1 快照」与「部分/全部 v2 快照」，
 *    证明读确实在批次推进过程中运行，且每次看到的都是完整批前或批后状态。
 */
async function consistencyStress(c: Client, stopAt: number): Promise<{ reads: number; violations: number }> {
  const probeIdx = [0, 7, 63, 128, 255, 319];
  const probeKeys = probeIdx.map(keyOf);
  const v1Vals = probeIdx.map((i) => makeValue(i, 1).toString('base64'));
  const v2Vals = probeIdx.map((i) => makeValue(i, 2).toString('base64'));
  let reads = 0;
  let violations = 0;
  let lastGen = -1;
  let sawAllV1 = false;
  let sawMixedOrV2 = false;
  while (Date.now() < stopAt) {
    const r = await c.get(probeKeys);
    reads++;
    if (r.generation < lastGen) violations++; // 快照代际不得倒退
    lastGen = r.generation;
    const vals = r.results.map((x) => x.value as string);
    let allV1 = true;
    let allV2 = true;
    for (let i = 0; i < vals.length; i++) {
      const isV1 = vals[i] === v1Vals[i];
      const isV2 = vals[i] === v2Vals[i];
      if (!isV1 && !isV2) violations++; // 出现了既非 v1 也非 v2 的值 => 半批/脏读
      if (!isV1) allV1 = false;
      if (!isV2) allV2 = false;
    }
    if (allV1) sawAllV1 = true;
    if (!allV1) sawMixedOrV2 = true;
  }
  if (!(sawAllV1 && sawMixedOrV2)) violations++;
  return { reads, violations };
}

let failures = 0;
function check(cond: boolean, msg: string): void {
  console.log(`  ${cond ? 'PASS' : 'FAIL'}  ${msg}`);
  if (!cond) failures++;
}

async function verifyDataset(c: Client, version: 1 | 2, sample: number): Promise<void> {
  const idxs = [...new Set(Array.from({ length: sample }, (_, k) => Math.floor((k * PLAN.keys) / sample) % PLAN.keys))];
  const r = await c.get(idxs.map(keyOf));
  check(r.results.length === idxs.length, `多键读取返回 ${r.results.length}/${idxs.length} 个键（generation=${r.generation}）`);
  let ok = true;
  for (let n = 0; n < idxs.length; n++) {
    if (r.results[n].value !== makeValue(idxs[n], version).toString('base64')) { ok = false; break; }
  }
  check(ok, `抽样 ${idxs.length} 条内容与 version=${version} 确定性数据逐字节一致`);
}

/** 开启归档并确认到 56 MiB，留下一页未确认；返回会话信息与未确认页摘要 */
async function archiveTo56MiB(c: Client): Promise<{ sessionId: string; ackedRecords: number; pendingDigest: string }> {
  const { sessionId, total } = await c.openArchive(PAGE_SIZE);
  check(total === PLAN.keys, `归档视图包含全部 ${PLAN.keys} 条逻辑记录（total=${total}）`);

  let ackedRecords = 0;
  while (ackedRecords * PLAN.valueBytes < PLAN.ackBytes) {
    const page = await c.readPage(sessionId);
    // 未确认前重读：位置、顺序、内容必须完全相同
    const again = await c.readPage(sessionId);
    check(
      JSON.stringify(again) === JSON.stringify(page),
      `未确认页重读一致（position=${page.position}，${page.records.length} 条）`,
    );
    let pageOk = true;
    for (let n = 0; n < page.records.length; n++) {
      const globalIdx = page.position + n;
      if (page.records[n].key !== keyOf(globalIdx) ||
        page.records[n].value !== makeValue(globalIdx, 1).toString('base64')) { pageOk = false; break; }
    }
    check(pageOk, `页 position=${page.position} 内容与开启时视图（v1）逐字节一致`);
    await c.ack(sessionId, page.nextPosition);
    ackedRecords = page.nextPosition;
  }
  check(
    ackedRecords * PLAN.valueBytes >= PLAN.ackBytes,
    `已确认 ${((ackedRecords * PLAN.valueBytes) / 1024 / 1024).toFixed(1)} MiB（≥56 MiB），下一页保持未确认`,
  );

  const pending = await c.readPage(sessionId);
  check(pending.position === ackedRecords && pending.records.length === PAGE_SIZE,
    `未确认页位于 position=${ackedRecords}，含 ${PAGE_SIZE} 条`);
  return { sessionId, ackedRecords, pendingDigest: digestBuffers(pending.records.map((r) => Buffer.from(r.value, 'base64'))) };
}

/** 核对归档从最后已确认位置续读，且续页仍是原视图（v1） */
async function verifyContinuation(c: Client, sessionId: string, ackedRecords: number, digest: string): Promise<void> {
  const stats = await c.stats();
  const s = stats.sessions.find((x: any) => x.id === sessionId);
  check(!!s && s.position === ackedRecords, `归档确认位置保持 ${ackedRecords}（实际=${s?.position}）`);
  const page = await c.readPage(sessionId);
  check(page.position === ackedRecords, `续页 position=${page.position} 即崩溃/覆盖前未确认页`);
  const d = digestBuffers(page.records.map((r) => Buffer.from(r.value, 'base64')));
  check(d === digest, '续页内容摘要与未确认页完全相同（原视图 v1，未被覆盖影响）');
  let ok = true;
  for (let n = 0; n < page.records.length; n++) {
    const globalIdx = page.position + n;
    if (page.records[n].key !== keyOf(globalIdx) ||
      page.records[n].value !== makeValue(globalIdx, 1).toString('base64')) { ok = false; break; }
  }
  check(ok, '续页逐键内容与 v1 确定性数据一致');
}

async function sampleDisk(result: RoundResult): Promise<void> {
  const r = await dirTotalBytes(result.dataDir);
  result.bytesOnDisk = r.total;
  result.files = r.files;
  const mib = (r.total / 1024 / 1024).toFixed(2);
  check(r.total <= PLAN.limitBytes, `全部持久化文件合计 ${mib} MiB ≤ 96 MiB（逻辑数据 64 MiB）`);
  for (const f of r.files) console.log(`    ${f.bytes.toString().padStart(10)}  ${f.file}`);
}

/** 运行期间持续轮询磁盘占用峰值（覆盖临时段与大 WAL 共存的整理窗口） */
async function withPeakDiskWatch<T>(dataDir: string, fn: () => Promise<T>): Promise<{ value: T; peakBytes: number }> {
  let peak = 0;
  let stopped = false;
  const watcher = (async () => {
    while (!stopped) {
      const r = await dirTotalBytes(dataDir);
      if (r.total > peak) peak = r.total;
      await new Promise((res) => setTimeout(res, 80));
    }
  })();
  const value = await fn();
  stopped = true;
  await watcher;
  return { value, peakBytes: peak };
}

async function runNormalRound(port: number): Promise<void> {
  log('正常轮', '启动服务（独立临时数据目录）');
  const dataDir = await freshDataDir('normal');
  const { child } = spawnServer(dataDir, port);
  const base = `http://127.0.0.1:${port}`;
  await waitHealthy(base);
  const result: RoundResult = { name: '正常轮', dataDir, bytesOnDisk: 0, files: [] };
  const c = new Client(base);

  log('正常轮', `写入 ${PLAN.keys} 条 × ${PLAN.valueBytes / 1024} KiB = 64 MiB 初始记录（v1），每批 ${BATCH} 条`);
  const fill = await fillDataset(c, 1, 'v1');
  check(fill.batches === BATCH_COUNT, `${fill.batches} 个原子批次全部收到成功回执（seq 末尾=${fill.seqEnd}）`);
  await verifyDataset(c, 1, 24);

  log('正常轮', '开启归档导出，确认前 56 MiB，留下一页未确认');
  const { sessionId, ackedRecords, pendingDigest } = await archiveTo56MiB(c);

  log('正常轮', '采集端等量覆盖（v2）与后台整理重叠，同时做并发多键读压测');
  const stressStop = Date.now() + 8000;
  const stress = consistencyStress(c, stressStop);
  const overwrite = fillDataset(c, 2, 'v2-overwrite');
  await new Promise((r) => setTimeout(r, 100));
  const watched = await withPeakDiskWatch(dataDir, async () => {
    const compactInfo = await c.request('POST', '/compact-now', {});
    const [stressResult] = await Promise.all([stress, overwrite]);
    return { compactInfo, stressResult };
  });
  const { compactInfo, stressResult } = watched.value;
  check(stressResult.violations === 0,
    `${stressResult.reads} 次并发多键读无脏读/无代际倒退，且同时观测到批前(v1)与批后(v2)完整快照`);
  check(!!compactInfo, `后台整理完成：cutoff seq=${compactInfo.cutoff}，WAL ${compactInfo.walBefore}→${compactInfo.walAfter} 字节`);
  check(watched.peakBytes <= PLAN.limitBytes,
    `整理/写入重叠窗口磁盘占用峰值 ${(watched.peakBytes / 1024 / 1024).toFixed(2)} MiB ≤ 96 MiB`);

  log('正常轮', '覆盖后：当前数据为 v2；原归档续页仍是 v1');
  await verifyDataset(c, 2, 24);
  await verifyContinuation(c, sessionId, ackedRecords, pendingDigest);

  log('正常轮', '暂停写入、整理完成后退出服务前取样磁盘（归档保持开启）');
  await c.request('POST', '/compact-now', {});
  await sampleDisk(result);
  await stopServer(child);
  await rmrf(dataDir, { recursive: true, force: true });
}

async function runCrashRound(port: number): Promise<void> {
  log('故障轮', '启动服务（先不开启崩溃注入，准备数据与快照基线）');
  const dataDir = await freshDataDir('crash');
  const base = `http://127.0.0.1:${port}`;
  const { child: srv0 } = spawnServer(dataDir, port);
  const c = new Client(base);
  await waitHealthy(base);
  const result: RoundResult = { name: '故障轮', dataDir, bytesOnDisk: 0, files: [] };

  await fillDataset(c, 1, 'v1');
  await verifyDataset(c, 1, 12);
  const { sessionId, ackedRecords, pendingDigest } = await archiveTo56MiB(c);

  log('故障轮', '完成一次整理建立 live 快照基线，然后重启并开启 CRASH_COMPACT 注入');
  await c.request('POST', '/compact-now', {});
  await stopServer(srv0);
  const { child: srv1 } = spawnServer(dataDir, port, { CRASH_COMPACT: '1' });
  await waitHealthy(base);

  log('故障轮', '再次整理与覆盖写入重叠 → 渲染中途异常退出（退出码 92）');
  const exitPromise = new Promise<number | null>((resolve) => srv1.once('exit', resolve));

  // 记录崩溃前已确认（已 fsync 回执）的批次：这些重启后必须保留
  const ackedBatches: number[] = [];
  const writer = (async () => {
    for (let b = 0; b < BATCH_COUNT; b++) {
      const pairs = [];
      for (let j = b * BATCH; j < (b + 1) * BATCH; j++) pairs.push({ key: keyOf(j), value: makeValue(j, 2) });
      try {
        await c.batch(pairs, `v2-crash-${b}`);
        ackedBatches.push(b);
      } catch {
        break; // 连接随进程退出而断开
      }
    }
  })();
  await new Promise((r) => setTimeout(r, 150)); // 让写入先于/并行于整理
  const crashWatched = await withPeakDiskWatch(dataDir, async () => {
    const compactReq = c.request('POST', '/compact-now', {}).catch((e) => e);
    await writer;
    const code = await exitPromise;
    await compactReq;
    return code;
  });
  const exitCode = crashWatched.value;
  check(crashWatched.peakBytes <= PLAN.limitBytes,
    `崩溃前整理/写入重叠窗口磁盘峰值 ${(crashWatched.peakBytes / 1024 / 1024).toFixed(2)} MiB ≤ 96 MiB`);
  check(exitCode === 92, `服务在后台整理期间异常退出（退出码=${exitCode}）`);
  const crashLogs = (srv1 as unknown as { logs?: string[] }).logs;
  if (crashLogs) console.log(`    服务端最后日志：${crashLogs.filter((l) => l.includes('crash-inject')).join('').trim()}`);
  check(ackedBatches.length > 0 && ackedBatches.length < BATCH_COUNT,
    `崩溃前 ${ackedBatches.length}/${BATCH_COUNT} 个覆盖批次已确认回执（重叠窗口真实存在）`);

  log('故障轮', '重启服务：计时开始 → ①正确当前多键结果 ②正确原导出续页 都返回');
  const t0 = Date.now();
  const { child: srv2, logs: logs2 } = spawnServer(dataDir, port);
  const c2 = new Client(base);
  await waitHealthy(base);

  const lastAckedBatch = ackedBatches[ackedBatches.length - 1];
  const firstMissingBatch = lastAckedBatch + 1;
  const probe = [
    keyOf(0), keyOf(7),                                   // 首批（已确认 → v2）
    keyOf(lastAckedBatch * BATCH),                        // 最后已确认批首键（→ v2）
    keyOf(firstMissingBatch * BATCH),                     // 未确认批首键（必须仍是 v1）
    keyOf(PLAN.keys - 1),                                 // 末尾键（→ v1）
  ];
  const r = await c2.get(probe);
  const want = [makeValue(0, 2), makeValue(7, 2),
    makeValue(lastAckedBatch * BATCH, 2),
    makeValue(firstMissingBatch * BATCH, 1),
    makeValue(PLAN.keys - 1, 1)];
  const currentOk = r.generation === BATCH_COUNT + ackedBatches.length
    && r.results.every((x, i) => x.value === want[i].toString('base64'));
  check(currentOk,
    `当前多键结果正确：已确认覆盖保留（generation=${r.generation}=${BATCH_COUNT} 初始批+${ackedBatches.length} 覆盖批），未确认批整体不可见`);
  console.log(`    启动日志：${logs2.filter((l) => l.includes('lab-store 已启动')).join('').trim()}`);

  await verifyContinuation(c2, sessionId, ackedRecords, pendingDigest);
  const elapsedMs = Date.now() - t0;
  check(elapsedMs <= 4000, `恢复总耗时 ${elapsedMs} ms ≤ 4000 ms（启动→当前多键结果 + 原导出续页）`);

  log('故障轮', '附加验证：撕裂 WAL（持久化只完成一部分的末批不得生效）');
  await stopServer(srv2);
  const { child: srv3, logs: logs3 } = spawnServer(dataDir, port, { CRASH_WAL_PARTIAL: '1' });
  const c3 = new Client(base);
  await waitHealthy(base);
  const tornKey = 'dev:0319:__torn__';
  let tornExit: number | null = null;
  const exit3 = new Promise<number | null>((resolve) => srv3.once('exit', (code) => { tornExit = code; resolve(code); }));
  try {
    // 该批次落盘一半即掉电（见 wal.ts 的 CRASH_WAL_PARTIAL 分支）
    await c3.batch([{ key: tornKey, value: makeValue(319, 2) }, { key: '__torn__', value: Buffer.from('partial-batch-marker') }], 'torn-batch');
  } catch {
    /* 预期：进程退出，连接断开 */
  }
  await exit3;
  check(tornExit === 91, `撕裂帧注入后进程退出（退出码=${tornExit}）`);

  const { child: srv4, logs: logs4 } = spawnServer(dataDir, port);
  const c4 = new Client(base);
  await waitHealthy(base);
  const tornCheck = await c4.get([tornKey, '__torn__', keyOf(0)]);
  const tornLog = logs4.some((l) => l.includes('"tornWalRecovered":true'));
  check(tornCheck.results[0].value === null && tornCheck.results[1].value === null,
    `撕裂末批整体未生效（两个键均不存在；扫描器丢弃不完整帧，tornWalRecovered=${tornLog}）`);
  check(tornCheck.results[2].value === makeValue(0, 2).toString('base64'), '撕裂帧之前已确认的批次仍然保留');

  log('故障轮', '恢复后暂停写入并整理，取样磁盘（归档保持开启、确认位置不变）');
  await c4.request('POST', '/compact-now', {});
  const statsAfter = await c4.stats();
  check(statsAfter.sessions[0]?.position === ackedRecords, `确认位置仍为 ${ackedRecords}，原导出保持开启`);
  await sampleDisk(result);
  await stopServer(srv4);
  await rmrf(dataDir, { recursive: true, force: true });
}

async function main(): Promise<void> {
  const normalPort = Number(process.env.NORMAL_PORT ?? 8081);
  const crashPort = Number(process.env.CRASH_PORT ?? 8082);
  console.log('lab-store 两轮复跑：64 MiB 逻辑记录 / 归档确认 56 MiB / 磁盘预算 96 MiB');
  await runNormalRound(normalPort);
  await runCrashRound(crashPort);
  log('总结', failures === 0 ? '全部核对通过 ✅' : `存在 ${failures} 个 FAIL 项 ❌`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error('演示异常终止：', err);
  process.exit(1);
});
