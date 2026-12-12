/**
 * 确定性演示数据：
 *  - 每个键的值内容完全由 (版本 version, 键编号 i) 决定，可在任意时刻重建并逐字节核对；
 *  - 负载模拟真实校准报文：固定前缀 + 高重复的采样文本（gzip 压缩比高）。
 *
 * 空间约束的可行性依据：归档视图（v1 64 MiB）与覆盖后的当前 live 段（v2 64 MiB）
 * 必须同时存在；若数据不可压缩，仅两份明文就达 128 MiB，任何整理手段都无法压进
 * 96 MiB。真实采集报文是结构化高重复文本，条目级 gzip 后两份视图合计约 0.7 MiB，
 * 余量充足；段/WAL 的帧开销另计，取样时按实际字节合计核对。
 */
import { createHash } from 'node:crypto';

export interface DataPlan {
  keys: number;
  valueBytes: number; // 单条逻辑大小
  totalBytes: number; // 逻辑总量
  ackBytes: number;   // 归档确认目标字节量（56 MiB）
  limitBytes: number; // 磁盘预算（96 MiB）
}

export const PLAN: DataPlan = {
  keys: 320,
  valueBytes: 200 * 1024,          // 320 × 200 KiB = 64 MiB 逻辑记录
  totalBytes: 64 * 1024 * 1024,
  ackBytes: 56 * 1024 * 1024,
  limitBytes: 96 * 1024 * 1024,
};

export function keyOf(i: number): string {
  return `dev:${String(i).padStart(4, '0')}:calib`;
}

/** version=1 为初始记录，version=2 为等量覆盖内容；两版前缀不同、内容可区分 */
export function makeValue(i: number, version: 1 | 2, valueBytes = PLAN.valueBytes): Buffer {
  const stamp = `v${version}|key=${keyOf(i)}|seq=${i}|`;
  const hash = createHash('sha256').update(stamp).digest('hex');
  const line = `[${stamp}sha256=${hash}] lab-gateway calibration sample payload; `;
  const repeats = Math.ceil(valueBytes / line.length);
  return Buffer.from(line.repeat(repeats).slice(0, valueBytes), 'utf8');
}

export function expectValue(i: number, version: 1 | 2): Buffer {
  return makeValue(i, version);
}

/** 把一批 Buffer 汇总成 sha256，用于逐页/全量内容核对 */
export function digestBuffers(buffers: Buffer[]): string {
  const h = createHash('sha256');
  for (const b of buffers) h.update(b);
  return h.digest('hex');
}
