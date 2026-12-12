/**
 * 预写日志 wal.log
 *
 * 帧格式（长度前缀，小端）：
 *   [4B 帧总长 frameLen（不含该 4 字节本身）]
 *   [1B 标志位]
 *   [8B 提交序号 seq]
 *   [4B batchId 长度][batchId UTF-8]
 *   [4B payload 长度][gzip 压缩后的 payload]
 *   [32B 明文 payload 的 SHA-256]
 *
 * 一帧要么完整落盘（末尾 fsync 后才回执），要么在重启扫描时因长度不足/
 * 校验和不符被当作撕裂尾部整体丢弃 —— 持久化只完成一部分的末批不生效。
 */
import { promises as fs } from 'node:fs';
import * as path from 'node:path';
import { createHash } from 'node:crypto';
import { gzip, gunzip, fsyncDir } from './common.js';

export interface WalEntry {
  seq: number;
  batchId: string;
  payload: Buffer; // 解压后的明文（键值对批数据，由 engine 解释）
}

const FLAG_NORMAL = 0;

function serializeFrame(seq: number, batchId: string, payload: Buffer): Buffer {
  const idBuf = Buffer.from(batchId, 'utf8');
  const gz = gzip(payload);
  const digest = createHash('sha256').update(payload).digest();
  const frameLen = 1 + 8 + 4 + idBuf.length + 4 + gz.length + 32;
  const buf = Buffer.alloc(4 + frameLen);
  let p = 0;
  buf.writeUInt32LE(frameLen, p); p += 4;
  buf.writeUInt8(FLAG_NORMAL, p); p += 1;
  buf.writeBigUInt64LE(BigInt(seq), p); p += 8;
  buf.writeUInt32LE(idBuf.length, p); p += 4;
  idBuf.copy(buf, p); p += idBuf.length;
  buf.writeUInt32LE(gz.length, p); p += 4;
  gz.copy(buf, p); p += gz.length;
  digest.copy(buf, p);
  return buf;
}

export class WalWriter {
  private constructor(private readonly file: string, private handle: fs.FileHandle) {}

  static async open(file: string): Promise<WalWriter> {
    await fs.mkdir(path.dirname(file), { recursive: true });
    const handle = await fs.open(file, 'a');
    return new WalWriter(file, handle);
  }

  /** 完整追加一帧并 fsync；返回后调用方才可向客户端发成功回执 */
  async append(seq: number, batchId: string, payload: Buffer): Promise<void> {
    const frame = serializeFrame(seq, batchId, payload);

    // 故障注入：模拟写入过程中掉电 —— 长度前缀 + 半截 payload 落盘后立即退出
    if (process.env.CRASH_WAL_PARTIAL === '1' && payload.includes(Buffer.from('__torn__'))) {
      const partial = frame.subarray(0, Math.max(8, Math.floor(frame.length / 2)));
      await this.handle.write(partial);
      await this.handle.sync();
      process.stderr.write(`[crash-inject] WAL 撕裂帧已落盘 (${partial.length}/${frame.length} B)，立即退出\n`);
      process.exit(91);
    }

    await this.handle.write(frame);
    await this.handle.sync();
  }

  /**
   * 用新帧集合整体替换 WAL（整理切换后只保留 cutoff 之后的尾批）。
   * tmp + rename 保证崩溃后新旧两份 WAL 至少有一份完整可用。
   */
  async replaceWith(frames: Array<{ seq: number; batchId: string; payload: Buffer }>): Promise<void> {
    const dir = path.dirname(this.file);
    const tmp = path.join(dir, `.wal.rewrite-${process.pid}-${Date.now()}`);
    const h = await fs.open(tmp, 'w');
    for (const f of frames) await h.write(serializeFrame(f.seq, f.batchId, f.payload));
    await h.sync();
    await h.close();
    await fs.rename(tmp, this.file);
    await fsyncDir(dir);
    // 旧追加句柄指向已被替换的 inode，重新打开
    await this.handle.close();
    this.handle = await fs.open(this.file, 'a');
  }

  async close(): Promise<void> {
    await this.handle.close();
  }
}

export interface WalScanResult {
  entries: WalEntry[];
  /** 是否检测到撕裂尾部（不完整帧或校验和错误），该部分已被丢弃 */
  torn: boolean;
}

export async function scanWal(file: string): Promise<WalScanResult> {
  let buf: Buffer;
  try {
    buf = await fs.readFile(file);
  } catch {
    return { entries: [], torn: false };
  }
  const entries: WalEntry[] = [];
  let off = 0;
  let torn = false;

  while (off < buf.length) {
    // 连长度前缀都不完整
    if (buf.length - off < 4) { torn = true; break; }
    const frameLen = buf.readUInt32LE(off);
    if (frameLen <= 0 || off + 4 + frameLen > buf.length) {
      torn = true; // 帧体被截断
      break;
    }
    let p = off + 4;
    const flags = buf.readUInt8(p); p += 1;
    if (flags !== FLAG_NORMAL) { torn = true; break; }
    const seq = Number(buf.readBigUInt64LE(p)); p += 8;
    const idLen = buf.readUInt32LE(p); p += 4;
    const batchId = buf.subarray(p, p + idLen).toString('utf8'); p += idLen;
    const payloadLen = buf.readUInt32LE(p); p += 4;
    const gz = buf.subarray(p, p + payloadLen); p += payloadLen;
    const digest = buf.subarray(p, p + 32); p += 32;
    if (p !== off + 4 + frameLen) { torn = true; break; }

    let payload: Buffer;
    try {
      payload = gunzip(gz);
    } catch {
      torn = true; break;
    }
    const want = createHash('sha256').update(payload).digest();
    if (Buffer.compare(digest, want) !== 0) {
      torn = true; break;
    }
    entries.push({ seq, batchId, payload });
    off = p;
  }
  return { entries, torn };
}
