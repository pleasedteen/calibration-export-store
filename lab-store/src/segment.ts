/**
 * 段文件格式（live 快照段与归档视图段共用）：
 *
 *   重复 N 次的条目帧：
 *     [4B 帧长度(含 keyLen/valueLen, 不含自身)]
 *     [1B 标志位: bit0=墓碑, bit1=value 已 gzip]
 *     [4B keyLen][keyLen B 键(UTF-8)]
 *     [4B valueLen][valueLen B 值(可选 gzip)]
 *   尾部：
 *     [8B 起始序号 seq(由调用方赋予含义；视图段填对应键在视图中的序号)]
 *     [4B 条目数]
 *     [8B 索引长度][JSON 索引: [{o:帧起始偏移, k:键, s:序号}]]
 *     [8B 索引长度副本]
 *     [4B magic = 0x53454731  ("SEG1")]
 *
 * 段一旦写完即不可变。读端先从文件末尾 12 字节找 magic 与索引长度，
 * 再回退读取索引与其前 20 字节头区。
 */
import { promises as fs } from 'node:fs';
import * as path from 'node:path';
import { gzip, gunzip, fsyncDir } from './common.js';

export const SEG_MAGIC = 0x53454731; // 'SEG1'
const FLAG_TOMBSTONE = 0x01;
const FLAG_GZIPPED = 0x02;

export interface IndexEntry {
  o: number; // 帧起始偏移
  k: string; // 键
  s: number; // 序号（live 段=提交序号；视图段=视图内顺序号）
}

export class SegmentWriter {
  private handle: fs.FileHandle;
  private offset = 0;
  private count = 0;
  private readonly index: IndexEntry[] = [];

  private constructor(handle: fs.FileHandle) {
    this.handle = handle;
  }

  static async create(file: string): Promise<SegmentWriter> {
    const dir = path.dirname(file);
    await fs.mkdir(dir, { recursive: true });
    const handle = await fs.open(file, 'w');
    return new SegmentWriter(handle);
  }

  /** 写一条；value 为 null 表示墓碑 */
  async append(key: string, value: Buffer | null, seq: number, compress: boolean): Promise<void> {
    const keyBuf = Buffer.from(key, 'utf8');
    const flags: number[] = [value === null ? FLAG_TOMBSTONE : 0];
    let valueBuf: Buffer;
    if (value === null) {
      valueBuf = Buffer.alloc(0);
    } else if (compress) {
      valueBuf = gzip(value);
      flags[0] |= FLAG_GZIPPED;
    } else {
      valueBuf = value;
    }
    const frameLen = 1 + 4 + keyBuf.length + 4 + valueBuf.length;
    const head = Buffer.alloc(4);
    head.writeUInt32LE(frameLen);
    this.index.push({ o: this.offset, k: key, s: seq });
    await this.handle.write(head);
    await this.handle.write(Buffer.from(flags));
    const kl = Buffer.alloc(4);
    kl.writeUInt32LE(keyBuf.length);
    await this.handle.write(kl);
    await this.handle.write(keyBuf);
    const vl = Buffer.alloc(4);
    vl.writeUInt32LE(valueBuf.length);
    await this.handle.write(vl);
    if (valueBuf.length) await this.handle.write(valueBuf);
    this.offset += 4 + frameLen;
    this.count++;
  }

  /** 写尾部索引并 fsync；baseSeq 含义见文件头注释 */
  async finish(baseSeq: number): Promise<void> {
    const indexJson = Buffer.from(JSON.stringify(this.index), 'utf8');
    const tail = Buffer.alloc(8 + 4 + 8 + indexJson.length + 8 + 4);
    let p = 0;
    tail.writeBigUInt64LE(BigInt(baseSeq), p); p += 8;
    tail.writeUInt32LE(this.count, p); p += 4;
    tail.writeBigUInt64LE(BigInt(indexJson.length), p); p += 8;
    indexJson.copy(tail, p); p += indexJson.length;
    tail.writeBigUInt64LE(BigInt(indexJson.length), p); p += 8;
    tail.writeUInt32LE(SEG_MAGIC, p);
    await this.handle.write(tail);
    await this.handle.sync();
    await this.handle.close();
  }
}

export interface RawEntry {
  key: string;
  value: Buffer | null;
  seq: number;
}

export class SegmentReader {
  private constructor(
    private readonly handle: fs.FileHandle,
    private readonly size: number,
    readonly baseSeq: number,
    readonly count: number,
    readonly index: IndexEntry[],
  ) {}

  static async open(file: string): Promise<SegmentReader> {
    const handle = await fs.open(file, 'r');
    const st = await handle.stat();
    const size = st.size;
    // 末尾 12 字节固定为 [8B 索引长度][4B magic]
    if (size < 12 + 12) throw new Error(`段文件过短: ${file}`);
    const tail = Buffer.alloc(12);
    await handle.read(tail, 0, 12, size - 12);
    if (tail.readUInt32LE(8) !== SEG_MAGIC) throw new Error(`段文件 magic 错误: ${file}`);
    const indexLen = Number(tail.readBigUInt64LE(0));
    // JSON 之前的头区共 20 字节：[8B baseSeq][4B count][8B indexLen 副本]
    const indexStart = size - 12 - indexLen;
    const headBuf = Buffer.alloc(20);
    await handle.read(headBuf, 0, 20, indexStart - 20);
    const baseSeq = Number(headBuf.readBigUInt64LE(0));
    const count = headBuf.readUInt32LE(8);
    const indexBuf = Buffer.alloc(indexLen);
    await handle.read(indexBuf, 0, indexLen, indexStart);
    const index = JSON.parse(indexBuf.toString('utf8')) as IndexEntry[];
    return new SegmentReader(handle, size, baseSeq, count, index);
  }

  /** 按索引位置读取一条完整记录 */
  private async readAt(ie: IndexEntry): Promise<RawEntry> {
    const head = Buffer.alloc(4);
    await this.handle.read(head, 0, 4, ie.o);
    const frameLen = head.readUInt32LE(0);
    const frame = Buffer.alloc(frameLen);
    await this.handle.read(frame, 0, frameLen, ie.o + 4);
    let p = 0;
    const flags = frame.readUInt8(p); p += 1;
    const keyLen = frame.readUInt32LE(p); p += 4;
    const key = frame.subarray(p, p + keyLen).toString('utf8'); p += keyLen;
    const valueLen = frame.readUInt32LE(p); p += 4;
    let value: Buffer | null = null;
    if (!(flags & FLAG_TOMBSTONE)) {
      const raw = frame.subarray(p, p + valueLen);
      value = flags & FLAG_GZIPPED ? gunzip(raw) : Buffer.from(raw);
    }
    return { key, value, seq: ie.s };
  }

  /** 视图/快照顺序读取：[start, end) 的索引区间 */
  async readRange(start: number, end: number): Promise<RawEntry[]> {
    const out: RawEntry[] = [];
    for (let i = start; i < end; i++) out.push(await this.readAt(this.index[i]));
    return out;
  }

  async close(): Promise<void> {
    await this.handle.close();
  }

  get fileSize(): number {
    return this.size;
  }
}

/** 把临时段原子替换为目标段名，并让目录项落盘 */
export async function publishSegment(tmpFile: string, destFile: string): Promise<void> {
  await fs.rename(tmpFile, destFile);
  await fsyncDir(path.dirname(destFile));
}
