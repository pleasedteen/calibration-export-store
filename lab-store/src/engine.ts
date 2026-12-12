/**
 * 存储引擎
 *
 * 一致性模型：
 *  - 每个批次序列化为一帧 WAL，append + fsync 成功后才整体应用到内存并回执；
 *  - 已提交状态是不可变 Map，读请求只取一次引用，因此多键读取看到的要么是
 *    完整的批前状态，要么是完整的批后状态，绝不会读到半批；
 *  - 后台整理在提交锁之外渲染新快照段，只在发布/切换 WAL 的瞬间持锁，
 *    期间写入照常 fsync 回执；切换点之后的尾批保留在 WAL 中；
 *  - 崩溃恢复：live 快照段（baseSeq）+ WAL 中 seq > baseSeq 的完整帧幂等重放，
 *    撕裂帧直接丢弃；归档会话位置由 sessions.json 持久化，视图段不可变。
 */
import { promises as fs } from 'node:fs';
import * as path from 'node:path';
import { Mutex, atomicWriteJson, exists, compareKeys } from './common.js';
import { SegmentWriter, SegmentReader, publishSegment } from './segment.js';
import { WalWriter, scanWal, type WalEntry } from './wal.js';

export interface KvPair {
  key: string;
  value: Buffer | null; // null = 删除（墓碑）
}

export interface StoredValue {
  value: Buffer | null;
  seq: number;
}

interface Committed {
  seq: number;
  map: Map<string, StoredValue>;
}

export interface ArchiveSession {
  id: string;
  viewFile: string;
  pageSize: number;
  position: number;
  total: number;
  createdAt: number;
}

interface PersistedSession {
  id: string;
  viewFile: string;
  pageSize: number;
  position: number;
  total: number;
  createdAt: number;
}

/** 把一批键值操作编码为 WAL payload（帧格式见函数体） */
function encodeBatch(pairs: KvPair[]): Buffer {
  const parts: Buffer[] = [];
  parts.push((() => { const b = Buffer.alloc(4); b.writeUInt32LE(pairs.length); return b; })());
  for (const { key, value } of pairs) {
    const keyBuf = Buffer.from(key, 'utf8');
    parts.push(Buffer.from([value === null ? 1 : 0]));
    const kl = Buffer.alloc(4);
    kl.writeUInt32LE(keyBuf.length);
    parts.push(kl, keyBuf);
    if (value !== null) {
      const vl = Buffer.alloc(4);
      vl.writeUInt32LE(value.length);
      parts.push(vl, value);
    }
  }
  return Buffer.concat(parts);
}

function decodeBatch(payload: Buffer): KvPair[] {
  let p = 0;
  const n = payload.readUInt32LE(p); p += 4;
  const out: KvPair[] = [];
  for (let i = 0; i < n; i++) {
    const op = payload.readUInt8(p); p += 1;
    const keyLen = payload.readUInt32LE(p); p += 4;
    const key = payload.subarray(p, p + keyLen).toString('utf8'); p += keyLen;
    if (op === 1) {
      out.push({ key, value: null });
    } else {
      const valueLen = payload.readUInt32LE(p); p += 4;
      const value = Buffer.from(payload.subarray(p, p + valueLen)); p += valueLen;
      out.push({ key, value });
    }
  }
  return out;
}

export class Engine {
  private committed: Committed = { seq: 0, map: new Map() };
  private wal!: WalWriter;
  private walFrames: WalEntry[] = []; // 启动以来的完整 WAL 帧（用于整理时重写尾部）
  private readonly commitLock = new Mutex();
  private compacting = false;
  private readonly readers = new Map<string, SegmentReader>(); // viewFile -> reader
  private sessions = new Map<string, ArchiveSession>();
  private closed = false;

  private constructor(private readonly dir: string) {}

  static async open(dir: string): Promise<{ engine: Engine; tornWal: boolean }> {
    await fs.mkdir(dir, { recursive: true });
    const engine = new Engine(dir);
    await engine.cleanStaleFiles();

    // 1) 载入快照段（若存在）
    const liveFile = path.join(dir, 'live.seg');
    let baseSeq = 0;
    if (await exists(liveFile)) {
      const reader = await SegmentReader.open(liveFile);
      baseSeq = reader.baseSeq;
      for (const e of await reader.readRange(0, reader.count)) {
        if (e.value !== null) engine.committed.map.set(e.key, { value: e.value, seq: e.seq });
        else engine.committed.map.delete(e.key);
      }
      engine.committed.seq = baseSeq;
      await reader.close();
    }

    // 2) 重放 WAL 完整帧，丢弃撕裂尾部
    const { entries, torn } = await scanWal(path.join(dir, 'wal.log'));
    engine.walFrames = entries;
    for (const frame of entries) {
      if (frame.seq <= baseSeq) continue; // 幂等：快照已覆盖的部分跳过
      engine.applyFrame(frame);
    }

    engine.wal = await WalWriter.open(path.join(dir, 'wal.log'));
    await engine.loadSessions();
    return { engine, tornWal: torn };
  }

  private applyFrame(frame: WalEntry): void {
    const pairs = decodeBatch(frame.payload);
    const next = new Map(this.committed.map);
    for (const { key, value } of pairs) {
      if (value === null) next.delete(key);
      else next.set(key, { value, seq: frame.seq });
    }
    // 不可变 Map 整体交换：任何并发读拿到的都是交换前或交换后的完整快照
    this.committed = { seq: frame.seq, map: next };
  }

  /** 原子批次：整体持久化、整体可见 */
  async batch(pairs: KvPair[], batchId = `b${Date.now()}-${Math.random().toString(36).slice(2, 8)}`): Promise<{ seq: number; batchId: string }> {
    if (this.closed) throw new Error('引擎已关闭');
    const payload = encodeBatch(pairs);
    return this.commitLock.run(async () => {
      const seq = this.committed.seq + 1;
      await this.wal.append(seq, batchId, payload); // fsync 之后才继续
      this.walFrames.push({ seq, batchId, payload });
      this.applyFrame({ seq, batchId, payload });
      return { seq, batchId };
    });
  }

  /** 一次读取多个键；所有键来自同一个已提交快照，generation 即快照序号 */
  getMany(keys: string[]): { generation: number; results: Array<{ key: string; value: Buffer | null; seq: number | null }> } {
    const snap = this.committed; // 单次取引用
    return {
      generation: snap.seq,
      results: keys.map((key) => {
        const hit = snap.map.get(key);
        return hit ? { key, value: hit.value, seq: hit.seq } : { key, value: null, seq: null };
      }),
    };
  }

  get seq(): number {
    return this.committed.seq;
  }

  get keyCount(): number {
    return this.committed.map.size;
  }

  /**
   * 后台整理：锁外渲染 live 快照段，锁内原子发布并把 WAL 缩短为 cutoff 之后的尾批。
   * 返回整理前后 WAL 字节数，便于演示核对。
   */
  async compact(): Promise<{ cutoff: number; walBefore: number; walAfter: number }> {
    if (this.compacting) throw new Error('整理已在进行中');
    this.compacting = true;
    try {
      const walPath = path.join(this.dir, 'wal.log');
      const walBefore = (await fs.stat(walPath).catch(() => ({ size: 0 }))).size;

      // 锁外取快照并渲染 —— 期间写入不受阻塞，照常回执
      const snap = this.committed;
      const cutoff = snap.seq;
      const ordered = [...snap.map.entries()]
        .map(([key, sv]) => ({ key, value: sv.value, seq: sv.seq }))
        .sort((a, b) => compareKeys(a.key, b.key));

      const tmp = path.join(this.dir, `live.seg.tmp-${process.pid}-${Date.now()}`);
      const writer = await SegmentWriter.create(tmp);
      let crashDone = false;
      for (let i = 0; i < ordered.length; i++) {
        const e = ordered[i];
        await writer.append(e.key, e.value, e.seq, true);
        // 故障注入：整理渲染到约 40% 时掉电（此时写入仍在并发进行）
        if (!crashDone && process.env.CRASH_COMPACT === '1' && i >= Math.floor(ordered.length * 0.4)) {
          crashDone = true;
          process.stderr.write(`[crash-inject] 后台整理渲染至 ${i + 1}/${ordered.length} 条时异常退出\n`);
          process.exit(92);
        }
      }
      await writer.finish(cutoff);

      // 锁内发布：rename 原子；WAL 仅保留 cutoff 之后的尾批（rename 同样原子）
      await this.commitLock.run(async () => {
        await publishSegment(tmp, path.join(this.dir, 'live.seg'));
        const tail = this.walFrames.filter((f) => f.seq > cutoff);
        await this.wal.replaceWith(tail);
        this.walFrames = tail;
      });

      const walAfter = (await fs.stat(walPath).catch(() => ({ size: 0 }))).size;
      return { cutoff, walBefore, walAfter };
    } finally {
      this.compacting = false;
    }
  }

  /** 打开归档导出：把开启时刻的已提交视图固化为不可变段 */
  async openArchive(pageSize: number): Promise<{ sessionId: string; total: number }> {
    if (!Number.isInteger(pageSize) || pageSize <= 0) throw new Error('pageSize 必须为正整数');
    const snap = this.committed;
    const id = `arch-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
    const viewFile = `view-${id}.seg`;
    const ordered = [...snap.map.entries()]
      .filter(([, sv]) => sv.value !== null)
      .sort((a, b) => compareKeys(a[0], b[0]));

    const tmp = path.join(this.dir, `.${viewFile}.tmp`);
    const writer = await SegmentWriter.create(tmp);
    for (let i = 0; i < ordered.length; i++) {
      const [key, sv] = ordered[i];
      await writer.append(key, sv.value, i, true); // 视图段序号即视图内顺序号
    }
    await writer.finish(ordered.length - 1);
    await publishSegment(tmp, path.join(this.dir, viewFile));

    const session: ArchiveSession = {
      id, viewFile, pageSize, position: 0, total: ordered.length, createdAt: Date.now(),
    };
    this.sessions.set(id, session);
    await this.persistSessions();
    return { sessionId: id, total: ordered.length };
  }

  /** 读取当前未确认页；未确认前重复请求返回完全相同的记录 */
  async readPage(sessionId: string): Promise<{
    position: number;
    nextPosition: number;
    hasMore: boolean;
    records: Array<{ key: string; value: string }>;
  }> {
    const session = this.requireSession(sessionId);
    const reader = await this.getReader(session);
    const end = Math.min(session.position + session.pageSize, session.total);
    const entries = await reader.readRange(session.position, end);
    return {
      position: session.position,
      nextPosition: end,
      hasMore: end < session.total,
      records: entries.map((e) => ({ key: e.key, value: (e.value as Buffer).toString('base64') })),
    };
  }

  /** 确认一页：服务端持久化确认位置，之后才允许推进 */
  async ackPage(sessionId: string, nextPosition: number): Promise<{ position: number }> {
    const session = this.requireSession(sessionId);
    if (!Number.isInteger(nextPosition) || nextPosition < session.position || nextPosition > session.total) {
      throw new Error('非法的确认位置');
    }
    session.position = nextPosition;
    await this.persistSessions();
    return { position: session.position };
  }

  async closeArchive(sessionId: string): Promise<void> {
    const session = this.requireSession(sessionId);
    const reader = this.readers.get(session.viewFile);
    if (reader) {
      await reader.close();
      this.readers.delete(session.viewFile);
    }
    this.sessions.delete(sessionId);
    await fs.rm(path.join(this.dir, session.viewFile), { force: true });
    await this.persistSessions();
  }

  listSessions(): ArchiveSession[] {
    return [...this.sessions.values()];
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    for (const r of this.readers.values()) await r.close();
    this.readers.clear();
    await this.wal.close();
  }

  private requireSession(id: string): ArchiveSession {
    const s = this.sessions.get(id);
    if (!s) throw new Error(`归档会话不存在: ${id}`);
    return s;
  }

  private async getReader(session: ArchiveSession): Promise<SegmentReader> {
    let reader = this.readers.get(session.viewFile);
    if (!reader) {
      reader = await SegmentReader.open(path.join(this.dir, session.viewFile));
      this.readers.set(session.viewFile, reader);
    }
    return reader;
  }

  private async persistSessions(): Promise<void> {
    const data: PersistedSession[] = [...this.sessions.values()].map((s) => ({ ...s }));
    await atomicWriteJson(path.join(this.dir, 'sessions.json'), data);
  }

  private async loadSessions(): Promise<void> {
    const file = path.join(this.dir, 'sessions.json');
    if (!(await exists(file))) return;
    const data = JSON.parse(await fs.readFile(file, 'utf8')) as PersistedSession[];
    for (const d of data) {
      if (!(await exists(path.join(this.dir, d.viewFile)))) continue; // 视图未固化完的孤儿会话丢弃
      this.sessions.set(d.id, { ...d });
    }
  }

  /** 清理崩溃留下的临时段；删除 sessions.json 未引用的孤儿视图段 */
  private async cleanStaleFiles(): Promise<void> {
    const items = await fs.readdir(this.dir).catch(() => [] as string[]);
    const sessionFile = path.join(this.dir, 'sessions.json');
    let referenced = new Set<string>();
    if (await exists(sessionFile)) {
      try {
        const data = JSON.parse(await fs.readFile(sessionFile, 'utf8')) as PersistedSession[];
        referenced = new Set(data.map((d) => d.viewFile));
      } catch {
        referenced = new Set();
      }
    }
    for (const name of items) {
      if (name.endsWith('.tmp') || name.startsWith('live.seg.tmp') || name.startsWith('.view-') || name.startsWith('.wal.rewrite')) {
        await fs.rm(path.join(this.dir, name), { force: true });
      } else if (name.startsWith('view-') && name.endsWith('.seg') && !referenced.has(name)) {
        await fs.rm(path.join(this.dir, name), { force: true });
      }
    }
  }
}
