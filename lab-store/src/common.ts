import { promises as fs } from 'node:fs';
import * as path from 'node:path';
import { gzipSync, gunzipSync } from 'node:zlib';

/** 简单的异步互斥锁：保证 WAL 追加/交换、整理切换这类临界区串行 */
export class Mutex {
  private chain: Promise<unknown> = Promise.resolve();

  async run<T>(fn: () => Promise<T>): Promise<T> {
    const current = this.chain;
    const next = current.then(fn, fn);
    this.chain = next.catch(() => undefined);
    return next;
  }
}

export function gzip(buf: Buffer): Buffer {
  return gzipSync(buf);
}

export function gunzip(buf: Buffer): Buffer {
  return gunzipSync(buf);
}

export function fsyncDir(dir: string): Promise<void> {
  return fs.open(dir, 'r').then(async (h) => {
    await h.sync();
    await h.close();
  });
}

/** 原子 JSON 落盘：tmp + rename + 目录 fsync */
export async function atomicWriteJson(file: string, obj: unknown): Promise<void> {
  const dir = path.dirname(file);
  await fs.mkdir(dir, { recursive: true });
  const tmp = path.join(dir, `.${path.basename(file)}.tmp-${process.pid}-${Date.now()}`);
  await fs.writeFile(tmp, JSON.stringify(obj));
  await fs.rename(tmp, file);
  await fsyncDir(dir);
}

export async function exists(p: string): Promise<boolean> {
  try {
    await fs.access(p);
    return true;
  } catch {
    return false;
  }
}

/** 递归统计目录下所有常规文件的字节长度合计 */
export async function dirTotalBytes(dir: string): Promise<{ total: number; files: Array<{ file: string; bytes: number }> }> {
  const out: Array<{ file: string; bytes: number }> = [];
  async function walk(d: string): Promise<void> {
    const items = await fs.readdir(d, { withFileTypes: true });
    for (const it of items) {
      const full = path.join(d, it.name);
      if (it.isDirectory()) await walk(full);
      else if (it.isFile()) {
        const st = await fs.stat(full);
        out.push({ file: path.relative(dir, full), bytes: st.size });
      }
    }
  }
  if (await exists(dir)) await walk(dir);
  out.sort((a, b) => a.file.localeCompare(b.file));
  return { total: out.reduce((s, f) => s + f.bytes, 0), files: out };
}

export function utf8(s: string): Buffer {
  return Buffer.from(s, 'utf8');
}

/** 与归档段一致的键序：UTF-8 字节序 */
export function compareKeys(a: string, b: string): number {
  return Buffer.compare(utf8(a), utf8(b));
}
