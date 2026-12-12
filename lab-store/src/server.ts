/**
 * 本地 HTTP 接口（无第三方依赖，仅用 node:http）
 *
 *   POST /batch                 原子批量写入
 *     body: { "batchId"?: string, "pairs": [{"key":"k","value":"<base64 或 null>"}] }
 *   POST /get  或 GET /get?keys=k1,k2   一次读取多个键（同快照）
 *     body: { "keys": ["k1","k2"] }
 *   POST /archive/open          开启分页归档导出
 *     body: { "pageSize": 100 }
 *   GET  /archive/:id/page      读取当前未确认页（未 ack 前重读结果一致）
 *   POST /archive/:id/ack       确认一页
 *     body: { "nextPosition": 100 }
 *   POST /archive/:id/close     关闭归档（删除视图段）
 *   GET  /health                健康检查
 *   GET  /stats                 会话与序号信息
 *
 * 值统一使用 base64 字符串传输；null 表示删除。
 */
import * as http from 'node:http';
import { URL } from 'node:url';
import { Engine, type KvPair } from './engine.js';

function send(res: http.ServerResponse, code: number, obj: unknown): void {
  const body = Buffer.from(JSON.stringify(obj), 'utf8');
  res.writeHead(code, { 'content-type': 'application/json; charset=utf-8', 'content-length': body.length });
  res.end(body);
}

async function readJson(req: http.IncomingMessage): Promise<any> {
  const chunks: Buffer[] = [];
  for await (const c of req) chunks.push(c as Buffer);
  if (!chunks.length) return {};
  return JSON.parse(Buffer.concat(chunks).toString('utf8'));
}

function toPairs(raw: any): KvPair[] {
  if (!raw || !Array.isArray(raw.pairs)) throw new Error('pairs 必须为数组');
  return raw.pairs.map((p: any, i: number) => {
    if (typeof p?.key !== 'string' || p.key.length === 0) throw new Error(`pairs[${i}].key 非法`);
    if (p.value === null || p.value === undefined) return { key: p.key, value: null };
    if (typeof p.value !== 'string') throw new Error(`pairs[${i}].value 必须为 base64 字符串或 null`);
    return { key: p.key, value: Buffer.from(p.value, 'base64') };
  });
}

export async function startServer(dataDir: string, port: number): Promise<{ server: http.Server; engine: Engine; tornWal: boolean }> {
  const { engine, tornWal } = await Engine.open(dataDir);
  const server = http.createServer((req, res) => {
    void (async () => {
      try {
        const u = new URL(req.url ?? '/', 'http://localhost');
        const route = u.pathname;
        const method = req.method ?? 'GET';

        if (route === '/health' && method === 'GET') {
          return send(res, 200, { ok: true, seq: engine.seq, keys: engine.keyCount });
        }

        if (route === '/stats' && method === 'GET') {
          return send(res, 200, {
            seq: engine.seq,
            keys: engine.keyCount,
            sessions: engine.listSessions().map((s) => ({
              id: s.id, position: s.position, total: s.total, pageSize: s.pageSize, viewFile: s.viewFile,
            })),
          });
        }

        if (route === '/batch' && method === 'POST') {
          const body = await readJson(req);
          const pairs = toPairs(body);
          const r = await engine.batch(pairs, body.batchId);
          return send(res, 200, { ok: true, ...r, applied: pairs.length });
        }

        if (route === '/get' && (method === 'POST' || method === 'GET')) {
          let keys: string[];
          if (method === 'POST') {
            const body = await readJson(req);
            if (!Array.isArray(body.keys)) throw new Error('keys 必须为数组');
            keys = body.keys.map((k: unknown) => String(k));
          } else {
            keys = (u.searchParams.get('keys') ?? '').split(',').filter(Boolean);
          }
          const r = engine.getMany(keys);
          return send(res, 200, {
            generation: r.generation,
            results: r.results.map((x) => ({
              key: x.key,
              seq: x.seq,
              value: x.value === null ? null : x.value.toString('base64'),
            })),
          });
        }

        if (route === '/compact-now' && method === 'POST') {
          const r = await engine.compact();
          return send(res, 200, { ok: true, ...r });
        }

        if (route === '/archive/open' && method === 'POST') {
          const body = await readJson(req);
          const r = await engine.openArchive(Number(body.pageSize ?? 100));
          return send(res, 200, { ok: true, ...r });
        }

        const pageMatch = route.match(/^\/archive\/([^/]+)\/page$/);
        if (pageMatch && method === 'GET') {
          const r = await engine.readPage(pageMatch[1]);
          return send(res, 200, r);
        }

        const ackMatch = route.match(/^\/archive\/([^/]+)\/ack$/);
        if (ackMatch && method === 'POST') {
          const body = await readJson(req);
          const r = await engine.ackPage(ackMatch[1], Number(body.nextPosition));
          return send(res, 200, { ok: true, ...r });
        }

        const closeMatch = route.match(/^\/archive\/([^/]+)\/close$/);
        if (closeMatch && method === 'POST') {
          await engine.closeArchive(closeMatch[1]);
          return send(res, 200, { ok: true });
        }

        send(res, 404, { error: `无此路由: ${method} ${route}` });
      } catch (err) {
        send(res, 400, { error: err instanceof Error ? err.message : String(err) });
      }
    })();
  });

  await new Promise<void>((resolve) => server.listen(port, '127.0.0.1', resolve));
  return { server, engine, tornWal };
}

async function main(): Promise<void> {
  const dataDir = process.argv[2] ?? './data';
  const port = Number(process.argv[3] ?? process.env.PORT ?? 8080);
  const { server, engine, tornWal } = await startServer(dataDir, port);
  console.log(JSON.stringify({
    msg: 'lab-store 已启动',
    port,
    dataDir,
    seq: engine.seq,
    keys: engine.keyCount,
    tornWalRecovered: tornWal,
  }));

  let shuttingDown = false;
  const shutdown = (signal: string): void => {
    if (shuttingDown) return;
    shuttingDown = true;
    process.stderr.write(`[server] 收到 ${signal}，关闭中...\n`);
    server.close(() => {
      // 先等引擎（含 fsync）完全关闭，再退出进程
      engine.close()
        .then(() => process.exit(0))
        .catch((err) => { console.error(err); process.exit(1); });
    });
  };
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));
}

// 仅在作为入口模块运行时启动服务（被 demo import 时不启动）
if (process.argv[1] && import.meta.url === new URL(`file://${process.argv[1]}`).href) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
