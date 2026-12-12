/** 极简 JSON over HTTP 客户端（base64 传输值） */
export class Client {
  constructor(private readonly base: string) {}

  async request(method: string, path: string, body?: unknown): Promise<any> {
    const url = new URL(path, this.base);
    const res = await fetch(url, {
      method,
      headers: body !== undefined ? { 'content-type': 'application/json' } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    const parsed = text ? JSON.parse(text) : {};
    if (!res.ok) throw new Error(`HTTP ${res.status} ${method} ${path}: ${parsed.error ?? text}`);
    return parsed;
  }

  async batch(pairs: Array<{ key: string; value: Buffer | null }>, batchId?: string): Promise<{ seq: number; batchId: string }> {
    return this.request('POST', '/batch', {
      batchId,
      pairs: pairs.map((p) => ({ key: p.key, value: p.value === null ? null : p.value.toString('base64') })),
    });
  }

  async get(keys: string[]): Promise<{ generation: number; results: Array<{ key: string; value: string | null; seq: number | null }> }> {
    return this.request('POST', '/get', { keys });
  }

  async health(): Promise<any> {
    return this.request('GET', '/health');
  }

  async stats(): Promise<any> {
    return this.request('GET', '/stats');
  }

  async openArchive(pageSize: number): Promise<{ sessionId: string; total: number }> {
    return this.request('POST', '/archive/open', { pageSize });
  }

  async readPage(sessionId: string): Promise<{ position: number; nextPosition: number; hasMore: boolean; records: Array<{ key: string; value: string }> }> {
    return this.request('GET', `/archive/${encodeURIComponent(sessionId)}/page`);
  }

  async ack(sessionId: string, nextPosition: number): Promise<{ position: number }> {
    return this.request('POST', `/archive/${encodeURIComponent(sessionId)}/ack`, { nextPosition });
  }

  async closeArchive(sessionId: string): Promise<void> {
    await this.request('POST', `/archive/${encodeURIComponent(sessionId)}/close`);
  }
}

export async function waitHealthy(base: string, timeoutMs = 10000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(new URL('/health', base));
      if (res.ok) return;
    } catch (err) {
      lastErr = err;
    }
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`服务在 ${timeoutMs}ms 内未就绪: ${String(lastErr)}`);
}
