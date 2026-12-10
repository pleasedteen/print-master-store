import { createServer, IncomingMessage, ServerResponse } from 'node:http';
import { Store, HttpError } from './store.js';
import { CorruptBodyError } from './types.js';
import * as metrics from './metrics.js';
import { openBodyRead } from './util.js';
import { startReplicaLoop } from './replica.js';

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
  res.end(payload);
}

function readBody(req: IncomingMessage, limit = 512 * 1024 * 1024): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    req.on('data', (c: Buffer) => {
      size += c.length;
      if (size > limit) {
        reject(new HttpError(413, '请求体过大'));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

function parseJson(buf: Buffer): any {
  if (!buf.length) return {};
  try {
    return JSON.parse(buf.toString('utf8'));
  } catch {
    throw new HttpError(400, '请求体不是合法 JSON');
  }
}

/** 以流式方式把正文文件写出（64 MiB 基线不整包驻留内存），背压时等待 drain。 */
async function streamFile(res: ServerResponse, path: string, size: number, headers: Record<string, string>): Promise<void> {
  const reader = await openBodyRead(path);
  res.writeHead(200, {
    'content-type': 'application/octet-stream',
    'content-length': String(size),
    ...headers,
  });
  try {
    const buf = Buffer.allocUnsafe(4 * 1024 * 1024);
    let pos = 0;
    while (pos < size) {
      const n = await reader.readAt(buf, 0, Math.min(buf.length, size - pos), pos);
      if (n === 0) throw new Error('正文流式读取短读');
      const piece = buf.subarray(0, n);
      if (!res.write(piece)) {
        await new Promise<void>((resolve) => res.once('drain', resolve));
      }
      pos += n;
    }
  } finally {
    await reader.close();
  }
  res.end();
}

interface Route {
  method: string;
  pattern: RegExp;
  keys: string[];
  handler: (req: IncomingMessage, res: ServerResponse, params: Record<string, string>, raw: Buffer) => Promise<void>;
}

export function buildApp(store: Store) {
  const routes: Route[] = [];
  const add = (
    method: string,
    pathSpec: string,
    handler: (req: IncomingMessage, res: ServerResponse, params: Record<string, string>, raw: Buffer) => Promise<void>,
  ) => {
    const keys: string[] = [];
    const pattern = new RegExp(
      `^${pathSpec.replace(/:([a-zA-Z]+)/g, (_m, k) => {
        keys.push(k);
        return '([^/]+)';
      })}$`,
    );
    routes.push({ method, pattern, keys, handler });
  };

  // 健康检查与计量
  add('GET', '/healthz', async (_req, res) => {
    sendJson(res, 200, { ok: true });
  });
  add('GET', '/metrics', async (_req, res) => {
    sendJson(res, 200, {
      ...metrics.snapshot(),
      note: '自本进程启动累计的应用层正文/暂存正文实际读写字节；元数据不计入',
    });
  });

  // 上传
  add('POST', '/uploads', async (req, res, _p, raw) => {
    const body = parseJson(raw);
    const up = await store.createUpload({
      name: String(body.name ?? 'untitled'),
      totalSize: Number(body.totalSize),
      chunkSize: Number(body.chunkSize),
    });
    sendJson(res, 201, up);
  });
  add('GET', '/uploads', async (_req, res) => {
    sendJson(res, 200, { uploads: store.listUploads() });
  });
  add('GET', '/uploads/:id', async (_req, res, p) => {
    sendJson(res, 200, store.getUpload(p.id));
  });
  add('PUT', '/uploads/:id/chunks/:index', async (_req, res, p, raw) => {
    const result = await store.putChunk(p.id, Number(p.index), raw);
    sendJson(res, 200, result);
  });
  add('POST', '/uploads/:id/complete', async (_req, res, p) => {
    const result = await store.completeUpload(p.id);
    sendJson(res, result.reused ? 200 : 201, result.version);
  });

  // 版本
  add('GET', '/versions', async (_req, res) => {
    sendJson(res, 200, { versions: store.listVersions(false) });
  });
  add('GET', '/versions/all', async (_req, res) => {
    sendJson(res, 200, { versions: store.listVersions(true) });
  });
  add('GET', '/versions/latest', async (_req, res) => {
    const v = store.latestVersion();
    if (!v) throw new HttpError(404, '没有可用版本');
    sendJson(res, 200, v);
  });
  add('GET', '/versions/:id', async (_req, res, p) => {
    const v = store.getStateSnapshot().versions.find((x) => x.id === Number(p.id));
    if (!v) throw new HttpError(404, `版本 ${p.id} 不存在`, 'VERSION_NOT_FOUND');
    sendJson(res, 200, v);
  });
  add('DELETE', '/versions/:id', async (_req, res, p) => {
    sendJson(res, 200, await store.deleteVersion(Number(p.id)));
  });
  add('POST', '/gc', async (_req, res) => {
    sendJson(res, 200, await store.gc());
  });

  // 固定版本读取（整版 / 字节区间）
  add('POST', '/versions/:id/read', async (req, res, p, raw) => {
    const body = parseJson(raw);
    const h = await store.openRead(
      p.id === 'latest' ? 'latest' : Number(p.id),
      body.start === undefined ? undefined : Number(body.start),
      body.end === undefined ? undefined : Number(body.end),
    );
    sendJson(res, 201, {
      handle: h.handle,
      versionId: h.versionId,
      blobId: h.blobId,
      size: h.size,
      start: h.start,
      end: h.end,
    });
  });
  add('GET', '/reads/:handle/next', async (req, res, p) => {
    const url = new URL(req.url ?? '/', 'http://x');
    const maxBytes = Number(url.searchParams.get('maxBytes') ?? 65536);
    const r = await store.readHandle(p.handle, maxBytes);
    res.writeHead(200, {
      'content-type': 'application/octet-stream',
      'x-start': String(r.start),
      'x-end': String(r.end),
      'x-pos': String(r.pos),
      'x-eof': r.eof ? '1' : '0',
      'x-chunk-index': String(r.chunkIndex),
    });
    res.end(r.data);
  });
  add('DELETE', '/reads/:handle', async (_req, res, p) => {
    await store.closeHandle(p.handle);
    sendJson(res, 200, { closed: p.handle });
  });
  add('POST', '/versions/:id/verify', async (_req, res, p, raw) => {
    const body = parseJson(raw);
    sendJson(
      res,
      200,
      await store.verifyRange(Number(p.id), Number(body.start ?? 0), Number(body.end)),
    );
  });

  // 修复
  add('POST', '/versions/:id/repairs', async (_req, res, p) => {
    sendJson(res, 201, await store.startRepair(Number(p.id)));
  });
  add('GET', '/repairs/:id', async (_req, res, p) => {
    sendJson(res, 200, store.getRepair(p.id));
  });
  add('PUT', '/repairs/:id/chunks/:index', async (_req, res, p, raw) => {
    sendJson(res, 200, await store.putRepairChunk(p.id, Number(p.index), raw));
  });
  add('POST', '/repairs/:id/complete', async (_req, res, p) => {
    const r = await store.completeRepair(p.id);
    sendJson(res, r.reused ? 200 : 201, r.version);
  });

  // 离线灾备（主库侧接口；副本也可用只读的 head/receipts 观察自身状态）
  add('GET', '/replication/head', async (_req, res) => {
    const head = store.replicationHead();
    sendJson(res, 200, head);
  });
  add('GET', '/replication/receipts/:seq', async (_req, res, p) => {
    sendJson(res, 200, store.getReceipt(Number(p.seq)));
  });
  add('GET', '/replication/revpool/:sha', async (_req, res, p) => {
    const buf = await store.readRevpoolEntry(p.sha);
    res.writeHead(200, {
      'content-type': 'application/octet-stream',
      'content-length': String(buf.length),
      'x-sha256': p.sha,
    });
    res.end(buf);
  });
  add('GET', '/replication/baseline/blob', async (_req, res) => {
    const { version, path } = await store.readBaselineBlob();
    await streamFile(res, path, version.size, {
      'x-version-id': String(version.id),
      'x-blob-id': version.blobId,
      'x-sha256': version.sha256,
    });
  });
  add('GET', '/replication/revpool', async (_req, res) => {
    sendJson(res, 200, await store.revpoolInventory());
  });
  add('GET', '/replica/status', async (_req, res) => {
    const rs = store.getReplicaState();
    sendJson(res, 200, {
      replicaMode: store.isReplicaMode(),
      ...rs,
      head: store.replicationHead(),
    });
  });

  // 夹具接口：制造单字节损坏（默认关闭，ENABLE_TEST_ROUTES=1 时开放）
  if (process.env.ENABLE_TEST_ROUTES === '1') {
    add('POST', '/test/versions/:id/corrupt', async (_req, res, p, raw) => {
      const body = parseJson(raw);
      await store.injectCorruption(Number(p.id), Number(body.offset));
      sendJson(res, 200, { ok: true });
    });
  }

  const server = createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://x');
    try {
      const raw = req.method === 'GET' || req.method === 'DELETE' ? Buffer.alloc(0) : await readBody(req);
      for (const r of routes) {
        if (r.method !== req.method) continue;
        const m = r.pattern.exec(url.pathname);
        if (!m) continue;
        const params: Record<string, string> = {};
        r.keys.forEach((k, i) => (params[k] = decodeURIComponent(m[i + 1])));
        await r.handler(req, res, params, raw);
        return;
      }
      sendJson(res, 404, { error: 'NOT_FOUND', message: `无此路由: ${req.method} ${url.pathname}` });
    } catch (err) {
      if (err instanceof CorruptBodyError) {
        sendJson(res, err.httpStatus, {
          error: err.code,
          message: err.message,
          retryRange: err.detail,
        });
        return;
      }
      if (err instanceof HttpError) {
        sendJson(res, err.status, {
          error: err.code ?? 'HTTP_ERROR',
          message: err.message,
          ...(err.extra ? { detail: err.extra } : {}),
        });
        return;
      }
      const e = err as Error;
      sendJson(res, 500, { error: 'INTERNAL', message: e?.message ?? String(err) });
    }
  });

  return server;
}

async function main(): Promise<void> {
  const root = process.env.STORE_DIR ?? './data';
  const port = Number(process.env.PORT ?? 8080);
  const peer = process.env.REPLICA_PEER;
  const store = new Store(root);
  await store.init();
  if (peer) {
    // 灾备副本模式：只读服务 + 后台按回执持续追赶主库，断线自动重试。
    store.setReplicaMode();
  }
  const server = buildApp(store);
  await new Promise<void>((resolve) => server.listen(port, resolve));
  // eslint-disable-next-line no-console
  console.log(JSON.stringify({
    event: 'listening',
    port,
    storeDir: root,
    pid: process.pid,
    mode: peer ? 'replica' : 'primary',
    peer: peer ?? null,
  }));
  if (peer) startReplicaLoop(store, peer);
  const shutdown = () => {
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(1), 3000).unref();
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

// 仅在直接运行时启动；被测试 import 时不自动监听。
if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch((err) => {
    // eslint-disable-next-line no-console
    console.error(err);
    process.exit(1);
  });
}
