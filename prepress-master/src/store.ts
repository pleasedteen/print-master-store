import {
  mkdir,
  readFile,
  unlink,
  rename,
  access,
  stat,
} from 'node:fs/promises';
import { createHash } from 'node:crypto';
import { join } from 'node:path';
import {
  BodyReader,
  BodyWriter,
  atomicWriteJson,
  fsyncDir,
  hashChunk,
  openBodyRead,
  openBodyWrite,
  randomId,
  safeReaddir,
  sha256Hex,
} from './util.js';
import {
  ChunkMeta,
  CorruptBodyError,
  PersistedState,
  RepairMeta,
  Sidecar,
  UploadMeta,
  VersionMeta,
} from './types.js';

interface ReadHandleInternal {
  handle: string;
  versionId: number;
  blobId: string;
  size: number;
  start: number;
  end: number; // 不含
  pos: number;
  chunkSize: number;
  chunks: ChunkMeta[];
  validated: Set<number>;
  // 最近一次校验通过的分片缓存：分片只从盘上读一次，区间内多次读取直接走内存。
  cacheChunk: number;
  cacheBuf: Buffer | null;
  reader: BodyReader;
}

export interface ReadResult {
  data: Buffer;
  start: number;
  end: number;
  pos: number;
  eof: boolean;
  chunkIndex: number;
}

export class HttpError extends Error {
  constructor(
    readonly status: number,
    message: string,
    readonly code?: string,
    readonly extra?: unknown,
  ) {
    super(message);
  }
}

export class Store {
  private state!: PersistedState;
  private readonly statePath: string;
  private readonly blobsDir: string;
  private readonly stagingDir: string;
  private readonly tmpDir: string;
  private readonly sidecars = new Map<string, Sidecar>();
  private readonly handles = new Map<string, ReadHandleInternal>();
  // 修复分片内存缓冲（同进程完成修复时免再读盘）；落盘副本在 staging 供重启恢复。
  private readonly repairBuffers = new Map<string, Map<number, Buffer>>();
  private saveChain: Promise<void> = Promise.resolve();
  private readonly locks = new Map<string, Promise<unknown>>();

  /** 按键串行化（如同一分片的并发写入），避免同临时文件竞争与重复确认。 */
  private withLock<T>(key: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.locks.get(key) ?? Promise.resolve();
    const next = prev.then(fn, fn);
    this.locks.set(key, next.catch(() => undefined));
    return next;
  }

  constructor(private readonly root: string) {
    this.statePath = join(root, 'state.json');
    this.blobsDir = join(root, 'blobs');
    this.stagingDir = join(root, 'staging');
    this.tmpDir = join(root, 'tmp');
  }

  // ---------- 启动与持久化 ----------

  async init(): Promise<void> {
    await mkdir(this.blobsDir, { recursive: true });
    await mkdir(this.stagingDir, { recursive: true });
    await mkdir(this.tmpDir, { recursive: true });
    try {
      const raw = await readFile(this.statePath, 'utf8');
      this.state = JSON.parse(raw) as PersistedState;
      this.state.versions ??= [];
      this.state.uploads ??= {};
      this.state.repairs ??= {};
      this.state.seq ??= this.state.versions.reduce((m, v) => Math.max(m, v.id), 0);
    } catch {
      this.state = { seq: 0, versions: [], uploads: {}, repairs: {} };
      await this.persistState();
    }
    // 启动清理：tmp 内的半成品（装配/重命名前的临时文件）。不预读任何正文。
    for (const name of await safeReaddir(this.tmpDir)) {
      await unlink(join(this.tmpDir, name)).catch(() => undefined);
    }
    // 启动清理：staging 中无主分片。未完成上传与未完成修复的分片保留。
    const liveStaging = new Set<string>();
    for (const up of Object.values(this.state.uploads)) {
      if (up.completedVersionId === undefined) {
        for (const idx of Object.keys(up.chunks)) liveStaging.add(`${up.id}-${idx}`);
      }
    }
    for (const rp of Object.values(this.state.repairs)) {
      if (!rp.completed) {
        for (const idx of Object.keys(rp.chunks)) liveStaging.add(`repair-${rp.id}-${idx}`);
      }
    }
    for (const name of await safeReaddir(this.stagingDir)) {
      if (!liveStaging.has(name)) {
        await unlink(join(this.stagingDir, name)).catch(() => undefined);
      }
    }
  }

  /** 串行化状态落盘，避免并发写互相覆盖。 */
  private persistState(): Promise<void> {
    this.saveChain = this.saveChain.then(() => atomicWriteJson(this.statePath, this.state));
    return this.saveChain;
  }

  // ---------- 分片上传 ----------

  async createUpload(input: { name: string; totalSize: number; chunkSize: number }): Promise<UploadMeta> {
    const { name, totalSize, chunkSize } = input;
    if (!Number.isInteger(totalSize) || totalSize <= 0) throw new HttpError(400, 'totalSize 必须为正整数');
    if (!Number.isInteger(chunkSize) || chunkSize <= 0) throw new HttpError(400, 'chunkSize 必须为正整数');
    const id = randomId('up');
    const upload: UploadMeta = {
      id,
      name,
      totalSize,
      chunkSize,
      totalChunks: Math.ceil(totalSize / chunkSize),
      createdAt: new Date().toISOString(),
      chunks: {},
    };
    this.state.uploads[id] = upload;
    await this.persistState();
    return upload;
  }

  getUpload(id: string): UploadMeta {
    const up = this.state.uploads[id];
    if (!up) throw new HttpError(404, `上传 ${id} 不存在`, 'UPLOAD_NOT_FOUND');
    return up;
  }

  listUploads(): UploadMeta[] {
    return Object.values(this.state.uploads);
  }

  /**
   * 写入一个分片。
   * - 相同摘要重放：返回原结果，不产生正文写入。
   * - 同索引不同内容：409。
   */
  async putChunk(
    uploadId: string,
    index: number,
    body: Buffer,
  ): Promise<ChunkMeta & { confirmed: boolean; reused: boolean }> {
    return this.withLock(`chunk:${uploadId}:${index}`, () => this.putChunkLocked(uploadId, index, body));
  }

  private async putChunkLocked(
    uploadId: string,
    index: number,
    body: Buffer,
  ): Promise<ChunkMeta & { confirmed: boolean; reused: boolean }> {
    const up = this.getUpload(uploadId);
    if (up.completedVersionId !== undefined) throw new HttpError(409, '该上传已完成发布', 'UPLOAD_COMPLETED');
    if (!Number.isInteger(index) || index < 0 || index >= up.totalChunks) {
      throw new HttpError(400, `分片索引越界: ${index}`);
    }
    const expected = index === up.totalChunks - 1 ? up.totalSize - index * up.chunkSize : up.chunkSize;
    if (body.length !== expected) {
      throw new HttpError(400, `分片 ${index} 大小应为 ${expected}，实际 ${body.length}`);
    }
    const digest = hashChunk(body);
    const existing = up.chunks[index];
    if (existing) {
      if (existing.sha256 === digest) return { ...existing, confirmed: true, reused: true };
      throw new HttpError(409, `分片 ${index} 已存在但内容不同`, 'CHUNK_CONFLICT', {
        index,
        storedSha256: existing.sha256,
        receivedSha256: digest,
      });
    }
    const finalPath = join(this.stagingDir, `${up.id}-${index}`);
    const tmpPath = join(this.tmpDir, `${up.id}-${index}-${process.pid}-${Math.random().toString(36).slice(2)}.tmp`);
    const w = await openBodyWrite(tmpPath, 'w');
    try {
      await w.write(body);
      await w.sync();
    } finally {
      await w.close();
    }
    await rename(tmpPath, finalPath);
    await fsyncDir(this.stagingDir);
    const meta: ChunkMeta = { index, sha256: digest, size: body.length };
    up.chunks[index] = meta;
    await this.persistState();
    return { ...meta, confirmed: true, reused: false };
  }

  /** 全部分片齐后一次性装配发布为最新版；重复完成返回原结果。 */
  async completeUpload(uploadId: string): Promise<{ version: VersionMeta; reused: boolean }> {
    return this.withLock(`complete:${uploadId}`, () => this.completeUploadLocked(uploadId));
  }

  private async completeUploadLocked(uploadId: string): Promise<{ version: VersionMeta; reused: boolean }> {
    const up = this.getUpload(uploadId);
    if (up.completedVersionId !== undefined) {
      const v = this.state.versions.find((x) => x.id === up.completedVersionId);
      if (!v) throw new HttpError(500, '已发布版本元数据缺失');
      return { version: v, reused: true };
    }
    if (Object.keys(up.chunks).length !== up.totalChunks) {
      const missing: number[] = [];
      for (let i = 0; i < up.totalChunks; i++) if (!up.chunks[i]) missing.push(i);
      throw new HttpError(409, `分片未齐（${Object.keys(up.chunks).length}/${up.totalChunks}）`, 'CHUNKS_MISSING', { missing });
    }
    const blobId = randomId('blob');
    const blobPath = join(this.blobsDir, blobId);
    const tmpPath = join(this.tmpDir, `assemble-${up.id}`);
    const chunks: ChunkMeta[] = [];
    const hash = createHash('sha256');
    const w = await openBodyWrite(tmpPath, 'w');
    try {
      for (let i = 0; i < up.totalChunks; i++) {
        const meta = up.chunks[i];
        const buf = await this.readStaging(up.id, i);
        if (hashChunk(buf) !== meta.sha256) throw new HttpError(500, `暂存分片 ${i} 摘要不符，装配中止`);
        hash.update(buf);
        await w.write(buf);
        chunks.push({ index: i, sha256: meta.sha256, size: buf.length });
      }
      await w.sync();
    } finally {
      await w.close();
    }
    const overall = hash.digest('hex');
    await rename(tmpPath, blobPath);
    await fsyncDir(this.blobsDir);

    const version: VersionMeta = {
      id: ++this.state.seq,
      blobId,
      size: up.totalSize,
      chunkSize: up.chunkSize,
      sha256: overall,
      createdAt: new Date().toISOString(),
      publishedAt: new Date().toISOString(),
      deleted: false,
      corruptChunks: [],
    };
    const sidecar: Sidecar = { blobId, size: version.size, chunkSize: version.chunkSize, sha256: overall, chunks };
    await atomicWriteJson(join(this.blobsDir, `${blobId}.json`), sidecar);
    this.state.versions.push(version);
    up.completedVersionId = version.id;
    await this.persistState();
    for (let i = 0; i < up.totalChunks; i++) {
      await unlink(join(this.stagingDir, `${up.id}-${i}`)).catch(() => undefined);
    }
    return { version, reused: false };
  }

  private async readStaging(uploadId: string, index: number): Promise<Buffer> {
    const path = join(this.stagingDir, `${uploadId}-${index}`);
    const r = await openBodyRead(path);
    try {
      const size = (await r.size()).size;
      const buf = Buffer.allocUnsafe(size);
      const got = await r.readAt(buf, 0, size, 0);
      if (got !== size) throw new HttpError(500, '暂存分片短读');
      return buf;
    } finally {
      await r.close();
    }
  }

  // ---------- 版本与固定版本下载 ----------

  listVersions(includeDeleted = false): VersionMeta[] {
    return this.state.versions.filter((v) => includeDeleted || !v.deleted);
  }

  latestVersion(): VersionMeta | null {
    const live = this.state.versions.filter((v) => !v.deleted);
    return live.length ? live[live.length - 1] : null;
  }

  private visibleVersion(versionId: number): VersionMeta {
    const v = this.state.versions.find((x) => x.id === versionId);
    if (!v || v.deleted) throw new HttpError(404, `版本 ${versionId} 不存在或已删除`, 'VERSION_NOT_FOUND');
    return v;
  }

  private async loadSidecar(blobId: string): Promise<Sidecar> {
    const cached = this.sidecars.get(blobId);
    if (cached) return cached;
    const sc = JSON.parse(await readFile(join(this.blobsDir, `${blobId}.json`), 'utf8')) as Sidecar;
    this.sidecars.set(blobId, sc);
    return sc;
  }

  /**
   * 打开一次固定版本读取。版本在此时解析并固定，之后发布新版/删除均不影响本句柄。
   * start/end 为字节区间，end 不含；缺省为整版。
   */
  async openRead(versionId: number | 'latest', start?: number, end?: number): Promise<ReadHandleInternal> {
    const v =
      versionId === 'latest'
        ? this.latestVersion() ?? (() => { throw new HttpError(404, '没有可用版本'); })()
        : this.visibleVersion(versionId);
    const sc = await this.loadSidecar(v.blobId);
    const s = Math.max(0, Math.floor(start ?? 0));
    const e = Math.min(v.size, end === undefined ? v.size : Math.floor(end));
    if (s > e) throw new HttpError(416, `区间无法满足: start=${s} end=${e} size=${v.size}`);
    const path = join(this.blobsDir, v.blobId);
    await access(path);
    const reader = await openBodyRead(path);
    const h: ReadHandleInternal = {
      handle: randomId('rh'),
      versionId: v.id,
      blobId: v.blobId,
      size: v.size,
      start: s,
      end: e,
      pos: s,
      chunkSize: sc.chunkSize,
      chunks: sc.chunks,
      validated: new Set<number>(),
      cacheChunk: -1,
      cacheBuf: null,
      reader,
    };
    this.handles.set(h.handle, h);
    return h;
  }

  /**
   * 读取下一段。仅校验本次触及的分片（每分片从盘上只读一次，之后走内存缓存）。
   * 损坏时抛 CorruptBodyError，详情给出需要补传的区间，其它区间仍可另开读取。
   */
  async readHandle(handleId: string, maxBytes: number): Promise<ReadResult> {
    const h = this.handles.get(handleId);
    if (!h) throw new HttpError(404, '读取句柄不存在或已关闭', 'HANDLE_NOT_FOUND');
    if (!Number.isInteger(maxBytes) || maxBytes <= 0) throw new HttpError(400, 'maxBytes 必须为正整数');
    if (h.pos >= h.end) {
      return { data: Buffer.alloc(0), start: h.pos, end: h.pos, pos: h.pos, eof: true, chunkIndex: -1 };
    }
    const outStart = h.pos;
    const n = Math.min(maxBytes, h.end - h.pos);
    const out = Buffer.allocUnsafe(n);
    let copied = 0;
    let lastChunk = -1;
    while (copied < n) {
      const chunkIndex = Math.floor((outStart + copied) / h.chunkSize);
      await this.ensureChunkValid(h, chunkIndex);
      lastChunk = chunkIndex;
      const cStart = chunkIndex * h.chunkSize;
      const cEnd = Math.min(h.size, cStart + h.chunkSize);
      const inOff = outStart + copied - cStart;
      const take = Math.min(n - copied, cEnd - (outStart + copied));
      h.cacheBuf!.copy(out, copied, inOff, inOff + take);
      copied += take;
    }
    h.pos += n;
    return { data: out, start: outStart, end: h.pos, pos: h.pos, eof: h.pos >= h.end, chunkIndex: lastChunk };
  }

  /** 校验某分片与发布原件逐字节一致（按分片 sha256）；每分片只读一次盘。 */
  private async ensureChunkValid(h: ReadHandleInternal, chunkIndex: number): Promise<void> {
    if (h.validated.has(chunkIndex)) return;
    const meta = h.chunks[chunkIndex];
    if (!meta) throw new HttpError(500, `分片 ${chunkIndex} 元数据缺失`);
    const cStart = chunkIndex * h.chunkSize;
    const cEnd = Math.min(h.size, cStart + h.chunkSize);
    const buf = Buffer.allocUnsafe(cEnd - cStart);
    const got = await h.reader.readAt(buf, 0, buf.length, cStart);
    if (got !== buf.length) throw new HttpError(500, '正文短读，存储可能异常');
    if (sha256Hex(buf) !== meta.sha256) {
      // 登记损坏分片（持久化），重启后仍可据此续修，然后告知客户端补传区间。
      const v = this.state.versions.find((x) => x.id === h.versionId);
      if (v && !v.corruptChunks.includes(chunkIndex)) {
        v.corruptChunks.push(chunkIndex);
        await this.persistState();
      }
      throw new CorruptBodyError(`版本 ${h.versionId} 分片 ${chunkIndex} 正文损坏`, {
        chunkIndex,
        chunkStart: cStart,
        chunkEnd: cEnd,
        expectedSha256: meta.sha256,
      });
    }
    h.validated.add(chunkIndex);
    h.cacheChunk = chunkIndex;
    h.cacheBuf = buf;
  }

  /** 显式校验某字节区间（用于发现损坏并定位补传区间）。 */
  async verifyRange(versionId: number, start: number, end: number) {
    const v = this.visibleVersion(versionId);
    const h = await this.openRead(v.id, start, end);
    try {
      const first = Math.floor(start / v.chunkSize);
      const last = Math.floor((end - 1) / v.chunkSize);
      for (let c = first; c <= last; c++) await this.ensureChunkValid(h, c);
      return { ok: true, versionId: v.id, start, end };
    } finally {
      await this.closeHandle(h.handle);
    }
  }

  async closeHandle(handleId: string): Promise<void> {
    const h = this.handles.get(handleId);
    if (!h) return;
    this.handles.delete(handleId);
    await h.reader.close().catch(() => undefined);
  }

  // ---------- 删除与回收 ----------

  async deleteVersion(versionId: number): Promise<VersionMeta> {
    const v = this.visibleVersion(versionId);
    v.deleted = true;
    await this.persistState();
    return v;
  }

  /** 显式回收：释放已删除且没有任何进行中读取的正文 blob。 */
  async gc(): Promise<{ reclaimedBlobs: string[]; reclaimedBytes: number }> {
    const pinned = new Set<string>();
    for (const h of this.handles.values()) pinned.add(h.blobId);
    const reclaimedBlobs: string[] = [];
    let reclaimedBytes = 0;
    for (const v of this.state.versions) {
      if (!v.deleted || v.reclaimed || pinned.has(v.blobId)) continue;
      const blobPath = join(this.blobsDir, v.blobId);
      const sidePath = join(this.blobsDir, `${v.blobId}.json`);
      try {
        reclaimedBytes += (await stat(blobPath)).size; // stat 不是正文读，不计量
      } catch {
        // 已不存在时忽略
      }
      await unlink(blobPath).catch(() => undefined);
      await unlink(sidePath).catch(() => undefined);
      this.sidecars.delete(v.blobId);
      v.reclaimed = true;
      reclaimedBlobs.push(v.blobId);
    }
    if (reclaimedBlobs.length) await this.persistState();
    return { reclaimedBlobs, reclaimedBytes };
  }

  // ---------- 损坏修复（分片续传） ----------

  async startRepair(versionId: number): Promise<RepairMeta> {
    const v = this.visibleVersion(versionId);
    if (!v.corruptChunks.length) {
      throw new HttpError(409, `版本 ${versionId} 没有待修复的损坏分片`, 'NO_CORRUPTION');
    }
    const id = randomId('rp');
    const repair: RepairMeta = {
      id,
      versionId: v.id,
      chunkSize: v.chunkSize,
      totalChunks: Math.ceil(v.size / v.chunkSize),
      createdAt: new Date().toISOString(),
      chunks: {},
      completed: false,
    };
    this.state.repairs[id] = repair;
    await this.persistState();
    return repair;
  }

  getRepair(id: string): RepairMeta {
    const r = this.state.repairs[id];
    if (!r) throw new HttpError(404, `修复任务 ${id} 不存在`, 'REPAIR_NOT_FOUND');
    return r;
  }

  /**
   * 上传修复分片：只接受与发布原件一致的内容（分片 sha256 必须等于 sidecar 记录）。
   * 重放相同分片返回原结果；不同内容一律拒绝。
   */
  async putRepairChunk(repairId: string, chunkIndex: number, body: Buffer) {
    return this.withLock(`rchunk:${repairId}:${chunkIndex}`, () =>
      this.putRepairChunkLocked(repairId, chunkIndex, body),
    );
  }

  private async putRepairChunkLocked(repairId: string, chunkIndex: number, body: Buffer) {
    const repair = this.getRepair(repairId);
    if (repair.completed) return { reused: true, confirmed: true, completed: true, repair };
    const v = this.state.versions.find((x) => x.id === repair.versionId);
    if (!v) throw new HttpError(404, '版本不存在');
    const sc = await this.loadSidecar(v.blobId);
    const meta = sc.chunks[chunkIndex];
    if (!meta) throw new HttpError(400, `分片索引越界: ${chunkIndex}`);
    const expectedSize = chunkIndex === sc.chunks.length - 1 ? v.size - chunkIndex * v.chunkSize : v.chunkSize;
    if (body.length !== expectedSize) throw new HttpError(400, `修复分片 ${chunkIndex} 大小应为 ${expectedSize}`);
    const digest = hashChunk(body);
    if (digest !== meta.sha256) {
      throw new HttpError(409, `修复分片 ${chunkIndex} 与发布原件不一致，拒绝写入`, 'REPAIR_CONTENT_MISMATCH', {
        chunkIndex,
        expectedSha256: meta.sha256,
        receivedSha256: digest,
      });
    }
    const existing = repair.chunks[chunkIndex];
    if (existing) return { ...existing, confirmed: true, reused: true, completed: false, repair };
    // 先落 tmp，fsync 后 rename 进 staging，并在状态中确认 —— 强杀后可恢复。
    const finalPath = join(this.stagingDir, `repair-${repair.id}-${chunkIndex}`);
    const tmpPath = join(this.tmpDir, `repair-${repair.id}-${chunkIndex}-${process.pid}-${Math.random().toString(36).slice(2)}.tmp`);
    const w = await openBodyWrite(tmpPath, 'w');
    try {
      await w.write(body);
      await w.sync();
    } finally {
      await w.close();
    }
    await rename(tmpPath, finalPath);
    await fsyncDir(this.stagingDir);
    repair.chunks[chunkIndex] = { index: chunkIndex, sha256: digest, size: body.length };
    await this.persistState();
    let bufMap = this.repairBuffers.get(repair.id);
    if (!bufMap) {
      bufMap = new Map();
      this.repairBuffers.set(repair.id, bufMap);
    }
    bufMap.set(chunkIndex, body);
    return { ...repair.chunks[chunkIndex], confirmed: true, reused: false, completed: false, repair };
  }

  /** 完成修复：把确认过的分片写回原 blob，保留版本标识与发布顺序。 */
  async completeRepair(repairId: string): Promise<{ version: VersionMeta; reused: boolean }> {
    return this.withLock(`rcomplete:${repairId}`, () => this.completeRepairLocked(repairId));
  }

  private async completeRepairLocked(repairId: string): Promise<{ version: VersionMeta; reused: boolean }> {
    const repair = this.getRepair(repairId);
    const v = this.state.versions.find((x) => x.id === repair.versionId);
    if (!v) throw new HttpError(404, '版本不存在');
    if (repair.completed) return { version: v, reused: true };
    const missing = v.corruptChunks.filter((i) => !repair.chunks[i]);
    if (missing.length) throw new HttpError(409, '修复分片未齐', 'REPAIR_CHUNKS_MISSING', { missing });
    const blobPath = join(this.blobsDir, v.blobId);
    const indices = Object.keys(repair.chunks).map(Number).sort((a, b) => a - b);
    const memMap = this.repairBuffers.get(repair.id);
    const w = await openBodyWrite(blobPath, 'r+');
    try {
      for (const i of indices) {
        let buf = memMap?.get(i);
        if (!buf) {
          // 进程重启后的恢复路径：从 staging 读回修复分片。
          const path = join(this.stagingDir, `repair-${repair.id}-${i}`);
          const r = await openBodyRead(path);
          try {
            const size = (await r.size()).size;
            buf = Buffer.allocUnsafe(size);
            const got = await r.readAt(buf, 0, size, 0);
            if (got !== size) throw new HttpError(500, '修复分片短读');
          } finally {
            await r.close();
          }
        }
        if (hashChunk(buf) !== repair.chunks[i].sha256) {
          throw new HttpError(500, `修复分片 ${i} 落盘内容不符，中止`);
        }
        await w.writeAt(buf, i * v.chunkSize);
      }
      await w.sync();
    } finally {
      await w.close();
    }
    v.corruptChunks = v.corruptChunks.filter((i) => !repair.chunks[i]);
    repair.completed = true;
    await this.persistState();
    for (const i of indices) {
      await unlink(join(this.stagingDir, `repair-${repair.id}-${i}`)).catch(() => undefined);
    }
    this.repairBuffers.delete(repair.id);
    // 本进程内可能存在的旧校验结论失效。
    for (const h of this.handles.values()) {
      if (h.blobId === v.blobId) h.validated.clear();
    }
    return { version: v, reused: false };
  }

  /** 夹具接口：在 blob 上制造单字节损坏，并登记到版本元数据。 */
  async injectCorruption(versionId: number, byteOffset: number): Promise<void> {
    const v = this.visibleVersion(versionId);
    if (byteOffset < 0 || byteOffset >= v.size) throw new HttpError(400, '偏移越界');
    const blobPath = join(this.blobsDir, v.blobId);
    const w = await openBodyWrite(blobPath, 'r+');
    try {
      await w.writeAt(Buffer.from([0xff]), byteOffset);
      await w.sync();
    } finally {
      await w.close();
    }
    const c = Math.floor(byteOffset / v.chunkSize);
    if (!v.corruptChunks.includes(c)) v.corruptChunks.push(c);
    for (const h of this.handles.values()) {
      if (h.blobId === v.blobId) {
        h.validated.delete(c);
        if (h.cacheChunk === c) h.cacheBuf = null;
      }
    }
    await this.persistState();
  }

  getStateSnapshot(): PersistedState {
    return JSON.parse(JSON.stringify(this.state)) as PersistedState;
  }
}
