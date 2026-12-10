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
  DeleteReceipt,
  PersistedState,
  PublishReceipt,
  RepairMeta,
  ReplicaState,
  ReplicationReceipt,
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
  private readonly revpoolDir: string;
  private readonly sidecars = new Map<string, Sidecar>();
  private readonly handles = new Map<string, ReadHandleInternal>();
  // 修复分片内存缓冲（同进程完成修复时免再读盘）；落盘副本在 staging 供重启恢复。
  private readonly repairBuffers = new Map<string, Map<number, Buffer>>();
  private saveChain: Promise<void> = Promise.resolve();
  private readonly locks = new Map<string, Promise<unknown>>();
  /** 副本模式：禁用主库侧写入语义（上传/删除/GC/修复写入），数据只能由回执驱动。 */
  private replicaMode = false;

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
    this.revpoolDir = join(root, 'revpool');
  }

  /** 路径与外部模块（副本同步器）共享。 */
  get rootPath(): string {
    return this.root;
  }

  get blobsRoot(): string {
    return this.blobsDir;
  }

  blobPath(blobId: string): string {
    return join(this.blobsDir, blobId);
  }

  sidecarPath(blobId: string): string {
    return join(this.blobsDir, `${blobId}.json`);
  }

  revpoolPath(sha256: string): string {
    return join(this.revpoolDir, sha256);
  }

  setReplicaMode(): void {
    this.replicaMode = true;
  }

  isReplicaMode(): boolean {
    return this.replicaMode;
  }

  // ---------- 启动与持久化 ----------

  async init(): Promise<void> {
    await mkdir(this.blobsDir, { recursive: true });
    await mkdir(this.stagingDir, { recursive: true });
    await mkdir(this.tmpDir, { recursive: true });
    await mkdir(this.revpoolDir, { recursive: true });
    try {
      const raw = await readFile(this.statePath, 'utf8');
      this.state = JSON.parse(raw) as PersistedState;
      this.state.versions ??= [];
      this.state.uploads ??= {};
      this.state.repairs ??= {};
      this.state.seq ??= this.state.versions.reduce((m, v) => Math.max(m, v.id), 0);
      if (!this.state.replication) this.state.replication = { log: [] };
      this.state.replication.log ??= [];
      if (!this.state.replica) {
        this.state.replica = {
          bootstrapped: false,
          baseVersionId: 0,
          appliedSeq: 0,
          baselineBytesFetched: 0,
          bytesFetched: 0,
        };
      }
    } catch {
      this.state = {
        seq: 0,
        versions: [],
        uploads: {},
        repairs: {},
        replication: { log: [] },
        replica: { bootstrapped: false, baseVersionId: 0, appliedSeq: 0, baselineBytesFetched: 0, bytesFetched: 0 },
      };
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
    this.assertPrimary();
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
    this.assertPrimary();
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
    // 全局发布锁：保证版本 id 与灾备回执 seq 的分配顺序确定且连续。
    return this.withLock('publish', () => this.completeUploadLocked(uploadId));
  }

  private async completeUploadLocked(uploadId: string): Promise<{ version: VersionMeta; reused: boolean }> {
    this.assertPrimary();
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

    // 灾备增量池：内容寻址，只存“相对基线发生变化”的分片。
    // 基线（首个发布版本）本身以完整 blob 经 /replication/baseline 提供，且永不回收，
    // 因此基线不入池 —— 保证覆盖全部恢复点的增量材料体积只随改动量增长（本场景 ≤1 MiB）。
    const liveVersions = this.state.versions;
    const isFirstPublish = liveVersions.length === 0;
    let baseSidecar: Sidecar | null = null;
    if (!isFirstPublish) {
      const baseVersion = liveVersions[0];
      baseSidecar = await this.loadSidecar(baseVersion.blobId);
      if (baseSidecar.chunkSize !== version.chunkSize) {
        throw new HttpError(409, '新版本分片大小与基线不一致，无法生成增量回执', 'CHUNK_SIZE_MISMATCH');
      }
      for (let i = 0; i < chunks.length; i++) {
        const meta = chunks[i];
        const unchanged = baseSidecar.chunks[i] && baseSidecar.chunks[i].sha256 === meta.sha256;
        if (!unchanged) {
          await this.populateRevpool(blobPath, i, version.chunkSize, version.size, meta.sha256);
        }
      }
    }

    // 灾备回执：只追加，seq 连续；与版本同一次原子状态落盘对外可见。
    const receipt: PublishReceipt = {
      seq: this.state.replication!.log.length + 1,
      type: 'PUBLISH',
      at: new Date().toISOString(),
      baseVersionId: isFirstPublish ? version.id : liveVersions[0].id,
      version: JSON.parse(JSON.stringify(version)) as VersionMeta,
      chunkSize: version.chunkSize,
      totalSize: version.size,
      overallSha256: overall,
      chunks: chunks.map((c) => ({ sha256: c.sha256, size: c.size })),
    };
    this.state.replication!.log.push(receipt);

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

  // ---------- 灾备：主库增量池与回执日志 ----------

  /**
   * 把 blob 中指定分片按内容寻址写入 revpool/<sha256>。
   * 已存在（同 sha256）直接跳过：多版本共用同一改动分片时只存一份，重放也不重复写。
   */
  private async populateRevpool(
    blobPath: string,
    chunkIndex: number,
    chunkSize: number,
    totalSize: number,
    expectedSha256: string,
  ): Promise<void> {
    const finalPath = this.revpoolPath(expectedSha256);
    try {
      await access(finalPath);
      return;
    } catch {
      // 不存在才写入
    }
    const cStart = chunkIndex * chunkSize;
    const cEnd = Math.min(totalSize, cStart + chunkSize);
    const reader = await openBodyRead(blobPath);
    const buf = Buffer.allocUnsafe(cEnd - cStart);
    try {
      const got = await reader.readAt(buf, 0, buf.length, cStart);
      if (got !== buf.length) throw new HttpError(500, '增量池提取短读');
    } finally {
      await reader.close();
    }
    if (sha256Hex(buf) !== expectedSha256) throw new HttpError(500, '增量池提取摘要不符');
    const tmpPath = join(this.tmpDir, `rev-${expectedSha256}-${process.pid}-${Math.random().toString(36).slice(2)}.tmp`);
    const w = await openBodyWrite(tmpPath, 'w');
    try {
      await w.write(buf);
      await w.sync();
    } finally {
      await w.close();
    }
    await rename(tmpPath, finalPath);
    await fsyncDir(this.revpoolDir);
  }

  /** 回执日志位点（副本据此判断是否已追平）。 */
  replicationHead(): { lastSeq: number; count: number } {
    const log = this.state.replication?.log ?? [];
    return { lastSeq: log.length, count: log.length };
  }

  /** 读取单笔回执；seq 越界返回 404。 */
  getReceipt(seq: number): ReplicationReceipt {
    const log = this.state.replication?.log ?? [];
    if (!Number.isInteger(seq) || seq <= 0 || seq > log.length) {
      throw new HttpError(404, `回执 ${seq} 不存在`, 'RECEIPT_NOT_FOUND', { lastSeq: log.length });
    }
    return log[seq - 1];
  }

  /** 读取增量池分片原始字节；缺失返回 404。 */
  async readRevpoolEntry(sha256: string): Promise<Buffer> {
    if (!/^[0-9a-f]{64}$/.test(sha256)) throw new HttpError(400, '非法的增量分片摘要');
    const path = this.revpoolPath(sha256);
    try {
      await access(path);
    } catch {
      throw new HttpError(404, `增量分片 ${sha256} 不存在`, 'REVPOOL_ENTRY_NOT_FOUND');
    }
    const r = await openBodyRead(path);
    try {
      const { size } = await r.size();
      const buf = Buffer.allocUnsafe(size);
      const got = await r.readAt(buf, 0, size, 0);
      if (got !== size) throw new HttpError(500, '增量分片短读');
      if (sha256Hex(buf) !== sha256) throw new HttpError(500, '增量分片落盘摘要不符');
      return buf;
    } finally {
      await r.close();
    }
  }

  /** 基线（首个发布版本）正文；基线 blob 永不参与回收，因此始终可读。 */
  async readBaselineBlob(): Promise<{ version: VersionMeta; path: string }> {
    const first = this.state.versions[0];
    if (!first) throw new HttpError(404, '尚无发布版本，基线不可用', 'BASELINE_NOT_READY');
    const path = this.blobPath(first.blobId);
    try {
      await access(path);
    } catch {
      throw new HttpError(409, '基线正文不可读', 'BASELINE_NOT_READY');
    }
    return { version: first, path };
  }

  /** 灾备附件清点：增量池全部条目与字节数（用于 1 MiB 材料约束验收）。 */
  async revpoolInventory(): Promise<{ entries: { sha256: string; size: number }[]; totalBytes: number; count: number }> {
    const entries: { sha256: string; size: number }[] = [];
    let totalBytes = 0;
    for (const name of await safeReaddir(this.revpoolDir)) {
      if (!/^[0-9a-f]{64}$/.test(name)) continue;
      const s = await stat(join(this.revpoolDir, name)).catch(() => null);
      if (!s) continue;
      entries.push({ sha256: name, size: s.size });
      totalBytes += s.size;
    }
    entries.sort((a, b) => a.sha256.localeCompare(b.sha256));
    return { entries, totalBytes, count: entries.length };
  }

  // ---------- 灾备：副本侧状态与装配（回执驱动，幂等） ----------

  getReplicaState(): ReplicaState {
    return this.state.replica!;
  }

  hasVersion(versionId: number): boolean {
    return this.state.versions.some((v) => v.id === versionId);
  }

  getVersionOrThrow(versionId: number): VersionMeta {
    const v = this.state.versions.find((x) => x.id === versionId);
    if (!v) throw new HttpError(500, `副本缺少版本 ${versionId}`);
    return v;
  }

  /** 供副本同步器加载 sidecar（只读）。 */
  async loadSidecarExternal(blobId: string): Promise<Sidecar> {
    return this.loadSidecar(blobId);
  }

  /**
   * 登记基线版本并确保副本处于已引导状态（原地更新 replica 对象，不替换引用）。
   * 首次引导：appliedSeq=1（回执 1 即基线 PUBLISH）；
   * 重启恢复：保留已持久化的 appliedSeq/计量，绝不回退追赶进度。
   */
  async commitReplicaBootstrap(version: VersionMeta, baselineBytesFetched: number): Promise<ReplicaState> {
    if (!this.state.versions.some((v) => v.id === version.id)) {
      this.state.versions.push(version);
      if (version.id > this.state.seq) this.state.seq = version.id;
    }
    const rs = this.state.replica!;
    if (!rs.bootstrapped) {
      rs.bootstrapped = true;
      rs.baseVersionId = version.id;
      rs.appliedSeq = 1; // 回执 1 即基线 PUBLISH，已通过整版下载应用
      rs.baselineBytesFetched = baselineBytesFetched;
      rs.bootstrappedAt = new Date().toISOString();
    } else if (rs.baseVersionId === 0) {
      rs.baseVersionId = version.id;
    }
    await this.persistState();
    return rs;
  }

  /** 登记一笔 PUBLISH 回执装配出的新版本，并推进 appliedSeq（同一原子状态写）。 */
  async commitReplicaVersion(version: VersionMeta, appliedSeq: number, bytesFetched: number): Promise<ReplicaState> {
    if (!this.state.versions.some((v) => v.id === version.id)) {
      // 保持发布顺序：按 id 插入（回执按序应用，正常即追加）。
      let pos = this.state.versions.length;
      for (let i = 0; i < this.state.versions.length; i++) {
        if (this.state.versions[i].id > version.id) { pos = i; break; }
      }
      this.state.versions.splice(pos, 0, version);
      if (version.id > this.state.seq) this.state.seq = version.id;
    }
    this.state.replica!.appliedSeq = appliedSeq;
    this.state.replica!.bytesFetched = bytesFetched;
    await this.persistState();
    return this.state.replica!;
  }

  /** 应用 DELETE 回执：仅置删除标记，正文保留；重复回执幂等。 */
  async markReplicaDeleted(versionId: number, appliedSeq: number, bytesFetched: number): Promise<ReplicaState> {
    const v = this.state.versions.find((x) => x.id === versionId);
    if (v) v.deleted = true;
    this.state.replica!.appliedSeq = appliedSeq;
    this.state.replica!.bytesFetched = bytesFetched;
    await this.persistState();
    return this.state.replica!;
  }

  /** 已应用回执的纯游标推进（重投跳过路径）。 */
  async advanceReplicaSeq(appliedSeq: number): Promise<ReplicaState> {
    this.state.replica!.appliedSeq = appliedSeq;
    await this.persistState();
    return this.state.replica!;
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

  /** 副本模式下拒绝一切主库侧写操作；副本数据只能由回执驱动。 */
  private assertPrimary(): void {
    if (this.replicaMode) {
      throw new HttpError(405, '灾备副本为只读：数据变更只能通过主库回执同步', 'REPLICA_READ_ONLY');
    }
  }

  async deleteVersion(versionId: number): Promise<VersionMeta> {
    this.assertPrimary();
    const v = this.visibleVersion(versionId);
    v.deleted = true;
    // 灾备回执：删除事件逐笔记录，副本重连后据此置删除标记（正文在副本侧保留）。
    const receipt: DeleteReceipt = {
      seq: this.state.replication!.log.length + 1,
      type: 'DELETE',
      at: new Date().toISOString(),
      versionId: v.id,
    };
    this.state.replication!.log.push(receipt);
    await this.persistState();
    return v;
  }

  /** 显式回收：释放已删除且没有任何进行中读取的正文 blob。 */
  async gc(): Promise<{ reclaimedBlobs: string[]; reclaimedBytes: number }> {
    this.assertPrimary();
    const pinned = new Set<string>();
    for (const h of this.handles.values()) pinned.add(h.blobId);
    // 基线（首个发布版本）blob 是增量体系的共享底座，即使被删除也永不回收；
    // revpool/ 是独立目录，本方法从不触碰。
    const baselineBlobId = this.state.versions[0]?.blobId;
    const reclaimedBlobs: string[] = [];
    let reclaimedBytes = 0;
    for (const v of this.state.versions) {
      if (!v.deleted || v.reclaimed || pinned.has(v.blobId)) continue;
      if (v.blobId === baselineBlobId) continue;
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
    this.assertPrimary();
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
    this.assertPrimary();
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
    this.assertPrimary();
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
    this.assertPrimary();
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
