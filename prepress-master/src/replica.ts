/**
 * 离线灾备副本：同一二进制以 REPLICA_PEER 模式运行。
 *
 * 同步分两阶段：
 *   1. 基线：从主库下载首个发布版本的完整 blob + sidecar，作为本地 blobs/ 中的
 *      不可变基线正文；副本本地所有后续版本都按“基线未改分片 + 增量池覆盖分片”组装。
 *   2. 回执追赶：逐笔拉取主库只追加回执日志（PUBLISH/DELETE）。
 *      - PUBLISH：内容寻址拉取缺失增量分片到本地 revpool/（已存在则跳过，重投不产生
 *        新正文），再原子装配新版本 blob、写入 sidecar、原样登记版本元数据。
 *      - DELETE：仅置删除标记，不触碰任何正文。
 * 每笔回执的全部正文与元数据落盘（fsync + 原子状态替换）后才推进 appliedSeq；
 * 强杀重启后从 appliedSeq+1 继续，已处理回执重放为纯幂等跳过，不会多发版本。
 */
import { createHash } from 'node:crypto';
import {
  access,
  mkdir,
  rename,
  unlink,
} from 'node:fs/promises';
import { join } from 'node:path';
import {
  PublishReceipt,
  ReceiptRef,
  ReplicaState,
  ReplicationReceipt,
  Sidecar,
  VersionMeta,
} from './types.js';
import { Store } from './store.js';
import {
  atomicWriteJson,
  fsyncDir,
  hashChunk,
  openBodyRead,
  openBodyWrite,
  sha256Hex,
} from './util.js';

export interface ReplicaSyncResult {
  bootstrapped: boolean;
  applied: number[];
  skipped: number[];
  /** 本次同步新增拉取的增量分片 sha256（附件实际新增项）。 */
  fetchedRefs: string[];
  appliedSeq: number;
  baselineBytesFetched: number;
  bytesFetched: number;
  caughtUp: boolean;
  /** 主库当前回执日志末尾序号。 */
  primaryLastSeq: number;
}

export class ReplicaClient {
  private readonly revpoolDir: string;
  private readonly tmpDir: string;

  constructor(
    private readonly store: Store,
    private readonly peer: string,
    /** 每笔回执成功提交（状态已原子落盘）后的回调；测试用于在精确位点注入强杀。 */
    private readonly onReceiptApplied?: (seq: number) => void,
  ) {
    this.revpoolDir = join(store.rootPath, 'revpool');
    this.tmpDir = join(store.rootPath, 'tmp');
  }

  private http(path: string, init?: { method?: string; body?: Buffer }): Promise<{ status: number; buf: Buffer }> {
    return fetch(`${this.peer}${path}`, {
      method: init?.method ?? 'GET',
      body: init?.body as BodyInit | undefined,
    }).then(async (res) => ({ status: res.status, buf: Buffer.from(await res.arrayBuffer()) }));
  }

  private async getJson<T>(path: string): Promise<T> {
    const r = await this.http(path);
    if (r.status !== 200) throw new Error(`主库请求失败 GET ${path}: HTTP ${r.status} ${r.buf.toString('utf8').slice(0, 200)}`);
    return JSON.parse(r.buf.toString('utf8')) as T;
  }

  /** 同步入口：可重复调用；已取得基线则只做追赶。 */
  async syncOnce(): Promise<ReplicaSyncResult> {
    await mkdir(this.revpoolDir, { recursive: true });
    const result: ReplicaSyncResult = {
      bootstrapped: false,
      applied: [],
      skipped: [],
      fetchedRefs: [],
      appliedSeq: 0,
      baselineBytesFetched: 0,
      bytesFetched: 0,
      caughtUp: false,
      primaryLastSeq: 0,
    };
    const rs = this.store.getReplicaState();
    if (!rs.bootstrapped) {
      await this.bootstrap(rs, result);
      result.bootstrapped = true;
    }
    await this.catchUp(rs, result);
    result.appliedSeq = rs.appliedSeq;
    result.baselineBytesFetched = rs.baselineBytesFetched;
    result.bytesFetched = rs.bytesFetched;
    return result;
  }

  // ---------- 阶段 1：基线 ----------

  private async bootstrap(rs: ReplicaState, result: ReplicaSyncResult): Promise<void> {
    // 主库没有任何回执（尚无发布版本）时，基线尚不可得。
    const head = await this.safeGetHead();
    if (!head || head.lastSeq === 0) return;
    const first = await this.getJson<ReplicationReceipt>(`/replication/receipts/1`);
    if (first.type !== 'PUBLISH') throw new Error('回执 1 必须是 PUBLISH（基线发布）');
    const baseline = first as PublishReceipt;

    // 幂等：强杀可能发生在基线 blob 已落盘但状态未推进时，先探测再决定是否下载。
    const baselineVersion = baseline.version;
    const blobPath = this.store.blobPath(baselineVersion.blobId);
    if (await this.pathExists(blobPath)) {
      // 重启恢复短路：blob/sidecar 已在盘上，只补登记状态；拉取计量沿用持久化值，不重算。
      const sidePath = this.store.sidecarPath(baselineVersion.blobId);
      if (!(await this.pathExists(sidePath))) {
        const sidecar: Sidecar = {
          blobId: baselineVersion.blobId,
          size: baseline.totalSize,
          chunkSize: baseline.chunkSize,
          sha256: baseline.overallSha256,
          chunks: baseline.chunks.map((c, i) => ({ index: i, sha256: c.sha256, size: c.size })),
        };
        await atomicWriteJson(sidePath, sidecar);
      }
      await this.store.commitReplicaBootstrap({ ...baselineVersion, corruptChunks: [] }, rs.baselineBytesFetched || baseline.totalSize);
      rs.bootstrapped = true;
      rs.baseVersionId = baseline.baseVersionId;
      // appliedSeq 沿用持久化值（重启可能已追赶过若干回执，不可回退到 1）。
      return;
    }
    {
      const tmpPath = join(this.tmpDir, `bootstrap-${baselineVersion.blobId}-${process.pid}-${Math.random().toString(36).slice(2)}.tmp`);
      let received = 0;
      const res = await fetch(`${this.peer}/replication/baseline/blob`);
      if (!res.ok || !res.body) throw new Error(`基线正文下载失败: HTTP ${res.status}`);
      const hasher = createHash('sha256');
      const w = await openBodyWrite(tmpPath, 'w');
      try {
        const reader = res.body.getReader();
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          const part = Buffer.from(value);
          hasher.update(part);
          await w.write(part);
          received += part.length;
        }
        await w.sync();
      } finally {
        await w.close();
      }
      if (received !== baseline.totalSize) {
        await unlink(tmpPath).catch(() => undefined);
        throw new Error(`基线正文短读: ${received}/${baseline.totalSize}`);
      }
      // 整体 sha256 必须与回执一致，防止传输损坏进入副本。
      if (hasher.digest('hex') !== baseline.overallSha256) {
        await unlink(tmpPath).catch(() => undefined);
        throw new Error('基线正文摘要与回执不符');
      }
      await rename(tmpPath, blobPath);
      await fsyncDir(this.store.blobsRoot);
      rs.baselineBytesFetched += received;
      result.baselineBytesFetched = received;
    }

    const sidePath = this.store.sidecarPath(baselineVersion.blobId);
    if (!(await this.pathExists(sidePath))) {
      const sidecar: Sidecar = {
        blobId: baselineVersion.blobId,
        size: baseline.totalSize,
        chunkSize: baseline.chunkSize,
        sha256: baseline.overallSha256,
        chunks: baseline.chunks.map((c, i) => ({ index: i, sha256: c.sha256, size: c.size })),
      };
      await atomicWriteJson(sidePath, sidecar);
    }

    // 基线版本元数据原样登记（版本 id、发布顺序、时间戳与主库一致）；
    // 回执 1（基线 PUBLISH）随整版下载一并视为已应用，appliedSeq=1。
    await this.store.commitReplicaBootstrap(
      { ...baselineVersion, corruptChunks: [] },
      rs.baselineBytesFetched,
    );
    rs.bootstrapped = true;
    rs.baseVersionId = baseline.baseVersionId;
    rs.appliedSeq = 1;
  }

  // ---------- 阶段 2：回执追赶 ----------

  private async catchUp(rs: ReplicaState, result: ReplicaSyncResult): Promise<void> {
    const head = await this.safeGetHead();
    if (!head) throw new Error('无法读取主库回执位点');
    result.primaryLastSeq = head.lastSeq;
    if (!rs.bootstrapped) {
      // 主库尚无可发布内容：无活可干，不算异常（副本可离线等待）。
      result.caughtUp = head.lastSeq === 0;
      return;
    }
    let seq = rs.appliedSeq + 1;
    while (seq <= head.lastSeq) {
      const receipt = await this.getJson<ReplicationReceipt>(`/replication/receipts/${seq}`);
      if (receipt.seq !== seq) throw new Error(`回执序号不连续: 期望 ${seq}，实际 ${receipt.seq}`);
      // 重投防护：已应用（版本已存在/已删除）的回执在 apply 内部幂等跳过，不重复产生版本。
      if (receipt.type === 'PUBLISH') {
        await this.applyPublish(rs, receipt, result);
      } else {
        await this.applyDelete(rs, receipt, result);
      }
      // 该回执的全部正文与状态均已 fsync + 原子落盘，回调可在精确位点安全强杀。
      this.onReceiptApplied?.(seq);
      seq++;
    }
    result.caughtUp = true;
  }

  /**
   * 应用一笔 PUBLISH 回执：
   * 1) 内容寻址补齐增量分片（revpool 已存在则跳过 —— 重投不新增任何正文/版本）；
   * 2) 原子装配新版本 blob（未改分片读基线 blob，改动分片读 revpool）；
   * 3) 写 sidecar、登记版本元数据，全部落盘后才推进 appliedSeq。
   */
  private async applyPublish(rs: ReplicaState, receipt: PublishReceipt, result: ReplicaSyncResult): Promise<void> {
    // 幂等：版本已存在（上次在状态推进后被杀）则只确保游标到位，不重复装配、不重复拉取。
    if (this.store.hasVersion(receipt.version.id)) {
      result.skipped.push(receipt.seq);
      const committed = await this.store.advanceReplicaSeq(Math.max(rs.appliedSeq, receipt.seq));
      rs.appliedSeq = committed.appliedSeq;
      return;
    }

    const baselineVersion = this.store.getVersionOrThrow(rs.baseVersionId);
    const baselineSidecar = await this.store.loadSidecarExternal(baselineVersion.blobId);

    // 1) 增量分片内容寻址下载。只下载“相对基线发生变化”的分片：
    //    未改分片在主库增量池中本就不存在，它们直接取自本地基线 blob。
    for (let i = 0; i < receipt.chunks.length; i++) {
      const ref = receipt.chunks[i];
      const baseMeta = baselineSidecar.chunks[i];
      if (baseMeta && baseMeta.sha256 === ref.sha256) continue; // 未改：基线即来源
      const poolPath = this.poolPath(ref.sha256);
      if (await this.pathExists(poolPath)) continue; // 内容寻址去重，重投不重复拉取
      const r = await this.http(`/replication/revpool/${ref.sha256}`);
      if (r.status === 404) throw new Error(`主库增量分片缺失: ${ref.sha256}`);
      if (r.status !== 200) throw new Error(`增量分片下载失败 ${ref.sha256}: HTTP ${r.status}`);
      if (r.buf.length !== ref.size) throw new Error(`增量分片长度不符: ${ref.sha256}`);
      const digest = sha256Hex(r.buf);
      if (digest !== ref.sha256) throw new Error(`增量分片摘要不符: ${ref.sha256}`);
      const tmpPath = join(this.tmpDir, `rev-${ref.sha256}-${process.pid}-${Math.random().toString(36).slice(2)}.tmp`);
      const w = await openBodyWrite(tmpPath, 'w');
      try {
        await w.write(r.buf);
        await w.sync();
      } finally {
        await w.close();
      }
      await rename(tmpPath, poolPath);
      await fsyncDir(this.revpoolDir);
      rs.bytesFetched += r.buf.length;
      result.fetchedRefs.push(ref.sha256);
    }

    // 2) 装配新版本 blob。改动分片取增量池，未改分片取基线同位置分片。
    const blobPath = this.store.blobPath(receipt.version.blobId);
    const tmpAssemble = join(this.tmpDir, `assemble-replica-${receipt.version.blobId}-${process.pid}-${Math.random().toString(36).slice(2)}.tmp`);
    const baseReader = await openBodyRead(this.store.blobPath(baselineVersion.blobId));
    const out = await openBodyWrite(tmpAssemble, 'w');
    const overall = createHash('sha256');
    try {
      for (let i = 0; i < receipt.chunks.length; i++) {
        const ref: ReceiptRef = receipt.chunks[i];
        const baseMeta = baselineSidecar.chunks[i];
        let buf: Buffer;
        if (baseMeta && baseMeta.sha256 === ref.sha256) {
          // 未改分片：直接取基线同位置分片（不产生增量材料）。
          const cStart = i * receipt.chunkSize;
          const cEnd = Math.min(receipt.totalSize, cStart + receipt.chunkSize);
          buf = Buffer.allocUnsafe(cEnd - cStart);
          const got = await baseReader.readAt(buf, 0, buf.length, cStart);
          if (got !== buf.length) throw new Error('基线分片短读');
        } else {
          buf = await this.readPool(ref);
        }
        if (hashChunk(buf) !== ref.sha256) throw new Error(`版本 ${receipt.version.id} 分片 ${i} 装配前摘要不符`);
        overall.update(buf);
        await out.write(buf);
      }
      await out.sync();
    } finally {
      await out.close();
      await baseReader.close();
    }
    if (overall.digest('hex') !== receipt.overallSha256) {
      await unlink(tmpAssemble).catch(() => undefined);
      throw new Error(`版本 ${receipt.version.id} 装配整体摘要与回执不符`);
    }
    await rename(tmpAssemble, blobPath);
    await fsyncDir(this.store.blobsRoot);

    // 3) sidecar 与版本元数据（原样复制，版本 id/顺序/时间戳保持主库口径）。
    const sidecar: Sidecar = {
      blobId: receipt.version.blobId,
      size: receipt.totalSize,
      chunkSize: receipt.chunkSize,
      sha256: receipt.overallSha256,
      chunks: receipt.chunks.map((c, i) => ({ index: i, sha256: c.sha256, size: c.size })),
    };
    await atomicWriteJson(this.store.sidecarPath(receipt.version.blobId), sidecar);
    const version: VersionMeta = { ...receipt.version, corruptChunks: [] };
    const committed = await this.store.commitReplicaVersion(version, receipt.seq, rs.bytesFetched);
    rs.appliedSeq = committed.appliedSeq;
    rs.bytesFetched = committed.bytesFetched;
    result.applied.push(receipt.seq);
  }

  private async applyDelete(rs: ReplicaState, receipt: ReplicationReceipt & { type: 'DELETE' }, result: ReplicaSyncResult): Promise<void> {
    // 幂等：删除标记可重复置；正文一律保留（灾备副本不做回收）。
    const committed = await this.store.markReplicaDeleted(receipt.versionId, receipt.seq, rs.bytesFetched);
    rs.appliedSeq = committed.appliedSeq;
    rs.bytesFetched = committed.bytesFetched;
    result.applied.push(receipt.seq);
  }

  // ---------- 辅助 ----------

  private poolPath(sha256: string): string {
    return join(this.revpoolDir, sha256);
  }

  private async readPool(ref: ReceiptRef): Promise<Buffer> {
    const r = await openBodyRead(this.poolPath(ref.sha256));
    try {
      const { size } = await r.size();
      const buf = Buffer.allocUnsafe(size);
      const got = await r.readAt(buf, 0, size, 0);
      if (got !== size) throw new Error('增量分片短读');
      return buf;
    } finally {
      await r.close();
    }
  }

  private async pathExists(path: string): Promise<boolean> {
    try {
      await access(path);
      return true;
    } catch {
      return false;
    }
  }

  private async safeGetHead(): Promise<{ lastSeq: number } | null> {
    try {
      return await this.getJson<{ lastSeq: number }>('/replication/head');
    } catch {
      return null;
    }
  }
}

/**
 * 副本模式启动：持续在后台追赶主库，断线自动重试；离线期间本地读取接口照常服务。
 * 测试开关（仅环境变量控制，不改变正常语义）：
 *   REPLICA_AUTOSYNC=0       只启动只读服务，不发起任何同步（用于冻结在某个回执位点观察）
 *   REPLICA_CRASH_AFTER_SEQ=N 同步中一旦把第 N 笔回执落盘，立即 SIGKILL 强退（模拟中途强杀）
 */
export function startReplicaLoop(store: Store, peer: string): void {
  if (process.env.REPLICA_AUTOSYNC === '0') {
    // eslint-disable-next-line no-console
    console.log(JSON.stringify({ event: 'replica-sync-disabled' }));
    return;
  }
  const crashAfterSeq = Number(process.env.REPLICA_CRASH_AFTER_SEQ ?? 0);
  // 逐笔回执提交后立即触发：保证强杀恰好停在指定 seq，而不是整个追赶批次之后。
  const onReceiptApplied = (seq: number): void => {
    if (crashAfterSeq > 0 && seq === crashAfterSeq) {
      // 该回执的全部正文与状态已 fsync + 原子落盘，强退不丢任何已确认进度。
      // eslint-disable-next-line no-console
      console.log(JSON.stringify({ event: 'replica-crash-injected', seq }));
      process.kill(process.pid, 'SIGKILL');
    }
  };
  const client = new ReplicaClient(store, peer, onReceiptApplied);
  let stopped = false;
  const loop = async (): Promise<void> => {
    while (!stopped) {
      try {
        const r = await client.syncOnce();
        // eslint-disable-next-line no-console
        console.log(JSON.stringify({
          event: 'replica-sync',
          bootstrapped: r.bootstrapped,
          applied: r.applied,
          skipped: r.skipped,
          fetchedRefs: r.fetchedRefs.length,
          appliedSeq: r.appliedSeq,
          primaryLastSeq: r.primaryLastSeq,
          bytesFetched: r.bytesFetched,
          caughtUp: r.caughtUp,
        }));
        // 崩溃位点为回执 1（基线）时，崩溃发生在 bootstrap 内的逐笔语义同等位置。
        if (crashAfterSeq === 1 && r.bootstrapped) {
          onReceiptApplied(1);
        }
      } catch (err) {
        // eslint-disable-next-line no-console
        console.log(JSON.stringify({ event: 'replica-sync-error', message: (err as Error).message }));
      }
      await new Promise((r) => setTimeout(r, 500));
    }
  };
  void loop();
  process.on('SIGINT', () => { stopped = true; });
  process.on('SIGTERM', () => { stopped = true; });
}
