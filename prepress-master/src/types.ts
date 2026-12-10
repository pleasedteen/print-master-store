/** 持久化在 state.json 中的领域类型。 */

export interface ChunkMeta {
  index: number;
  /** 该分片发布时原件的 sha256（hex）。 */
  sha256: string;
  size: number;
}

export interface VersionMeta {
  id: number;
  blobId: string;
  size: number;
  chunkSize: number;
  /** 发布时原件整体 sha256（hex）。 */
  sha256: string;
  createdAt: string;
  publishedAt: string;
  /** 逻辑删除标记；删除后新请求立即不可见。 */
  deleted: boolean;
  /** 正文 blob 是否已被显式回收（元数据保留用于审计与版本顺序）。 */
  reclaimed?: boolean;
  /** 已确认的损坏分片索引（由读取校验发现）。 */
  corruptChunks: number[];
}

export interface UploadMeta {
  id: string;
  name: string;
  totalSize: number;
  chunkSize: number;
  totalChunks: number;
  createdAt: string;
  /** 已确认落盘的分片索引 -> 摘要。 */
  chunks: Record<number, ChunkMeta>;
  /** 已完成发布的版本号（完成后用于幂等返回原结果）。 */
  completedVersionId?: number;
}

export interface RepairMeta {
  id: string;
  versionId: number;
  chunkSize: number;
  totalChunks: number;
  createdAt: string;
  /** 已确认落盘的修复分片。 */
  chunks: Record<number, ChunkMeta>;
  /** 已修复完成（幂等返回原结果）。 */
  completed: boolean;
}

export interface PersistedState {
  seq: number;
  versions: VersionMeta[];
  uploads: Record<string, UploadMeta>;
  repairs: Record<string, RepairMeta>;
  /** 主库：灾备回执日志（只追加，序号单调）。 */
  replication?: ReplicationState;
  /** 副本：灾备同步状态。 */
  replica?: ReplicaState;
}

// ---------- 离线灾备（回执 / 增量池 / 副本状态） ----------

export type ReceiptType = 'PUBLISH' | 'DELETE';

/** 回执内对一个分片的内容寻址引用（sha256 即增量池文件名）。 */
export interface ReceiptRef {
  sha256: string;
  size: number;
}

export interface PublishReceipt {
  seq: number;
  type: 'PUBLISH';
  at: string;
  /** 基线版本 id（首个发布版本；副本据此从基线 blob 取未改分片）。 */
  baseVersionId: number;
  /** 新版本完整元数据（版本 id、发布顺序、摘要原样复制到副本）。 */
  version: VersionMeta;
  chunkSize: number;
  totalSize: number;
  overallSha256: string;
  /** 新版本每个分片的内容寻址引用，顺序即分片顺序。 */
  chunks: ReceiptRef[];
}

export interface DeleteReceipt {
  seq: number;
  type: 'DELETE';
  at: string;
  versionId: number;
}

export type ReplicationReceipt = PublishReceipt | DeleteReceipt;

export interface ReplicationState {
  /** 只追加回执日志，seq 从 1 开始连续。 */
  log: ReplicationReceipt[];
}

export interface ReplicaState {
  /** 是否已取得基线。 */
  bootstrapped: boolean;
  baseVersionId: number;
  /** 已确认应用的最后一笔回执 seq（强杀后从这里继续）。 */
  appliedSeq: number;
  /** 基线传输字节（仅统计一次）。 */
  baselineBytesFetched: number;
  /** 追赶阶段从主库拉取的增量分片字节累计（重投不重复计数）。 */
  bytesFetched: number;
  bootstrappedAt?: string;
}

export interface Sidecar {
  blobId: string;
  size: number;
  chunkSize: number;
  sha256: string;
  chunks: ChunkMeta[];
}

export interface ReadHandle {
  handle: string;
  versionId: number;
  blobId: string;
  size: number;
}

export interface CorruptDetail {
  chunkIndex: number;
  chunkStart: number;
  chunkEnd: number;
  expectedSha256: string;
}

export class CorruptBodyError extends Error {
  readonly httpStatus = 422;
  readonly code = 'CORRUPT_BODY';
  constructor(
    message: string,
    readonly detail: CorruptDetail,
  ) {
    super(message);
  }
}
