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
