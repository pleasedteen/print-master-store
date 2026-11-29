// 应用层正文/暂存正文字节计量。
// 只统计经由持久化路径实际读写的正文与暂存正文字节：
//   - blobs/ 下的正文 blob
//   - staging/ 下的暂存分片与装配中的临时 blob
// 元数据（state.json、sidecar 等 JSON）不计入；删除（unlink）不计入。
// 每个服务进程从 0 开始累计，进程启动时不预读正文。
let bodyBytesRead = 0n;
let bodyBytesWritten = 0n;

export function countRead(n: number | bigint): void {
  bodyBytesRead += BigInt(n);
}

export function countWritten(n: number | bigint): void {
  bodyBytesWritten += BigInt(n);
}

export interface MetricsSnapshot {
  bodyBytesRead: number;
  bodyBytesWritten: number;
  total: number;
}

export function snapshot(): MetricsSnapshot {
  const r = Number(bodyBytesRead);
  const w = Number(bodyBytesWritten);
  return { bodyBytesRead: r, bodyBytesWritten: w, total: r + w };
}

export function resetForTests(): void {
  bodyBytesRead = 0n;
  bodyBytesWritten = 0n;
}
