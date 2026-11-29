import { createHash } from 'node:crypto';
import {
  open as fsOpen,
  rename,
  writeFile,
  mkdir,
  readdir,
} from 'node:fs/promises';
import { dirname } from 'node:path';
import * as metrics from './metrics.js';

export function sha256Hex(buf: Buffer | string): string {
  return createHash('sha256').update(buf as never).digest('hex');
}

/** 对一段分片数据计算 sha256（hex）。 */
export function hashChunk(buf: Buffer): string {
  return sha256Hex(buf);
}

export function randomId(prefix: string): string {
  return `${prefix}_${Date.now().toString(36)}${Math.random().toString(36).slice(2, 10)}`;
}

export async function fsyncDir(dir: string): Promise<void> {
  const dh = await fsOpen(dir, 'r');
  try {
    await dh.sync();
  } finally {
    await dh.close();
  }
}

/**
 * 原子写 JSON 元数据：同目录临时文件 + fsync + rename + 目录 fsync。
 * 元数据字节不计入正文计量。
 */
export async function atomicWriteJson(path: string, data: unknown): Promise<void> {
  await mkdir(dirname(path), { recursive: true });
  const tmp = `${path}.tmp-${process.pid}-${Math.random().toString(36).slice(2)}`;
  await writeFile(tmp, JSON.stringify(data), { flag: 'w' });
  const fh = await fsOpen(tmp, 'r+');
  try {
    await fh.sync();
  } finally {
    await fh.close();
  }
  await rename(tmp, path);
  await fsyncDir(dirname(path));
}

/** 打开正文 blob 读，读取的字节计入正文读取量。 */
export async function openBodyRead(path: string) {
  const fh = await fsOpen(path, 'r');
  return new BodyReader(fh);
}

export class BodyReader {
  constructor(private readonly fh: Awaited<ReturnType<typeof fsOpen>>) {}

  /** 定位读取 length 字节到 buffer 的 offset 处；返回实际读取字节数。 */
  async readAt(buffer: Buffer, offset: number, length: number, position: number): Promise<number> {
    let total = 0;
    while (total < length) {
      const n = await this.fh.read(buffer, offset + total, length - total, position + total);
      if (n.bytesRead === 0) break;
      total += n.bytesRead;
    }
    metrics.countRead(total);
    return total;
  }

  async close(): Promise<void> {
    await this.fh.close();
  }

  /** 文件大小（fstat 元数据，不计入正文读取量）。 */
  async size(): Promise<{ size: number }> {
    const st = await this.fh.stat();
    return { size: st.size };
  }
}

/** 创建/打开正文写入句柄，写入字节计入正文写入量。 */
export async function openBodyWrite(path: string, flag: 'w' | 'r+') {
  await mkdir(dirname(path), { recursive: true });
  const fh = await fsOpen(path, flag);
  return new BodyWriter(fh);
}

export class BodyWriter {
  constructor(private readonly fh: Awaited<ReturnType<typeof fsOpen>>) {}

  async writeAt(buffer: Buffer, position: number): Promise<number> {
    const r = await this.fh.write(buffer, 0, buffer.length, position);
    metrics.countWritten(r.bytesWritten);
    return r.bytesWritten;
  }

  async write(buffer: Buffer): Promise<void> {
    let off = 0;
    while (off < buffer.length) {
      const r = await this.fh.write(buffer, off);
      metrics.countWritten(r.bytesWritten);
      off += r.bytesWritten;
    }
  }

  async sync(): Promise<void> {
    await this.fh.sync();
  }

  async close(): Promise<void> {
    await this.fh.close();
  }
}

/** 列出目录条目，缺失时返回空数组。 */
export async function safeReaddir(dir: string): Promise<string[]> {
  try {
    return await readdir(dir);
  } catch {
    return [];
  }
}
