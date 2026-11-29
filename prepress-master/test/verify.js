#!/usr/bin/env node
/**
 * 一体化验证：64 MiB 本地夹具，同一存储目录多进程验证。
 * 场景 A：并发/幂等/冲突 + 强杀恢复 + 固定版本下载 + 删除/回收 + 16KiB 读取用量 ≤ 1 MiB
 * 场景 B：单字节损坏的区间发现 + 一次补传修复 + 修复强杀恢复 + 读写总量 ≤ 1 MiB
 * 用法：node test/verify.js   （先 npm run build）
 */
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdir, writeFile, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createServer } from 'node:net';

const ROOT = join(tmpdir(), `prepress-verify-${process.pid}`);
const STORE_DIR = join(ROOT, 'store');
const FIXTURE_PATH = join(ROOT, 'fixture-64MiB.bin');
const PORT = 8091;
const BASE = `http://127.0.0.1:${PORT}`;
const TOTAL = 64 * 1024 * 1024; // 64 MiB
const CHUNK = 64 * 1024; // 64 KiB 分片
const SMALL = 512 * 1024; // 第二个版本 512 KiB
const ONE_MIB = 1024 * 1024;

const failures = [];
function check(name, cond, detail = '') {
  if (cond) console.log(`  ✔ ${name}`);
  else {
    failures.push(`${name} ${detail}`);
    console.log(`  ✗ ${name} ${detail}`);
  }
}
function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }

async function waitPortFree() {
  for (let i = 0; i < 100; i++) {
    const ok = await new Promise((resolve) => {
      const s = createServer();
      s.once('error', () => resolve(false));
      s.listen(PORT, '127.0.0.1', () => s.close(() => resolve(true)));
    });
    if (ok) return;
    await sleep(50);
  }
  throw new Error('端口未释放');
}

async function waitReady(proc) {
  for (let i = 0; i < 200; i++) {
    try {
      const r = await fetch(`${BASE}/healthz`);
      if (r.ok) return;
    } catch { /* 未就绪 */ }
    if (proc.exitCode !== null) throw new Error(`服务进程提前退出 code=${proc.exitCode}`);
    await sleep(50);
  }
  throw new Error('服务启动超时');
}

function startServer(label) {
  const proc = spawn(process.execPath, ['dist/server.js'], {
    cwd: join(process.cwd()),
    env: { ...process.env, STORE_DIR, PORT: String(PORT), ENABLE_TEST_ROUTES: '1' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  proc.label = label;
  proc.stdout.on('data', (d) => {
    const line = d.toString().trim();
    if (line) console.log(`  [${label}:out] ${line}`);
  });
  proc.stderr.on('data', (d) => {
    const line = d.toString().trim();
    if (line) console.log(`  [${label}:err] ${line}`);
  });
  return proc;
}

async function launch(label) {
  await waitPortFree();
  const proc = startServer(label);
  await waitReady(proc);
  return proc;
}

async function killHard(proc) {
  proc.kill('SIGKILL');
  await new Promise((r) => proc.once('exit', r));
}

async function api(path, opts = {}) {
  const res = await fetch(`${BASE}${path}`, opts);
  const ct = res.headers.get('content-type') ?? '';
  const body = ct.includes('json') ? await res.json() : Buffer.from(await res.arrayBuffer());
  if (!res.ok) {
    const err = new Error(`HTTP ${res.status} ${path}: ${JSON.stringify(body)}`);
    err.status = res.status;
    err.body = body;
    throw err;
  }
  return body;
}
const jsonPost = (path, obj) => api(path, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(obj) });
const putRaw = (path, buf) => api(path, { method: 'PUT', body: buf });

async function readAll(versionId, maxBytes = 16 * 1024) {
  const h = await jsonPost(`/versions/${versionId}/read`, {});
  const chunks = [];
  for (;;) {
    const r = await fetch(`${BASE}/reads/${h.handle}/next?maxBytes=${maxBytes}`);
    if (!r.ok) {
      const e = await r.json().catch(() => ({}));
      await api(`/reads/${h.handle}`, { method: 'DELETE' }).catch(() => {});
      const err = new Error('read failed');
      err.status = r.status;
      err.body = e;
      throw err;
    }
    chunks.push(Buffer.from(await r.arrayBuffer()));
    if (r.headers.get('x-eof') === '1') break;
  }
  await api(`/reads/${h.handle}`, { method: 'DELETE' }).catch(() => {});
  return Buffer.concat(chunks);
}

const startedAt = Date.now();

// ---------- 夹具 ----------
console.log('\n=== 准备 64 MiB 确定性夹具 ===');
await mkdir(STORE_DIR, { recursive: true });
{
  // 确定性内容：每个字节由偏移决定，单字节改动必然改变分片摘要。
  const buf = Buffer.allocUnsafe(TOTAL);
  for (let off = 0; off < TOTAL; off++) buf[off] = (off * 31 + (off >>> 8) * 7) & 0xff;
  await writeFile(FIXTURE_PATH, buf);
}
const fixture = await readFile(FIXTURE_PATH);
const fixtureHash = createHash('sha256').update(fixture).digest('hex');
console.log(`  夹具 ${TOTAL} 字节 sha256=${fixtureHash.slice(0, 16)}…`);

// ---------- P0：夹具入库，发布 v1 ----------
console.log('\n=== P0 夹具进程：分片上传并发布 v1 ===');
{
  const p = await launch('P0');
  try {
    const up = await jsonPost('/uploads', { name: 'master.ps', totalSize: TOTAL, chunkSize: CHUNK });
    const jobs = [];
    const totalChunks = Math.ceil(TOTAL / CHUNK);
    // 8 路并发上传
    let next = 0;
    const worker = async () => {
      for (;;) {
        const i = next++;
        if (i >= totalChunks) return;
        await putRaw(`/uploads/${up.id}/chunks/${i}`, fixture.subarray(i * CHUNK, Math.min(TOTAL, (i + 1) * CHUNK)));
      }
    };
    await Promise.all(Array.from({ length: 8 }, worker));
    const v = await jsonPost(`/uploads/${up.id}/complete`, {});
    check('发布为 v1 且整体摘要与夹具一致', v.id === 1 && v.sha256 === fixtureHash, `id=${v.id}`);
    const progress = await api(`/uploads/${up.id}`);
    check('进度可查询且记录全部确认分片', Object.keys(progress.chunks).length === totalChunks);
  } finally {
    await killHard(p);
  }
}

// ---------- P1：并发幂等/冲突，上传中途强杀 ----------
console.log('\n=== P1：并发语义与上传中途强杀 ===');
{
  const p = await launch('P1');
  try {
    const boot = await api('/metrics');
    check('启动不预读正文（计量为 0）', boot.bodyBytesRead === 0 && boot.bodyBytesWritten === 0, JSON.stringify(boot));
    const up = await jsonPost('/uploads', { name: 'small.ps', totalSize: SMALL, chunkSize: CHUNK });
    const c0 = fixture.subarray(0, CHUNK);
    await putRaw(`/uploads/${up.id}/chunks/0`, c0);
    // 相同内容重放
    const replay = await putRaw(`/uploads/${up.id}/chunks/0`, c0);
    check('相同分片重放返回原结果且不重复写', replay.reused === true && replay.confirmed === true);
    // 同索引不同内容
    const bad = Buffer.from(c0);
    bad[0] ^= 0x55;
    let conflict;
    try {
      await putRaw(`/uploads/${up.id}/chunks/0`, bad);
    } catch (e) { conflict = e; }
    check('同一分片不同内容报 409', conflict?.status === 409, conflict?.message);
    // 并发双传同一分片（相同内容），均应成功
    const [a, b] = await Promise.all([
      putRaw(`/uploads/${up.id}/chunks/1`, fixture.subarray(CHUNK, 2 * CHUNK)),
      putRaw(`/uploads/${up.id}/chunks/1`, fixture.subarray(CHUNK, 2 * CHUNK)),
    ]);
    check('并发相同分片双双确认（其中一次复用）', a.confirmed && b.confirmed && (a.reused || b.reused));
    // 再确认 2..4，随后强杀
    for (let i = 2; i <= 4; i++) {
      await putRaw(`/uploads/${up.id}/chunks/${i}`, fixture.subarray(i * CHUNK, (i + 1) * CHUNK));
    }
    const snap = await api(`/uploads/${up.id}`);
    check('强杀前 5 个分片已确认', Object.keys(snap.chunks).length === 5);
    global.__smallUploadId = up.id;
  } finally {
    await killHard(p);
  }
}
const smallUploadId = global.__smallUploadId;

// ---------- P2：恢复续传发布 v2，固定版本读取，修复中途强杀 ----------
console.log('\n=== P2：新进程恢复上传、发布 v2、固定版本与修复中途强杀 ===');
let repairId;
let corruptOffsetP2;
{
  const p = await launch('P2');
  try {
    const up = await api(`/uploads/${smallUploadId}`);
    check('强杀后已确认分片进度可恢复', Object.keys(up.chunks).length === 5);
    // 重放一个已确认分片（断线重传）
    const replay = await putRaw(`/uploads/${smallUploadId}/chunks/4`, fixture.subarray(4 * CHUNK, 5 * CHUNK));
    check('恢复后重传已确认分片走幂等', replay.reused === true);
    for (let i = 5; i < SMALL / CHUNK; i++) {
      await putRaw(`/uploads/${smallUploadId}/chunks/${i}`, fixture.subarray(i * CHUNK, (i + 1) * CHUNK));
    }
    const v2 = await jsonPost(`/uploads/${smallUploadId}/complete`, {});
    check('续传完成发布 v2', v2.id === 2);
    const v2again = await jsonPost(`/uploads/${smallUploadId}/complete`, {});
    check('重复完成请求返回同一版本（幂等）', v2again.id === 2);
    // 分片未齐时完成应报错
    const up3 = await jsonPost('/uploads', { name: 'x', totalSize: CHUNK, chunkSize: CHUNK });
    let missing;
    try { await jsonPost(`/uploads/${up3.id}/complete`, {}); } catch (e) { missing = e; }
    check('分片未齐拒绝发布并列出缺失', missing?.status === 409 && Array.isArray(missing.body?.detail?.missing));

    // 固定版本：发布 v2 后仍可读取 v1
    const latest = await api('/versions/latest');
    check('最新版为 v2', latest.id === 2);
    const h1 = await jsonPost('/versions/1/read', {});
    const h2 = await jsonPost('/versions/2/read', {});
    const r1 = await fetch(`${BASE}/reads/${h1.handle}/next?maxBytes=4096`);
    const head1 = Buffer.from(await r1.arrayBuffer());
    check('v1 读取固定在 v1（内容为 64MiB 夹具开头）', head1.equals(fixture.subarray(0, 4096)));

    // 在 v1 上制造损坏并发起修复，补传后强杀（未完成）
    corruptOffsetP2 = 2 * CHUNK + 123;
    await jsonPost('/test/versions/1/corrupt', { offset: corruptOffsetP2 });
    const vh = await jsonPost('/versions/1/read', { start: 2 * CHUNK, end: 3 * CHUNK });
    let detect;
    try {
      const r = await fetch(`${BASE}/reads/${vh.handle}/next?maxBytes=16384`);
      detect = await r.json();
      check('区间读取识别损坏并给出补传区间', r.status === 422 && detect?.retryRange?.chunkIndex === 2, JSON.stringify(detect));
    } catch (e) { check('区间读取识别损坏并给出补传区间', false, e.message); }
    await api(`/reads/${vh.handle}`, { method: 'DELETE' }).catch(() => {});
    const repair = await jsonPost('/versions/1/repairs', {});
    repairId = repair.id;
    await putRaw(`/repairs/${repairId}/chunks/2`, fixture.subarray(2 * CHUNK, 3 * CHUNK));
    const rSnap = await api(`/repairs/${repairId}`);
    check('修复分片已确认（强杀前）', !!rSnap.chunks[2] && rSnap.completed === false);
  } finally {
    await killHard(p);
  }
}

// ---------- P2b：修复恢复、删除可见性与回收 ----------
console.log('\n=== P2b：新进程恢复修复、删除即时不可见、在途下载与回收 ===');
{
  const p = await launch('P2b');
  try {
    const r = await api(`/repairs/${repairId}`);
    check('强杀后修复进度可恢复', !!r.chunks[2]);
    const repaired = await jsonPost(`/repairs/${repairId}/complete`, {});
    check('修复完成且保留版本标识与发布顺序', repaired.id === 1);
    const again = await jsonPost(`/repairs/${repairId}/complete`, {});
    check('重复完成修复幂等返回', again.id === 1);
    const all = await api('/versions/all');
    check('版本顺序仍为 1、2', all.versions.map((v) => v.id).join() === '1,2');
    const got = await readAll(1);
    check('v1 修复后内容与夹具完全一致', got.equals(fixture) && got.length === TOTAL);
    const state = await api('/versions/1');
    check('损坏登记已清除', Array.isArray(state.corruptChunks) && state.corruptChunks.length === 0);

    // 删除 v2：新请求立即不可见；在途下载读完；GC 跳过在用 blob
    const hV2 = await jsonPost('/versions/2/read', {});
    await api('/versions/2', { method: 'DELETE' });
    let gone;
    try { await jsonPost('/versions/2/read', {}); } catch (e) { gone = e; }
    check('删除后新请求立即 404', gone?.status === 404);
    const pinned = [];
    for (;;) {
      const rr = await fetch(`${BASE}/reads/${hV2.handle}/next?maxBytes=65536`);
      pinned.push(Buffer.from(await rr.arrayBuffer()));
      if (rr.headers.get('x-eof') === '1') break;
    }
    check('已开始的 v2 下载在删除后仍能读完', Buffer.concat(pinned).length === SMALL);
    const gc1 = await jsonPost('/gc', {});
    check('在用 blob 不被回收', !gc1.reclaimedBlobs.includes((await api('/versions/all')).versions.find((v) => v.id === 2).blobId));
    await api(`/reads/${hV2.handle}`, { method: 'DELETE' });
    const gc2 = await jsonPost('/gc', {});
    check('关闭读取后显式回收释放已删除正文', gc2.reclaimedBytes >= SMALL, JSON.stringify(gc2));
  } finally {
    await killHard(p);
  }
}

// ---------- P3：计量场景 A（16 KiB 读取，正文读取 ≤ 1 MiB） ----------
console.log('\n=== P3（新进程，计量窗口 A）：16 KiB 步长读取 ===');
let usageA;
{
  const p = await launch('P3');
  try {
    const boot = await api('/metrics');
    check('窗口起点计量为 0', boot.total === 0);
    // 读取前 256 KiB：16 次 × 16 KiB，跨越 4 个 64 KiB 分片（每分片只从盘读一次）
    const h = await jsonPost('/versions/1/read', { start: 0, end: 256 * 1024 });
    const acc = [];
    for (let i = 0; i < 16; i++) {
      const r = await fetch(`${BASE}/reads/${h.handle}/next?maxBytes=16384`);
      acc.push(Buffer.from(await r.arrayBuffer()));
    }
    check('16 KiB 步长内容正确', Buffer.concat(acc).equals(fixture.subarray(0, 256 * 1024)));
    // 跨区间另读 1 MiB 处的 16 KiB（再触一个分片）
    const hh = await jsonPost('/versions/1/read', { start: ONE_MIB, end: ONE_MIB + 16 * 1024 });
    const rr = await fetch(`${BASE}/reads/${hh.handle}/next?maxBytes=16384`);
    const piece = Buffer.from(await rr.arrayBuffer());
    check('字节区间读取正确', piece.equals(fixture.subarray(ONE_MIB, ONE_MIB + 16 * 1024)));
    await api(`/reads/${h.handle}`, { method: 'DELETE' });
    await api(`/reads/${hh.handle}`, { method: 'DELETE' });
    usageA = await api('/metrics');
    check('正文读取量 ≤ 1 MiB', usageA.bodyBytesRead <= ONE_MIB, `${usageA.bodyBytesRead} 字节`);
    check('窗口内无正文写入', usageA.bodyBytesWritten === 0, `${usageA.bodyBytesWritten} 字节`);
  } finally {
    await killHard(p);
  }
}

// ---------- P4：计量场景 B（单字节损坏，一次补传，读写总量 ≤ 1 MiB） ----------
console.log('\n=== P4（新进程，计量窗口 B）：损坏发现与一次补传修复 ===');
let usageB;
const corruptOffset = 10 * CHUNK + 777;
{
  const p = await launch('P4');
  try {
    const boot = await api('/metrics');
    check('窗口起点计量为 0', boot.total === 0);
    await jsonPost('/test/versions/1/corrupt', { offset: corruptOffset });
    // 区间读取发现损坏
    const h = await jsonPost('/versions/1/read', {
      start: 10 * CHUNK,
      end: 11 * CHUNK,
    });
    let errBody;
    const r = await fetch(`${BASE}/reads/${h.handle}/next?maxBytes=16384`);
    errBody = await r.json();
    check('读到损坏返回 422 且指明补传区间', r.status === 422 && errBody?.retryRange?.chunkStart === 10 * CHUNK, JSON.stringify(errBody));
    // 区间之外仍可读（相邻分片）
    const neighbor = await jsonPost('/versions/1/read', { start: 11 * CHUNK, end: 11 * CHUNK + 16 * 1024 });
    const nr = await fetch(`${BASE}/reads/${neighbor.handle}/next?maxBytes=16384`);
    const okPiece = Buffer.from(await nr.arrayBuffer());
    check('损坏区间之外仍可读取', okPiece.equals(fixture.subarray(11 * CHUNK, 11 * CHUNK + 16 * 1024)));
    // 一次补传修复
    const repair = await jsonPost('/versions/1/repairs', {});
    const put = await putRaw(`/repairs/${repair.id}/chunks/10`, fixture.subarray(10 * CHUNK, 11 * CHUNK));
    check('修复分片与原件一致并确认', put.confirmed === true && put.reused === false);
    let reject;
    try {
      const wrong = Buffer.from(fixture.subarray(10 * CHUNK, 11 * CHUNK));
      wrong[0] ^= 0x01;
      await putRaw(`/repairs/${repair.id}/chunks/10`, wrong);
    } catch (e) { reject = e; }
    check('非原件内容被拒绝（409）', reject?.status === 409);
    await jsonPost(`/repairs/${repair.id}/complete`, {});
    // 修复后区间校验通过
    const verify = await jsonPost('/versions/1/verify', { start: 10 * CHUNK, end: 11 * CHUNK });
    check('修复后区间校验通过', verify.ok === true);
    await api(`/reads/${h.handle}`, { method: 'DELETE' }).catch(() => {});
    await api(`/reads/${neighbor.handle}`, { method: 'DELETE' }).catch(() => {});
    usageB = await api('/metrics');
    check('正文读写总量 ≤ 1 MiB', usageB.total <= ONE_MIB, `${usageB.total} 字节`);
  } finally {
    await killHard(p);
  }
}

// ---------- P5：再次强杀重启，确认发布与修复结果持久恢复，并全量校验 ----------
console.log('\n=== P5：强杀后重启，恢复结果与全量完整性 ===');
{
  const p = await launch('P5');
  try {
    const versions = await api('/versions/all');
    check('发布结果持久化（v1 仍在，v2 保持删除态）',
      versions.versions.some((v) => v.id === 1 && !v.deleted) &&
      versions.versions.some((v) => v.id === 2 && v.deleted));
    const full = await readAll(1);
    check('修复结果持久化：全量摘要与夹具一致', createHash('sha256').update(full).digest('hex') === fixtureHash);
    check('修复后单字节位置内容正确', full[corruptOffset] === fixture[corruptOffset]);
    check('版本标识保持 v1', (await api('/versions/1')).id === 1);
  } finally {
    await killHard(p);
  }
}

// ---------- 汇总 ----------
const elapsed = ((Date.now() - startedAt) / 1000).toFixed(1);
console.log('\n================ 用量汇总（自各自进程启动累计，应用层持久化路径） ================');
console.log('场景 A（16 KiB 步长读取，限额 1 MiB）:');
console.log(`  正文读取 = ${usageA.bodyBytesRead} 字节 (${(usageA.bodyBytesRead / 1024).toFixed(1)} KiB)`);
console.log(`  正文写入 = ${usageA.bodyBytesWritten} 字节`);
console.log(`  合计     = ${usageA.total} 字节，限额 ${ONE_MIB}，结论 ${usageA.bodyBytesRead <= ONE_MIB ? 'PASS' : 'FAIL'}`);
console.log('场景 B（单字节损坏发现 + 一次补传修复，限额 1 MiB）:');
console.log(`  正文读取 = ${usageB.bodyBytesRead} 字节 (${(usageB.bodyBytesRead / 1024).toFixed(1)} KiB)`);
console.log(`  正文写入 = ${usageB.bodyBytesWritten} 字节 (${(usageB.bodyBytesWritten / 1024).toFixed(1)} KiB)`);
console.log(`  合计     = ${usageB.total} 字节 (${(usageB.total / 1024).toFixed(1)} KiB)，限额 ${ONE_MIB}，结论 ${usageB.total <= ONE_MIB ? 'PASS' : 'FAIL'}`);
console.log(`\n存储目录: ${STORE_DIR}`);
console.log(`耗时: ${elapsed}s（不含 npm install）`);
if (failures.length) {
  console.error(`\n${failures.length} 项失败:\n- ${failures.join('\n- ')}`);
  process.exit(1);
}
console.log('\n全部检查通过 ✅');
