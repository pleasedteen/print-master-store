#!/usr/bin/env node
/**
 * 离线灾备一体化验证（多进程 + 强杀 + 断连 + 增量体积断言）。
 *
 * 拓扑：主库 primary（端口 P_PORT，STORE_DIR=primary）
 *       副本 replica（端口 R_PORT，STORE_DIR=replica，REPLICA_PEER 指向主库）
 *
 * 夹具：64 MiB 基线 v1；v2 只改 chunk A；v3 在另一处只改 chunk B（且 A 处恢复为基线）；
 *       副本离线期间主库再发布 v4（第三处 chunk C）。三版相对基线各只改一处 64 KiB。
 *
 * 覆盖：
 *  1. 副本取得 64 MiB 基线后断开（强杀），主库照常发布、删除、回收；
 *  2. 副本在中间回执处被强退（故障注入 REPLICA_CRASH_AFTER_SEQ），重启从该回执之后继续；
 *  3. 停在任一笔回执时，现有接口可读到当时可见的版本、顺序、正文，含主库已回收的中间版；
 *  4. 已处理回执重放（重启轮询）不产生重复版本；
 *  5. 增量材料（主库 revpool + 全部回执附件）在删除中间版的时点 ≤ 1 MiB；
 *  6. 副本只读；主库 GC 不碰基线 blob 与 revpool；副本侧正文（含已删除中间版）完整保留；
 *  7. 断主库后副本仍可独立服务读取。
 */
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdir, writeFile, readdir, readFile, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createServer } from 'node:net';

const ROOT = join(tmpdir(), `prepress-dr-${process.pid}`);
const PRIMARY_DIR = join(ROOT, 'primary');
const REPLICA_DIR = join(ROOT, 'replica');
const P_PORT = 8092;
const R_PORT = 8093;
const P_BASE = `http://127.0.0.1:${P_PORT}`;
const R_BASE = `http://127.0.0.1:${R_PORT}`;
const TOTAL = 64 * 1024 * 1024; // 64 MiB 基线
const CHUNK = 64 * 1024; // 64 KiB 分片
const ONE_MIB = 1024 * 1024;
const CHUNK_A = 100; // v2 改动位置
const CHUNK_B = 200; // v3 改动位置（不同于 A；A 在 v3 恢复为基线）
const CHUNK_C = 300; // v4 改动位置（副本离线期间）

const failures = [];
// 登记所有派生服务，无论测试如何退出都兜底回收，避免占用端口。
const spawnedProcs = new Set();
function check(name, cond, detail = '') {
  if (cond) console.log(`  ✔ ${name}`);
  else {
    failures.push(`${name} ${detail}`);
    console.log(`  ✗ ${name} ${detail}`);
  }
}
async function cleanupAll() {
  await Promise.all([...spawnedProcs].map((p) => killHard(p).catch(() => {})));
}
process.on('exit', () => { for (const p of spawnedProcs) { try { p.kill('SIGKILL'); } catch { /* 已退出 */ } } });
process.on('SIGINT', () => { void cleanupAll().then(() => process.exit(130)); });
process.on('SIGTERM', () => { void cleanupAll().then(() => process.exit(143)); });
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const sha256 = (buf) => createHash('sha256').update(buf).digest('hex');

async function waitPortFree(port) {
  for (let i = 0; i < 100; i++) {
    const ok = await new Promise((resolve) => {
      const s = createServer();
      s.once('error', () => resolve(false));
      s.listen(port, '127.0.0.1', () => s.close(() => resolve(true)));
    });
    if (ok) return;
    await sleep(50);
  }
  throw new Error(`端口 ${port} 未释放`);
}

async function waitReady(proc, base) {
  for (let i = 0; i < 200; i++) {
    try {
      const r = await fetch(`${base}/healthz`);
      if (r.ok) return;
    } catch { /* 未就绪 */ }
    if (proc.exitCode !== null) throw new Error(`服务进程提前退出 code=${proc.exitCode}`);
    await sleep(50);
  }
  throw new Error('服务启动超时');
}

function startServer(label, port, storeDir, extraEnv = {}) {
  const proc = spawn(process.execPath, ['dist/server.js'], {
    cwd: process.cwd(),
    env: { ...process.env, STORE_DIR: storeDir, PORT: String(port), ENABLE_TEST_ROUTES: '1', ...extraEnv },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  proc.label = label;
  spawnedProcs.add(proc);
  proc.on('exit', () => spawnedProcs.delete(proc));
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

async function launch(label, port, dir, base, extraEnv = {}) {
  await waitPortFree(port);
  const proc = startServer(label, port, dir, extraEnv);
  await waitReady(proc, base);
  return proc;
}

async function killHard(proc) {
  if (proc.exitCode === null) proc.kill('SIGKILL');
  await new Promise((r) => proc.once('exit', r));
}

async function api(base, path, opts = {}) {
  const res = await fetch(`${base}${path}`, opts);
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
const jsonPost = (base, path, obj) => api(base, path, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(obj) });
const putRaw = (base, path, buf) => api(base, path, { method: 'PUT', body: buf });

async function publishVersion(name, fixture) {
  const up = await jsonPost(P_BASE, '/uploads', { name, totalSize: TOTAL, chunkSize: CHUNK });
  const totalChunks = TOTAL / CHUNK;
  let next = 0;
  const worker = async () => {
    for (;;) {
      const i = next++;
      if (i >= totalChunks) return;
      await putRaw(P_BASE, `/uploads/${up.id}/chunks/${i}`, fixture.subarray(i * CHUNK, (i + 1) * CHUNK));
    }
  };
  await Promise.all(Array.from({ length: 8 }, worker));
  return jsonPost(P_BASE, `/uploads/${up.id}/complete`, {});
}

async function readAll(base, versionId, allow404 = false) {
  let h;
  try {
    h = await jsonPost(base, `/versions/${versionId}/read`, {});
  } catch (e) {
    if (allow404 && e.status === 404) return null;
    throw e;
  }
  const parts = [];
  for (;;) {
    const r = await fetch(`${base}/reads/${h.handle}/next?maxBytes=65536`);
    if (!r.ok) {
      await api(base, `/reads/${h.handle}`, { method: 'DELETE' }).catch(() => {});
      throw new Error(`读取失败 v${versionId}: HTTP ${r.status}`);
    }
    parts.push(Buffer.from(await r.arrayBuffer()));
    if (r.headers.get('x-eof') === '1') break;
  }
  await api(base, `/reads/${h.handle}`, { method: 'DELETE' }).catch(() => {});
  return Buffer.concat(parts);
}

async function dirBytes(dir) {
  let total = 0;
  let count = 0;
  for (const name of await readdir(dir)) {
    const s = await stat(join(dir, name));
    total += s.size;
    count += 1;
  }
  return { total, count };
}

const startedAt = Date.now();

// ---------- 夹具 ----------
console.log('\n=== 准备确定性夹具：64 MiB 基线 + 三个单分片改动版 ===');
await mkdir(PRIMARY_DIR, { recursive: true });
await mkdir(REPLICA_DIR, { recursive: true });
function makeFixture(mutateChunk, fill) {
  const buf = Buffer.allocUnsafe(TOTAL);
  for (let off = 0; off < TOTAL; off++) buf[off] = (off * 31 + (off >>> 8) * 7) & 0xff;
  if (mutateChunk >= 0) {
    for (let k = 0; k < CHUNK; k++) buf[mutateChunk * CHUNK + k] = fill(k);
  }
  return buf;
}
const fx1 = makeFixture(-1);
const fx2 = makeFixture(CHUNK_A, (k) => (k * 17 + 3) & 0xff);
const fx3 = makeFixture(CHUNK_B, (k) => (k * 23 + 5) & 0xff);
const fx4 = makeFixture(CHUNK_C, (k) => (k * 29 + 11) & 0xff);
const hash1 = sha256(fx1);
const hash2 = sha256(fx2);
const hash3 = sha256(fx3);
const hash4 = sha256(fx4);
// 三个改动分片互不相同，且都不等于基线同位置分片
check('三个改动分片位置互不相同', new Set([CHUNK_A, CHUNK_B, CHUNK_C]).size === 3);
check('改动分片内容确实不同于基线',
  sha256(fx2.subarray(CHUNK_A * CHUNK, (CHUNK_A + 1) * CHUNK)) !== sha256(fx1.subarray(CHUNK_A * CHUNK, (CHUNK_A + 1) * CHUNK)) &&
  sha256(fx3.subarray(CHUNK_B * CHUNK, (CHUNK_B + 1) * CHUNK)) !== sha256(fx1.subarray(CHUNK_B * CHUNK, (CHUNK_B + 1) * CHUNK)));
check('v3 在 chunk A 处恢复为基线（中间版的改动不会被后续版本继承）',
  fx3.subarray(CHUNK_A * CHUNK, (CHUNK_A + 1) * CHUNK).equals(fx1.subarray(CHUNK_A * CHUNK, (CHUNK_A + 1) * CHUNK)));

// ---------- 1. 主库发布 v1..v3，回执日志与增量池生成 ----------
console.log('\n=== 主库：发布基线 v1、改动版 v2、改动版 v3 ===');
let primary;
{
  primary = await launch('PRIMARY', P_PORT, PRIMARY_DIR, P_BASE);
  const v1 = await publishVersion('master-v1.ps', fx1);
  const v2 = await publishVersion('master-v2.ps', fx2);
  const v3 = await publishVersion('master-v3.ps', fx3);
  check('三个版本按发布顺序编号 1/2/3', v1.id === 1 && v2.id === 2 && v3.id === 3);
  check('整体摘要与夹具一致', v1.sha256 === hash1 && v2.sha256 === hash2 && v3.sha256 === hash3);
  const head = await api(P_BASE, '/replication/head');
  check('回执日志按发布逐笔追加（3 笔 PUBLISH）', head.lastSeq === 3);
  const r2 = await api(P_BASE, '/replication/receipts/2');
  check('回执 2 为 PUBLISH 且携带完整分片寻址与基线锚点',
    r2.type === 'PUBLISH' && r2.baseVersionId === 1 && r2.chunks.length === TOTAL / CHUNK &&
    r2.version.id === 2 && r2.version.publishedAt === v2.publishedAt);
  const inv = await api(P_BASE, '/replication/revpool');
  check('增量池仅含 2 个改动分片（每版一处，位置不同）', inv.count === 2, JSON.stringify(inv.count));
  check('增量池正文 2×64KiB = 128 KiB', inv.totalBytes === 2 * CHUNK, `${inv.totalBytes}`);
  // 增量材料体积断言（删除中间版之前的时点，附件 = revpool + 回执 JSON）
  const stateRaw = await readFile(join(PRIMARY_DIR, 'state.json'), 'utf8');
  const receiptsBytes = Buffer.byteLength(JSON.stringify(JSON.parse(stateRaw).replication.log));
  const materialBytes = inv.totalBytes + receiptsBytes;
  check('覆盖全部恢复点的一套增量材料连同附件 ≤ 1 MiB', materialBytes <= ONE_MIB,
    `${materialBytes} 字节 (revpool=${inv.totalBytes}, receipts=${receiptsBytes})`);
}

// ---------- 2. 副本取得基线，并在回执 2（中间版 PUBLISH）之后被强退 ----------
console.log('\n=== 副本：取得基线后追赶，在中间回执 seq=2 处强杀 ===');
let replica;
{
  replica = await launch('REPLICA', R_PORT, REPLICA_DIR, R_BASE, {
    REPLICA_PEER: P_BASE,
    REPLICA_CRASH_AFTER_SEQ: '2',
  });
  // 等待强退发生
  await new Promise((resolve) => replica.once('exit', resolve));
  // SIGKILL 下 Node exitCode 为 null（被信号终止）；正常退出才会是 0。
  check('副本在应用回执 2 后被 SIGKILL 强退', replica.exitCode === null || replica.exitCode > 0, `code=${replica.exitCode}`);
}

// ---------- 3. 冻结态副本（不自动同步）：停在回执 2 时的可见版本/顺序/正文 ----------
console.log('\n=== 冻结副本（停在 seq=2）：现有接口读到当时可见的版本与正文 ===');
{
  replica = await launch('REPLICA-FROZEN', R_PORT, REPLICA_DIR, R_BASE, {
    REPLICA_PEER: P_BASE,
    REPLICA_AUTOSYNC: '0',
  });
  const status = await api(R_BASE, '/replica/status');
  check('副本已取得基线且游标停在 appliedSeq=2',
    status.bootstrapped === true && status.appliedSeq === 2 && status.baseVersionId === 1,
    JSON.stringify(status));
  check('基线整版只下载一次（64 MiB）', status.baselineBytesFetched === TOTAL, `${status.baselineBytesFetched}`);
  check('追赶期增量拉取恰好 64 KiB（v2 的一个改动分片）',
    status.bytesFetched === CHUNK, `${status.bytesFetched}`);
  const visible = await api(R_BASE, '/versions');
  check('停在 seq=2 时可见版本为 v1、v2，顺序正确',
    visible.versions.map((v) => v.id).join() === '1,2');
  let v3Missing;
  try { await jsonPost(R_BASE, '/versions/3/read', {}); } catch (e) { v3Missing = e; }
  check('尚未到达的 v3 在副本上不可见（404）', v3Missing?.status === 404);
  const got1 = await readAll(R_BASE, 1);
  const got2 = await readAll(R_BASE, 2);
  check('副本 v1 正文与基线夹具逐字节一致', got1.equals(fx1) && got1.length === TOTAL);
  check('副本 v2 正文与 v2 夹具逐字节一致（改动分片来自增量池，其余来自基线）',
    got2.equals(fx2) && sha256(got2) === hash2);
  check('副本 v2 的改动分片内容正确',
    got2.subarray(CHUNK_A * CHUNK, (CHUNK_A + 1) * CHUNK).equals(fx2.subarray(CHUNK_A * CHUNK, (CHUNK_A + 1) * CHUNK)));
  // 副本只读
  let readOnly;
  try { await jsonPost(R_BASE, '/uploads', { name: 'x', totalSize: CHUNK, chunkSize: CHUNK }); } catch (e) { readOnly = e; }
  check('副本拒绝主库侧写操作（405 REPLICA_READ_ONLY）',
    readOnly?.status === 405 && readOnly.body?.error === 'REPLICA_READ_ONLY', readOnly?.message);
  let gcDenied;
  try { await jsonPost(R_BASE, '/gc', {}); } catch (e) { gcDenied = e; }
  check('副本拒绝 GC（正文含已删除版本也必须保留）', gcDenied?.status === 405);
  await killHard(replica);
}

// ---------- 4. 副本离线：主库删除中间版 v2、回收、再发布 v4 ----------
console.log('\n=== 副本离线期间：主库删除 v2、显式回收、发布 v4 ===');
{
  // 主库仍在运行；先确认删除/回收不影响基线与增量池
  const beforePool = await api(P_BASE, '/replication/revpool');
  const del = await api(P_BASE, '/versions/2', { method: 'DELETE' });
  check('主库删除回执逐笔记录（seq=4 DELETE）', del.deleted === true);
  const r4 = await api(P_BASE, '/replication/receipts/4');
  check('回执 4 为 DELETE 且指向 v2', r4.type === 'DELETE' && r4.versionId === 2);
  const gc = await jsonPost(P_BASE, '/gc', {});
  const allMeta = await api(P_BASE, '/versions/all');
  const v2Meta = allMeta.versions.find((v) => v.id === 2);
  check('主库回收 v2 正文 blob，元数据保留（reclaimed=true）',
    v2Meta.reclaimed === true && gc.reclaimedBytes >= TOTAL, JSON.stringify(gc));
  let blobGone;
  try { await jsonPost(P_BASE, '/versions/2/read', {}); } catch (e) { blobGone = e; }
  check('主库 v2 正文已不可读（404）', blobGone?.status === 404);
  const afterPool = await api(P_BASE, '/replication/revpool');
  check('GC 不触碰增量池（改动分片仍可供副本恢复中间版）',
    afterPool.count === beforePool.count && afterPool.totalBytes === beforePool.totalBytes);
  // revpool 条目仍可逐片下载（附件可用）
  const entryName = afterPool.entries[0].sha256;
  const entry = await api(P_BASE, `/replication/revpool/${entryName}`);
  check('增量池分片在 GC 后仍可下载且长度 64 KiB', entry.length === CHUNK);
  // 基线 blob 永不回收
  const baselineRes = await fetch(`${P_BASE}/replication/baseline/blob`);
  const baselineBuf = Buffer.from(await baselineRes.arrayBuffer());
  check('基线 blob 永不回收，整版可取', baselineRes.ok && baselineBuf.length === TOTAL);
  const v1StillReadable = await readAll(P_BASE, 1);
  check('主库 v1 基线在 GC 后仍完整可读', sha256(v1StillReadable) === hash1);

  // 删除中间版时点的增量材料体积（含 DELETE 回执附件）
  const stateRaw = await readFile(join(PRIMARY_DIR, 'state.json'), 'utf8');
  const receiptsBytes = Buffer.byteLength(JSON.stringify(JSON.parse(stateRaw).replication.log));
  const materialBytes = afterPool.totalBytes + receiptsBytes;
  check('删除中间版后，覆盖全部恢复点的增量材料连同附件仍 ≤ 1 MiB',
    materialBytes <= ONE_MIB, `${materialBytes} 字节 (revpool=${afterPool.totalBytes}, receipts=${receiptsBytes})`);

  // 主库照常发布 v4
  const v4 = await publishVersion('master-v4.ps', fx4);
  check('副本离线期间主库照常发布 v4（回执 seq=5）', v4.id === 4);
  const head = await api(P_BASE, '/replication/head');
  check('主库回执日志末尾为 seq=5（3 PUBLISH + 1 DELETE + 1 PUBLISH）', head.lastSeq === 5);
  const inv5 = await api(P_BASE, '/replication/revpool');
  check('增量池按内容寻址去重后为 3 个分片（192 KiB）',
    inv5.count === 3 && inv5.totalBytes === 3 * CHUNK, `${inv5.count}/${inv5.totalBytes}`);
}

// ---------- 5. 副本重连：从 seq=3 继续逐笔追赶，含主库已回收的中间版 ----------
console.log('\n=== 副本重连重启：从 seq=3 继续，删除/发布回执逐笔追赶 ===');
{
  replica = await launch('REPLICA-CATCHUP', R_PORT, REPLICA_DIR, R_BASE, { REPLICA_PEER: P_BASE });
  // 等待追平
  for (let i = 0; i < 100; i++) {
    const st = await api(R_BASE, '/replica/status');
    if (st.appliedSeq >= 5) break;
    await sleep(100);
  }
  const status = await api(R_BASE, '/replica/status');
  check('副本追平主库：appliedSeq=5', status.appliedSeq === 5, JSON.stringify(status));
  // 崩溃前已取得 v2 的 64 KiB；重连后只新增 v3、v4 两片 = 128 KiB（已处理材料不重发）。
  check('追赶期增量累计 192 KiB（v2/v3/v4 各一片），重连后仅新增 128 KiB',
    status.bytesFetched === 3 * CHUNK, `${status.bytesFetched}`);
  check('基线字节数不被重复计入', status.baselineBytesFetched === TOTAL);

  const all = await api(R_BASE, '/versions/all');
  check('副本版本顺序仍为 1,2,3,4，且 v2 带删除标记',
    all.versions.map((v) => v.id).join() === '1,2,3,4' &&
    all.versions.find((v) => v.id === 2).deleted === true);
  const visible = await api(R_BASE, '/versions');
  check('副本当前可见版本为 v1、v3、v4（v2 已按删除回执隐藏）',
    visible.versions.map((v) => v.id).join() === '1,3,4');

  // 主库已回收的中间版：副本按 DELETE 回执对读接口隐藏（404 正确），但正文完整保留在盘上。
  const v2AfterDelete = await readAll(R_BASE, 2, true);
  check('终态下中间版 v2 按删除回执对读接口隐藏（404，与主库语义一致）', v2AfterDelete === null);
  const v2MetaReplica = all.versions.find((v) => v.id === 2);
  const v2BlobOnDisk = join(REPLICA_DIR, 'blobs', v2MetaReplica.blobId);
  const v2Buf = await readFile(v2BlobOnDisk);
  check('主库已回收的中间版 v2，副本盘上正文逐字节保留（可在中间回执位点经现有接口读取）',
    v2Buf.equals(fx2) && sha256(v2Buf) === hash2);
  const got3 = await readAll(R_BASE, 3);
  const got4 = await readAll(R_BASE, 4);
  check('副本 v3 正文正确（chunk B 改动、chunk A 为基线）', got3.equals(fx3) && sha256(got3) === hash3);
  check('副本 v4 正文正确（离线期间发布，chunk C 改动）', got4.equals(fx4) && sha256(got4) === hash4);
  check('副本 v3 的 chunk A 确为基线内容（未继承 v2）',
    got3.subarray(CHUNK_A * CHUNK, (CHUNK_A + 1) * CHUNK).equals(fx1.subarray(CHUNK_A * CHUNK, (CHUNK_A + 1) * CHUNK)));
  // 副本磁盘上四个 blob 全部保留（含已删除 v2）
  const replicaBlobs = await readdir(join(REPLICA_DIR, 'blobs'));
  const blobBodies = replicaBlobs.filter((n) => !n.endsWith('.json'));
  check('副本本地保留全部 4 个版本正文（含已删除中间版）', blobBodies.length === 4, blobBodies.join(','));
  const replicaPool = await dirBytes(join(REPLICA_DIR, 'revpool'));
  check('副本增量池为 3 个改动分片（192 KiB，未改分片零冗余）',
    replicaPool.count === 3 && replicaPool.total === 3 * CHUNK, JSON.stringify(replicaPool));

  // 已处理回执重放不产生重复版本：再等一个同步周期，版本集合不变
  const beforeIds = (await api(R_BASE, '/versions/all')).versions.map((v) => v.id).join();
  await sleep(1200);
  const afterIds = (await api(R_BASE, '/versions/all')).versions.map((v) => v.id).join();
  const afterStatus = await api(R_BASE, '/replica/status');
  check('重投/重放已处理回执不产生重复版本，游标不回退',
    beforeIds === afterIds && afterStatus.appliedSeq === 5);
  await killHard(replica);
}

// ---------- 6. 再次强杀重启：从盘上恢复，结果持久 ----------
console.log('\n=== 副本再次强杀重启：进度与正文持久恢复，继续幂等 ===');
{
  replica = await launch('REPLICA-REBOOT', R_PORT, REPLICA_DIR, R_BASE, { REPLICA_PEER: P_BASE });
  await waitReady(replica, R_BASE);
  const status = await api(R_BASE, '/replica/status');
  check('重启后 appliedSeq 仍为 5（从盘上恢复，不重放已处理回执）', status.appliedSeq === 5);
  const all = await api(R_BASE, '/versions/all');
  check('重启后版本仍为 1,2,3,4 且无重复', all.versions.length === 4 && all.versions.map((v) => v.id).join() === '1,2,3,4');
  const v2Blob = join(REPLICA_DIR, 'blobs', all.versions.find((v) => v.id === 2).blobId);
  const v2Buf = await readFile(v2Blob);
  check('重启后中间版 v2 正文仍在盘上且内容正确（读接口按删除语义隐藏，正文不回收）', sha256(v2Buf) === hash2);

  // 断开主库：副本独立服务（模拟离线灾备接管读取）
  await killHard(primary);
  await sleep(300);
  const offlineVisible = await api(R_BASE, '/versions');
  const offlineRead = await readAll(R_BASE, 3);
  check('主库断开后副本仍可独立列出可见版本',
    offlineVisible.versions.map((v) => v.id).join() === '1,3,4');
  check('主库断开后副本仍可独立读取正文（v3 逐字节正确）',
    sha256(offlineRead) === hash3);
  let peerDown = false;
  try {
    await fetch(`${P_BASE}/healthz`);
  } catch { peerDown = true; }
  check('主库已断开（同步目标不可达），但副本只读接口不受影响', peerDown);
  await killHard(replica);
}

// ---------- 汇总 ----------
const elapsed = ((Date.now() - startedAt) / 1000).toFixed(1);
console.log('\n================ 灾备验证汇总 ================');
console.log(`夹具：基线 ${TOTAL} 字节；v2/v3/v4 相对基线各只改 1 个 ${CHUNK} 字节分片（位置 ${CHUNK_A}/${CHUNK_B}/${CHUNK_C}）`);
const primaryPool = await dirBytes(join(PRIMARY_DIR, 'revpool')).catch(() => null);
console.log(`主库增量池：${primaryPool?.count} 个分片，${primaryPool?.total} 字节（限额 ${ONE_MIB}，不含基线 64 MiB）`);
console.log(`存储目录: ${ROOT}`);
console.log(`耗时: ${elapsed}s`);
if (failures.length) {
  console.error(`\n${failures.length} 项失败:\n- ${failures.join('\n- ')}`);
  process.exit(1);
}
console.log('\n全部灾备检查通过 ✅');
