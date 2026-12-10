# 印刷母版库（prepress-master）

本地 HTTP 印刷母版库：分片上传与断点续传、版本发布与固定版本下载、字节区间读取、
损坏检测与分片修复、逻辑删除与显式空间回收、**离线灾备副本（基线 + 回执日志 + 内容寻址增量池）**。
正文与业务状态全部持久化到本机目录，强杀进程后已确认的进度和结果可恢复。
纯 Node.js + TypeScript，运行期零第三方依赖。

## 目录布局

```
src/                TypeScript 源码
  metrics.ts        应用层正文/暂存正文字节计量
  util.ts           原子落盘、带计量的读写句柄、哈希
  types.ts          持久化状态与领域类型（含灾备回执/副本状态）
  store.ts          存储引擎（上传/发布/读取/删除/回收/修复/灾备回执与增量池）
  replica.ts        灾备副本同步器（基线引导 + 逐笔回执追赶，断线重试、强杀续传）
  server.ts         本地 HTTP 接口（同一二进制按 REPLICA_PEER 切换主库/副本角色）
test/verify.js      64 MiB 夹具一体化验证（多进程 + 强杀 + 用量断言）
test/verify-dr.js   离线灾备一体化验证（断连 + 中间回执强杀 + 1 MiB 增量材料断言）
<STORE_DIR>/
  state.json        业务状态（上传、修复、版本元数据、灾备回执日志、副本游标），原子写
  blobs/<blobId>        已发布版本正文（不可变；修复时原位改写并保留版本 id）
  blobs/<blobId>.json   该版本每个分片的 sha256（发布原件指纹）
  revpool/<sha256>      灾备内容寻址增量池：只存相对基线变化的分片，GC 永不触碰
  staging/          暂存分片（上传分片、修复分片，确认后可跨重启续用）
  tmp/              临时文件，启动时自动清理
```

## 安装与启动

```bash
npm install
npm run build

# 前台启动（环境变量可选，默认 PORT=8080 STORE_DIR=./data）
STORE_DIR=/var/lib/prepress PORT=8080 npm start
```

看到 `{"event":"listening",...}` 即就绪。同一 `STORE_DIR` 可被新进程重新打开，
启动时不预读任何正文（`GET /metrics` 初始读/写均为 0）。

## 一条命令验证（80 秒内，不含安装依赖时间）

```bash
npm run verify
```

用 64 MiB 确定性夹具，在同一存储目录上依次启动 6 个全新服务进程，覆盖：

- 8 路并发分片上传、相同分片重放幂等、同分片不同内容 409、并发双传同分片；
- 上传/修复途中 `SIGKILL` 强杀，新进程恢复已确认进度后续传；
- 正文传齐一次性发布为最新版，重复完成请求返回原版本；
- 固定版本读取：发布新版后旧句柄仍读旧版本；删除后新请求立即 404，在途下载读完；
- 显式 GC 跳过在用 blob，关闭读取后释放已删除正文；
- 区间读取发现单字节损坏，返回需补传的字节区间；区间之外仍可读；
- 修复只接受与发布原件一致的分片，修好后保留版本标识与发布顺序，重启后结果仍在；
- 分别在两个独立计量窗口打印两项用量（限额均为 1 MiB）。

## 接口用法

正文类请求体为原始字节（`application/octet-stream`），其余为 JSON。

### 分片上传 / 断点续传

```bash
# 1. 创建上传
curl -X POST localhost:8080/uploads -H 'content-type: application/json' \
  -d '{"name":"master.ps","totalSize":67108864,"chunkSize":65536}'
# -> {"id":"up_xxx","totalChunks":1024,...}

# 2. 上传分片（原始字节）。断线后重传同一片：
#    - 内容相同：返回原结果 {"reused":true,"confirmed":true}，不重复写盘
#    - 内容不同：409 CHUNK_CONFLICT
curl -X PUT localhost:8080/uploads/up_xxx/chunks/0 --data-binary @part0.bin

# 3. 查询已确认进度（按索引列出已确认分片及其 sha256）
curl localhost:8080/uploads/up_xxx

# 4. 传齐后一次性发布为最新版；重复调用返回同一版本（幂等）
curl -X POST localhost:8080/uploads/up_xxx/complete
```

### 版本与固定版本下载（整版 / 字节区间）

```bash
curl localhost:8080/versions            # 可见版本（按发布顺序）
curl localhost:8080/versions/latest
curl localhost:8080/versions/1

# 打开读取句柄；版本在打开时固定，之后发布/删除均不影响本句柄。
# 不给 start/end 即整版；end 不含。
H=$(curl -s -X POST localhost:8080/versions/1/read \
  -H 'content-type: application/json' -d '{"start":0,"end":1048576}')
HID=$(node -e "console.log(JSON.parse(process.argv[1]).handle)" "$H")

# 顺序拉取（示例每次 16 KiB）。响应头 x-start/x-end/x-pos/x-eof/x-chunk-index
curl "localhost:8080/reads/$HID/next?maxBytes=16384" -o seg.bin
# 读完关闭
curl -X DELETE localhost:8080/reads/$HID

# 只校验不下载（显式区间校验）
curl -X POST localhost:8080/versions/1/verify \
  -H 'content-type: application/json' -d '{"start":0,"end":65536}'
```

### 损坏识别与修复

读到损坏分片时返回 `422 CORRUPT_BODY`，并给出需要补传的精确区间：

```json
{
  "error": "CORRUPT_BODY",
  "message": "版本 1 分片 10 正文损坏",
  "retryRange": {
    "chunkIndex": 10,
    "chunkStart": 655360,
    "chunkEnd": 720896,
    "expectedSha256": "…发布原件该分片的 sha256…"
  }
}
```

该区间之外的分片可另开句柄正常读取。修复按分片续传，只接受与发布原件一致的内容：

```bash
RID=$(curl -s -X POST localhost:8080/versions/1/repairs | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>console.log(JSON.parse(s).id))")
curl -X PUT localhost:8080/repairs/$RID/chunks/10 --data-binary @fixed-part10.bin
# 内容与原件不符 -> 409 REPAIR_CONTENT_MISMATCH
curl -X POST localhost:8080/repairs/$RID/complete   # 幂等；完成后版本 id 与顺序不变
```

### 删除与显式回收

```bash
curl -X DELETE localhost:8080/versions/2   # 逻辑删除：新请求立即 404，在途下载仍可读完
curl -X POST localhost:8080/gc             # 释放“已删除且无在途读取”的正文空间
```

### 计量

```bash
curl localhost:8080/metrics
# {"bodyBytesRead":…,"bodyBytesWritten":…,"total":…}
```

自本进程启动累计，统计经所有持久化路径实际读写的**正文与暂存正文**字节
（`blobs/`、`staging/`、装配临时文件），重复读写逐次计入，启动预读（本实现为零）也计入；
元数据 JSON、stat、unlink 不计入。

## 离线灾备（主库 + 灾备副本）

同一二进制、同一套读取接口，仅靠环境变量区分角色：

```bash
# 主库（普通模式，照常上传/发布/删除/回收；每次发布与删除额外写一笔灾备回执）
STORE_DIR=/var/lib/prepress-primary PORT=8080 npm start

# 灾备副本（独立 STORE_DIR；REPLICA_PEER 指向主库即进入只读副本模式）
STORE_DIR=/var/lib/prepress-replica PORT=8090 \
  REPLICA_PEER=http://127.0.0.1:8080 npm start
```

### 工作机制

- **回执日志（主库，只追加，序号连续）**：每次发布写一笔 `PUBLISH`（携带新版本完整元数据、
  整体 sha256、每个分片的内容寻址引用与基线锚点）；每次删除写一笔 `DELETE`。回执与版本元数据
  在同一次原子状态落盘对外可见。
- **内容寻址增量池 `revpool/<sha256>`（主库）**：发布新版本时，只把“相对基线同位置分片
  摘要不同”的分片按 sha256 存入增量池；未改分片不入池（副本直接取基线 blob）。相同改动分片
  跨版本自然去重，只存一份。增量池与基线 blob 都**不参与显式 GC**，主库回收中间版正文后，
  副本仍能凭回执 + 增量池重建该中间版。
- **基线（首个发布版本）**：以完整 64 MiB blob 经 `/replication/baseline/blob` 一次性、
  流式、带整体 sha256 校验地交付；基线 blob 永不回收，是整个增量体系的共享底座。
- **副本两阶段同步**：
  1. *基线引导*：下载基线 blob + sidecar，登记为本地版本，回执 1 视为已应用（`appliedSeq=1`）；
  2. *回执追赶*：从 `appliedSeq+1` 逐笔拉回执。`PUBLISH` 只下载相对基线变化的分片到本地
     `revpool/`（已存在则跳过），再以“基线未改分片 + 增量池改动分片”原子装配新版本 blob，
     原样复制版本 id/顺序/时间戳；`DELETE` 仅置删除标记，**正文一律保留**。
- **崩溃与重投安全**：每笔回执的全部正文 fsync、sidecar 落盘、版本与游标在同一次原子状态写
  提交后才推进 `appliedSeq`。强杀重启后从 `appliedSeq+1` 继续；已处理回执重放为纯幂等跳过
  （版本已存在不重复装配、增量分片已存在不重复下载），**不会多发版本、不会重复拉取正文**。
- **离线可读**：副本取得基线后可与主库断开，后台同步循环遇错自动重试；断开期间本地
  `/versions`、固定版本读取等现有接口照常服务，停在任一笔回执都能读到当时可见的版本、顺序与正文。
- **副本只读**：副本模式下上传、发布、删除、GC、修复写入一律返回 `405 REPLICA_READ_ONLY`，
  副本数据只能由主库回执驱动。

### 灾备接口（主库侧）

```bash
curl localhost:8080/replication/head                 # {"lastSeq":N,"count":N} 回执位点
curl localhost:8080/replication/receipts/2           # 第 2 笔回执（PUBLISH/DELETE）
curl localhost:8080/replication/revpool              # 增量池清点（条目、总字节）
curl localhost:8080/replication/revpool/<sha256>     # 下载某个增量分片（原始字节）
curl localhost:8080/replication/baseline/blob        # 基线完整正文（流式）
curl localhost:8090/replica/status                   # 副本：模式、appliedSeq、拉取计量
```

### 增量材料体积（1 MiB 约束）

覆盖全部恢复点所需的一套增量材料 = `revpool/` 内全部改动分片 + 回执日志 JSON 附件。
基线为 64 MiB、后续两版各只改一个 64 KiB 分片且位置不同时，增量池仅 `2 × 64 KiB = 128 KiB`；
即使再发布第三处改动版（3 × 64 KiB = 192 KiB）并删除中间版，连同回执附件仍远低于 1 MiB。
`test/verify-dr.js` 在“删除中间版”这一时点对该体积做硬断言。

### 灾备验证（约 25 秒）

```bash
npm run verify:dr
```

用 64 MiB 基线 + 三个“各只改一个 64 KiB 分片（位置互不相同）”的版本，启动主库与副本两个独立
存储目录，覆盖：副本取得基线后断开、在中间回执（seq=2）处 SIGKILL 强退、冻结态经现有接口读取
当时可见版本/顺序/正文、离线期间主库删除并回收中间版再发布新版、重连后逐笔追赶（含主库已回收
的中间版在副本盘上完整保留）、重投不产生重复版本、再次强杀重启进度持久、主库断开后副本独立服务，
以及增量材料连同附件 ≤ 1 MiB 的体积断言。

> 测试专用环境变量（默认关闭，不影响正常语义）：`REPLICA_AUTOSYNC=0` 只起只读服务不发起同步；
> `REPLICA_CRASH_AFTER_SEQ=N` 在第 N 笔回执原子落盘后立即 SIGKILL，用于确定性验证崩溃续传。

## 持久化与崩溃恢复要点

- 每个分片：写临时文件 → `fsync` → rename → 目录 `fsync` → 状态原子落盘后才算确认；
- 状态 `state.json` 采用临时文件 + rename 原子替换，写入串行化；
- 强杀后重启：未完成上传/修复的已确认分片从 `staging/` 恢复，半成品从 `tmp/` 清除；
- 已发布 blob 的分片指纹保存在 sidecar 中，修复时据此强制比对原件 sha256；
- 灾备副本：回执逐笔原子提交（正文 fsync + 状态原子写）后才推进 `appliedSeq`，
  强杀重启从下一笔继续，重投幂等不产生重复版本或重复正文；增量池/基线 blob 不被 GC 回收。

## 验证脚本的两项用量口径（实测）

| 窗口 | 操作 | 限额 | 实测量级（64 MiB 夹具，64 KiB 分片） |
| --- | --- | --- | --- |
| A | 16 KiB 步长读取（256 KiB 区间 + 1 MiB 处 16 KiB） | 正文读取 ≤ 1 MiB | 约 320 KiB 读取，0 写入 |
| B | 区间发现单字节损坏 + 一次补传修复 + 复验 | 读写总量 ≤ 1 MiB | 约 320 KiB（读 ≈192 KiB，写 ≈128 KiB） |

关键：每个分片从盘上只读一次，校验通过后在句柄内存缓存中交付后续字节，
因此 16 KiB 小步长读取不会重复产生磁盘正文读。
