# 调度录音归档台（Ogg Opus 边录边传 · 校验即归档 · 坏段跳过续收）

调度台对讲终端把每通通话编码为一条 **Ogg Opus** 流，用一次持续的分块上传推送
（可能长达数小时）。无线链路偶发会打坏一页数据。本服务在上传进行中就按页校验、
按 **48 kHz 扣除 OpusHead pre-skip** 计算“已校验部分”的时长；**遇到坏页不再中止整通
通话**，而是记录一个坏段并从坏页之后第一个合格页接着校验、继续收录后面数小时的录音。
页面可从头播放/下载该部分；下载/试听文件剔除坏段字节、其余页与上传逐字节一致，坏段后
的音频保持原时间位置可直接播放。同时保留与上传字节完全一致的原始流并逐段标出坏段的
起止偏移与丢失时长。强停重启后坏段列表与可收听内容与重启前一致。

- 后端：**仅 Python 3.11 标准库**（`http.server` 多线程 + 流式 Ogg 解析），零第三方依赖
- 前端：原生 HTML/CSS/JS 单页，无构建步骤
- 部署：`docker compose up --build` 即可

---

## 快速开始

### 方式一：Docker Compose（推荐）

```bash
docker compose up --build -d
# 或前台运行查看日志
docker compose up --build
```

- 网页地址：<http://localhost:8000/>
- 兼容地址：<http://localhost:8080/>（应用在容器内同时监听 8000 与 8080，compose 分别发布）
- 健康检查：`GET /api/health`（另支持 `/health`、`/healthz` 别名）
- 数据持久化到宿主机 `./data`（`./data/calls/<call_id>/`），容器重建/重启不丢。

### 方式二：直接用 Python 运行（开发/自测）

```bash
python3 -m app.server                      # 默认 0.0.0.0:8000，数据目录 ./data
python3 -m app.server --port 18000 --data-dir /tmp/archive-data
# 也可用环境变量：HOST / PORT / ARCHIVE_DATA_DIR / WEB_DIR
```

然后打开 <http://localhost:8000/>。

### 终端推送示例

```bash
# 1) 创建通话，得到 call_id
curl -X POST http://localhost:8000/api/calls \
  -H 'Content-Type: application/json' \
  -d '{"title":"3号调度台 · 09:00 早班"}'

# 2) 一次持续上传整段 Ogg Opus（Content-Length 与 Transfer-Encoding: chunked 都支持）
curl -X POST --data-binary @call.ogg \
  http://localhost:8000/api/calls/<call_id>/stream

# 或分块追加（终端“分块上传”语义），最后显式收尾
curl -X POST --data-binary @chunk-000.bin \
  http://localhost:8000/api/calls/<call_id>/chunks
curl -X POST --data-binary @chunk-001.bin \
  http://localhost:8000/api/calls/<call_id>/chunks
curl -X POST http://localhost:8000/api/calls/<call_id>/complete
```

随仓库附带一个终端模拟/故障注入工具（生成/准备好一个真实 `.ogg` 后即可使用）：

```bash
python3 scripts/simulate_push.py --file test.ogg --mode chunks \
    --chunk-size 16384 --interval 0.2          # 页面上可看到时长逐页增长
python3 scripts/simulate_push.py --file test.ogg --mode stream --http-chunked
# crc/magic/version/seq/serial: 可恢复坏页（跳过坏段后续收）
# foreign: 其他流的页（serial 不符）；stale: 重发旧页；giveup: 坏页后 >1MiB 无合格页（中止）
python3 scripts/simulate_push.py --file test.ogg --fault crc
python3 scripts/simulate_push.py --file test.ogg --fault giveup
# disconnect: 模拟断网
```

---

## 网页功能

- **通话列表**：状态徽标（上传中 / 已完整归档 / 已中止·前缀已归档 / 整份不收）、
  已校验时长、字节数、坏段数与中止原因摘要，每秒自动刷新。
- **新建通话**：可填标题与自定义通话编号（字母/数字/`-_.`，≤64）。
- **实时指标**：
  - 已校验时长 `mm:ss.t`（公式见下）；
  - `granule - pre-skip` 的 PCM 采样位置；
  - 已校验页数与末页序号、已收字节、校验切点偏移、pre-skip、Head/Tags 状态、存档大小与 sha256。
- **坏段列表**：逐段列出每个坏段的**起止字节偏移（十进制/十六进制）、长度、原因、
  坏段前后最近有效 granule 之差折算的丢失时长（采样数+秒）、以及是否已跳过续收/超窗中止**。
- **试听**：播放器载入的是点击时刻创建的**固定快照**
  （`POST /api/calls/<id>/snapshots` → `/api/snapshots/<sid>/audio`），
  支持 HTTP Range 拖动；上传继续不会改变已加载的播放内容。
- **下载**：
  - “下载已校验部分”指向 `GET /api/calls/<id>/download`，在**请求开始那一刻**
    捕获校验切点，返回**剔除全部坏段字节后的好页拼接 + EOS 收尾页**（若好页已含原始
    EOS 则不再补页）；坏段后的音频保持原 granule 时间位置；
  - 已收尾通话则下载 `archive.ogg`；正常完成（无坏段）即原始完整流；
  - “下载原始字节（含坏页）”返回 `raw.ogg`，与实际上传字节逐字节一致，供核对。
- **推送面板**：选择本地 `.ogg/.opus` 后可“单次分块上传（整文件流，带进度）”，
  或用“边录边传模拟”按块大小/间隔分段推送，支持“停止并归档”“模拟断网”。
- **原因横幅**：中止/坏页/拒收时醒目展示中文原因、原始报错、**字节偏移（十进制+十六进制+KiB）**、
  以及坏页的期望/实际序号、序列号、CRC 等细节；含坏段的完整归档也会在此提示跳过情况。

---

## 校验与坏段跳过规则（与需求逐条对应）

### Ogg 页校验（流式，逐页）

每页（最长 65307 字节）在缓冲到完整页后依次检查。校验和正确、页序列号（serial）与本通话
一致、且页序号（seq）大于已收最后一页的页判为**合格页**：

| 原因码 | 触发条件 | 坏段中是否合格 |
| --- | --- | --- |
| `bad_page_crc` | 页 CRC-32（Ogg 多项式 `0x04C11DB7`，CRC 字段先置零）不匹配 | 否 |
| `bad_page_magic` | 捕获模式不是 `OggS` | 否 |
| `bad_page_version` | 页版本号不是 `0` | 否 |
| `bad_page_serial` | 页序列号与本流已建立的 serial 不一致（其他流的页） | 否 |
| `bad_page_seq` | 页序号不大于已收最后一页（重发的旧页/重号） | 否 |

**关键判定（按需求）**：

- **页面本身完好、只是页序号跳号的页直接算合格**：CRC/serial 正确且 seq 更大即可，
  不要求序号连续，不产生坏段。
- **重发的旧页和其他流的页都不算合格**：seq 不大于已收最后一页（含重号）、或 serial
  不符的页在恢复扫描中被跳过，不会重启或重复一个坏段。

### 坏段跳过与续收

1. 任一页校验失败即记录一个**坏段**，其起点为该坏页的字节偏移；解析器进入恢复扫描，
   从坏页起点向后寻找第一个合格页。
2. 合格页的起点即坏段的**结束偏移**（区间 `[坏页起点, 合格页起点)`，左闭右开），
   因此坏段恰好覆盖坏页及其间所有不合格字节，**不会多丢一个好页**。
3. 找到合格页后从该页继续正常校验，后续数小时录音照常收录；同一通通话可记录多个坏段。
4. **恢复窗口为 1 MiB**：合格页起点距坏页起点不超过 `1 MiB` 才接受。坏页后 1 MiB 内
   找不到合格页，或上传在此之前结束（断网/EOF/人工中止/强停），就**按原规则以该坏页的
   原因和偏移中止存档**（状态 `aborted`，保留坏页之前的好页前缀 + 合成 EOS）。
5. 坏段的**丢失时长** = 坏段前最近有效 granule 与坏段后第一个带有效 granule 的合格页
   granule 之差，按 48 kHz 折算为秒；合格页 granule 为 `-1`（跨页未完成包）时顺延到
   下一个有效 granule。头齐备前没有有效 granule 时该字段留空。

### 必要头

- 第一个包必须是 `OpusHead`（解析 version/channels/pre-skip/输入采样率）；
  第二个必要包是 `OpusTags`。
- 直到收尾仍缺 `OpusHead` 或 `OpusTags` 的通话状态为 `rejected`，**整份不收**
  （不生成可播放归档，音频接口返回 409/404）；**OpusHead、OpusTags 损坏仍整份不收**
  （坏页若发生在必要头齐备之前，直接拒收，不做跳过续收）。

### 已校验时长

依据 RFC 7845 §4.3：

```
PCM 采样位置 = granule_position - pre_skip
已校验时长(秒) = max(0, 最后一个完整包所在页的 granule - OpusHead.pre_skip) / 48000
```

- granule 只取“该页上有完整包完成”的页（RFC 7845 §4：页 granule 即截至该页
  最后一个完整包的采样数；整页被一个未完成包占满时 granule 为 `-1`，不采用）。
- 跳过坏段后，已校验时长仍取自最后一个合格页的 granule，因此坏段后的音频天然保持
  其原始时间位置（归档里出现一段与丢失时长相等的静音时间轴空隙，而非把后段音频前移）。

### 归档收尾与可播放视图

- **好页拼接**：可播放归档/在线视图由 raw.ogg 中所有“好段”（被坏段隔开的连续合格页
  区间）**逐字节原样拼接**而成，坏段字节被剔除；好页与上传字节完全一致。
- **EOS 收尾**：若好页已包含流原始 EOS 页则不再补页；否则在末尾追加一个带正确 CRC 的
  27 字节空 EOS 页（序号接最后一个合格页），保证文件可直接播放。
- **正常完成**（读到流结束且已见到 EOS 页、两个头齐全、无坏段）：`archive.ogg` 为
  `raw.ogg` 的流式拷贝（字节一致），状态 `completed`；有坏段但最终见到 EOS 的也判
  `completed`，只是归档剔除了坏段字节。
- **中止**（超窗/EOF/断网/重启，头齐全）：状态 `aborted`，记录
  `abort_reason / abort_message / abort_offset / bad_page` 与坏段列表。
- 坏页之后以及未收全的残页字节仍保留在 `raw.ogg` 中作为证据，`raw.ogg` 永不改写或删除。
- 归档先写 `archive.ogg.tmp` → fsync → 原子 `os.replace`；`meta.json` 同样原子替换。

### 快照与并发、内存

- 在线试听/下载的“虚拟视图”在**请求开始时**快照好段区间表、切点与 EOS 参数（快照本身
  只有几十字节元数据，最多保留 256 个）；按 64 KiB 缓冲跨好段流式读取 raw.ogg，支持
  Range。上传途中开始的下载捕获当时的好段，后续上传/收尾不改变该响应。
- 每个通话一把 `RLock`；不同通话的上传线程、下载线程、归档线程互不阻塞
  （`ThreadingHTTPServer` + `daemon_threads`）。
- 上传读循环、CRC、页缓冲（正常态 ≤ 一个页 ~64 KiB；恢复态缓冲天然以 1 MiB 窗口 +
  一个最大页为上界，超窗即终止）、归档拷贝、下载 Range 输出全部定长缓冲；不缓存音频包/
  整文件。压测：合成 **210 MB / 约 12.3 小时**干净流，进程峰值 RSS ≈ **22 MB**。

### 强停重启恢复

- 每收到数据即写入 `raw.ogg`（`O_APPEND` 写系统调用，无用户态缓冲滞留），
  校验状态（含坏段列表）节流持久化到 `meta.json`（坏段开闭与终态强制写）。
- 启动时扫描 `data/calls/*/meta.json`：对仍为 `uploading` 的通话，**重新顺序扫描
  `raw.ogg`**（同一套带坏段跳过的校验器）重建切点/头/granule/坏段列表：
  - 扫到坏页 → 在 1 MiB 窗口内继续找合格页，重建同样的坏段区间；
  - 超窗或扫到文件结束仍在恢复态 → 按对应坏页原因/`process_restart` 中止；
  - 扫到完整 EOS 且头齐全 → 补判 `completed` 并生成归档；
  - 否则按 `process_restart` 中止，用好段拼接 + EOS 生成 `archive.ogg`。
- **重启后已收部分的坏段列表与可收听内容和重启前一致**（坏段区间、granule、丢失时长、
  下载字节均相同）。
- 已终态但 `archive.ogg` 缺失的，按 meta 中的好段/切点重建。
- 集成测试以 `SIGKILL` 强杀子进程后用同一数据目录重启验证：坏段列表逐项一致、下载归档
  字节与重启前完全相同、ffmpeg 可解码。

---

## HTTP API 摘要

| 方法与路径 | 说明 |
| --- | --- |
| `POST /api/upload` | 二合一便捷端点：直接接收原始 Ogg 字节并自动建通话（query 可选 `?title=&call_id=`，或 `X-Title` 头），响应即该通话 meta |
| `GET /api/health` | 健康与存储统计 |
| `GET /api/reasons` | 原因码 → 中文标签 |
| `POST /api/calls` | 创建通话，body：`{"title": "...", "call_id": "可选"}` → 201 + meta |
| `GET /api/calls` | 通话摘要列表（新→旧） |
| `GET /api/calls/<id>` | 单个通话完整状态（含时长/偏移/坏页细节） |
| `POST|PUT /api/calls/<id>/stream` | 一次连续上传原始 Ogg 字节（支持 Content-Length / chunked）；结束自动收尾；坏页默认跳过续收，仅超窗/头损坏才 422 |
| `POST /api/calls/<id>/chunks` | 追加一个原始分块（Content-Length body），返回最新 meta；超窗坏页 422 |
| `POST /api/calls/<id>/complete` | 声明分块推送结束，按是否见到 EOS 判定完成/中止 |
| `POST /api/calls/<id>/abort` | 人工中止并归档已校验前缀 |
| `POST /api/calls/<id>/snapshots` | 为当前可播放位置创建固定快照 → `{snapshot_id, audio_url, download_url, ...}` |
| `GET /api/snapshots/<sid>/audio` | 快照内联播放（支持 `Range`，206/416） |
| `GET /api/snapshots/<sid>/download` | 快照附件下载 |
| `GET /api/calls/<id>/audio` | 最新位置内联播放（每次请求捕获当前切点，支持 Range） |
| `GET /api/calls/<id>/download` | 最新位置附件下载（下载开始时刻的已校验位置） |
| `GET /api/calls/<id>/raw` | 原始上传字节（证据，含坏页/残页） |

媒体响应均为 `Content-Type: audio/ogg`、`Accept-Ranges: bytes`、`Cache-Control: no-store`，
并带 `Access-Control-Allow-Origin: *`；`OPTIONS` 预检放行。

### `meta.json` 关键字段

```json
{
  "id": "20261211191008-017a64",
  "status": "completed",          // uploading | completed | aborted | rejected
  "serial": 4287550896,
  "pre_skip": 312, "channels": 1, "input_sample_rate": 48000,
  "head_seen": true, "tags_seen": true, "eos_seen": true,
  "page_count": 5, "last_seq": 5,
  "raw_bytes": 15633, "valid_offset": 15633,
  "checkpoint_granule": 144312,
  "duration_seconds": 3.0, "duration_ms": 3000,
  "bad_segment_count": 1,
  "open_bad_segment": false,
  "bad_segments": [
    {
      "index": 0,
      "reason": "bad_page_crc",
      "reason_label": "Ogg 页校验和（CRC）错误",
      "start_offset": 4870,          // 坏页起点
      "end_offset": 10097,           // 第一个合格页起点
      "length_bytes": 5227,
      "granule_before": 48000,       // 坏段前最近有效 granule
      "granule_after": 144000,       // 坏段后第一个有效 granule
      "lost_samples": 96000,
      "lost_duration_seconds": 2.0,
      "recovered": true,             // false = 超窗/EOF 未恢复
      "closed": true,
      "recovery_seq": 4,
      "bad_page": {"stored_crc": "0x...", "calculated_crc": "0x...", "seq": 3, "serial": "0x..."}
    }
  ],
  "abort_reason": null,
  "archive_bytes": 10433, "archive_sha256": "...", "archive_eos_seq": 5
}
```

未恢复而中止时，最后一个坏段 `recovered=false`、`end_offset` 取收到的原始字节末尾，
顶层 `abort_reason/abort_offset/bad_page` 记录该坏页的原因与偏移。

---

## 数据目录

```
data/
└── calls/
    └── <call_id>/
        ├── raw.ogg        # 收到的全部上传字节（追加写，永不改写；含坏页/残页）
        ├── archive.ogg    # 可播放归档：好段拼接（坏段剔除）+ EOS（无坏段且完整时等于 raw 拷贝）
        └── meta.json      # 状态/校验点/坏段列表/原因/偏移（原子写）
```

Docker Compose 把 `./data` 绑定挂载到容器 `/data`（`ARCHIVE_DATA_DIR=/data`）。

---

## 项目结构

```
app/
  __init__.py
  ogg.py        # Ogg CRC、流式页解析/校验、包扫描、OpusHead 解析、EOS 合成、时长公式
  store.py      # CallStore/CallSession、raw 落盘、meta、归档构建、快照、重启恢复
  server.py     # stdlib HTTP 服务、路由、chunked 解码、Range 流式输出、静态 UI
web/
  index.html    # 归档网页
  styles.css
  app.js
scripts/
  simulate_push.py   # 终端推送/分块/HTTP-chunked/断网/坏页注入模拟
tests/
  test_core.py            # 解析器/逐字节喂入/切点归档 + ffmpeg 解码核对
  test_integration.py     # HTTP 全链路、坏段跳过续收、超窗中止、拒收、Range、并发、SIGKILL 重启
  test_stress_memory.py   # 200MB/12h 合成流的内存有界性压测
Dockerfile
docker-compose.yml
.dockerignore
```

## 自测

```bash
# 核心 + 归档可播放性（需要 ffmpeg/ffprobe；脚本默认使用 /tmp/tools 下的静态二进制）
python3 tests/test_core.py /path/to/test.ogg
# HTTP 集成（含子进程 SIGKILL 重启）
python3 tests/test_integration.py /path/to/test.ogg
# 内存压测
python3 tests/test_stress_memory.py 200
# 前端可用 node --check web/app.js 做语法检查；
# 已用 Puppeteer + 无头 Chrome 验证：列表/横幅/播放器真实播放推进/下载/UI 模拟全流程。
```

用 ffmpeg 生成任意时长的真实 Opus 夹具：

```bash
ffmpeg -f lavfi -i "sine=frequency=440:sample_rate=48000:duration=3" \
       -c:a libopus -b:a 32k test3s.ogg
```

---

## 设计取舍说明

- 校验/归档的原子单位是 **Ogg 页**；真实 Opus 复用流的页都在包边界结束，因此
  “最后一个完整包”与“最后一个完整页”一致，时长直接采用该页 granule 并按规范扣 pre-skip。
  对极端的跨页未完成包，解析器仍维护跨页包扫描与 `granule=-1` 保护，并在坏段恢复后重置
  半包重组状态，避免把坏页残留拼进新包。
- **坏段而非整通失败**：合格判定只要求 CRC 正确、serial 匹配、seq 更大，因此完好的跳号页
  直接收录、重发旧页与异流页被忽略；恢复扫描以坏页起点为锚、在 1 MiB 窗口内找下一个
  `OggS` 合格页，坏段区间天然精确到 `[坏页起点, 合格页起点)`，不会误伤好页。
- **时间位置不漂移**：归档只删除坏段字节、不改写任何保留页的 granule/seq，播放器按
  granule 定位，坏段后的音频仍在原始时间点播放（空隙时长 = 坏段 granule 差）。
- 不引入数据库/第三方框架：状态就是每通话一个小 JSON（含坏段列表）+ 两个文件，便于容器化、
  审计与恢复；所有大数据通路（上传落盘、好段拼接、下载）均为固定缓冲流式 I/O，恢复态缓冲
  以 1 MiB 窗口 + 一个最大页为上界。
