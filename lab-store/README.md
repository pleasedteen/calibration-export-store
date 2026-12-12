# lab-store：采集网关本地校准记录持久化服务

纯 TypeScript / Node.js（无第三方运行时依赖）实现的本地持久化 KV 服务，满足：

- **原子批量写入**：一批键值要么整体生效、要么整体不可见；`fsync` 成功后才回执
- **快照隔离多键读**：一次多键读取只取一次不可变快照引用，只能看到完整的批前或批后状态
- **可续读分页归档导出**：开启导出时固化当时视图为独立只读段；确认一页才推进，未确认页重读结果逐字节相同；覆盖写入与后台整理不影响已开启的原视图
- **后台整理不阻塞写入**：快照段在提交锁之外渲染，仅在原子发布瞬间持锁，写入持续收到回执
- **崩溃一致性**：重启后保留所有已确认写入；只持久化了一半的末批（撕裂 WAL 帧）被整体丢弃；原导出从最后确认位置续读原视图

## 一键复跑（自带数据，无需准备）

```bash
npm install
npm run demo
```

该命令用 320 条 × 200 KiB（合计 64 MiB 逻辑数据）自动跑两轮并输出全部核对结果：

1. **正常轮**：写入 64 MiB → 归档确认前 56 MiB、留一页未确认 → 等量覆盖与后台整理重叠（并发读压测）→ 暂停写入、整理完成后退出前取样磁盘
2. **故障轮**：同样准备数据后，在「整理与覆盖写入重叠」时注入掉电（退出码 92），重启并计时验证；随后再注入一次撕裂 WAL 末批（退出码 91）验证部分持久化批次不生效；恢复后整理并取样磁盘

输出包含：每条 PASS/FAIL 数据核对、**恢复耗时（要求 ≤ 4 s）**、两轮整理后的**持久化文件大小合计（要求 ≤ 96 MiB）**。

## 启动服务

```bash
npm run build
node dist/server.js <数据目录> [端口，默认 8080]
# 或
npm start -- ./data 8080
```

## HTTP 接口

值统一以 base64 字符串传输；`value: null` 表示删除。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/batch` | 原子批量写入。body：`{"batchId"?: string, "pairs": [{"key":"k","value":"<base64 或 null>"}]}`，返回 `{seq, batchId, applied}` |
| `POST` | `/get` | 一次多键同快照读取。body：`{"keys":["k1","k2"]}`，返回 `generation` 与每键 `{key, seq, value}`；也支持 `GET /get?keys=k1,k2` |
| `POST` | `/archive/open` | 开启分页归档导出（固化当前视图）。body：`{"pageSize": 8}`，返回 `{sessionId, total}` |
| `GET` | `/archive/:id/page` | 读当前未确认页，返回 `{position, nextPosition, hasMore, records}`；未 ack 前重复请求结果完全相同 |
| `POST` | `/archive/:id/ack` | 确认一页。body：`{"nextPosition": 100}`；确认位置持久化，之后读才推进 |
| `POST` | `/archive/:id/close` | 关闭归档并删除其视图段 |
| `POST` | `/compact-now` | 同步触发一次后台整理（演示/运维用） |
| `GET` | `/health` / `/stats` | 健康检查 / 序号、键数与归档会话状态 |

调用示例：

```bash
curl -s -X POST localhost:8080/batch -H 'content-type: application/json' \
  -d '{"pairs":[{"key":"dev:0001:calib","value":"aGVsbG8="}]}'
curl -s -X POST localhost:8080/get -H 'content-type: application/json' -d '{"keys":["dev:0001:calib"]}'
```

## 持久化文件（均位于数据目录）

| 文件 | 作用 |
| --- | --- |
| `wal.log` | 预写日志，长度前缀帧 + SHA-256 校验；每批 append+fsync 后才回执。重启时撕裂尾部（长度不足/校验失败）整体丢弃 |
| `live.seg` | 当前已提交状态的不可变快照段（条目级 gzip，尾部带索引与 magic） |
| `view-<会话>.seg` | 某次归档开启时固化的只读视图段，与 live 独立，覆盖/整理不影响它 |
| `sessions.json` | 归档会话元数据（视图文件、页大小、已确认 position），原子 JSON 落盘 |
| `*.tmp-*` | 整理/视图渲染的临时段，发布用 rename 原子切换；崩溃残留于启动时清理 |

### 恢复流程（幂等）

1. 读取 `live.seg` 得到 baseSeq 快照；
2. 顺序扫描 `wal.log`，完整且校验通过的帧中仅重放 `seq > baseSeq` 的部分；撕裂帧丢弃并在启动日志标记 `tornWalRecovered`；
3. 载入 `sessions.json`，归档视图段不可变、确认 position 不变，导出从该位置续读原视图。

### 整理与崩溃的交错安全

- 整理在锁外渲染新 `live.seg.tmp-*`，期间写入照常进 WAL 并回执；
- 发布时短暂持提交锁：`rename` 原子替换 live 段，再把 WAL 原子重写为 cutoff 之后的尾批；
- 崩溃发生在渲染中：仅留下被启动清理的临时段，live/WAL 均未改动；
- 崩溃发生在切换后：新 live 段 + 尾批 WAL 仍可幂等重放；
- 崩溃发生在 WAL 帧写入中：该帧长度/校验不完整，重启时整帧丢弃 → 末批不生效，此前批次保留。

## 目录结构

```
src/
  common.ts    互斥锁、原子 JSON、gzip、目录统计
  segment.ts   不可变段格式（条目帧 + 尾部索引）读写
  wal.ts       WAL 帧编码、fsync 追加、撕裂扫描、崩溃注入点
  engine.ts    原子批次、不可变快照交换、后台整理、归档视图与恢复
  server.ts    无依赖 HTTP 接口
  client.ts    演示用 HTTP 客户端
  data.ts      确定性演示数据（内容可逐字节重建核对）
  demo.ts      两轮一键复跑与全部断言
```

故障注入由环境变量控制（仅演示使用）：`CRASH_COMPACT=1`（整理渲染至 40% 退出，码 92）、`CRASH_WAL_PARTIAL=1`（带 `__torn__` 的批次写一半退出，码 91）。
