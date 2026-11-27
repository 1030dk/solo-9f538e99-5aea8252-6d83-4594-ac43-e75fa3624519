# 检修状态批量更正演练（FastAPI + 双 SQLite）

设备检修状态的批量登记/更正/撤销，交班时可立即查询。主库与副本是**两个独立的
SQLite 文件**；副本只能手动推进，按提交顺序回放，进度与状态在同一事务落盘；
查询带读取额度，可从副本快照或主库重建快照读取。

副本推进采用**日志窗口暂存 + 按窗口折叠**两阶段：先把主库日志按最多 256 个
提交一个窗口搬进副本自己的暂存表，再在单事务里把整窗按设备折叠进读索引。
同一台设备在一个窗口内最多改写一条索引，因此同一组 32 台设备连续 1024 批
更正、从首批之前的副本进度追平时，正常推进累计最多改写 4×32=128 条供数索引。

## 1. 运行

### 本地

```bash
pip install -r requirements.txt
uvicorn app.main:app --reload
# 打开 http://127.0.0.1:8000/docs 可交互试跑全部接口
```

数据库文件默认在 `./data/` 下，可用环境变量覆盖：`DATA_DIR` / `PRIMARY_DB` /
`REPLICA_DB`。

### Docker Compose

```bash
docker compose up --build
# 数据保存在命名卷 maintenance-data 中，容器重启不丢
# 打开 http://127.0.0.1:8000/docs 可交互试跑推进与查询全部接口
# 另开终端跑端到端演练（含 32×1024 大积压追平）：
#   python scripts/demo.py
```

## 2. 数据模型

主库（`primary.sqlite3`）：

| 表 | 作用 |
| --- | --- |
| `main_state` | 当前生效的设备状态（撤销即删除行） |
| `change_log` | 每个提交的逐设备变更（register/correct/revoke，含新旧状态），`seq,id` 有序 |
| `commit_seq` | 单调递增的下一个提交号 |

副本（`replica.sqlite3`）：

| 表 | 作用 |
| --- | --- |
| `read_index` | 回放得到的读索引：有效状态，或 `is_revoked=1` 撤销标记（查询只读这张表） |
| `replica_progress` | 最近一次**完整落盘（折叠）**的提交号（重启/失败后的接续点） |
| `log_spool` | 主库 `change_log` 的副本侧暂存：按 256 提交窗口整体搬入，折叠后删除；已暂存未折叠的数据对查询不可见 |
| `spool_progress` | 已读入暂存区的最高主库提交号（崩溃后续跑据此跳过已读日志） |
| `replica_fault` | 故障注入设置（演练用） |

> 旧卷兼容：副本 DDL 全部 `CREATE TABLE IF NOT EXISTS`，只有旧表的 SQLite
> 文件重新打开时会自动补建 `log_spool` / `spool_progress`，原有进度保留。

## 3. 接口（均在 /docs 可见）

### 主库写入

- `POST /maintenance/batch`：整批登记/更正/撤销，**单事务**提交，任一条目不合法
  整批回滚且不发提交号；成功返回递增 `seq`。
  - `register` 只能用于未登记设备且必须带 `new_status`
  - `correct` / `revoke` 只能用于已登记设备
  - 同批设备号不可重复
  - 状态取值：`maintenance` / `overhaul` / `in_service`

### 副本回放（手动）

- `POST /replica/advance`：沿用推进上限 `max_commits`，按提交顺序推进。
  引擎按 256 提交一个窗口做「暂存→折叠」，每窗状态/撤销标记与进度在同一
  事务落盘；返回本次应用的提交号列表（回执）。
- `GET /replica/status`：主/副本提交号、待回放提交、故障设置。
- `POST /replica/fault` / `DELETE /replica/fault`：注入/清除回放故障（在故障
  提交所在窗口开启前中断，故障点之前的窗口照常落盘，清除后再推进即接续）。

CLI 形式（与 HTTP 入口共用同一个 `app.replay.advance` 引擎，可模拟进程级崩溃）：

```bash
python -m scripts.replay --max-commits 5
python -m scripts.replay --crash-at 3   # seq3 折叠事务落盘后 os._exit，模拟 kill -9
python -m scripts.replay --status       # 含 spooled_seq 暂存水位
```

CLI 回执逐笔打印 `applied seq=N`，收尾行带本次计量 `index_writes`（实际改写
的供数索引条数）与 `log_commits_accessed`（实际访问的主库日志提交号数，
只查日志索引也算）。故障退出码 2，日志缺口退出码 3，崩溃退出码 1。

### 查询 `POST /query`

请求：1～32 个不重复设备号、`min_commit`（已签发的最低提交号）、
`main_read_cap`（主表探查上限）、`log_read_cap`（日志实读条数上限）。

- **副本达到/超过 `min_commit`**：整批从同一副本快照读取，`served_from=
  replica_snapshot`，`used_seq` 为副本快照提交号。
- **副本落后**：查询**不等待回放、也不推进副本**；用「可用副本读索引 + 主库
  变更日志 + 主表」拼出查询开始读库时的主库快照，`served_from=
  primary_reconstructed`，`used_seq` 为主库快照提交号。
- 任一额度不足：整批 HTTP 400（`quota_exceeded`），不返回部分结果，错误体带
  两项实读数与上限。
- 主库最新提交号都小于 `min_commit`：HTTP 409。
- 结果中未登记设备返回 `registered=false`；撤销过的设备额外带 `revoked=true`。

## 4. 读取计量规则

| 读取动作 | 计入 |
| --- | --- |
| 副本 `read_index` 探查一次（含未命中） | `main_reads` +1（按主表探查计） |
| 读到索引中的**状态**（来源主表） | `main_reads` +1 |
| 读到索引中的**撤销标记**（来源日志） | `log_reads` +1 |
| 主库 `change_log` 实读一条变更（撤销也算） | `log_reads` +1 |
| 重建时探查主库 `main_state`（含未命中） | `main_reads` +1 |

落后重建的每设备顺序：副本索引探查 → 主库日志增量
（`replica_seq < seq <= 快照seq`，按 seq,id 折叠出最新状态/撤销）→
无增量且索引无痕迹时探查主表兜底。

## 5. 失败与重启语义

- 推进按提交顺序、按窗口进行；每个窗口的 `read_index` 折叠与 `replica_progress`
  在同一事务，崩溃时未提交事务整体回滚，已提交窗口不丢，重启后从
  `last_seq+1` 接续，不会重复折叠。
- 窗口开启前**只查主库日志索引**确认提交号连续（只查索引也计入
  `log_commits_accessed`）：发现日志缺口立刻抛 `LogGapError`，停在缺口前
  一笔，缺口窗口不暂存、不折叠，副本进度不变。
- 故障注入在故障提交所在窗口开启前抛 `ReplayFault`，故障点之前的窗口正常
  落盘，故障提交及之后本次不应用；清除故障后再次 `advance` 即从断点继续。
- `--crash-at` 仍在指定提交随折叠事务**落盘后**退出（CLI 用 `os._exit`
  模拟 kill -9）。
- 主库末号与故障设置不变时，崩溃续跑最多重读一个窗口（256 笔）中断前已读
  过的主库提交：已暂存窗口直接复用 `log_spool`，不回主库重读。
- 副本的设备状态、撤销标记和进度在同一事务一起生效；重启后未生效
  （只暂存未折叠）的数据不参与查询——查询只读 `read_index`。

## 6. 并发与快照

- SQLite 开启 WAL，读写不互相阻塞。
- 写入连接（批量写入、副本推进）进程内共享，用一把 RLock 把端点级写操作
  串行化，避免请求线程在同一连接上交错事务。
- `/query` 不使用写连接，而是**每次请求各开一对独立连接**且不持有写锁：
  即使副本推进暂停在读取/暂存主库日志的窗口之间，`/query` 也能立即开快照
  返回，不等待、不推进副本，仍按原规则选库和计量，整批设备固定在查询开始
  时的同一提交点（主库、副本各一个 `BEGIN DEFERRED` 只读事务，读完即释放）。

## 7. 测试与演练

```bash
pytest tests/ -q          # 37 个测试：批量事务、计量、限额、故障、缺口、
                          # 128 改写上限、256 重读上限、崩溃接续、推进中查询
python scripts/demo.py    # 对运行中的服务跑完整端到端脚本（含 32×1024 大积压）
BATCHES=300 python scripts/demo.py   # 用更小规模快速演练
```

测试覆盖（在原有 22 个测试全部保留的基础上新增）：

- 整批回滚不消耗提交号、撤销删主表行但留日志
- 手动按序回放、故障中断/清除接续、重开副本文件后续接
- 两条查询路径的结果一致性、精确计量、额度整批报错、落后时不推进副本
- CLI `os._exit` 崩溃后从最近完成提交接续；续跑不重读已暂存窗口
- **32 台设备 × 1024 批更正从首批之前追平：索引改写恰为 128 条（上限内）**
- **崩溃续跑对主库日志的重读不超过 256 笔；只查日志索引也按提交号计量**
- **日志缺口在只查索引阶段发现，停在缺口前一笔，副本数据不动**
- **推进暂停在暂存/折叠窗口之间时，`/query` 立即返回且不推进副本**
- **旧 SQLite 卷（无暂存表）重新打开自动补建表并从原进度接续**
- HTTP 层 200/400/409/422 行为

## 8. 暂存 + 折叠的改写/重读上限是怎么来的

- 窗口大小 `SPOOL_WINDOW = 256`（`app/replay.py`），同时是崩溃续跑对主库
  日志的最大重读量。
- 折叠用一条 `INSERT ... SELECT ... ROW_NUMBER() OVER (PARTITION BY device_id)`
  加 `ON CONFLICT DO UPDATE` 完成：每个窗口内每台设备只取最新一笔，最多
  改写一条 `read_index`。
- 32 台设备连续 1024 批：`ceil(1024/256) = 4` 个窗口，每窗 32 台各一条，
  累计 `4 × 32 = 128` 条索引改写（INSERT/UPDATE 都计、重复改写照计）。
- 主库日志的实际访问按提交号去重统计（`AdvanceStats.log_commits_accessed`）：
  只查日志索引确认连续性也算访问；已暂存窗口续跑时不再访问主库。

## 9. 已知缺项（演练范围外）

- 单进程内共享 SQLite 连接，靠 `busy_timeout` + 短事务处理并发；没有做多实例
  部署、写领导者选举或网络协议的复制。
- 没有认证鉴权、分页（设备数上限 32）与审计查询接口。
- 故障注入是演练开关（持久化在副本文件里），生产形态应移除。
- 未接入真实持久化设备/消息队列，副本数据源是同机主库文件而非跨节点传输。
