# AGENTS.md

QMT data pipeline — tick/1m data download, incremental update, and parquet export.

**Location**: This repo lives inside `G:\qmt_projects\qmt-data-pipeline\`, the broader workspace root.

Key adjacent projects (independent repos):
- `../quant-qmt-proxy/` — gRPC/REST/WS proxy wrapping xtquant for remote access
- `../memory_recall/` — Memory Recall plugin

`xtquant/` — QMT's official Python SDK (also installable via `pip install xtquant`). Key modules:
- `xtdata.py` — data API (K线, tick, L2, 财务数据, 订阅)
- `xttrader.py` — trading API (下单, 撤单, 查询)
- `xtconstant.py` — constants (order types, sides)
- `xttype.py` — data types (StockAccount, etc.)

**IMPORTANT: `xtquant/doc/` has API docs (`xtdata.md`, `xttrader.md`). Always check these docs first when writing code that uses xtdata/xttrader APIs.**

`quant-qmt-proxy/` — gRPC/REST/WS proxy wrapping `xtquant` for remote access. See its own `AGENTS.md`.

## Python environment

The project's Python venv is at `./quant-qmt-proxy/.venv`. Use it for any Python scripts in this workspace:

- Windows: `.\quant-qmt-proxy\.venv\Scripts\python`
- Unix: `./quant-qmt-proxy/.venv/bin/python`

Packages like `xtquant`, `pandas`, `pyarrow` are available inside this venv.

## 行情数据源：mini 已退役，改走大QMT 桥（2026-09-15）

**背景**：16:00 `QMT-Tick-Daily` / 16:30 `QMT-1m-Daily` 原先吃的是 **miniQMT 的行情服务**
（`xtdata` 连 `127.0.0.1:58610` = `miniquote`）。2026-09-15 mini 退役（停 `XtMiniQmt`+`miniquote`）
⇒ 该端口消失 ⇒ venv 里真 `xtquant` 的 `connect()` 直接失败（"无法连接xtquant服务"）。

**现在必须这样跑**（两个 .bat 已经内置；手工跑请照抄这两行 env）：
```
set BIGQMT_ACCOUNT_ID=666810082889
set BIGQMT_FORMULA_ENABLED=0
G:\qmt_projects\quant-qmt-proxy\.venv\Scripts\python.exe <script>.py
```

**⚠️ 光设 PYTHONPATH 没用**：本目录每个脚本都会 `sys.path.insert(0, _WORKSPACE)`
（= `G:\qmt_projects`），而那里有一份官方 SDK 副本 `xtquant/` ⇒ 它排在 PYTHONPATH 之前，
`import xtquant` 命中的是旧 SDK。所以 `update_all_1m_mp.py` / `update_all_tick_mp.py`
在模块体里**显式**插了两行把桥的影子包放到最前：
```
sys.path.insert(0, r"C:\bridge-client")
sys.path.insert(0, r"C:\bridge-client\bridge\src")
```
multiprocessing 的 spawn 子进程会重跑模块体，所以这行对子进程同样生效。

**为什么关 FormulaServer**：开着时它对「带 start/end 的 1m 读取」返回 0 行且不回落；
关掉后走 RPC 返回正确的 241 行/天（代价：每次读 ~5.8s，FormulaServer 的 6 列 OHLCV 快通道
只要 0.015s，但那条路只有 6 列，改了会让 parquet 少 5 列 —— **不要动 schema**）。

**板块名**：桥下 `get_stock_list_in_sector("BJ")` = 0（`get_sector_list` 未实现）；
北交所的真名是 **`京市A股`**（343 只），与 `沪深A股`（5220）相加 = `沪深京A股`（5563）。

**⚠️⚠️ tick 必须用 `get_market_data_ex`（2026-09-15 实测，血坑）**：桥的 RPC 在**大QMT 终端
进程内**执行，而终端自带 **Python 3.6 没有 numpy** ⇒ 旧 API `xtdata.get_market_data()` 直接
`RpcServerRepliedError: ModuleNotFoundError: No module named 'numpy'`（tick/1m 都一样）。
而 `process_stock()` 把这个异常吞成 **`return ("skip", code)`** ⇒ **任务照样 exit 0、日志照样
"Skip=5563 看着很正常"，实际当天一个 parquet 都没写**（当天那批文件是 mini 还活着时写的）。
四种读法实测：`get_market_data(tick)` ❌ / `get_market_data(1m)` ❌ /
`get_market_data_ex(tick)` ✅ 4880 行 / `get_local_data(tick)` ⚠️ 列名齐全但 7 列全 NaN。
**判断"任务是不是真的在干活"只能看盘后落盘的文件数**（不是退出码、不是日志）：

```
find /mnt/d/qmt_data_parquet/tick_parquet -maxdepth 2 -name "$(date +%Y-%m-%d).parquet" | wc -l
```

**⚠️ 桥下 tick 只有 18 列（mini 时代 20 列）**：16 列逐值相同；`pvolume`/`stockStatus`
**反而有真值了**（mini 全 0）；真正丢的是 **`tickvol`**（每笔成交量）与 `pe`
（`pe` 在 mini 时代恒为 0，无损失）。`tickvol` **不可重建**（`tickvol.sum()` 339978 股 vs
`volume` 末值 13762 手，口径不同，`volume.diff()` 只对上 392/4880 行）⇒ **不写 NaN 列**。
⚠️ 下游 `small_cap_flow`（devbox）的 `qmt_loader.py` 把 `tickvol`→`tick_count`、
`l3_features.py` 取 `df["tick_count"]` ⇒ 那里会 KeyError（**响亮**优于 NaN 静默毒化）。

**已知小坑**：①下载是异步的，个别股票第一次读可能为空而被记成 `skip`
（2026-09-15 有 2 只）⇒ 重跑一次作业即可（已完成的会 skip）；②手工从 WSL 调这两个 .bat 时
`%DATE%` = `周二 2026/09/15`（带星期前缀）⇒ 日志会写成 `1m_周二 22609.log`；
计划任务上下文没有前缀，所以正式日志名正常；③**全部 11 个 `import xtquant` 的脚本都已打补丁**
（2026-09-15 晚，含 4 个 tick 脚本的 `_ex` 改写；`read_pingan_1m.py` 没有 `_WORKSPACE` 锚点，
桥路径插在首个顶层 `import xtquant` 之前）—— 新增脚本请自己照抄或跑补丁器 `--check` 复核。

补丁可重放（均在 meshdeck 仓库）：
`scripts/qmt-data-pipeline-bridge-patch.py --check|--apply`（桥路径 + 板块名 + .bat env）、
`scripts/qmt-data-pipeline-tick-api-patch.py --check|--apply`（tick 的 `_ex` 改写）；
回归验证：`scripts/qmt-data-pipeline-parity.py`（在 trade-pc 上跑）。

**监控兜底**：`meshdeck/scripts/qmt-preopen-check.sh`（每交易日 08:40 发正报）已含
「**上一交易日** tick_parquet / kline_1m 落盘数 ≥5300」两项 —— 数据没落盘会当天早上就发红邮件。

## ⚠️ 2026-10-16 事故：**盘中压测写进生产目录** ⇒ 648 只 tick 只剩集合竞价（已修，两条防线已落地）

**纪律（五条）**
1. **拿本仓库脚本做压测/演练，必须显式设置输出目录**：
   `set PIPE_OUT_BASE=D:\qmt_data_parquet_test\<tick_parquet|kline_1m>`（三个写盘脚本都支持；
   **不设 = 写生产目录**，与改动前逐字节一致 ⇒ 别指望"默认安全"）。
   **压测前先跑 `smoke-outbase.bat` 验证隔离生效**（3 只票、秒级；打印 `Output:` 与测试目录清单，
   `Output:` 指到生产目录就是隔离失败 ⇒ 立刻停手）。
   2026-10-16 09:15 的负载复现（`update_all_tick_mp.py --limit 1200 --workers 4`，盘前）就是
   把 648 只 `002xxx` 的 `2026-10-16.parquet` 写成了 **1–64 行、只覆盖 09:15–09:24** 的假文件。
2. **`Done! ... Skip=N` 里 N>0 就是警报**（正常交易日 tick 恒为 `Skip=0`；同日重跑才会 >0）：
   它意味着当天文件在本次运行**之前**就已存在（提前跑过/压测过）⇒ 去查那些文件的 mtime 与行数，
   不要因为 `exit=0` 就放过（那天 16:00 那轮就是 `Skip=648` 一跳而过）。
3. **"跳过已完成"的判据是 `存在 && 大小>0`** ⇒ **半截文件会被永久保留**（正式归档永远不会补）。
   补跑前必须先把可疑文件**移出** `tick_parquet/`：放 `D:\qmt_data_parquet\_quarantine\...`，
   **不能放在 `tick_parquet/` 里面**（会被 `{BASE}/tick_parquet/*/` 的 glob 当成一个"代码目录"计数）。
4. **补跑入口只有** `schtasks /run /tn QMT-Archive-Daily`（tick→1m 串行，§13.3）；跑完
   1m 侧 `OK=0 Skip=5578` 是**正常**（文件都在），不是失败。
5. **判据已加第三层**（meshdeck `scripts/qmt-parquet-day-check.py` 的 `ROWS tick_parquet ...`，
   只读 parquet footer；调用方阈值 `zero>0 或 lt100>20`，读不到也判 bad）。tick 正常基线
   （10-12…10-16 全量实测）：`zero=0 lt100=0 min=253 p50≈4000`；事故当天 `lt100=648 min=1 p50=13`。
   ⚠️ **别用文件大小代替行数**：那 648 个（11.6–13.3 KB）与正常最小文件（12.8 KB）区间**重叠**。
## ⚠️ 2026-10-20 事故：`fill_data` 默认 True ⇒ "取不到数据"被伪造成"平盘的一天"（已修）

**纪律（三条）**
1. **归档/落盘类读取必须显式 `fill_data=False`**。兼容层 `get_market_data_ex` 的默认值是
   `fill_data=True`（`bridge/src/bigqmt_signal_trader/xtquant_compat.py` 签名），取不到数据时会
   **前向填充 241 根 `open=high=low=close`、`volume=0` 的假 K 线**。2026-10-15（mini→桥切换）与
   10-19（transport 改 pipe）两天，全市场 1m 日文件就是这样被写成假数据的 ——
   **行数/日期/文件数全部正确**，只看行数的判据完全看不出来。
2. **1m 的"空读"判据要看成交量**：`update_all_1m_mp.py` 现有 `_has_vol()` —— 整段 `volume==0`
   视作空读（走 download 回落），写盘前还有一道兜底（`[1m-zero-vol]` + `return ("empty", code)`）。
   日志里出现 `[1m-zero-vol]` 说明当天该票**真没数据**，不是 bug。
3. **补历史数据的脚本必须用 `multiprocessing` 进程池**（同生产脚本）：桥客户端是进程内单例，
   用线程并发会互相踩成 `RuntimeError: getTradingDatesByMarket ... not authenticated`
   （典型现象：单发成功、4 线程全失败）。
**补历史缺口工具**：`repair_1m_gaps.py`（2026-10-20 落地）—— 批量下载（compat 单例，
`data_wait_seconds=5`）+ 逐只读合并 + 三重校验 + 备份。⚠️ 必须用它的批量路径：
模块级 `download_history_data2` 不吃 `chunk_size`/`data_wait_seconds`，逐只补无源票会
每票白等 60 s。用法与纪律写在脚本头部。

## ⚠️ 2026-12-01 归并熔断：连续非 ok 就停手，别把「等 60 秒」乘上几千只

（事故量化与取证 → meshdeck 仓 `docs/machines/trade-pc-data-pipeline.md` §13.37；本节只写操作规矩）

- 背景：11-27 tick 有 **753 只**票取不到数据，每只走 `download_history_data` 吃 `data_wait_seconds` 默认
  **60 s** 才返回空；主循环之后那段 retry 又把同一批各等一遍 ⇒ tick 从 1.9h 涨到 **5.2h**，11-27 的 1m
  同形态空转 **29 h** 只落 4 个文件。
- 现行实现（`update_all_tick_mp.py` / `update_all_1m_mp.py`，只动父进程计数与流程，`process_stock` 不变）：
  · **熔断 A**：连续 `PIPE_ABORT_CONSEC`（默认 40）只非 ok（fail/empty）⇒ 中止本轮、**跳过 retry**、
    写 `logs/archive_abort_<date>_<stage>.json`、`exit 2`（与"有失败"的 exit 1 区分开）。
  · **熔断 B**：进 retry 前非 ok 比例 > `PIPE_ABORT_RETRY_RATIO`（默认 5%）且数量 > 50 ⇒ 同样跳过 retry。
  · 正常交易日非 ok 只有 0–4 只 ⇒ 两条都不触发，**行为与改动前一致**；`PIPE_ABORT_CONSEC=0` 整体关闭。
- 解读：见到 `archive_abort_<date>_<stage>.json` 或 `[ALERT] … 熔断中止` 就是"数据源/桥当时不可用"。
  **别在原地重试**：按 `backfill_day.bat` 的窗口（15:00-15:59 或 ≥17:55）补跑；11-27 实证数据要等
  客户端自重启（20:50 / 08:50）之后才拿得到（那批文件的 mtime 是 20:57-21:13）。
- 反向提醒：**`exit 1`（有失败/空读）与 `exit 2`（熔断中止）含义不同**，不要混用来判断"跑没跑完"；
  真正判据始终是当天产物数（`find … -name '<date>.parquet' | wc -l`）。
