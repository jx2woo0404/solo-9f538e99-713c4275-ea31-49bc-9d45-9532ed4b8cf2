# 备份启动修复报告（导出线程起不来 / 准备中可查 / 失败可恢复）

日期：2026-12-04 · 分支：main（工作树）

## 1. 问题复现（修复前）

按任务描述构造「上一份成功包已存在 → 下一轮启动时强制 `Thread.start()` 抛
`RuntimeError: can't start new thread`」，修复前实测链路：

1. `POST /api/backup/start` 返回 **409**，错误为线程启动异常 —— 备份页报错（符合现象）。
2. 但 `GET /api/status` 仍是 `phase="running"`、`busy=false`、`error=null`；
   备份记录里新轮次（#2）**永久停在 `status=running`**；该轮冻结的块 dirty 已在
   冻结事务里被清 0，`backup_items` 快照残留。
3. 资源恢复后再次 `POST /api/backup/start` 永远得到
   `409 backup 2 is already running` —— 必须重启进程（启动时 `_recover_orphan`
   才会收尾）才能开新备份。

### 根因

`vdiskbackup/engine.py` 旧 `BackupManager.start()` 在**同一把 `self._lock` 临界区**内
依次执行：

```python
backup = self.store.start_backup(...)   # 已提交 backups(running) 行 + 冻结 + 清 dirty
self.state = RunState(phase="running", ...)
t = threading.Thread(...)
self._thread = t
t.start()                               # ← 资源不足时在这里抛错
```

`t.start()` 失败后没有任何回滚/收尾：DB 运行行、冻结快照、经理状态与单飞标志全部
停在「本轮运行中」。而 `Store.start_backup()` 的 DB 单飞检查（存在 `running` 行即
拒绝）使之后所有启动失败；内存侧 `busy()` 又只看线程存活（失败线程不 alive），
造成「内存以为空闲、DB 以为在跑」的分裂状态。代码里 `RunState.phase` 注释虽列出
`starting`，但从未被使用，准备阶段页面无任何可查状态。

## 2. 修复内容

### 2.1 `vdiskbackup/engine.py`（核心修复）

- 新增经理级准备标志 `self._starting`；`busy()` 改为
  `self._starting or 存活线程`，覆盖「线程对象已建但尚未 alive」的缝隙，准备期间
  重复启动立即按忙处理。
- 重写 `start()` 的启动时序：
  1. 加锁做单飞判定（`_starting` 或线程存活 →
     `RuntimeError("a backup is already starting or running")`，HTTP 409）；
     重试目标校验（`retry=true`）仍在占槽前完成，非法重试返回 409/400 且不留状态。
  2. **先发布 `phase="starting"` 的 `RunState`**（`message="preparing export thread"`）
     并置 `_starting=True`，随即释放经理锁 —— 页面此刻即可查到「准备中」。
  3. 冻结事务 `Store.start_backup()` 在经理锁**外**执行（Store 自有
     `_conn_lock`），准备期间 `/api/status`、`PUT /api/block`、`GET /download`
     不会被启动流程阻塞。
  4. 冻结成功后发布带 `backup_id` 与 `started_at=backup["started_at"]`（即冻结
     事务内记录的实际冻结时刻）的 starting 状态，创建线程对象并挂到 `_thread`；
     **`t.start()` 在经理锁外调用**，线程创建/启动变慢或失败时状态轮询仍能读到
     `starting`。
  5. 线程构造/启动抛错 → 新增 `_fail_launch()` 同步收尾本轮：
     `requeue_backup_items`（把冻结块重新置 dirty）→ `delete_backup_items`
     → `finalise_backup(status=FAILED, error="export thread failed to start:
     <异常类型>: <原因>")` → 置 `state.phase="failed"`、`error`、`finished=True`、
     清 `_starting/_thread`；随后抛出带原因的 `RuntimeError`（接口维持 409，
     响应体与 `/api/status`、备份记录三处都能查到原因）。旧成功包路径完全不动。
  6. 冻结本身失败时复位准备标志与状态后原样抛出（此时尚无备份行提交）。
- 新增 `_create_worker_thread()` 接缝（生产代码就是 `threading.Thread(...)`，
  测试可替换为受控/失败线程）。
- worker `_run()` 入口：先响应「准备期间收到的 abort」；正式开始时在锁内清
  `_starting` 并把 phase 切到 `running`；`finally` 中同时清 `_thread` 与
  `_starting`，任何退出路径都不会卡单飞。
- `abort()` 现在也接受 `starting → aborting`（准备中点中止，worker 入口即按
  `_Aborted` 走既有中止收尾，冻结块 requeue、旧包保留）。
- `status()` 快照新增 `preparing`（`phase=="starting"`）与 `frozen_at`
  （= 本轮 `backups.started_at` 实际冻结时刻；与 `started_at` 同值，前端使用）。
- 更新模块顶部生命周期文档。

语义保持不变并被测试锁定：普通新轮次基准永远是最近一份 `success` 备份（失败/
启动失败轮不改变基准）；失败收尾 requeue 后，下一轮 `start_backup` 在新冻结事务里
重新读取所有 dirty 块的**当前正文**，因此「自上次成功备份开跑以来写过的块」（含
准备窗口、导出期间、失败后恢复前的写入）都会以**新一轮冻结时的最新值**入包；
冻结时刻之后的写入仍留给下一轮。

### 2.2 前端 `vdiskbackup/static/app.js`

- `PHASE_LABELS` 新增 `starting: ["准备中", "badge-starting"]`，并新增各阶段
  中文说明 `PHASE_TEXT`。
- `renderStatus()`：
  - `busy = s.busy || s.phase === "starting"`；准备中徽标显示「准备中」（黄色脉冲），
    「开始/重跑」禁用，「暂停/继续/中止/应用放慢」在准备中也禁用（worker 未起来，
    控制无意义）；
  - 新增冻结时刻渲染：`#freeze-time` 显示「实际冻结时刻 HH:MM:SS」（取
    `frozen_at/started_at`）；准备中进度副文案明确说明正在冻结增量、启动线程；
  - 状态行按阶段给出中文反馈；有 `error` 时红色展示完整原因，成功绿色；
  - 轮询条件纳入 `starting`，抽取 `ensurePolling()`；终态停止轮询并刷新盘图。
- `doStart()`：点击后立即禁用开始/重跑按钮并启动轮询（乐观忙反馈），POST 失败
  （含 409 忙/线程启动失败）在状态行提示 `无法启动：<原因>`，随后
  `refreshStatus()` 渲染服务端最终状态。
- 备份记录表新增「冻结时刻」列（每行 10 列，空态 colspan 同步为 10），逐轮标出
  `started_at`。

### 2.3 模板 / 样式 / 文档

- `vdiskbackup/templates/index.html`：进度区新增 `<span id="freeze-time">`；
  历史表头加「冻结时刻」；更新备份面板提示，说明准备中可写块/下载旧包、重复启动
  提示忙、线程起不来会结束本轮并记录原因、恢复后无需重启且基准仍是上一份成功包。
- `vdiskbackup/static/style.css`：新增 `.badge-starting`（黄色 + 脉冲，
  `prefers-reduced-motion` 下关闭动画）、`.progress-right` 布局、冻结时刻配色。
- `README.md`：补充「启动生命周期 / starting 可查 / 线程启动失败收尾与无重启恢复」
  语义。
- `tests/test_startup_recovery.py`（**新增 4 个用例**）：
  1. `test_preparing_phase_visible_busy_duplicate_writes_and_download`：
     门控线程启动，断言 `starting/preparing/busy/frozen_at`、重复启动 409、
     准备窗口交错写 3 块成功、旧包两次下载字节一致；放行后轮 #2 包内是冻结时
     旧值，轮 #3 恰好包含准备窗口写入的最新值（基准 #2）。
  2. `test_thread_start_failure_ends_round_and_recovers_without_restart`：
     直接 patch 真实 `threading.Thread.start` 抛 `can't start new thread`；
     断言 409 带原因、status/history 均为 failed 且含原因、无 running 行、
     `backup_items` 已清、块 requeue、旧包字节不变、失败包 404；恢复后同进程
     再开轮 #3（基准仍 #1）成功，包内为恢复前最后写入的最新值。
  3. `test_launch_failure_releases_guard_for_immediate_retry`：经
     `_create_worker_thread` 接缝注入失败，断言 `manager.busy()==False` 后
     可直接 `manager.start()` 并出包。
  4. `test_retry_while_starting_is_busy`：准备中 `retry=true` 同样 409，
     不产生多余 running 行。

`vdiskbackup/app.py` 与 `vdiskbackup/db.py` 无需改动：现有 409 映射、
`Store.start_backup` 的冻结/基准/单飞事务与崩溃孤儿恢复已满足需求；失败收尾复用
既有 `requeue/delete/finalise` 原语。

## 3. 实测结果

环境：本沙箱无 Docker（见第 4 节），使用独立 venv 安装 `requirements.txt`
锁定版本（Flask 3.1.3、waitress 3.0.2、pytest 9.2.0；Python 3.11），以与镜像
相同的入口和依赖验证。

| 验证 | 命令/脚本 | 结果 |
| --- | --- | --- |
| 全量自动化测试 | `/tmp/venv/bin/python -m pytest tests -q` | **21 passed**（原 17 + 新增 4），连跑 3 次均稳定（约 11.5s/次） |
| 修复前缺陷复现 | `/tmp/vdisk-verify/repro.py`（修复前代码） | 复现卡死：失败后 #2 停留 running，再启动 409 `backup 2 is already running` |
| 修复后同一复现 | 同上（修复后代码） | 409 带线程原因 → status `failed` + error → 历史 #2 `failed` → dirty=1（requeue）→ 恢复启动 200 → 成功出包、下载 200 |
| 真实 Waitress + HTTP 全链路 | `/tmp/vdisk-verify/live_e2e.py`（waitress 线程服务 127.0.0.1:18080，urllib 真实 socket） | **30/30 检查通过**：页面/静态资源；准备中状态与 `frozen_at`；重复启动 409；准备期交错写块；旧包字节一致下载；门控轮冻结隔离；下一轮取最新值；注入线程启动失败后的状态/历史/404/旧包；无重启恢复轮基准与包内容 |
| 容器入口等价验证 | `/tmp/vdisk-verify/entrypoint_check.py`（子进程 `python -m vdiskbackup`，环境变量与 compose 一致，监听 :8080） | **12/12 通过**：页面新元素；250ms 放慢导出途中交错写 1/2/7；#1 包无中途泄漏；dirty=3；#2 含交错写入最新值且基准 #1；历史带冻结时刻；结束后进程退出、端口释放 |
| 页面真实脚本交互冒烟 | `/tmp/vdisk-verify/page_smoke.cjs`（jsdom 31 加载真实 `index.html` + `app.js`，mock fetch） | **28/28 通过**：空闲/「准备中」徽标与 `badge-starting`、按钮禁用态、冻结时刻、轮询；失败态红色原因与开始按钮恢复、历史 10 列；busy 409 上屏；成功绿色状态行与下载链接 `#/download?id=5`；全程无 JS 错误 |
| 静态检查 | `node --check vdiskbackup/static/app.js`；`python -m compileall vdiskbackup tests`；39 个 `$("id")` 与模板 id 交叉核对 | 全部通过，无缺失 id |

关键实测输出（节录）：

```
start-fail response: 409 {'error': "export thread failed to start: RuntimeError: can't start new thread ..."}
after failed start -> phase: failed | busy: False | error: export thread failed to start: RuntimeError: ...
history[0]: {'id': 2, 'status': 'failed', 'error': 'export thread failed to start: ...'}
retry-start response: 200 starting
recovery backup phase: success error: None
download latest status: 200
```

```
21 passed in 11.48s        # pytest tests -q（三次复跑均 21 passed）
30/30 checks passed        # live_e2e.py（真实 Waitress + HTTP）
12/12 entrypoint checks passed
28/28 page smoke checks passed
```

## 4. 待补事项 / 环境限制

1. **未能在本沙箱实际执行 Docker Compose**：环境内没有 `docker`/`docker compose`
   CLI、没有 `dockerd` 与 `/var/run/docker.sock`（仅有 `/usr/sbin/docker-init`），
   也无 sudo/root，无法构建镜像或起 compose 栈。`Dockerfile` 与
   `docker-compose.yml` 本次未改动；已用同一 `requirements.txt` 锁定依赖、同一
   入口 `python -m vdiskbackup`（Waitress）、同一组环境变量（`VDISK_DB=/data/...`
   对应临时目录、`VDISK_PORT=8080`、`VDISK_THREADS=8`）在本地完成等价端到端验证。
   请在具备 Docker 的环境执行并按页面走查：
   ```bash
   docker compose up --build
   # 打开 http://localhost:8080
   ```
   建议手测路径：写若干块 → 设较大「每块放慢」（如 300ms）→ 开始备份，观察徽标
   「准备中/导出中」与「实际冻结时刻」；导出途中再写块、下载上一份包；等待成功后
   再开一轮核对新包只含窗口内写入。线程启动失败路径已由自动化测试注入覆盖；如需
   真实资源耗尽演练，可给 compose 服务加 `pids_limit: 64` 之类限制后反复启动。
2. 未使用真实浏览器（Chromium/Playwright）做视觉与截图核验；jsdom 已执行真实
   `app.js` 的事件与渲染逻辑，但 CSS 脉冲动画、暗色布局未做像素级确认。
3. 既有小问题（与本次缺陷无关，未在本修复中扩大改动）：
   `RunState.active_seconds/active_ms` 从未累计，页面「导出耗时」显示的是 worker
   墙钟 `export_ms`（含每块放慢睡眠），与 README「只计活跃导出、暂停另计」的
   措辞存在出入；可后续单独统一计时口径。
4. 本工作区 git 索引处于平台归档留下的特殊状态（全部跟踪文件在索引中为 staged
   deletion，工作树文件为未跟踪），按约定未执行 git commit；所有改动均在
   `/workspace` 工作树中，新增 `tests/test_startup_recovery.py` 与本报告。
