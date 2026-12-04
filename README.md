# 虚拟盘 · 在线增量备份

Flask + SQLite 的虚拟盘在线增量备份演示。一块 4 KiB，共 128 块，初始全零。网页可读写任意块、启动/暂停/继续/中止导出、下载增量包；同一时间只允许一份备份。

## 运行

```bash
docker compose up --build
# 打开 http://localhost:8080
```

数据卷 `vdisk-data` 挂载到 `/data`：`vdisk.db`（虚拟盘 + 元数据）与 `packages/`（增量 zip）。删除卷即重置为全零盘。

本地不带 Docker 时：

```bash
pip install -r requirements.txt
VDISK_DB=./data/vdisk.db VDISK_PACKAGES=./data/packages python -m vdiskbackup
```

## 增量语义

- 每个块有 `dirty` 标记：上次成功备份*开跑*之后被写过即为脏。
- 备份开始（`POST /api/backup/start`）在一个 SQLite 事务里：取基准 → 把当前所有脏块的**当时正文**冻结进 `backup_items` → 清 dirty。
- 因此只导出「上次成功备份开跑到本次开跑之间写过的块」，正文是本次开跑瞬间的值。首次备份以全零盘为基准（`base_backup_id=0`）。
- 导出期间写入照常提交，会再次置 dirty，留给下一次备份。
- 成功：zip 先写临时文件、fsync、sha256、原子 rename，再记成功。
- 中止/失败：冻结块重新置 dirty，可重跑；重跑新建备份号但**沿用原基准**（`retry=true` 只允许重跑最近一次中止/失败）。旧的成功包一直保留，可继续下载。
- 启动生命周期：`POST /api/backup/start` 先把状态置为 `starting`（页面徽标「准备中」，`/api/status` 的 `state.phase="starting"`、`busy=true`、`preparing=true`、`frozen_at` 为冻结时刻），随后在一个 SQLite 事务里冻结增量，再创建并启动导出线程。准备期间重复点开始立即得到 409（`a backup is already starting or running`）；写块与 `GET /download` 不受影响。
- 线程起不来（如 `RuntimeError: can't start new thread`）时，`start` 同步执行失败收尾：该轮在 `backups` 中记为 `failed` 并写入原因、冻结块重新置 dirty、删除快照行、释放单飞标志；接口返回 409 且 `/api/status` 与备份记录都能查到原因。资源恢复后**无需重启进程/容器**即可再开一轮；普通新轮次的基准始终是最近一份 `success` 备份（失败轮不改变基准）。
- 「导出耗时」只计活跃导出（暂停时间另计），「写盘耗时」累计 zip 写入 + fsync/哈希/rename 实际耗时。
- 「额外保管的旧块数峰值」= 冻结快照副本 + 导出时读入内存的批量副本的最大值（字节数 = 块数 × 4 KiB）；页面同时显示进程 RSS 峰值（含内存）。

## 包格式

```
manifest.json        # backup_id, base_backup_id, base_kind, block_size, block_count, blocks[]
blocks/NNNN.bin      # 每块 4 KiB 原始正文
```

`blocks[]` 每项含 `id`、`file`、`size`、`sha256`。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/disk` | 全部块 id/dirty/rev/updated_at |
| GET | `/api/block/<id>` | 单块 hex、预览、非零字节数 |
| PUT | `/api/block/<id>` | JSON `{"data": "zero"|hex|base64}`，或原始 4096 字节 body |
| POST | `/api/backup/start` | `{"delay_ms": 0, "retry": false}` |
| POST | `/api/backup/pause` / `resume` / `abort` | 控制运行中的导出 |
| GET | `/api/status` | 进度、耗时、留存/RSS 峰值、历史、可下载包 |
| GET | `/download[?id=N]` | 下载最新/指定成功包 |

注：控制接口是进程内状态，服务多线程（waitress）单进程运行；不要横向扩多副本共享同一 SQLite。
