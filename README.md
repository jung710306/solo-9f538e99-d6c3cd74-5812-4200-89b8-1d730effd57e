# 512e-on-4Kn 单盘写合并演练

旧虚拟机迁到 **4 KiB 物理扇区** 的盘后，仍沿用原来的 **512 字节逻辑扇区地址**。
本服务用 FastAPI + SQLite 模拟这块单盘的 512e 转换层：按逻辑扇区受理编号写请求，
由值班员逐轮推进合并落盘，可注入写盘失败，读取只见已落盘数据。

另外提供 **按写入编号撤销**：引导扇区写错后，值班员可在 `/docs` 凭写编号撤销该扇区
最后一笔生效的普通写，把扇区恢复成那一轮开始前可读的内容。

## 实现

### 几何与映射
- 逻辑扇区 512 B × 8 = 物理块 4 KiB；`lba → (block_no = lba // 8, offset = (lba % 8) * 512)`
- 单盘容量由 `DISK_BLOCKS` 控制（默认 64 块 = 512 个逻辑扇区 = 256 KiB）

### 数据模型（SQLite，`DB_PATH`，容器内 `/data/drill.db`）
| 表 | 内容 |
|---|---|
| `blocks` | 已落盘的 4 KiB 块镜像（唯一的"真实盘面"） |
| `writes` | 写请求与撤销请求：编号 `id`、lba、所属块、512 B 载荷、`kind`（`write`/`undo`）、`target_write_id`（撤销指向的写编号）、`pre_data`（普通写落盘那一轮**开始前**的扇区内容）、状态、`effective`、`accepted_round`、`applied_round`、`undone_by` / `undone_round` |
| `rounds` | 轮次日志：物理写尝试次数、目标块、是否注入失败、成功与否、落盘的编号、因撤销而推迟的编号 |
| `meta` | `current_round` |

旧库（无撤销列）启动时自动 `ALTER TABLE` 迁移；历史写请求没有 `pre_data`，撤销它们会被明确拒绝。

### 核心语义
- **受理**：`POST /writes` 分配写编号，状态 `pending`；载荷给 `data_hex`（1024 个十六进制字符）或 `fill`（单字节填充，方便演练）。
- **推进**：`POST /rounds/advance` 每轮**最多一次整块物理写**。
  - 选块：默认取最老待写所在的块（可用 `block_no` 覆盖）；无待写则本轮空转。
  - 合并：同块可一起落盘的待写**按受理顺序**做 read-modify-write，同 LBA 后受理者生效（前一笔标 `effective=false`），**其余字节照旧**。
  - `{"idle": true}`：空等一轮（0 次物理写），等同块后续写请求攒批。
  - `{"fail": true}`：本轮写盘失败——块镜像不变、涉及请求保持 `pending`，后续轮次可继续。
- **读取**：`GET /sectors/{lba}` / `GET /blocks/{n}` 只查 `blocks` 表 → **只见已落盘数据**。
- **查询**：`GET /writes/{id}` 给出完成轮次 `applied_round`（撤销编号也用同一接口）；`GET /rounds` 给出各轮 `physical_write_attempts`。

### 撤销语义（`POST /undos`）
- **对象**：一笔普通写的编号。只有它是**该扇区最后一笔生效的普通写**、且**该扇区此刻没有待写**
  （普通写或撤销都不行）时才受理；对撤销编号再撤销、对未知编号、对未落盘的写分别返回 400/404/409。
- **恢复内容**：那笔写**落盘那一轮开始前**该扇区可读的内容（`pre_data`，在落盘时快照）。
  只回写这一个扇区，因此：
  - 同轮并入**其他扇区**的值照旧保留；
  - 同轮里被同 LBA 后写**合并覆盖**的旧值不会被回放（它已不是生效写，撤销它直接 409）。
- **编号与重提**：撤销有**自己的写编号**（`kind=undo`、`target_write_id` 指向原写）。
  对同一目标重提 `POST /undos` 幂等：返回**原撤销编号**、HTTP 200、`replayed=true`，不新建请求。
- **轮次**：撤销走原轮次推进，**占用一次 4 KiB 写尝试**；可单独占一轮，也可与**同块其他扇区**的待写
  合并在同一轮落盘（`applied_write_ids` 同时包含撤销编号与写编号）。`GET /rounds` 的尝试次数仍每轮 ≤ 1。
- **与同扇区新写的交互**：撤销待落盘期间，同扇区的新写**照常接单**（普通 `pending`），但**不随撤销同轮落盘**，
  本轮记为 `deferred_write_ids`，等撤销落盘后的下一轮再推进。
- **失败**：`{"fail": true}` 时盘面不变、原写入的**回执不变**（`undone_by` 不写）、撤销保持 `pending`，
  等下一次推进。
- 撤销落盘后原写回执变为 `effective=false`、`undone_by_undo_id=<撤销编号>`、`undone_round=<落盘轮>`；
  读取该扇区即可看到恢复后的内容。

> 选择说明：采用"撤销与同块其他扇区的待写**可合并**、同扇区新写**延后**"这一种做法。
> 合并能省写盘次数；延后保证撤销先落盘，避免同扇区的新值被恢复内容盖掉。

## API 一览
| 方法/路径 | 说明 |
|---|---|
| `POST /writes` | 受理一笔逻辑扇区写，返回编号 |
| `GET /writes` `GET /writes/{id}` | 列表（`status`/`kind` 过滤）/ 按编号查状态与完成轮次（含撤销编号） |
| `POST /undos` | 按写编号受理撤销；重提返回原撤销编号（200, `replayed=true`） |
| `GET /undos` `GET /undos/{id}` | 撤销列表 / 按撤销自己的编号查 |
| `POST /rounds/advance` | 推进一轮（`fail` / `idle` / `block_no` 可选） |
| `GET /rounds` `GET /rounds/{n}` | 各轮物理写尝试次数、落盘编号、被推迟编号 |
| `GET /sectors/{lba}` `GET /blocks/{n}` | 读已落盘数据（hex） |
| `GET /state` `POST /reset` `GET /healthz` | 盘面概览（含 `pending_undos`）/ 清空重练 / 健康检查 |

## 运行

```bash
docker compose up --build      # http://localhost:8000/docs
```

本地开发（无 Docker 时）：

```bash
pip install -r requirements.txt
DB_PATH=./drill.db uvicorn app.main:app --port 8000
```

自动化端到端自测（仅标准库）：`BASE_URL=http://127.0.0.1:8000 python3 scripts/selftest.py`

## 从 /docs 自测（撤销、同轮覆盖、失败续写、重提）

1. 打开 `http://localhost:8000/docs`，先 `POST /reset` 清场。
2. `POST /writes` → `{"lba": 3, "fill": "aa"}` → `id=1`；`POST /rounds/advance` → 第 1 轮落盘。
3. `POST /writes` → `{"lba": 3, "fill": "cc"}` → `id=2`；再交同块其他扇区 `{"lba": 5, "fill": "bb"}` → `id=3`；推进 → 第 2 轮同时落盘 `[2,3]`。
4. `POST /undos` → `{"write_id": 2}` → 得撤销编号 `4`；再交一次同样的请求 → 返回**同一个 4**、`replayed=true`。
5. `POST /rounds/advance`（`{}` 或 `{"fail": true}`）：
   - 正常：第 3 轮落盘 `[4]`，`GET /sectors/3` 回到 `aa…`，`GET /sectors/5` 仍 `bb…`（同轮其他扇区未被波及）。
   - 失败：第 3 轮 `success=false`，`sectors/3` 仍 `cc…`，撤销仍 `pending`，再推进下一轮才恢复。
6. 撤销待落盘时 `POST /writes` 同扇区 `{"lba": 3, "fill": "dd"}` → `id=5` 接单但被推迟；推进轮次的 `deferred_write_ids=[5]`，
   撤销先落盘，下下轮才写 `dd`。

## 实测结果

本环境无 Docker 守护进程（`docker: command not found`），Compose 未实际启动；改用等价的本机 uvicorn
（FastAPI 0.165.1 / Pydantic 2.14.4 / Python 3.11）对同一代码完成实测：

- `scripts/selftest.py` **80/80 通过**，覆盖原有流程（待写不可见、同块按受理顺序合并、其余字节照旧、
  失败后原块照读且请求保持待写、续写成功、idle 合并、每轮尝试次数 `[1,1,1,0,1,1]`、参数校验 404/422/400）
  以及撤销相关：
  - 同轮覆盖撤销（`C`）：同轮 `lba3=aa→cc` 被覆盖后再撤销 `cc`，恢复为**该轮开始前的值**，同轮其他扇区 `lba5=bb` 保留；
    被合并覆盖的 `aa` 那笔不再可撤销（409）。
  - 失败续写（`E`）：注入失败回执不变、盘面不变、撤销仍待写；下一轮单独落盘；撤销与同块另一扇区待写一轮合并落盘；
    撤销待落盘时同扇区新写在同轮 `deferred_write_ids`、下一轮才落盘。
  - 重提（`F`）：同一目标重提返回原撤销编号、200、`replayed=true`；落盘后重提仍幂等，且不新增队列。
  - 校验：未知编号 404、编号 0 422、同扇区有待写 409、非最后生效写 409、撤销再撤销 400、`/writes?kind=` 过滤。
- **重启持久化**：撤销待落盘时杀进程重启，`current_round`、`pending_undos=1`、原写回执仍为空、扇区仍为撤销前内容均保留。
- **旧库迁移**：旧 schema 库启动自动加列；对无 `pre_data` 的历史写撤销返回 409 并说明原因。
- 上述 /docs 流程另用 curl 逐步复核，输出与预期一致。

## 待补项

- **Compose 未实测**：本环境没有 Docker，`Dockerfile` / `docker-compose.yml` 未经真实构建运行验证，需在有守护进程的环境 `docker compose up --build` 复核。
- 撤销仅支持"最后一笔生效普通写"；不支持跨多笔/整块回滚，也不支持撤销后再撤销（无重做）。
- 故障注入仅支持"指定某轮失败"；未模拟随机故障、部分写（torn write）、物理块写原子性差异。
- 单盘固定几何（4 KiB/512 B、64 块）；不支持多盘、4Kn 原生模式或动态扩容。
- 无认证与多值班员并发协商（仅进程内互斥锁）；无审计日志、指标导出；`db()` 每次连接提交而非跨请求单事务。
- 未做崩溃一致性演练（如写盘中途进程崩溃后 WAL 恢复行为的断言）。
- 测试为脚本化 e2e，未补 pytest 单元测试与 CI。
