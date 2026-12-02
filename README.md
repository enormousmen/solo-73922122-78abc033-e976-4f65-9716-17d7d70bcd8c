# 机房两台交换机聚合链路恢复演练（FastAPI + Docker Compose）

机房重新接线后，值班员需要确认两台交换机（`SW-A` / `SW-B`）之间的**单组聚合链路（LAG-1）**能否恢复转发。
本项目用 FastAPI 实现一个可重复演练的内存态服务：逐端口接收接线采样报告，裁决活动成员链路，
按活动链路数量门槛控制发帧，并按流标识模拟选线、粘性保持与失员换线。

> 交互文档：服务启动后访问 <http://127.0.0.1:8000/docs>（OpenAPI）。

## 1. 需求与实现对照

| 需求 | 实现位置 | 行为 |
| --- | --- | --- |
| 逐端口上报采样时刻、对端端口、接线批次、就绪状态 | `POST /api/reports`（`app/models.py`、`app/lag.py::LagService.ingest`） | 报告含本端 `device/port` 与 `sampled_at / peer_port / batch / ready`；`peer_port` 支持 `{"device","port"}` 或 `"SW-B:Eth1"` 两种写法 |
| 同一端口以较新的报告为准 | `LagService.ingest` | 按 `sampled_at`（统一转 UTC）比较；更早采样的迟到/乱序报告返回 `applied=false, reason=older_sampled_at`，不改变生效报告；采样时刻相同则后到达（服务端序号更大）者生效 |
| 两端互指 + 批次相同 + 都就绪才算活动链路 | `LagService.compute_links` | 候选链路按无向端口对规范化归并；`active = mutual && batch_match && ready`，任一条件不满足都在 `reasons` 中给出中文原因（`not_mutual / batch_mismatch / port_not_ready / peer_report_missing`） |
| 活动链路低于设定数量拒绝发帧，达到门槛照常发 | `PUT /api/config`（`MIN_ACTIVE_LINKS` 环境变量，默认 2）+ `LagService.send_frame` 闸门 | `active_count < min_active_links` 时返回 `outcome=rejected, reason=INSUFFICIENT_ACTIVE_LINKS` 及计数；否则转发 |
| 按流标识模拟发送，返回两端实际选中端口或拒发原因 | `POST /api/flows/{flow_id}/send` | 成功返回 `selected.selected_ports = {交换机: 端口}`（两端）、`link_id`、选线方式；失败返回拒发原因与当前/门槛计数 |
| 旧流原成员仍活动就继续用，失去成员才换线 | `FlowState` + `send_frame` | 新流按 `SHA-256(flow_id) % 活动链路数` 确定性选线并 pin；后续请求若 pin 仍活动则 `selection=sticky`；pin 失效才在当前活动集合上重新哈希选线，记 `selection=reassigned` 与换线历史 |
| Docker Compose 启动 | `Dockerfile`、`docker-compose.yml` | `docker compose up --build` 即可，含健康检查、端口/门槛环境变量插值、非 root 运行 |
| 附 API 请求演示报告乱序和恢复转发 | `scripts/demo.py`、`scripts/demo.sh`、`docs/demo-transcript.txt` | 49 项断言的完整剧情脚本，仅用 Python 标准库 |

## 2. 目录结构

```
.
├── app/
│   ├── main.py          # FastAPI 路由（14 个路径）、CORS、全局 service
│   ├── models.py        # Pydantic v2 请求模型与时间/对端端口校验
│   └── lag.py           # 核心域：报告裁决、链路判定、门槛闸门、流 pin/换线（仅标准库）
├── scripts/
│   ├── demo.py          # 端到端 API 演示（乱序→拒发→恢复→粘性→换线→再拒发→全恢复）
│   └── demo.sh          # 一键演示：复用已运行服务，否则本地 uvicorn 拉起后跑 demo.py
├── tests/
│   ├── test_lag.py      # 核心规则单元测试（20 个用例，纯 stdlib unittest）
│   └── test_api.py      # FastAPI TestClient 路由集成测试（4 个用例，需 httpx）
├── docs/
│   └── demo-transcript.txt  # 最近一次完整演示的请求/响应与 49 项断言存档
├── Dockerfile
├── docker-compose.yml
├── requirements.txt        # 运行依赖（已按试跑版本固定）
├── requirements-dev.txt    # 测试客户端依赖（httpx）
└── .dockerignore / .gitignore
```

## 3. 用 Docker Compose 启动（推荐）

```bash
# 在项目根目录（本仓库根目录即 /workspace）
docker compose up --build
# 看到 "Application startup complete" 且健康检查通过后：
curl -s http://127.0.0.1:8000/healthz
```

自定义门槛/端口（可选）：

```bash
MIN_ACTIVE_LINKS=3 PORT=8080 docker compose up --build
```

在另一个终端运行演示（二选一）：

```bash
# 宿主机直接跑演示客户端（脚本只用 Python 标准库）
python3 scripts/demo.py http://127.0.0.1:8000

# 或在容器内执行（镜像已拷贝 scripts/）
docker compose exec lag-drill python scripts/demo.py http://127.0.0.1:8000
```

也可以直接用一键脚本（它会探测 `BASE_URL`，服务不在时自动在宿主机拉起 uvicorn）：

```bash
./scripts/demo.sh
```

停止：`docker compose down`。

## 4. 本地直接运行（无 Docker 时）

```bash
python3 -m pip install -r requirements.txt
python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000
# 另一个终端：
python3 scripts/demo.py
```

运行测试：

```bash
python3 -m pip install -r requirements-dev.txt   # 仅 test_api 需要 httpx
python3 -m unittest discover -s tests -v
```

## 5. API 速览

| 方法与路径 | 说明 |
| --- | --- |
| `GET /healthz` | 健康检查，附带当前活动数与门槛 |
| `GET/PUT /api/config` | 读取/设置 `min_active_links`（0..64） |
| `POST /api/reports` | 上报单个端口报告；返回是否采纳及当前生效报告 |
| `POST /api/reports/batch` | 批量上报，逐条按采样时刻裁决 |
| `GET /api/ports` | 各端口当前生效的最新报告 |
| `GET /api/status` | 聚合组全貌：门槛、活动数、`forwarding_ready`、全部候选链路与原因 |
| `GET /api/links` | 仅链路判定结果 |
| `POST /api/flows/{flow_id}/send` | 模拟发帧；返回两端选中端口或拒发原因 |
| `GET /api/flows` / `GET /api/flows/{flow_id}` | 流绑定表 / 单流绑定与换线历史 |
| `GET /api/events?limit=N` | 事件流（采纳、旧报告忽略、门槛变更、pin/换线、发帧） |
| `GET /api/frames?limit=N` | 最近发帧记录（含拒发） |
| `POST /api/reset` | 清空状态并恢复默认门槛，便于重复演示 |

### 5.1 乱序报告演示（curl）

```bash
B=http://127.0.0.1:8000
curl -s -X POST $B/api/reset
curl -s -X PUT  $B/api/config -H 'Content-Type: application/json' -d '{"min_active_links":2}'

# 10:05 的新采样先到（注意 peer_port 用 "DEVICE:PORT" 字符串）
curl -s -X POST $B/api/reports -H 'Content-Type: application/json' -d '{
  "device":"SW-A","port":"Eth1","sampled_at":"2026-12-02T10:05:00+08:00",
  "peer_port":"SW-B:Eth1","batch":"BATCH-A","ready":true}'

# 09:00 的旧采样因乱序/重传后到，且声称旧批次、未就绪 —— 必须被忽略
curl -s -X POST $B/api/reports -H 'Content-Type: application/json' -d '{
  "device":"SW-A","port":"Eth1","sampled_at":"2026-12-02T09:00:00+08:00",
  "peer_port":"SW-B:Eth1","batch":"BATCH-OLD","ready":false}'
# 响应：{"applied": false, "reason": "older_sampled_at",
#        "stored": {"sampled_at": "2026-12-02T02:05:00Z", "batch": "BATCH-A", "ready": true, ...}}
```

### 5.2 拒发与恢复转发

```bash
# 只凑齐 1 条活动链路（SW-A:Eth1 <-> SW-B:Eth1）时发帧 -> 拒发
curl -s -X POST $B/api/flows/flow-demo-001/send -H 'Content-Type: application/json' -d '{}'
# {"outcome":"rejected","reason":"INSUFFICIENT_ACTIVE_LINKS",
#  "active_link_count":1,"min_active_links":2,"selected":null, ...}

# 补齐其余成员（详见 scripts/demo.py 步骤 4）后：
curl -s -X POST $B/api/flows/flow-demo-001/send -H 'Content-Type: application/json' -d '{"frame_id":"f1"}'
# {"outcome":"forwarded","selection":"new",
#  "selected":{"link_id":"SW-A:Eth1 <-> SW-B:Eth1",
#              "selected_ports":{"SW-A":"Eth1","SW-B":"Eth1"}, ...}, ...}

# 同一流再发 -> selection=sticky，仍走 Eth1
# 将 SW-A:Eth1 以更新采样报告置为 ready=false 后再发 -> selection=reassigned，
# old_link_id=...Eth1...，新链路按 flow_id 哈希落到当前活动集合中的另一条成员。
```

## 6. 选线与粘性算法

- 链路身份：`(设备, 端口)`；一条成员链路用规范化后的无向对
  `"<devA>:<portA> <-> <devB>:<portB>"` 作为 `link_id`，因此两个方向的报告会归并到同一条链路。
- 新流选线：`index = int(SHA-256(flow_id).hexdigest(), 16) % len(活动链路)`，
  活动链路按 `link_id` 排序后取模。结果与进程启动顺序、时间无关，同一流在同一活动集合上永远选中同一条。
- 粘性：流首次发送后记录 `pinned_link_id`；后续发送只要该 `link_id` 仍在活动集合中就直接沿用，
  **不会**因为哈希在新集合上指向别处而改线。
- 换线：仅当 pin 的成员不再活动（互指破坏/批次变化/就绪变 false/报告被更新为失效）时，
  才在当前活动链路集合上重新哈希选线，并在流历史中追加 `pin_reassigned`（含 old/new）。
- 门槛闸门优先于一切 pin 逻辑：活动数不足时，即使是已有绑定的旧流也一律拒发，且拒发不改变其绑定。

## 7. 内置演示剧情（scripts/demo.py，49 项断言）

固定剧情时间线（2026-12-02，+08:00），可重复执行（开头自动 `POST /api/reset`）：

1. 重置、门槛设为 2；
2. **乱序**：`SW-A:Eth1` 的 10:05 新报告先采纳，09:00 旧报告后到被忽略，`GET /api/ports` 验证胜者；
3. 上报 4 个候选成员的部分报告：Eth1 完整活动；Eth2 对端 `ready=false`；Eth3 两端批次 A/B 不一致；
   活动数 = 1；
4. `flow-demo-001` 发帧被拒（`INSUFFICIENT_ACTIVE_LINKS`，1/2）；
5. 恢复：Eth2 更新为就绪、Eth3 批次更正为 B、Eth4 成对上报 → 活动数 = 4；
6. 恢复转发：`flow-demo-001` 首次哈希选中 `Eth1`（已用哈希表预先核对），重发保持 `sticky`；
   `flow-demo-002` 转发成功；
7. 失员换线：用 10:20 的新报告把 `SW-A:Eth1` 置为未就绪 → Eth1 失效、活动数 3（仍过门槛）；
   `flow-demo-001` 再发为 `reassigned`，在剩余 Eth2/Eth3/Eth4 中确定性改选 `Eth4`，再发恢复 `sticky`；
8. 再次跌破门槛：Eth2（10:21）、Eth3（10:22）相继未就绪 → 活动数 1；`flow-demo-002` 被拒；
9. 全恢复：Eth1/Eth2/Eth3 分别以 10:30/10:31/10:32 的更新报告恢复 → 活动数回到 4；
   新流 `flow-recover-003` 选中 Eth3；`flow-demo-001` 继续沿 Eth4 粘性；
   `flow-demo-002` 的原成员 Eth1 恢复后继续沿用（其步骤 7 的拒发发生在闸门层，未改动绑定）。

最近一次完整运行存档：[`docs/demo-transcript.txt`](docs/demo-transcript.txt)（含每个请求体与响应）。

## 8. 实现了什么

- 完整 FastAPI 服务：14 个路由，Pydantic v2 校验、统一 UTC 时间、OpenAPI `/docs`、CORS、健康检查。
- 纯标准库核心域 `app/lag.py`：线程安全的内存状态机、报告新旧裁决（含同刻 tie-break）、
  无向链路归并与四条件判定、中文原因码、可配置门槛闸门、SHA-256 流选线、pin 粘性/换线历史、
  事件流与发帧审计日志、重置。
- 部署交付：`Dockerfile`（python:3.11-slim、非 root、HEALTHCHECK、`PYTHONPATH=/app`）、
  `docker-compose.yml`（构建、端口/环境变量插值、健康检查、`unless-stopped`）、`.dockerignore`、
  固定版本 `requirements.txt`。
- 可执行演示与测试：`scripts/demo.py`（49 项断言、退出码语义）、`scripts/demo.sh`、
  25 个 unittest/TestClient 用例（`tests/test_lag.py` 18 个核心规则 + `tests/test_api.py` 7 个路由集成）。

## 9. 验证了什么（本次环境实跑）

- `python3 -m unittest discover -s tests`：**25/25 通过**（18 核心规则 + 7 API 集成），
  覆盖乱序裁决、同刻覆盖、互指/批次/就绪三条件、单边/错指、门槛拒发与配置校验、
  门槛为 0 且无活动链路的结构化拒发、哈希确定性、粘性、失员换线、闸门优先于 pin、重置、审计日志、422 校验等。
- `python3 scripts/demo.py` 对真实 uvicorn 服务端到端运行：**49/49 断言通过，退出码 0**；
  完整请求/响应存档于 `docs/demo-transcript.txt`。关键轨迹与设计完全一致：
  旧报告 `older_sampled_at` 被忽略 → 1/2 拒发 → 4 条恢复 → `flow-demo-001` 绑定 Eth1 →
  Eth1 失效后 `reassigned` 到 Eth4 → 活动数降到 1 再次拒发 → 全恢复后各流正常转发/粘性。
- `python3 -m compileall app scripts tests` 通过；`pip check` 无依赖冲突；
  `/openapi.json` 正常生成 14 个路径，`/docs` 可访问；README 中的 curl 示例逐条实跑通过。
- Compose 文件用官方 **Docker Compose v2.32.4** 二进制执行 `docker-compose config` 校验通过
  （`CONFIG_RC=0`），默认插值与 `PORT=18080 MIN_ACTIVE_LINKS=3 LAG_GROUP_ID=LAG-9` 自定义插值均正确。

## 10. 未完成 / 已知限制

- **本沙箱没有 Docker 守护进程与 docker CLI，且当前账号无 root、沙箱禁止 `kill` 系统调用**，
  因此未能在本机实际执行 `docker compose up --build` 构建镜像/启动容器；
  已用 Compose 二进制完成配置校验，并在宿主机用与 `requirements.txt` 相同的
  FastAPI 0.115.6 / Starlette 0.41.3 / Pydantic 2.10.4 / Uvicorn 0.34.0 直接跑通服务与全部演示。
  在装有 Docker 的机器上按第 3 节执行即可；若构建出现基础镜像拉取问题，属网络/镜像源环境问题。
  （另：受沙箱 `kill` 限制，`demo.sh` 自启动的 uvicorn 在该沙箱内无法被脚本回收，
  已把收尾改为有界等待、不再无限 `wait`；在正常 Linux/Docker 主机上回收正常。）
- 状态为**进程内内存态**，重启/`/api/reset` 即清空；演练场景不需要持久化，未加数据库/卷。
- 按题意只做**单组**聚合演练，设备/组标识通过 `LAG_GROUP_ID` 配置但未做多组拓扑与真实数据面
  （不接 LLDP/交换机 CLI，不产生真实报文）；“发帧”是带完整选线结果的模拟记录。
- 未做鉴权/多租户与压力测试；接口面向机房演练与教学演示，默认开放 CORS。
- 代码与演示均未提交 git（按惯例等待明确的提交指令）；工作区为新增文件状态。
