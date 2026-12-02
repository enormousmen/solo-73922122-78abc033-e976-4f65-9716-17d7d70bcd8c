# 机房两台交换机聚合链路恢复演练（FastAPI + Docker Compose）

机房重新接线后，值班员需要确认两台交换机（`SW-A` / `SW-B`）之间的**单组聚合链路（LAG-1）**能否恢复转发，
并确认**换线期间哪些已经发出的帧需要重发**。本项目用 FastAPI 实现一个可重复演练的内存态服务：
逐端口接收接线采样报告，裁决活动成员链路，按活动链路数量门槛控制发帧，按流标识模拟选线、粘性保持与
失员换线；发帧成功时签发**送达凭证**，接收端持凭证调用到达确认 API，得到 `delivered`（送达）或
`lost`（丢失）的判定。

> 交互文档：服务启动后访问 <http://127.0.0.1:8000/docs>（OpenAPI）。

## 1. 需求与实现对照

### 1.1 接线报告、活动链路与发帧闸门（基线能力）

| 需求 | 实现位置 | 行为 |
| --- | --- | --- |
| 逐端口上报采样时刻、对端端口、接线批次、就绪状态 | `POST /api/reports`（`app/models.py`、`app/lag.py::LagService.ingest`） | 报告含本端 `device/port` 与 `sampled_at / peer_port / batch / ready`；`peer_port` 支持 `{"device","port"}` 或 `"SW-B:Eth1"` 两种写法 |
| 同一端口以较新的报告为准 | `LagService.ingest` | 按 `sampled_at`（统一转 UTC）比较；更早采样的迟到/乱序报告返回 `applied=false, reason=older_sampled_at`，不改变生效报告；采样时刻相同则后到达（服务端序号更大）者生效 |
| 两端互指 + 批次相同 + 都就绪才算活动链路 | `LagService.compute_links` | 候选链路按无向端口对规范化归并；`active = mutual && batch_match && ready`，任一条件不满足都在 `reasons` 中给出中文原因（`not_mutual / batch_mismatch / port_not_ready / peer_report_missing`） |
| 活动链路低于设定数量拒绝发帧，达到门槛照常发 | `PUT /api/config`（`MIN_ACTIVE_LINKS` 环境变量，默认 2）+ `LagService.send_frame` 闸门 | `active_count < min_active_links` 时返回 `outcome=rejected, reason=INSUFFICIENT_ACTIVE_LINKS` 及计数；否则转发 |
| 按流标识模拟发送，返回两端实际选中端口或拒发原因 | `POST /api/flows/{flow_id}/send` | 成功返回 `selected.selected_ports = {交换机: 端口}`（两端）、`link_id`、选线方式；失败返回拒发原因与当前/门槛计数 |
| 旧流原成员仍活动就继续用，失去成员才换线 | `FlowState` + `send_frame` | 新流按 `SHA-256(flow_id) % 活动链路数` 确定性选线并 pin；后续请求若 pin 仍活动则 `selection=sticky`；pin 失效才在当前活动集合上重新哈希选线，记 `selection=reassigned` 与换线历史 |

### 1.2 在途帧送达凭证与到达确认（本次新增）

| 需求 | 实现位置 | 行为 |
| --- | --- | --- |
| 模拟发帧成功时，在原响应中附上凭证 | `send_frame` → `receipt` 字段；`LagService._issue_receipt` | 仅 `outcome=forwarded` 的响应带 `receipt.token`（形如 `rcp-<轮次>-<序号>-<随机hex>`）；拒发响应 `receipt=null` |
| 接收端拿凭证调用到达 API，得到送达/丢失结果 | `POST /api/receipts/{token}/arrival`（`LagService.confirm_arrival`） | 返回 `outcome=delivered` 或 `outcome=lost`，丢失时 `reasons` 给出中文原因码 `member_became_inactive` / `wiring_batch_changed` |
| 发出到首次确认期间，原成员**失效过一次**即判丢失，即使确认时已恢复 | 链路历史 `_update_link_history` + 状态代次 `version` | 凭证固化发帧瞬间的链路 `version`；确认时 `version` 变大即说明发出后发生过“活动→非活动”跳变，判 `lost`，恢复活动不清除该事实 |
| 发出到首次确认期间**换过接线批次**即判丢失 | 同上 | 任一端口生效批次相对发帧基线变化（含改回旧批次）令 `version+1` 并判 `lost` |
| 批量上报中短暂失效也算中断 | `ingest` 每条采纳后刷新历史 | 批量接口逐条裁决，`ready=false→true` 两条连续报告同样留下一次失效跳变 |
| 未生效的旧报告不影响结果 | 旧采样在 `ingest` 即被拒绝（`older_sampled_at`），不触发历史刷新 | 乱序/迟到旧报告既不改生效状态，也不进入链路历史 |
| 聚合组跌破发帧门槛时，原成员一直活动且批次未变的在途帧仍可送达 | 门槛闸门只作用于 `send_frame`；`confirm_arrival` 不看门槛 | 跌破门槛后新帧被拒（无凭证），已签发凭证的在途帧只要原链路无中断仍 `delivered` |
| 凭证本轮内有效；发帧记录滚出列表后仍可用 | 凭证库 `_receipts`（上限 2000）独立于发帧审计列表 `_frames`（上限 200） | 发帧记录滚出 `GET /api/frames` 后，凭证仍可确认 |
| 重复提交返回首次结果 | `confirm_arrival` 幂等 | 首次确认固化 `outcome/reasons/confirmed_at`；之后重复提交原样返回，仅 `repeat=true`、`confirm_count` 累加 |
| 重置演练后旧凭证一律失效 | `reset()` 令轮次 `epoch+1` 并清空凭证库/链路历史 | 旧 token 再确认返回 `410 RECEIPT_EXPIRED`；本轮未签发过的 token 返回 `404 RECEIPT_UNKNOWN` |

## 2. 目录结构

```
.
├── app/
│   ├── main.py          # FastAPI 路由（18 个路径）、CORS、全局 service
│   ├── models.py        # Pydantic v2 请求模型与时间/对端端口校验
│   └── lag.py           # 核心域：报告裁决、链路判定、门槛闸门、流 pin/换线、
│                        #         链路历史状态代次、凭证签发与到达确认（仅标准库）
├── scripts/
│   ├── demo.py          # 端到端 API 演示（65 项断言，含送达/丢失全剧情）
│   └── demo.sh          # 一键演示：复用已运行服务，否则本地 uvicorn 拉起后跑 demo.py
├── tests/
│   ├── test_lag.py      # 核心规则单元测试（18 个用例，纯 stdlib unittest）
│   ├── test_receipts.py # 凭证与到达确认单元测试（18 个用例，纯 stdlib unittest）
│   └── test_api.py      # FastAPI TestClient 路由集成测试（15 个用例，需 httpx）
├── docs/
│   └── demo-transcript.txt  # 最近一次完整演示的请求/响应与 65 项断言存档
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
| `GET /healthz` | 健康检查，附带当前轮次、活动数与门槛 |
| `GET/PUT /api/config` | 读取/设置 `min_active_links`（0..64），响应含演练轮次 `epoch` |
| `POST /api/reports` | 上报单个端口报告；返回是否采纳及当前生效报告 |
| `POST /api/reports/batch` | 批量上报，逐条按采样时刻裁决（短暂失效同样入账） |
| `GET /api/ports` | 各端口当前生效的最新报告 |
| `GET /api/status` | 聚合组全貌：轮次、门槛、活动数、`forwarding_ready`、全部候选链路与原因 |
| `GET /api/links` | 仅链路判定结果 |
| `POST /api/flows/{flow_id}/send` | 模拟发帧；成功响应附 `receipt` 凭证，失败返回拒发原因 |
| `GET /api/flows` / `GET /api/flows/{flow_id}` | 流绑定表 / 单流绑定与换线历史 |
| **`POST /api/receipts/{token}/arrival`** | **持凭证确认到达：返回 delivered/lost；重复提交返回首次结果** |
| `GET /api/receipts` / `GET /api/receipts/{token}` | 本轮凭证列表 / 单凭证状态（不改变首次判定） |
| `GET /api/link-history` | 各链路累计历史：状态代次 `version`、是否曾失效、是否曾换批 |
| `GET /api/events?limit=N` | 事件流（采纳、旧报告忽略、门槛变更、pin/换线、发帧、到达确认） |
| `GET /api/frames?limit=N` | 最近发帧记录（含拒发；滚出不影响凭证） |
| `POST /api/reset` | 开启新一轮：清空状态、恢复默认门槛、旧凭证全部失效 |

### 5.1 送达（delivered）调用示例

```bash
B=http://127.0.0.1:8000
curl -s -X POST $B/api/reset >/dev/null
curl -s -X PUT  $B/api/config -H 'Content-Type: application/json' -d '{"min_active_links":2}' >/dev/null

# 凑齐 2 条活动成员链路（Eth1、Eth2，两端互指、同批次 B1、都就绪）
for eth in Eth1 Eth2; do
  for dev in SW-A SW-B; do
    peer=SW-B; [ "$dev" = SW-B ] && peer=SW-A
    curl -s -X POST $B/api/reports -H 'Content-Type: application/json' -d "{
      \"device\":\"$dev\",\"port\":\"$eth\",
      \"sampled_at\":\"2026-12-02T10:05:00+08:00\",
      \"peer_port\":{\"device\":\"$peer\",\"port\":\"$eth\"},
      \"batch\":\"B1\",\"ready\":true}" >/dev/null
  done
done

# 1) 模拟发帧 —— 成功响应里直接带凭证
curl -s -X POST $B/api/flows/flow-curl/send \
  -H 'Content-Type: application/json' -d '{"frame_id":"frame-curl-1"}'
# 响应（节选）：
# { "outcome":"forwarded",
#   "selected":{"link_id":"SW-A:Eth2 <-> SW-B:Eth2", ...},
#   "receipt":{"token":"rcp-1-00000001-7ad979ee4a484580",
#              "epoch":1,"status":"pending",
#              "confirm_endpoint":"/api/receipts/rcp-1-00000001-7ad979ee4a484580/arrival", ...} }

# 2) 接收端持凭证确认到达（期间无中断 -> delivered）
TOKEN=rcp-1-00000001-7ad979ee4a484580
curl -s -X POST $B/api/receipts/$TOKEN/arrival
# { "outcome":"delivered", "status":"delivered", "reasons":[],
#   "repeat":false, "confirm_count":1,
#   "frame_id":"frame-curl-1", "link_id":"SW-A:Eth2 <-> SW-B:Eth2", ... }

# 3) 重复提交 -> 返回首次结果，repeat=true
curl -s -X POST $B/api/receipts/$TOKEN/arrival
# { "outcome":"delivered", "repeat":true, "confirm_count":2, ... }
```

### 5.2 丢失（lost）调用示例：失效后恢复，仍判丢失

```bash
# 再发一帧并取出凭证与选中端口
SEND=$(curl -s -X POST $B/api/flows/flow-curl2/send \
  -H 'Content-Type: application/json' -d '{"frame_id":"frame-curl-2"}')
TOKEN=$(echo "$SEND" | python3 -c 'import sys,json;print(json.load(sys.stdin)["receipt"]["token"])')
ETH=$(echo "$SEND"  | python3 -c 'import sys,json;print(json.load(sys.stdin)["selected"]["selected_ports"]["SW-A"])')

# 原成员先失效（ready=false），随后用更新的采样报告恢复（ready=true）
curl -s -X POST $B/api/reports -H 'Content-Type: application/json' -d "{
  \"device\":\"SW-A\",\"port\":\"$ETH\",\"sampled_at\":\"2026-12-02T10:20:00+08:00\",
  \"peer_port\":{\"device\":\"SW-B\",\"port\":\"$ETH\"},\"batch\":\"B1\",\"ready\":false}" >/dev/null
curl -s -X POST $B/api/reports -H 'Content-Type: application/json' -d "{
  \"device\":\"SW-A\",\"port\":\"$ETH\",\"sampled_at\":\"2026-12-02T10:30:00+08:00\",
  \"peer_port\":{\"device\":\"SW-B\",\"port\":\"$ETH\"},\"batch\":\"B1\",\"ready\":true}" >/dev/null

# 确认时接线已经恢复（活动数回到 2），但帧仍判丢失
curl -s -X POST $B/api/receipts/$TOKEN/arrival
# { "outcome":"lost",
#   "reasons":["member_became_inactive: 发帧后原成员 SW-A:Eth1 <-> SW-B:Eth1 曾失效过一次
#              （互指破坏/批次不一致/任一端未就绪，含批量上报中的短暂失效），
#              即使确认时接线已恢复仍判丢失"], ... }
```

换接线批次的剧情相同（把上面两条报告的 `batch` 改成 `B2` 再改回 `B1`），返回原因码为
`wiring_batch_changed`。跌破门槛不影响在途帧：`PUT /api/config {"min_active_links":5}` 后新发帧被拒
（`receipt=null`），但此前在途、原成员始终活动且批次未变的帧确认结果仍是 `delivered`。

### 5.3 凭证异常与重置失效

```bash
# 本轮从未签发过的凭证 -> 404
curl -s -X POST $B/api/receipts/rcp-999-00000099-0123456789abcdef/arrival
# 404 {"detail":"RECEIPT_UNKNOWN: 本轮（第 1 轮）未签发过凭证 rcp-999-..."}

# 重置演练 -> 轮次 +1，旧凭证一律失效
curl -s -X POST $B/api/reset
curl -s -X POST $B/api/receipts/$TOKEN/arrival
# 410 {"detail":"RECEIPT_EXPIRED: 凭证 rcp-1-... 属于第 1 轮演练，当前为第 2 轮；重置后旧凭证一律失效"}
```

## 6. 选线、粘性与在途帧判定算法

- 链路身份：`(设备, 端口)`；一条成员链路用规范化后的无向对
  `"<devA>:<portA> <-> <devB>:<portB>"` 作为 `link_id`，因此两个方向的报告会归并到同一条链路。
- 新流选线：`index = int(SHA-256(flow_id).hexdigest(), 16) % len(活动链路)`，
  活动链路按 `link_id` 排序后取模。结果与进程启动顺序、时间无关，同一流在同一活动集合上永远选中同一条。
- 粘性：流首次发送后记录 `pinned_link_id`；后续发送只要该 `link_id` 仍在活动集合中就直接沿用，
  **不会**因为哈希在新集合上指向别处而改线。
- 换线：仅当 pin 的成员不再活动（互指破坏/批次变化/就绪变 false/报告被更新为失效）时，
  才在当前活动链路集合上重新哈希选线，并在流历史中追加 `pin_reassigned`（含 old/new）。
- 门槛闸门优先于一切 pin 逻辑：活动数不足时，即使是已有绑定的旧流也一律拒发，且拒发不改变其绑定。
- **在途帧中断判定（状态代次法）**：每条链路维护单调递增的 `version`。
  - 链路两端报告未凑齐的“首次观察期”内不完整（非活动），不计中断；首次达到活动时建立基线 `version=0`；
  - 基线建立后每次 `活动 → 非活动` 跳变（哪怕只持续到下一条上报）令 `version+1`；
  - 任一端口生效批次相对上次快照变化（含改回旧批次）令 `version+1`；
  - 凭证在发帧瞬间固化当时 `version` 与批次快照；首次到达确认时 `version` 不同或批次快照不同即 `lost`，
    否则 `delivered`。门槛变化不参与该判定。
- **凭证生命周期**：token 含轮次号；凭证库独立于发帧审计列表保留（2000 vs 200）；
  首次确认后结果冻结，重复提交幂等返回；`reset` 轮次递增并清空凭证库，旧 token 返回 410。

## 7. 内置演示剧情（scripts/demo.py，65 项断言）

固定剧情时间线（2026-12-02，+08:00），可重复执行（开头自动 `POST /api/reset`）：

1. 重置、门槛设为 2；
2. **乱序**：`SW-A:Eth1` 的 10:05 新报告先采纳，09:00 旧报告后到被忽略，`GET /api/ports` 验证胜者；
3. 上报 4 个候选成员的部分报告：Eth1 完整活动；Eth2 对端 `ready=false`；Eth3 两端批次 A/B 不一致；
   活动数 = 1；
4. `flow-demo-001` 发帧被拒（`INSUFFICIENT_ACTIVE_LINKS`，1/2）；
5. 恢复：Eth2 更新为就绪、Eth3 批次更正为 B、Eth4 成对上报 → 活动数 = 4；
6. 恢复转发：`flow-demo-001` 首次哈希选中 `Eth1`，重发保持 `sticky`；`flow-demo-002` 转发成功；
7. 失员换线：用 10:20 的新报告把 `SW-A:Eth1` 置为未就绪 → Eth1 失效、活动数 3（仍过门槛）；
   `flow-demo-001` 再发为 `reassigned` 改选 `Eth4`，再发恢复 `sticky`；
8. 再次跌破门槛：Eth2（10:21）、Eth3（10:22）相继未就绪 → 活动数 1；`flow-demo-002` 被拒；
9. 全恢复：Eth1/Eth2/Eth3 分别以 10:30/10:31/10:32 的更新报告恢复 → 活动数回到 4，各流正常转发/粘性；
10. **送达凭证与到达确认（16 项断言）**：
    - 发帧响应附凭证；无中断在途帧 `delivered`；重复提交返回首次结果（`repeat=true`）；
    - 批量上报内短暂失效并恢复 → 确认时链路已活动仍 `lost`（`member_became_inactive`）；
    - 批次改变再改回 → `lost`（`wiring_batch_changed`）；
    - 门槛调到 5 后新发帧被拒且无凭证，在途帧仍 `delivered`；
    - 在途期间到达的乱序旧报告被忽略，在途帧仍 `delivered`；
    - 连发 205 帧使发帧记录滚出 200 条上限，旧凭证仍可确认；
    - 未知凭证 404 `RECEIPT_UNKNOWN`；`reset` 后旧凭证 410 `RECEIPT_EXPIRED`。

最近一次完整运行存档：[`docs/demo-transcript.txt`](docs/demo-transcript.txt)（含每个请求体与响应）。

## 8. 实现了什么

- 完整 FastAPI 服务：18 个路由，Pydantic v2 校验、统一 UTC 时间、OpenAPI `/docs`、CORS、健康检查。
- 纯标准库核心域 `app/lag.py`：线程安全的内存状态机、报告新旧裁决（含同刻 tie-break）、
  无向链路归并与四条件判定、中文原因码、可配置门槛闸门、SHA-256 流选线、pin 粘性/换线历史、
  **链路状态代次历史、凭证签发库、幂等到达确认、轮次失效**、事件流与发帧审计日志、重置。
- 部署交付：`Dockerfile`（python:3.11-slim、非 root、HEALTHCHECK、`PYTHONPATH=/app`）、
  `docker-compose.yml`（构建、端口/环境变量插值、健康检查、`unless-stopped`）、`.dockerignore`、
  固定版本 `requirements.txt`。
- 可执行演示与测试：`scripts/demo.py`（65 项断言、退出码语义）、`scripts/demo.sh`、
  51 个 unittest/TestClient 用例（`test_lag.py` 18 个核心规则 + `test_receipts.py` 18 个凭证规则
  + `test_api.py` 15 个路由集成）。

## 9. 验证了什么（本次环境实跑）

- `python3 -m unittest discover -s tests`：**51/51 通过**（18 核心规则 + 18 凭证规则 + 15 API 集成），
  覆盖乱序裁决、同刻覆盖、互指/批次/就绪三条件、单边/错指、门槛拒发与配置校验、
  门槛为 0 且无活动链路的结构化拒发、哈希确定性、粘性、失员换线、闸门优先于 pin、重置、审计日志、
  422 校验，以及凭证签发/拒发不附凭证、失效恢复仍丢、短暂失效、换批（含改回）、对端失效、
  旧报告不影响、发帧前中断不株连后续帧、其他成员中断不影响本帧、门槛跌破在途仍送达、
  重复确认幂等、记录滚出凭证仍有效、未知/过期凭证错误码等。
- `python3 scripts/demo.py` 对真实 uvicorn 服务端到端运行：**65/65 断言通过，退出码 0**；
  完整请求/响应存档于 `docs/demo-transcript.txt`。
- README 第 5.1–5.3 节的全部 curl 示例逐条对真实服务实跑通过（含 delivered、lost、404、410）。
- `python3 -m compileall app scripts tests` 通过；`/openapi.json` 正常生成 18 个路径，`/docs` 可访问。
- `docker-compose.yml` 通过 YAML 结构校验（服务、端口插值、环境变量、healthcheck、restart 策略齐备），
  镜像标签更新为 `lag-drill:1.1.0`；Dockerfile 指令（非 root 用户、HEALTHCHECK、uvicorn CMD）核对无误。

## 10. 未完成 / 已知限制

- **本沙箱没有 Docker 守护进程与 docker CLI**，因此未能在本机实际执行 `docker compose up --build`
  构建镜像/启动容器；已完成 Compose 文件 YAML 结构校验，并在宿主机用与 `requirements.txt` 相同的
  FastAPI 0.115.6 / Starlette 0.41.3 / Pydantic 2.10.4 / Uvicorn 0.34.0 直接跑通服务、全部测试与演示。
  在装有 Docker 的机器上按第 3 节执行即可；若构建出现基础镜像拉取问题，属网络/镜像源环境问题。
- 状态为**进程内内存态**，重启/`/api/reset` 即清空并进入新轮次；演练场景不需要持久化，未加数据库/卷。
  凭证库有 2000 条 FIFO 上限（正常演练量等于发帧审计量 200，不会触发淘汰）。
- 按题意只做**单组**聚合演练，设备/组标识通过 `LAG_GROUP_ID` 配置但未做多组拓扑与真实数据面
  （不接 LLDP/交换机 CLI，不产生真实报文）；“发帧/到达”是带完整选线与判定结果的模拟记录。
- 未做鉴权/多租户与压力测试；接口面向机房演练与教学演示，默认开放 CORS。
- 代码与演示均未提交 git（按惯例等待明确的提交指令）。
