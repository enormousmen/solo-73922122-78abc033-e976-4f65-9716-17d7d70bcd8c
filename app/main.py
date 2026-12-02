"""FastAPI 路由：机房两台交换机单组聚合链路恢复演练。

启动（本地）：
    uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload

启动（容器）：
    docker compose up --build

交互文档：http://127.0.0.1:8000/docs
"""

from __future__ import annotations

import os
from typing import Any

from fastapi import Body, FastAPI, HTTPException, Path, Query
from fastapi.middleware.cors import CORSMiddleware

from .lag import LagService
from .models import BatchReportIn, PortReportIn, SendFrameIn, ThresholdIn

# 单组演练的固定聚合组与门槛；均可通过环境变量覆盖。
GROUP_ID = (os.getenv("LAG_GROUP_ID", "LAG-1") or "LAG-1").strip()
try:
    MIN_ACTIVE_LINKS = int(os.getenv("MIN_ACTIVE_LINKS", "2"))
except ValueError:
    MIN_ACTIVE_LINKS = 2

service = LagService(group_id=GROUP_ID, min_active_links=MIN_ACTIVE_LINKS)

app = FastAPI(
    title="机房聚合链路恢复演练 API",
    version="1.1.0",
    description=(
        "两台交换机（SW-A / SW-B）单组聚合链路（LAG-1）的接线报告接入、"
        "活动链路判定、数量门槛闸门与按流选线/粘性换线模拟，并支持在途帧的"
        "送达凭证与到达确认。\n\n"
        "核心规则：同一端口以采样时刻较新的报告为准；两端互指、接线批次相同且"
        "都就绪才是活动链路；活动链路数低于门槛时拒发帧；旧流绑定的成员仍活动"
        "则继续沿用，失去成员才重新选线。\n\n"
        "送达判定：发帧成功响应附带 receipt token；接收端 POST "
        "/api/receipts/{token}/arrival 确认到达。从发出到首次确认期间，原成员"
        "只要失效过一次或换过接线批次即判 lost（即使确认时已恢复）；短暂失效也算"
        "中断，未生效的旧报告不影响结果；跌破门槛只拦新发帧、不影响在途帧送达；"
        "凭证本轮有效、滚出发帧列表仍可用、重复提交返回首次结果；reset 后旧凭证失效。"
    ),
)

# 演练工具/本地静态页面可能跨端口调用，放开 CORS。
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

FLOW_ID_PATTERN = r"^[\w][\w.\-:]{0,63}$"
# 凭证 token 形如 rcp-<轮次>-<8 位序号>-<16 位十六进制>
RECEIPT_TOKEN_PATTERN = r"^rcp-\d+-\d{8}-[0-9a-f]{16}$"


@app.get("/", tags=["meta"], summary="服务根信息与主要端点")
def root() -> dict[str, Any]:
    return {
        "service": "lag-drill",
        "group_id": service.group_id,
        "docs": "/docs",
        "endpoints": {
            "health": "GET /healthz",
            "config": "GET/PUT /api/config",
            "report": "POST /api/reports",
            "report_batch": "POST /api/reports/batch",
            "ports": "GET /api/ports",
            "status": "GET /api/status",
            "links": "GET /api/links",
            "send": "POST /api/flows/{flow_id}/send",
            "flows": "GET /api/flows",
            "flow_detail": "GET /api/flows/{flow_id}",
            "arrival": "POST /api/receipts/{token}/arrival",
            "receipts": "GET /api/receipts",
            "receipt_detail": "GET /api/receipts/{token}",
            "link_history": "GET /api/link-history",
            "events": "GET /api/events",
            "frames": "GET /api/frames",
            "reset": "POST /api/reset",
        },
    }


@app.get("/healthz", tags=["meta"], summary="健康检查（供 Compose 健康检查与演示脚本等待）")
def healthz() -> dict[str, Any]:
    cfg = service.get_config()
    status = service.status()
    return {
        "status": "ok",
        "service": "lag-drill",
        "version": app.version,
        "group_id": cfg["group_id"],
        "epoch": cfg["epoch"],
        "min_active_links": cfg["min_active_links"],
        "active_link_count": status["active_count"],
        "forwarding_ready": status["forwarding_ready"],
    }


# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------


@app.get("/api/config", tags=["config"], summary="读取聚合组与活动链路门槛")
def get_config() -> dict[str, Any]:
    return service.get_config()


@app.put("/api/config", tags=["config"], summary="设置活动链路数量门槛")
def put_config(body: ThresholdIn) -> dict[str, Any]:
    try:
        return service.set_threshold(body.min_active_links)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


# ---------------------------------------------------------------------------
# 端口报告
# ---------------------------------------------------------------------------


@app.post("/api/reports", tags=["reports"], summary="上报单个端口的采样报告（同端口新报告覆盖旧报告）")
def post_report(body: PortReportIn) -> dict[str, Any]:
    try:
        return service.ingest(body.to_input())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post(
    "/api/reports/batch",
    tags=["reports"],
    summary="批量上报端口报告（逐条按采样时刻裁决，可用于乱序演示）",
)
def post_reports_batch(body: BatchReportIn) -> dict[str, Any]:
    acks = []
    for report in body.reports:
        try:
            acks.append(service.ingest(report.to_input()))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    applied = sum(1 for ack in acks if ack["applied"])
    return {"count": len(acks), "applied": applied, "ignored_stale": len(acks) - applied, "results": acks}


@app.get("/api/ports", tags=["reports"], summary="查看每个端口当前生效的最新报告")
def list_ports() -> dict[str, Any]:
    ports = service.list_ports()
    return {"count": len(ports), "ports": ports}


# ---------------------------------------------------------------------------
# 链路状态
# ---------------------------------------------------------------------------


@app.get("/api/status", tags=["links"], summary="聚合组完整状态：门槛、活动数与全部候选链路判定")
def get_status() -> dict[str, Any]:
    return service.status()


@app.get("/api/links", tags=["links"], summary="查看候选链路及活动/非活动原因")
def get_links() -> dict[str, Any]:
    status = service.status()
    return {
        "group_id": status["group_id"],
        "min_active_links": status["min_active_links"],
        "active_count": status["active_count"],
        "candidate_count": status["candidate_count"],
        "forwarding_ready": status["forwarding_ready"],
        "links": status["links"],
        "generated_at": status["generated_at"],
    }


# ---------------------------------------------------------------------------
# 流发送模拟
# ---------------------------------------------------------------------------


@app.post(
    "/api/flows/{flow_id}/send",
    tags=["flows"],
    summary="按流标识模拟发帧：返回两端选中端口或拒发原因",
)
def send_frame(
    flow_id: str = Path(..., min_length=1, max_length=64, pattern=FLOW_ID_PATTERN, description="流标识"),
    body: SendFrameIn | None = Body(default=None),
) -> dict[str, Any]:
    frame_id = body.frame_id if body is not None else None
    note = body.note if body is not None else None
    try:
        return service.send_frame(flow_id, frame_id=frame_id, note=note)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/flows", tags=["flows"], summary="查看所有流的成员绑定（pin）状态")
def list_flows() -> dict[str, Any]:
    flows = service.list_flows()
    return {"count": len(flows), "flows": flows}


@app.get("/api/flows/{flow_id}", tags=["flows"], summary="查看单个流的绑定与换线历史")
def get_flow(
    flow_id: str = Path(..., min_length=1, max_length=64, pattern=FLOW_ID_PATTERN),
) -> dict[str, Any]:
    flow = service.get_flow(flow_id)
    if flow is None:
        raise HTTPException(status_code=404, detail=f"流 {flow_id} 尚无发送记录/绑定")
    return flow


# ---------------------------------------------------------------------------
# 送达凭证与到达确认
# ---------------------------------------------------------------------------


@app.post(
    "/api/receipts/{token}/arrival",
    tags=["receipts"],
    summary="接收端持送达凭证确认到达：判定 delivered（送达）或 lost（丢失）",
)
def confirm_arrival(
    token: str = Path(..., min_length=8, max_length=80, pattern=RECEIPT_TOKEN_PATTERN,
                      description="发帧成功响应中 receipt.token"),
) -> dict[str, Any]:
    try:
        return service.confirm_arrival(token)
    except LookupError as exc:
        # 凭证从未签发或已随重置失效 -> 404，结构化原因码区分两种情形。
        detail = str(exc)
        status_code = 410 if detail.startswith("RECEIPT_EXPIRED") else 404
        raise HTTPException(status_code=status_code, detail=detail) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/receipts", tags=["receipts"], summary="查看本轮已签发凭证及其送达判定状态")
def list_receipts(limit: int = Query(default=100, ge=1, le=500)) -> dict[str, Any]:
    receipts = service.list_receipts(limit=limit)
    return {"epoch": service.get_config().get("epoch"), "count": len(receipts), "receipts": receipts}


@app.get(
    "/api/receipts/{token}",
    tags=["receipts"],
    summary="按凭证查询状态（不产生/不改变首次到达判定；重复确认的结果以此处为准）",
)
def get_receipt(
    token: str = Path(..., min_length=8, max_length=80, pattern=RECEIPT_TOKEN_PATTERN),
) -> dict[str, Any]:
    receipt = service.get_receipt(token)
    if receipt is None:
        raise HTTPException(status_code=404, detail=f"本轮未签发过凭证 {token}（重置后旧凭证一律失效）")
    return receipt


@app.get(
    "/api/link-history",
    tags=["receipts"],
    summary="各成员链路的累计历史：是否曾失效、是否曾换接线批次（在途帧判定依据）",
)
def get_link_history() -> dict[str, Any]:
    history = service.list_link_history()
    return {"count": len(history), "link_history": history}


# ---------------------------------------------------------------------------
# 审计与重置
# ---------------------------------------------------------------------------


@app.get("/api/events", tags=["audit"], summary="查看演练事件流（报告采纳/旧报告忽略/换线/门槛变更）")
def list_events(limit: int = Query(default=100, ge=1, le=500)) -> dict[str, Any]:
    events = service.list_events(limit=limit)
    return {"count": len(events), "events": events}


@app.get("/api/frames", tags=["audit"], summary="查看最近的发帧模拟记录（含拒发）")
def list_frames(limit: int = Query(default=100, ge=1, le=500)) -> dict[str, Any]:
    frames = service.list_frames(limit=limit)
    return {"count": len(frames), "frames": frames}


@app.post("/api/reset", tags=["meta"], summary="清空全部演练状态并恢复默认门槛（便于重复演示）")
def reset() -> dict[str, Any]:
    return service.reset()
