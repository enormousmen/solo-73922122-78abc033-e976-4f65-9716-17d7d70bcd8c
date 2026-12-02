"""单组聚合链路（LAG）演练核心域逻辑。

本模块只依赖 Python 标准库，不依赖 FastAPI/Pydantic，便于离线单元测试。

业务规则（与需求逐条对应）：

1. 逐端口上报：每条报告描述一个本端端口的采样时刻、对端端口、接线批次、就绪状态。
2. 同一端口以较新的报告为准：按采样时刻比较；采样时刻相同时，后到达（服务端
   序号更大）的报告视为较新。乱序到达的旧采样报告不会覆盖当前生效报告。
3. 一条活动链路必须同时满足：
   - 两端互指（A 报告的对端是 B，且 B 当前生效报告的对端是 A）；
   - 两端接线批次相同；
   - 两端就绪状态均为 true。
4. 活动链路数低于门槛 ``min_active_links`` 时，所有发帧请求一律拒绝；
   达到门槛后正常转发。
5. 流（flow_id）首次发送时按 flow_id 的 SHA-256 确定性哈希在活动链路中选一条
   成员并固定（pin）；之后只要原成员仍活动就继续沿用（sticky）；原成员失效后
   才按同一哈希规则在当前活动链路中重新选线（reassigned）。
"""

from __future__ import annotations

import hashlib
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

# ---------------------------------------------------------------------------
# 常量与工具
# ---------------------------------------------------------------------------

REASON_STALE_SAMPLE = "older_sampled_at"
REASON_INSUFFICIENT = "INSUFFICIENT_ACTIVE_LINKS"
REASON_NO_ACTIVE = "NO_ACTIVE_LINKS"

# 链路候选的非活动原因码（reasons 中可能同时出现多条）
REASON_MISSING_REPORT = "peer_report_missing"
REASON_NOT_MUTUAL = "not_mutual"
REASON_BATCH_MISMATCH = "batch_mismatch"
REASON_NOT_READY = "port_not_ready"
REASON_SELF_LOOP = "self_loop"


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def to_iso(dt: datetime) -> str:
    """统一输出带 Z 的 UTC ISO-8601 字符串。"""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def as_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


@dataclass(frozen=True, order=True)
class PortId:
    """全局唯一端口标识：设备编号 + 端口名。"""

    device: str
    port: str

    @staticmethod
    def make(device: str, port: str) -> "PortId":
        d = (device or "").strip()
        p = (port or "").strip()
        if not d:
            raise ValueError("device（交换机编号）不能为空")
        if not p:
            raise ValueError("port（端口名）不能为空")
        return PortId(d, p)

    @staticmethod
    def parse(text: str) -> "PortId":
        """解析 ``DEVICE:PORT`` 形式的端口引用（端口名本身不含冒号）。"""
        if not text or ":" not in text:
            raise ValueError(f"端口引用 '{text}' 应为 'DEVICE:PORT' 形式")
        device, port = text.split(":", 1)
        return PortId.make(device, port)

    @property
    def key(self) -> tuple[str, str]:
        return (self.device, self.port)

    def __str__(self) -> str:
        return f"{self.device}:{self.port}"


@dataclass
class ReportInput:
    """API 层校验后的上报输入（与 Pydantic 模型解耦）。"""

    device: str
    port: str
    sampled_at: datetime
    peer_device: str
    peer_port: str
    batch: str
    ready: bool


@dataclass
class Report:
    """某个本端端口当前生效的最新报告。"""

    local: PortId
    sampled_at: datetime
    peer: PortId
    batch: str
    ready: bool
    seq: int
    received_at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "device": self.local.device,
            "port": self.local.port,
            "sampled_at": to_iso(self.sampled_at),
            "peer_port": {"device": self.peer.device, "port": self.peer.port},
            "peer_port_ref": str(self.peer),
            "batch": self.batch,
            "ready": self.ready,
            "seq": self.seq,
            "received_at": to_iso(self.received_at),
        }


@dataclass
class LinkInfo:
    """一条候选聚合成员链路的完整判定结果。"""

    link_id: str
    endpoint_a: PortId
    endpoint_b: PortId
    report_a: Report | None
    report_b: Report | None
    active: bool
    mutual: bool
    batch_match: bool
    ready: bool
    reasons: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        def endpoint_view(pid: PortId, rep: Report | None) -> dict[str, Any]:
            return {
                "device": pid.device,
                "port": pid.port,
                "report": rep.to_dict() if rep is not None else None,
            }

        return {
            "link_id": self.link_id,
            "active": self.active,
            "mutual": self.mutual,
            "batch_match": self.batch_match,
            "ready": self.ready,
            "reasons": self.reasons,
            "batch": self.report_a.batch if self.batch_match and self.report_a else None,
            "endpoints": [
                endpoint_view(self.endpoint_a, self.report_a),
                endpoint_view(self.endpoint_b, self.report_b),
            ],
        }


@dataclass
class FlowState:
    """一个流标识的成员绑定（pin）状态。"""

    flow_id: str
    pinned_link_id: str
    created_at: datetime
    last_used_at: datetime | None = None
    use_count: int = 0
    events: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "flow_id": self.flow_id,
            "pinned_link_id": self.pinned_link_id,
            "use_count": self.use_count,
            "created_at": to_iso(self.created_at),
            "last_used_at": to_iso(self.last_used_at) if self.last_used_at else None,
            "events": list(self.events),
        }


# ---------------------------------------------------------------------------
# 服务
# ---------------------------------------------------------------------------


class LagService:
    """单组聚合演练的内存状态机；所有公开方法均线程安全。"""

    MAX_EVENTS = 300
    MAX_FRAMES = 200

    def __init__(self, group_id: str = "LAG-1", min_active_links: int = 2) -> None:
        self.group_id = group_id or "LAG-1"
        self.default_min_active_links = int(min_active_links)
        self.min_active_links = int(min_active_links)

        self._lock = threading.RLock()
        # 端口键 (device, port) -> 当前生效 Report
        self._reports: dict[tuple[str, str], Report] = {}
        # flow_id -> FlowState
        self._flows: dict[str, FlowState] = {}
        self._events: list[dict[str, Any]] = []
        self._frames: list[dict[str, Any]] = []

        self._report_seq = 0
        self._frame_seq = 0

    # ----- 日志 -------------------------------------------------------------

    def _log_event(self, event_type: str, detail: dict[str, Any] | None = None) -> None:
        self._events.append(
            {"seq": len(self._events) + 1, "at": to_iso(utcnow()), "type": event_type, "detail": detail or {}}
        )
        if len(self._events) > self.MAX_EVENTS:
            del self._events[: len(self._events) - self.MAX_EVENTS]

    def _append_frame(self, record: dict[str, Any]) -> None:
        self._frames.append(record)
        if len(self._frames) > self.MAX_FRAMES:
            del self._frames[: len(self._frames) - self.MAX_FRAMES]

    # ----- 配置 -------------------------------------------------------------

    def get_config(self) -> dict[str, Any]:
        with self._lock:
            return {
                "group_id": self.group_id,
                "min_active_links": self.min_active_links,
                "default_min_active_links": self.default_min_active_links,
            }

    def set_threshold(self, min_active_links: int) -> dict[str, Any]:
        if isinstance(min_active_links, bool) or not isinstance(min_active_links, int):
            raise ValueError("min_active_links 必须是整数")
        if not 0 <= min_active_links <= 64:
            raise ValueError("min_active_links 取值范围为 0..64")
        with self._lock:
            old = self.min_active_links
            self.min_active_links = min_active_links
            self._log_event(
                "threshold_changed",
                {"old": old, "new": min_active_links},
            )
            return self.get_config()

    # ----- 报告接入 ----------------------------------------------------------

    def ingest(self, data: ReportInput) -> dict[str, Any]:
        """接入一条端口报告，按采样时刻裁决是否成为该端口最新报告。"""
        with self._lock:
            local = PortId.make(data.device, data.port)
            peer = PortId.make(data.peer_device, data.peer_port)
            sampled_at = as_utc(data.sampled_at)
            batch = data.batch.strip()
            if not batch:
                raise ValueError("接线批次 batch 不能为空")
            ready = bool(data.ready)

            self._report_seq += 1
            seq = self._report_seq
            report = Report(
                local=local,
                sampled_at=sampled_at,
                peer=peer,
                batch=batch,
                ready=ready,
                seq=seq,
                received_at=utcnow(),
            )

            key = local.key
            old = self._reports.get(key)

            # 严格更早的采样时刻 -> 乱序/迟到旧报告，忽略且不改变生效状态。
            if old is not None and report.sampled_at < old.sampled_at:
                self._log_event(
                    "report_stale_ignored",
                    {
                        "port": str(local),
                        "incoming_seq": seq,
                        "incoming_sampled_at": to_iso(report.sampled_at),
                        "winner_seq": old.seq,
                        "winner_sampled_at": to_iso(old.sampled_at),
                    },
                )
                return {
                    "applied": False,
                    "reason": REASON_STALE_SAMPLE,
                    "message": (
                        f"端口 {local} 已有采样时刻 {to_iso(old.sampled_at)} 的更新报告"
                        f"（序号 {old.seq}）；本次报告采样时刻为 {to_iso(report.sampled_at)}，"
                        "属于乱序/迟到的旧报告，已忽略"
                    ),
                    "port": str(local),
                    "seq": seq,
                    "stored": old.to_dict(),
                }

            replaced = old is not None
            self._reports[key] = report
            self._log_event(
                "report_accepted",
                {
                    "port": str(local),
                    "seq": seq,
                    "sampled_at": to_iso(sampled_at),
                    "peer_port": str(peer),
                    "batch": batch,
                    "ready": ready,
                    "superseded": replaced,
                },
            )
            return {
                "applied": True,
                "reason": None,
                "message": (
                    f"端口 {local} 的报告已采用为最新报告"
                    + ("，并覆盖此前报告" if replaced else "（该端口首条报告）")
                ),
                "port": str(local),
                "seq": seq,
                "stored": report.to_dict(),
                "previous": old.to_dict() if replaced else None,
            }

    def list_ports(self) -> list[dict[str, Any]]:
        with self._lock:
            return [self._reports[k].to_dict() for k in sorted(self._reports)]

    # ----- 链路计算 ----------------------------------------------------------

    @staticmethod
    def _link_id(a: PortId, b: PortId) -> str:
        return f"{a} <-> {b}"

    def compute_links(self) -> list[LinkInfo]:
        """根据所有端口的生效报告计算候选链路及活动状态。"""
        with self._lock:
            reports = self._reports

            # 以“报告中的本端 + 对端”构造无向候选对，并规范化端点顺序，
            # 保证 A->B 与 B->A 的报告归到同一条 link_id。
            pairs: dict[str, tuple[PortId, PortId]] = {}
            for r in reports.values():
                if r.local == r.peer:
                    a = b = r.local
                else:
                    a, b = sorted((r.local, r.peer), key=lambda p: p.key)
                lid = self._link_id(a, b)
                pairs.setdefault(lid, (a, b))

            links: list[LinkInfo] = []
            for lid, (a, b) in pairs.items():
                ra = reports.get(a.key)
                rb = reports.get(b.key)
                reasons: list[str] = []

                if a == b:
                    reasons.append(f"{REASON_SELF_LOOP}: 报告的本端与对端同为 {a}")

                if ra is None:
                    reasons.append(f"{REASON_MISSING_REPORT}: 端点 {a} 尚无报告")
                if rb is None:
                    reasons.append(f"{REASON_MISSING_REPORT}: 端点 {b} 尚无报告")

                mutual = False
                if ra is not None and rb is not None:
                    mutual = ra.peer == b and rb.peer == a
                if not mutual:
                    details: list[str] = []
                    if ra is None:
                        details.append(f"端点 {a} 无生效报告")
                    if rb is None:
                        details.append(f"端点 {b} 无生效报告")
                    if ra is not None and rb is not None:
                        if ra.peer != b:
                            details.append(f"{a} 的对端指向 {ra.peer}，不是 {b}")
                        if rb.peer != a:
                            details.append(f"{b} 的对端指向 {rb.peer}，不是 {a}")
                    reasons.append(f"{REASON_NOT_MUTUAL}: " + "；".join(details))

                batch_match = bool(ra is not None and rb is not None and ra.batch == rb.batch)
                if ra is not None and rb is not None and not batch_match:
                    reasons.append(
                        f"{REASON_BATCH_MISMATCH}: {a} 批次={ra.batch}；{b} 批次={rb.batch}"
                    )

                ready = bool(ra is not None and rb is not None and ra.ready and rb.ready)
                if ra is not None and rb is not None and not ready:
                    down = [str(pid) for pid, rep in ((a, ra), (b, rb)) if not rep.ready]
                    reasons.append(f"{REASON_NOT_READY}: {'、'.join(down)} 就绪状态为 false")

                active = a != b and mutual and batch_match and ready
                links.append(
                    LinkInfo(
                        link_id=lid,
                        endpoint_a=a,
                        endpoint_b=b,
                        report_a=ra,
                        report_b=rb,
                        active=active,
                        mutual=mutual,
                        batch_match=batch_match,
                        ready=ready,
                        reasons=reasons,
                    )
                )

            links.sort(key=lambda lk: lk.link_id)
            return links

    def status(self) -> dict[str, Any]:
        with self._lock:
            links = self.compute_links()
            active = [lk for lk in links if lk.active]
            return {
                "group_id": self.group_id,
                "min_active_links": self.min_active_links,
                "active_count": len(active),
                "candidate_count": len(links),
                "forwarding_ready": len(active) >= self.min_active_links,
                "links": [lk.to_dict() for lk in links],
                "generated_at": to_iso(utcnow()),
            }

    # ----- 流发送与成员绑定 ---------------------------------------------------

    @staticmethod
    def select_link_for_flow(flow_id: str, active_links: list[LinkInfo]) -> LinkInfo:
        """按 flow_id 的 SHA-256 模活动链路数做确定性选线（与进程/时间无关）。"""
        if not active_links:
            raise ValueError("没有活动链路可供选线")
        digest = hashlib.sha256(flow_id.encode("utf-8")).hexdigest()
        index = int(digest, 16) % len(active_links)
        return active_links[index]

    @staticmethod
    def _selected_view(link: LinkInfo) -> dict[str, Any]:
        return {
            "link_id": link.link_id,
            "batch": link.report_a.batch if link.report_a else None,
            "endpoints": [
                {"device": ep.device, "port": ep.port} for ep in (link.endpoint_a, link.endpoint_b)
            ],
            # 以交换机编号为键，直接给出“两端实际选中的端口”
            "selected_ports": {
                link.endpoint_a.device: link.endpoint_a.port,
                link.endpoint_b.device: link.endpoint_b.port,
            },
        }

    def send_frame(
        self,
        flow_id: str,
        frame_id: str | None = None,
        note: str | None = None,
    ) -> dict[str, Any]:
        """按流标识模拟发帧；返回两端选中端口或拒发原因。"""
        flow_id = (flow_id or "").strip()
        if not flow_id:
            raise ValueError("flow_id 不能为空")

        with self._lock:
            links = self.compute_links()
            active = sorted((lk for lk in links if lk.active), key=lambda lk: lk.link_id)
            active_by_id = {lk.link_id: lk for lk in active}

            now = utcnow()
            self._frame_seq += 1
            attempt_seq = self._frame_seq
            actual_frame_id = (frame_id or f"frame-{uuid.uuid4().hex[:10]}").strip()

            base: dict[str, Any] = {
                "attempt_seq": attempt_seq,
                "group_id": self.group_id,
                "flow_id": flow_id,
                "frame_id": actual_frame_id,
                "note": note,
                "at": to_iso(now),
                "min_active_links": self.min_active_links,
                "active_link_count": len(active),
            }

            # 门槛闸门：活动链路不足时，任何流都拒绝发帧。
            if len(active) < self.min_active_links:
                record = {
                    **base,
                    "outcome": "rejected",
                    "reason": REASON_INSUFFICIENT,
                    "message": (
                        f"当前活动链路 {len(active)} 条，低于设定门槛 {self.min_active_links} 条，"
                        "按演练规则拒绝发帧；请先恢复足够的活动成员链路"
                    ),
                    "selection": None,
                    "selected": None,
                    "pin": None,
                }
                self._append_frame(record)
                self._log_event(
                    "frame_rejected",
                    {
                        "flow_id": flow_id,
                        "frame_id": actual_frame_id,
                        "active_count": len(active),
                        "min_active_links": self.min_active_links,
                        "reason": REASON_INSUFFICIENT,
                    },
                )
                return record

            # 门槛允许为 0，但没有任何活动链路时同样无法选线，返回结构化拒发。
            if not active:
                record = {
                    **base,
                    "outcome": "rejected",
                    "reason": REASON_NO_ACTIVE,
                    "message": "当前没有任何活动链路，无法按流选线发帧",
                    "selection": None,
                    "selected": None,
                    "pin": None,
                }
                self._append_frame(record)
                self._log_event(
                    "frame_rejected",
                    {
                        "flow_id": flow_id,
                        "frame_id": actual_frame_id,
                        "active_count": 0,
                        "min_active_links": self.min_active_links,
                        "reason": REASON_NO_ACTIVE,
                    },
                )
                return record

            flow = self._flows.get(flow_id)

            if flow is None:
                # 新流：按流标识哈希首次选线并绑定。
                chosen = self.select_link_for_flow(flow_id, active)
                flow = FlowState(
                    flow_id=flow_id,
                    pinned_link_id=chosen.link_id,
                    created_at=now,
                    last_used_at=now,
                    use_count=1,
                    events=[
                        {
                            "at": to_iso(now),
                            "type": "pin_created",
                            "reason": "first_send_hash",
                            "link_id": chosen.link_id,
                        }
                    ],
                )
                self._flows[flow_id] = flow
                selection = "new"
                old_link_id: str | None = None
                self._log_event(
                    "flow_pinned",
                    {"flow_id": flow_id, "link_id": chosen.link_id, "selection": selection},
                )
            elif flow.pinned_link_id in active_by_id:
                # 旧流原成员仍活动：继续沿用，不重新哈希选线。
                chosen = active_by_id[flow.pinned_link_id]
                selection = "sticky"
                old_link_id = None
                flow.use_count += 1
                flow.last_used_at = now
            else:
                # 旧流原成员已失效：失去成员，才在当前活动链路中重新选线。
                old_link_id = flow.pinned_link_id
                chosen = self.select_link_for_flow(flow_id, active)
                flow.pinned_link_id = chosen.link_id
                flow.use_count += 1
                flow.last_used_at = now
                selection = "reassigned"
                flow.events.append(
                    {
                        "at": to_iso(now),
                        "type": "pin_reassigned",
                        "reason": "pinned_member_no_longer_active",
                        "old_link_id": old_link_id,
                        "new_link_id": chosen.link_id,
                    }
                )
                self._log_event(
                    "flow_reassigned",
                    {
                        "flow_id": flow_id,
                        "old_link_id": old_link_id,
                        "new_link_id": chosen.link_id,
                    },
                )

            record = {
                **base,
                "outcome": "forwarded",
                "reason": None,
                "message": (
                    f"帧 {actual_frame_id} 已按流 {flow_id} 沿活动链路 {chosen.link_id} 转发"
                    f"（选线方式：{selection}）"
                ),
                "selection": selection,
                "old_link_id": old_link_id,
                "selected": self._selected_view(chosen),
                "pin": {
                    "flow_id": flow_id,
                    "pinned_link_id": flow.pinned_link_id,
                    "use_count": flow.use_count,
                },
            }
            self._append_frame(record)
            self._log_event(
                "frame_forwarded",
                {
                    "flow_id": flow_id,
                    "frame_id": actual_frame_id,
                    "link_id": chosen.link_id,
                    "selection": selection,
                },
            )
            return record

    # ----- 查询与重置 --------------------------------------------------------

    def list_flows(self) -> list[dict[str, Any]]:
        with self._lock:
            return [self._flows[fid].to_dict() for fid in sorted(self._flows)]

    def get_flow(self, flow_id: str) -> dict[str, Any] | None:
        with self._lock:
            flow = self._flows.get(flow_id)
            return flow.to_dict() if flow is not None else None

    def list_events(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._events)
            if limit and limit > 0:
                items = items[-limit:]
            return list(reversed(items))  # 最新在前

    def list_frames(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._frames)
            if limit and limit > 0:
                items = items[-limit:]
            return list(reversed(items))

    def reset(self) -> dict[str, Any]:
        """清空演练状态并把门槛恢复为进程启动时的默认值。"""
        with self._lock:
            self._reports.clear()
            self._flows.clear()
            self._events.clear()
            self._frames.clear()
            self._report_seq = 0
            self._frame_seq = 0
            self.min_active_links = self.default_min_active_links
            self._log_event("state_reset", {"min_active_links": self.min_active_links})
            return self.status()
