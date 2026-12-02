#!/usr/bin/env python3
"""聚合链路恢复演练 —— 端到端 API 请求演示（仅使用 Python 标准库）。

演示剧情（时间均为 2026-12-02，+08:00）：

  0. 重置状态，门槛设为 2 条活动链路；
  1. 报告乱序：先到的新采样报告（10:05）成为生效报告，后到的旧采样报告
     （09:00，且批次/就绪状态都更差）被服务端按“同一端口以较新报告为准”忽略；
  2. 逐端口上报 4 个候选成员：Eth1 两端完整互指；Eth2 对端未就绪；
     Eth3 两端批次不一致；Eth4 尚未上报 -> 活动链路只有 1 条；
  3. 活动数 1 < 门槛 2：flow-demo-001 发帧被拒，返回 INSUFFICIENT_ACTIVE_LINKS；
  4. 补齐/更新报告：Eth2 就绪、Eth3 批次更正、Eth4 成对上报 -> 活动链路恢复到 4 条；
  5. 恢复转发：flow-demo-001 首次按流哈希选中 SW-A:Eth1 <-> SW-B:Eth1；
     重复发送保持粘性（sticky）；flow-demo-002 也成功；
  6. 拔掉 flow-demo-001 绑定的 Eth1 成员（新报告 ready=false）-> 该流失去成员，
     再次发送时换线到 Eth4（reassigned），继续发送则保持新绑定；
  7. 再把 Eth2、Eth3 置为未就绪 -> 活动数降到 1，门槛再次拦截发帧；
  8. 全部端口用更新的采样报告恢复 -> 活动数回到 4，新流与旧流均可正常转发；
  9. 送达凭证与到达确认：
     - 无中断在途帧 -> delivered；重复提交返回首次结果；
     - 发帧后成员短暂失效（即使恢复）-> lost；
     - 发帧后接线批次变化（即使改回）-> lost；
     - 跌破门槛只拦新发帧，在途帧仍 delivered；
     - 乱序旧报告不影响在途帧；reset 后旧凭证失效（410 RECEIPT_EXPIRED）。

用法：
    python3 scripts/demo.py [BASE_URL]
    BASE_URL=http://127.0.0.1:8000 python3 scripts/demo.py

退出码 0 表示所有断言通过；非 0 表示演示中出现与预期不符的行为。
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any

DEFAULT_BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000")

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    CHECKS.append((name, bool(ok), detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f"  -> {detail}" if detail else ""))
    return bool(ok)


def section(title: str) -> None:
    print("\n" + "=" * 86)
    print(f"  {title}")
    print("=" * 86)


def ts(hour: int, minute: int) -> str:
    return f"2026-12-02T{hour:02d}:{minute:02d}:00+08:00"


def ref(device: str, port: str) -> dict[str, str]:
    return {"device": device, "port": port}


def report(device: str, port: str, hour: int, minute: int,
           peer_device: str, peer_port: str, batch: str, ready: bool) -> dict[str, Any]:
    return {
        "device": device,
        "port": port,
        "sampled_at": ts(hour, minute),
        "peer_port": ref(peer_device, peer_port),
        "batch": batch,
        "ready": ready,
    }


class ApiClient:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def call(self, method: str, path: str, payload: Any = None,
             verbose: bool = True) -> tuple[int, Any]:
        url = f"{self.base}{path}"
        data = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"

        if verbose:
            print(f"\n--> {method} {path}")
            if payload is not None:
                print(json.dumps(payload, ensure_ascii=False, indent=2))

        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                raw = resp.read().decode("utf-8")
                status = resp.status
                body = json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8")
            try:
                body = json.loads(raw) if raw else {}
            except json.JSONDecodeError:
                body = {"raw": raw}
            status = exc.code

        if verbose:
            print(f"<-- {status}")
            print(json.dumps(body, ensure_ascii=False, indent=2))
        return status, body

    def wait_for_health(self, timeout_s: float = 20.0) -> bool:
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(f"{self.base}/healthz", timeout=2) as resp:
                    if resp.status == 200:
                        return True
            except Exception:
                time.sleep(0.5)
        return False


def find_port(ports_body: dict[str, Any], device: str, port: str) -> dict[str, Any] | None:
    for item in ports_body.get("ports", []):
        if item.get("device") == device and item.get("port") == port:
            return item
    return None


def find_link(status_body: dict[str, Any], link_id: str) -> dict[str, Any] | None:
    for link in status_body.get("links", []):
        if link.get("link_id") == link_id:
            return link
    return None


def main() -> int:
    base = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_BASE
    api = ApiClient(base)
    print(f"聚合链路恢复演练演示  BASE_URL={base}")

    if not api.wait_for_health():
        print(f"\n[ERROR] 无法连接 {base}/healthz。请先启动服务，例如：")
        print("        docker compose up --build        # 或")
        print("        python3 -m uvicorn app.main:app --port 8000")
        return 2
    _, health = api.call("GET", "/healthz", verbose=True)
    check("健康检查返回 ok", health.get("status") == "ok", str(health.get("active_link_count")))

    A, B = "SW-A", "SW-B"
    BA, BB = "BATCH-20261202-A", "BATCH-20261202-B"
    L1 = f"{A}:Eth1 <-> {B}:Eth1"
    L2 = f"{A}:Eth2 <-> {B}:Eth2"
    L3 = f"{A}:Eth3 <-> {B}:Eth3"
    L4 = f"{A}:Eth4 <-> {B}:Eth4"

    # ------------------------------------------------------------------ 0
    section("步骤 0｜重置演练状态，设置活动链路门槛 = 2")
    api.call("POST", "/api/reset")
    _, cfg = api.call("PUT", "/api/config", {"min_active_links": 2})
    check("门槛已设置为 2", cfg.get("min_active_links") == 2, json.dumps(cfg, ensure_ascii=False))

    # ------------------------------------------------------------------ 1
    section("步骤 1｜报告乱序：较新采样先到，较旧采样后到必须被忽略")
    # 10:05 的新报告先到达
    _, ack_new = api.call("POST", "/api/reports",
                          report(A, "Eth1", 10, 5, B, "Eth1", BA, True))
    check("10:05 报告被采纳", ack_new.get("applied") is True, ack_new.get("message", ""))
    check("生效报告采样时刻为 02:05Z(=北京10:05)",
          ack_new.get("stored", {}).get("sampled_at") == "2026-12-02T02:05:00Z",
          ack_new.get("stored", {}).get("sampled_at", ""))

    # 09:00 的旧报告因为网络/重传原因晚到，且声称旧批次、未就绪
    _, ack_old = api.call("POST", "/api/reports",
                          report(A, "Eth1", 9, 0, B, "Eth1", "BATCH-OLD", False))
    check("09:00 迟到旧报告被拒绝采纳", ack_old.get("applied") is False, ack_old.get("reason", ""))
    check("拒绝原因码为 older_sampled_at", ack_old.get("reason") == "older_sampled_at", "")
    check("生效报告仍是 10:05 / BATCH-A / ready=true",
          ack_old.get("stored", {}).get("sampled_at") == "2026-12-02T02:05:00Z"
          and ack_old.get("stored", {}).get("batch") == BA
          and ack_old.get("stored", {}).get("ready") is True,
          json.dumps(ack_old.get("stored"), ensure_ascii=False))

    _, ports = api.call("GET", "/api/ports")
    winner = find_port(ports, A, "Eth1")
    check("GET /api/ports 中 A:Eth1 以较新报告为准",
          winner is not None and winner["sampled_at"] == "2026-12-02T02:05:00Z"
          and winner["batch"] == BA and winner["ready"] is True,
          json.dumps(winner, ensure_ascii=False) if winner else "missing")

    # ------------------------------------------------------------------ 2
    section("步骤 2｜逐端口上报：只有 Eth1 达到活动条件（活动数 = 1 < 门槛 2）")
    api.call("POST", "/api/reports", report(B, "Eth1", 10, 5, A, "Eth1", BA, True))   # L1 成对
    api.call("POST", "/api/reports", report(A, "Eth2", 10, 6, B, "Eth2", BA, True))   # L2 A 侧就绪
    api.call("POST", "/api/reports", report(B, "Eth2", 10, 6, A, "Eth2", BA, False))  # L2 B 侧未就绪
    api.call("POST", "/api/reports", report(A, "Eth3", 10, 7, B, "Eth3", BB, True))   # L3 A 批次 B
    api.call("POST", "/api/reports", report(B, "Eth3", 10, 7, A, "Eth3", BA, True))   # L3 B 批次 A -> 不一致

    _, status1 = api.call("GET", "/api/status")
    check("当前活动链路数 = 1", status1.get("active_count") == 1,
          f"active_count={status1.get('active_count')}")
    check("未达门槛 forwarding_ready=false", status1.get("forwarding_ready") is False, "")
    l1 = find_link(status1, L1)
    l2 = find_link(status1, L2)
    l3 = find_link(status1, L3)
    check("Eth1 两端互指/同批次/都就绪 -> active", l1 is not None and l1["active"] is True,
          ",".join(l1.get("reasons", [])) if l1 else "missing")
    check("Eth2 因对端未就绪 -> inactive(port_not_ready)",
          l2 is not None and l2["active"] is False
          and any("port_not_ready" in r for r in l2["reasons"]),
          "; ".join(l2.get("reasons", [])) if l2 else "missing")
    check("Eth3 因接线批次不同 -> inactive(batch_mismatch)",
          l3 is not None and l3["active"] is False
          and any("batch_mismatch" in r for r in l3["reasons"]),
          "; ".join(l3.get("reasons", [])) if l3 else "missing")

    # ------------------------------------------------------------------ 3
    section("步骤 3｜门槛不足：flow-demo-001 发帧被拒，返回拒发原因")
    _, rej = api.call("POST", "/api/flows/flow-demo-001/send",
                      {"frame_id": "frame-reject-0001", "note": "接线恢复前的演练帧"})
    check("发送结果 outcome=rejected", rej.get("outcome") == "rejected", rej.get("outcome", ""))
    check("拒发原因 INSUFFICIENT_ACTIVE_LINKS",
          rej.get("reason") == "INSUFFICIENT_ACTIVE_LINKS", rej.get("reason", ""))
    check("拒发响应带回活动数 1 / 门槛 2",
          rej.get("active_link_count") == 1 and rej.get("min_active_links") == 2,
          f"{rej.get('active_link_count')}/{rej.get('min_active_links')}")
    check("拒发时不返回选中端口", rej.get("selected") is None, "")

    # ------------------------------------------------------------------ 4
    section("步骤 4｜恢复接线：更新就绪/批次报告并补齐 Eth4，活动链路回到 4 条")
    api.call("POST", "/api/reports", report(B, "Eth2", 10, 10, A, "Eth2", BA, True))  # 较新，就绪
    api.call("POST", "/api/reports", report(B, "Eth3", 10, 11, A, "Eth3", BB, True))  # 批次更正为 B
    api.call("POST", "/api/reports", report(A, "Eth4", 10, 12, B, "Eth4", BB, True))  # Eth4 A
    api.call("POST", "/api/reports", report(B, "Eth4", 10, 12, A, "Eth4", BB, True))  # Eth4 B

    _, status2 = api.call("GET", "/api/status")
    check("恢复后活动链路数 = 4", status2.get("active_count") == 4,
          f"active_count={status2.get('active_count')}")
    check("达到门槛 forwarding_ready=true", status2.get("forwarding_ready") is True, "")
    for lid in (L1, L2, L3, L4):
        link = find_link(status2, lid)
        check(f"{lid} 为活动链路", link is not None and link["active"] is True,
              "; ".join(link.get("reasons", [])) if link else "missing")

    # ------------------------------------------------------------------ 5
    section("步骤 5｜恢复转发：按流标识选线，返回两端实际选中端口；旧流粘性")
    _, send1 = api.call("POST", "/api/flows/flow-demo-001/send",
                        {"frame_id": "frame-ok-0001"})
    check("flow-demo-001 首次发送 forwarded", send1.get("outcome") == "forwarded",
          send1.get("message", ""))
    check("首次选线方式 selection=new", send1.get("selection") == "new", send1.get("selection", ""))
    sel1 = send1.get("selected") or {}
    ports_by_device = sel1.get("selected_ports", {})
    check("返回两端实际端口 SW-A:Eth1 / SW-B:Eth1",
          ports_by_device.get(A) == "Eth1" and ports_by_device.get(B) == "Eth1"
          and sel1.get("link_id") == L1,
          json.dumps(ports_by_device, ensure_ascii=False))
    pinned_l1 = sel1.get("link_id")

    _, send1b = api.call("POST", "/api/flows/flow-demo-001/send",
                         {"frame_id": "frame-ok-0002"})
    check("同一流再次发送沿用原成员 selection=sticky",
          send1b.get("selection") == "sticky", send1b.get("selection", ""))
    check("粘性绑定链路不变", (send1b.get("selected") or {}).get("link_id") == pinned_l1,
          f"{(send1b.get('selected') or {}).get('link_id')} == {pinned_l1}")

    _, send2 = api.call("POST", "/api/flows/flow-demo-002/send",
                        {"frame_id": "frame-ok-0003"})
    check("flow-demo-002 转发成功并返回两端端口",
          send2.get("outcome") == "forwarded"
          and (send2.get("selected") or {}).get("selected_ports", {}).get(A),
          json.dumps(send2.get("selected"), ensure_ascii=False))

    # ------------------------------------------------------------------ 6
    section("步骤 6｜成员失效换线：把 flow-demo-001 绑定的 Eth1 置为未就绪")
    # 用比 10:05 更新的采样报告声明 A:Eth1 未就绪（同批次、同对端）
    api.call("POST", "/api/reports", report(A, "Eth1", 10, 20, B, "Eth1", BA, False))
    _, status3 = api.call("GET", "/api/status")
    check("Eth1 成员失效后活动数 = 3（Eth2/3/4）", status3.get("active_count") == 3,
          f"active_count={status3.get('active_count')}")
    l1_down = find_link(status3, L1)
    check("Eth1 链路变为 inactive(port_not_ready)",
          l1_down is not None and l1_down["active"] is False
          and any("port_not_ready" in r for r in l1_down["reasons"]),
          "; ".join(l1_down.get("reasons", [])) if l1_down else "missing")
    check("门槛仍满足（3 >= 2），闸门放行", status3.get("forwarding_ready") is True, "")

    _, send3 = api.call("POST", "/api/flows/flow-demo-001/send",
                         {"frame_id": "frame-failover-001"})
    check("失去成员后再次发送仍可转发", send3.get("outcome") == "forwarded",
          send3.get("message", ""))
    check("换线方式 selection=reassigned", send3.get("selection") == "reassigned",
          send3.get("selection", ""))
    check("旧成员为 Eth1，新成员不是 Eth1",
          send3.get("old_link_id") == L1
          and (send3.get("selected") or {}).get("link_id") != L1,
          f"old={send3.get('old_link_id')} new={(send3.get('selected') or {}).get('link_id')}")
    new_link = (send3.get("selected") or {}).get("link_id")
    check("按流哈希在剩余活动链路中改选到 Eth4（flow-demo-001 mod3）",
          new_link == L4, f"actual={new_link}")
    check("响应两端端口为 SW-A:Eth4 / SW-B:Eth4",
          (send3.get("selected") or {}).get("selected_ports", {}).get(A) == "Eth4"
          and (send3.get("selected") or {}).get("selected_ports", {}).get(B) == "Eth4",
          json.dumps((send3.get("selected") or {}).get("selected_ports"), ensure_ascii=False))

    _, send3b = api.call("POST", "/api/flows/flow-demo-001/send",
                         {"frame_id": "frame-failover-002"})
    check("换线后的新成员继续粘性 selection=sticky 且链路为 Eth4",
          send3b.get("selection") == "sticky"
          and (send3b.get("selected") or {}).get("link_id") == L4,
          f"selection={send3b.get('selection')} link={(send3b.get('selected') or {}).get('link_id')}")

    _, flow_detail = api.call("GET", "/api/flows/flow-demo-001", verbose=False)
    reassign_events = [e for e in flow_detail.get("events", []) if e.get("type") == "pin_reassigned"]
    check("流详情中记录了 pin_reassigned 换线历史",
          len(reassign_events) == 1
          and reassign_events[0].get("old_link_id") == L1
          and reassign_events[0].get("new_link_id") == L4,
          json.dumps(reassign_events, ensure_ascii=False))

    # ------------------------------------------------------------------ 7
    section("步骤 7｜再次跌破门槛：Eth2、Eth3 相继未就绪，活动数降到 1，发帧再被拒")
    api.call("POST", "/api/reports", report(A, "Eth2", 10, 21, B, "Eth2", BA, False))
    _, st4a = api.call("GET", "/api/status", verbose=False)
    check("Eth2 失效后活动数 = 2（恰好等于门槛，仍放行）", st4a.get("active_count") == 2,
          f"active_count={st4a.get('active_count')}")
    api.call("POST", "/api/reports", report(A, "Eth3", 10, 22, B, "Eth3", BB, False))
    _, status4 = api.call("GET", "/api/status")
    check("Eth3 失效后活动数 = 1 < 2", status4.get("active_count") == 1,
          f"active_count={status4.get('active_count')}")
    check("门槛闸门关闭 forwarding_ready=false", status4.get("forwarding_ready") is False, "")

    _, rej2 = api.call("POST", "/api/flows/flow-demo-002/send",
                       {"frame_id": "frame-reject-0002"})
    check("flow-demo-002 在门槛不足时被拒", rej2.get("outcome") == "rejected", rej2.get("outcome", ""))
    check("拒发原因仍为 INSUFFICIENT_ACTIVE_LINKS",
          rej2.get("reason") == "INSUFFICIENT_ACTIVE_LINKS"
          and rej2.get("active_link_count") == 1,
          f"{rej2.get('reason')} count={rej2.get('active_link_count')}")

    # ------------------------------------------------------------------ 8
    section("步骤 8｜全部端口以更新采样报告恢复 -> 活动链路 4 条，转发恢复")
    api.call("POST", "/api/reports", report(A, "Eth1", 10, 30, B, "Eth1", BA, True))
    api.call("POST", "/api/reports", report(A, "Eth2", 10, 31, B, "Eth2", BA, True))
    api.call("POST", "/api/reports", report(A, "Eth3", 10, 32, B, "Eth3", BB, True))
    _, status5 = api.call("GET", "/api/status")
    check("恢复后活动链路数回到 4", status5.get("active_count") == 4,
          f"active_count={status5.get('active_count')}")
    check("forwarding_ready=true", status5.get("forwarding_ready") is True, "")

    _, rec_new = api.call("POST", "/api/flows/flow-recover-003/send",
                          {"frame_id": "frame-recover-0001"})
    check("新流 flow-recover-003 恢复后转发成功",
          rec_new.get("outcome") == "forwarded" and rec_new.get("selection") == "new",
          f"{rec_new.get('outcome')}/{rec_new.get('selection')} "
          f"ports={json.dumps((rec_new.get('selected') or {}).get('selected_ports'), ensure_ascii=False)}")

    _, rec_old1 = api.call("POST", "/api/flows/flow-demo-001/send",
                            {"frame_id": "frame-recover-0002"})
    check("旧流 flow-demo-001 恢复后继续沿其仍活动的 Eth4 成员转发（sticky）",
          rec_old1.get("outcome") == "forwarded"
          and rec_old1.get("selection") == "sticky"
          and (rec_old1.get("selected") or {}).get("link_id") == L4,
          f"selection={rec_old1.get('selection')} link={(rec_old1.get('selected') or {}).get('link_id')}")

    _, rec_old2 = api.call("POST", "/api/flows/flow-demo-002/send",
                           {"frame_id": "frame-recover-0003"})
    # flow-demo-002 首次绑定的是 Eth1（步骤5），步骤7 的拒发发生在门槛闸门、未改动绑定；
    # Eth1 在步骤8 恢复后重新活动，因此旧成员仍可继续使用。
    check("旧流 flow-demo-002 原成员 Eth1 恢复后继续沿用（sticky）",
          rec_old2.get("outcome") == "forwarded"
          and rec_old2.get("selection") == "sticky"
          and (rec_old2.get("selected") or {}).get("link_id") == L1,
          f"selection={rec_old2.get('selection')} link={(rec_old2.get('selected') or {}).get('link_id')}")

    # ------------------------------------------------------------------ 9
    section("步骤 9｜送达凭证与到达确认（delivered / lost）")

    def send(flow_id: str, frame_id: str) -> dict[str, Any]:
        _, body = api.call("POST", f"/api/flows/{flow_id}/send", {"frame_id": frame_id})
        return body

    def confirm(token: str, verbose: bool = True) -> dict[str, Any]:
        _, body = api.call("POST", f"/api/receipts/{token}/arrival", verbose=verbose)
        return body

    # 9.1 发帧成功响应必须附凭证
    frame_del = send("flow-receipt-ok", "frame-rcp-delivered")
    receipt_del = frame_del.get("receipt") or {}
    token_del = receipt_del.get("token", "")
    check("发帧成功响应附带 receipt 凭证",
          bool(token_del) and receipt_del.get("status") == "pending"
          and receipt_del.get("confirm_endpoint", "").endswith(f"/api/receipts/{token_del}/arrival"),
          token_del)
    check("凭证带有本轮轮次号且格式为 rcp-<epoch>-<seq>-<hex>",
          token_del.startswith(f"rcp-{receipt_del.get('epoch')}-"), token_del)

    # 9.2 无中断在途帧 -> delivered
    view_del = confirm(token_del)
    check("无中断在途帧确认到达 outcome=delivered",
          view_del.get("outcome") == "delivered" and view_del.get("reasons") == [],
          json.dumps(view_del, ensure_ascii=False))
    check("首次确认 repeat=false、confirm_count=1",
          view_del.get("repeat") is False and view_del.get("confirm_count") == 1, "")

    # 9.3 重复提交返回首次结果
    view_del2 = confirm(token_del, verbose=False)
    check("重复提交凭证返回首次结果且 repeat=true、confirm_count=2",
          view_del2.get("outcome") == "delivered" and view_del2.get("repeat") is True
          and view_del2.get("confirm_count") == 2
          and view_del2.get("confirmed_at") == view_del.get("confirmed_at"),
          f"{view_del2.get('outcome')}/{view_del2.get('confirm_count')}")

    # 9.4 发帧后成员短暂失效并恢复 -> 即使确认时已恢复仍 lost
    frame_flap = send("flow-receipt-flap", "frame-rcp-flap")
    token_flap = frame_flap["receipt"]["token"]
    flap_eth = frame_flap["selected"]["selected_ports"][A]
    flap_link = frame_flap["selected"]["link_id"]
    flap_batch = frame_flap["selected"]["batch"]  # 用该链路自身批次，避免制造额外批次不一致
    api.call("POST", "/api/reports/batch", {"reports": [
        report(A, flap_eth, 10, 40, B, flap_eth, flap_batch, False),
        report(A, flap_eth, 10, 41, B, flap_eth, flap_batch, True),
    ]})
    _, st_flap = api.call("GET", "/api/status", verbose=False)
    flap_link_now = find_link(st_flap, flap_link)
    check("确认时原成员已恢复活动", flap_link_now is not None and flap_link_now["active"] is True, "")
    view_flap = confirm(token_flap)
    check("批量上报中的短暂失效 -> outcome=lost（恢复也不改变判定）",
          view_flap.get("outcome") == "lost"
          and any("member_became_inactive" in x for x in view_flap.get("reasons", [])),
          json.dumps(view_flap.get("reasons"), ensure_ascii=False))

    # 9.5 发帧后接线批次变化（再改回原批次）-> lost
    frame_batch = send("flow-receipt-batch", "frame-rcp-batch")
    token_batch = frame_batch["receipt"]["token"]
    batch_eth = frame_batch["selected"]["selected_ports"][A]
    # 该链路两端当前批次（取 A 侧生效批次即可，同链批次一致）
    batch_now = next(p["batch"] for p in (api.call("GET", "/api/ports", verbose=False)[1]).get("ports", [])
                     if p["device"] == A and p["port"] == batch_eth)
    api.call("POST", "/api/reports", report(A, batch_eth, 10, 42, B, batch_eth, "BATCH-TEMP", True))
    api.call("POST", "/api/reports", report(A, batch_eth, 10, 43, B, batch_eth, batch_now, True))
    view_batch = confirm(token_batch)
    check("换过接线批次（即使改回）-> outcome=lost，原因含 wiring_batch_changed",
          view_batch.get("outcome") == "lost"
          and any("wiring_batch_changed" in x for x in view_batch.get("reasons", [])),
          json.dumps(view_batch.get("reasons"), ensure_ascii=False))

    # 9.6 跌破门槛：新帧被拒（无凭证），在途帧仍可 delivered
    frame_inf = send("flow-receipt-inflight", "frame-rcp-inflight")
    token_inf = frame_inf["receipt"]["token"]
    api.call("PUT", "/api/config", {"min_active_links": 5})  # 活动 4 < 5
    _, rej3 = api.call("POST", "/api/flows/flow-receipt-new/send",
                       {"frame_id": "frame-rcp-blocked"})
    check("跌破门槛后新发帧被拒且不附凭证",
          rej3.get("outcome") == "rejected" and rej3.get("receipt") is None,
          rej3.get("reason", ""))
    view_inf = confirm(token_inf)
    check("门槛跌破但原成员一直活动、批次未变 -> 在途帧仍 delivered",
          view_inf.get("outcome") == "delivered", json.dumps(view_inf, ensure_ascii=False))
    api.call("PUT", "/api/config", {"min_active_links": 2})

    # 9.7 未生效的旧（乱序）报告不影响在途帧
    frame_stale = send("flow-receipt-stale", "frame-rcp-stale")
    token_stale = frame_stale["receipt"]["token"]
    stale_eth = frame_stale["selected"]["selected_ports"][A]
    _, ack_stale = api.call("POST", "/api/reports",
                            report(A, stale_eth, 9, 0, B, stale_eth, "BATCH-OLD", False))
    check("在途期间到达的旧采样报告仍被忽略 applied=false",
          ack_stale.get("applied") is False, ack_stale.get("reason", ""))
    view_stale = confirm(token_stale)
    check("未生效旧报告不影响结果 -> delivered",
          view_stale.get("outcome") == "delivered", json.dumps(view_stale, ensure_ascii=False))

    # 9.8 凭证在发帧记录滚出列表后仍可用（MAX_FRAMES=200，连发 205 帧）
    token_keep = token_stale
    # 前面步骤改动过若干端口状态；先重建 4 条活动链路并把门槛降到 1，保证批量发帧成功
    api.call("PUT", "/api/config", {"min_active_links": 1})
    for eth, batch in (("Eth1", BA), ("Eth2", BA), ("Eth3", BB), ("Eth4", BB)):
        api.call("POST", "/api/reports/batch", {"reports": [
            report(A, eth, 10, 50, B, eth, batch, True),
            report(B, eth, 10, 50, A, eth, batch, True),
        ]})
    for i in range(205):
        send(f"flow-bulk-{i:03d}", f"frame-bulk-{i:04d}")
    _, frames_body = api.call("GET", "/api/frames?limit=500", verbose=False)
    frame_ids = {f.get("frame_id") for f in frames_body.get("frames", [])}
    check("发帧记录已滚出最近列表（上限 200）",
          "frame-rcp-stale" not in frame_ids and len(frame_ids) == 200,
          f"listed={len(frame_ids)}")
    view_keep = confirm(token_keep, verbose=False)
    check("滚出发帧列表后凭证仍可确认且结果不变",
          view_keep.get("outcome") == "delivered", json.dumps(view_keep, ensure_ascii=False))

    # 9.9 未知凭证 / 重置后旧凭证失效
    code_unknown, unknown_body = api.call(
        "POST", "/api/receipts/rcp-999-00000099-0123456789abcdef/arrival")
    check("从未签发的凭证 -> 404 RECEIPT_UNKNOWN",
          code_unknown == 404 and "RECEIPT_UNKNOWN" in json.dumps(unknown_body, ensure_ascii=False),
          json.dumps(unknown_body, ensure_ascii=False))
    old_token = token_keep
    api.call("POST", "/api/reset")
    code_expired, expired_body = api.call("POST", f"/api/receipts/{old_token}/arrival")
    check("重置演练后旧凭证一律失效 -> 410 RECEIPT_EXPIRED",
          code_expired == 410 and "RECEIPT_EXPIRED" in json.dumps(expired_body, ensure_ascii=False),
          json.dumps(expired_body, ensure_ascii=False))

    # ------------------------------------------------------------------ 总览
    section("步骤 10｜审计总览：流绑定表与最近事件")
    _, flows = api.call("GET", "/api/flows", verbose=True)
    print("\n流绑定摘要：")
    for flow in flows.get("flows", []):
        print(f"  - {flow['flow_id']:16s} pinned={flow['pinned_link_id']:42s} "
              f"use_count={flow['use_count']} events={len(flow['events'])}")

    _, events = api.call("GET", "/api/events?limit=12", verbose=False)
    print("\n最近 12 条事件（最新在前）：")
    for ev in events.get("events", []):
        print(f"  {ev['at']}  {ev['type']:24s} {json.dumps(ev['detail'], ensure_ascii=False)}")

    # ------------------------------------------------------------------ 汇总
    section("演示断言汇总")
    passed = sum(1 for _, ok, _ in CHECKS if ok)
    failed = len(CHECKS) - passed
    for name, ok, detail in CHECKS:
        if not ok:
            print(f"  FAILED: {name} {detail}")
    print(f"\n共 {len(CHECKS)} 项断言：通过 {passed}，失败 {failed}")
    if failed == 0:
        print("✅ 演示全部符合预期：乱序旧报告被忽略、门槛拒发、恢复转发、流粘性与失员换线、"
              "送达凭证 delivered/lost 判定、重复确认与重置失效均验证通过。")
        print("   可打开交互式文档查看：http://127.0.0.1:8000/docs")
        return 0
    print("❌ 存在不符合预期的断言，请检查服务日志与上述响应。")
    return 1


if __name__ == "__main__":
    sys.exit(main())
