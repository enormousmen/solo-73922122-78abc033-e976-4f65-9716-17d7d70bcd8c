"""LagService 核心规则单元测试（仅标准库，可直接 python3 -m unittest 运行）。"""

import unittest
from datetime import datetime, timezone, timedelta

from app.lag import (
    LagService,
    ReportInput,
    REASON_INSUFFICIENT,
    REASON_STALE_SAMPLE,
)

TZ = timezone(timedelta(hours=8))
BASE = datetime(2026, 12, 2, 10, 0, 0, tzinfo=TZ)


def at(minute: int, hour: int = 10) -> datetime:
    return datetime(2026, 12, 2, hour, minute, 0, tzinfo=TZ)


def rep(device: str, port: str, minute: int, peer_device: str, peer_port: str,
        batch: str = "B1", ready: bool = True, hour: int = 10) -> ReportInput:
    return ReportInput(
        device=device, port=port, sampled_at=at(minute, hour),
        peer_device=peer_device, peer_port=peer_port,
        batch=batch, ready=ready,
    )


def pair(service: LagService, index: int = 1, batch: str = "B1",
         a_ready: bool = True, b_ready: bool = True,
         minute_a: int | None = None, minute_b: int | None = None) -> None:
    """上报一对互指端口 Eth{index}（SW-A <-> SW-B）。"""
    ma = index if minute_a is None else minute_a
    mb = index + 10 if minute_b is None else minute_b
    service.ingest(rep("SW-A", f"Eth{index}", ma, "SW-B", f"Eth{index}", batch, a_ready))
    service.ingest(rep("SW-B", f"Eth{index}", mb, "SW-A", f"Eth{index}", batch, b_ready))


class ReportRecencyTests(unittest.TestCase):
    def setUp(self):
        self.svc = LagService(min_active_links=2)

    def test_newer_sample_arriving_first_wins(self):
        ack1 = self.svc.ingest(rep("SW-A", "Eth1", 5, "SW-B", "Eth1", "NEW", True))
        self.assertTrue(ack1["applied"])
        # 旧采样报告晚到（乱序）
        ack2 = self.svc.ingest(rep("SW-A", "Eth1", 0, "SW-B", "Eth1", "OLD", False, hour=9))
        self.assertFalse(ack2["applied"])
        self.assertEqual(ack2["reason"], REASON_STALE_SAMPLE)
        stored = ack2["stored"]
        self.assertEqual(stored["batch"], "NEW")
        self.assertTrue(stored["ready"])
        self.assertEqual(stored["sampled_at"], "2026-12-02T02:05:00Z")

    def test_equal_timestamp_later_arrival_wins(self):
        self.svc.ingest(rep("SW-A", "Eth1", 5, "SW-B", "Eth1", "FIRST", True))
        ack = self.svc.ingest(rep("SW-A", "Eth1", 5, "SW-B", "Eth1", "SECOND", False))
        self.assertTrue(ack["applied"])
        self.assertEqual(ack["stored"]["batch"], "SECOND")
        self.assertFalse(ack["stored"]["ready"])

    def test_newer_report_overrides_previous(self):
        self.svc.ingest(rep("SW-A", "Eth1", 5, "SW-B", "Eth1", "B1", True))
        ack = self.svc.ingest(rep("SW-A", "Eth1", 20, "SW-B", "Eth1", "B2", False))
        self.assertTrue(ack["applied"])
        self.assertTrue(ack["message"].startswith("端口"))
        self.assertIsNotNone(ack["previous"])
        self.assertEqual(ack["previous"]["batch"], "B1")
        self.assertEqual(self.svc.list_ports()[0]["batch"], "B2")


class LinkPredicateTests(unittest.TestCase):
    def setUp(self):
        self.svc = LagService(min_active_links=2)

    def test_active_requires_mutual_same_batch_and_ready(self):
        pair(self.svc, 1, batch="B1")  # 完整活动
        status = self.svc.status()
        self.assertEqual(status["active_count"], 1)
        link = status["links"][0]
        self.assertEqual(link["link_id"], "SW-A:Eth1 <-> SW-B:Eth1")
        self.assertTrue(link["active"])
        self.assertTrue(link["mutual"] and link["batch_match"] and link["ready"])
        self.assertEqual(link["reasons"], [])

    def test_batch_mismatch_inactive(self):
        self.svc.ingest(rep("SW-A", "Eth1", 1, "SW-B", "Eth1", "B1", True))
        self.svc.ingest(rep("SW-B", "Eth1", 2, "SW-A", "Eth1", "B2", True))
        link = self.svc.compute_links()[0]
        self.assertFalse(link.active)
        self.assertTrue(link.mutual)
        self.assertFalse(link.batch_match)
        self.assertTrue(any("batch_mismatch" in r for r in link.reasons))

    def test_not_ready_inactive(self):
        pair(self.svc, 1, a_ready=True, b_ready=False)
        link = self.svc.compute_links()[0]
        self.assertFalse(link.active)
        self.assertTrue(link.mutual and link.batch_match)
        self.assertFalse(link.ready)
        self.assertTrue(any("port_not_ready" in r for r in link.reasons))

    def test_one_sided_report(self):
        self.svc.ingest(rep("SW-A", "Eth1", 1, "SW-B", "Eth1", "B1", True))
        link = self.svc.compute_links()[0]
        self.assertFalse(link.active)
        self.assertFalse(link.mutual)
        self.assertTrue(any("peer_report_missing" in r for r in link.reasons))
        self.assertTrue(any("not_mutual" in r for r in link.reasons))

    def test_mis_pointing_peer_is_not_mutual(self):
        # A:Eth1 -> B:Eth1；但 B:Eth1 -> A:Eth2
        self.svc.ingest(rep("SW-A", "Eth1", 1, "SW-B", "Eth1", "B1", True))
        self.svc.ingest(rep("SW-B", "Eth1", 2, "SW-A", "Eth2", "B1", True))
        ids = {lk.link_id: lk for lk in self.svc.compute_links()}
        self.assertIn("SW-A:Eth1 <-> SW-B:Eth1", ids)
        self.assertFalse(ids["SW-A:Eth1 <-> SW-B:Eth1"].mutual)
        # B:Eth1 与 A:Eth2 的互相/单向候选也应出现
        self.assertIn("SW-A:Eth2 <-> SW-B:Eth1", ids)

    def test_canonical_link_id_groups_both_directions(self):
        pair(self.svc, 3)
        ids = [lk.link_id for lk in self.svc.compute_links()]
        self.assertEqual(ids, ["SW-A:Eth3 <-> SW-B:Eth3"])


class GateAndFlowTests(unittest.TestCase):
    def setUp(self):
        self.svc = LagService(min_active_links=2)

    def test_gate_rejects_below_threshold_then_allows(self):
        pair(self.svc, 1)  # 只有 1 条活动
        rej = self.svc.send_frame("flow-1")
        self.assertEqual(rej["outcome"], "rejected")
        self.assertEqual(rej["reason"], REASON_INSUFFICIENT)
        self.assertEqual(rej["active_link_count"], 1)
        self.assertEqual(rej["min_active_links"], 2)
        self.assertIsNone(rej["selected"])
        # 门槛变化立即生效
        self.svc.set_threshold(1)
        ok = self.svc.send_frame("flow-1")
        self.assertEqual(ok["outcome"], "forwarded")
        self.assertEqual(ok["selection"], "new")
        self.assertIn("SW-A", ok["selected"]["selected_ports"])

    def test_threshold_config_validation(self):
        with self.assertRaises(ValueError):
            self.svc.set_threshold(-1)
        with self.assertRaises(ValueError):
            self.svc.set_threshold(65)
        with self.assertRaises(ValueError):
            self.svc.set_threshold("2")  # type: ignore[arg-type]

    def test_hash_selection_deterministic(self):
        pair(self.svc, 1)
        pair(self.svc, 2)
        active = [lk for lk in self.svc.compute_links() if lk.active]
        first = LagService.select_link_for_flow("flow-x", active).link_id
        second = LagService.select_link_for_flow("flow-x", active).link_id
        self.assertEqual(first, second)
        # 不同流标识通常落到不同成员（哈希分布；这里只校验确定性与合法性）
        chosen = {LagService.select_link_for_flow(f"f{i}", active).link_id for i in range(8)}
        self.assertTrue(chosen.issubset({lk.link_id for lk in active}))
        self.assertGreaterEqual(len(chosen), 2)

    def test_sticky_pin_while_member_active(self):
        pair(self.svc, 1)
        pair(self.svc, 2)
        r1 = self.svc.send_frame("flow-sticky")
        link = r1["selected"]["link_id"]
        self.assertEqual(r1["selection"], "new")
        r2 = self.svc.send_frame("flow-sticky")
        self.assertEqual(r2["selection"], "sticky")
        self.assertEqual(r2["selected"]["link_id"], link)
        flow = self.svc.get_flow("flow-sticky")
        self.assertEqual(flow["use_count"], 2)
        self.assertEqual(flow["pinned_link_id"], link)

    def test_reassign_only_after_member_lost(self):
        # flow-demo-001 在 4 条链路时哈希到 Eth1（见 demo 脚本同一哈希规则）
        for i in range(1, 5):
            pair(self.svc, i)
        r1 = self.svc.send_frame("flow-demo-001")
        self.assertEqual(r1["selected"]["link_id"], "SW-A:Eth1 <-> SW-B:Eth1")
        # 原成员仍活动 -> 粘性
        r2 = self.svc.send_frame("flow-demo-001")
        self.assertEqual(r2["selection"], "sticky")
        # Eth1 的 A 侧以更新采样报告声明未就绪 -> 成员失效
        self.svc.ingest(rep("SW-A", "Eth1", 20, "SW-B", "Eth1", "B1", False))
        self.assertEqual(self.svc.status()["active_count"], 3)
        r3 = self.svc.send_frame("flow-demo-001")
        self.assertEqual(r3["outcome"], "forwarded")
        self.assertEqual(r3["selection"], "reassigned")
        self.assertEqual(r3["old_link_id"], "SW-A:Eth1 <-> SW-B:Eth1")
        self.assertEqual(r3["selected"]["link_id"], "SW-A:Eth4 <-> SW-B:Eth4")
        # 新成员继续粘性
        r4 = self.svc.send_frame("flow-demo-001")
        self.assertEqual(r4["selection"], "sticky")
        self.assertEqual(r4["selected"]["link_id"], "SW-A:Eth4 <-> SW-B:Eth4")
        history = self.svc.get_flow("flow-demo-001")["events"]
        self.assertTrue(any(e["type"] == "pin_reassigned" for e in history))

    def test_gate_takes_precedence_over_existing_pin(self):
        pair(self.svc, 1)
        self.svc.set_threshold(1)
        self.svc.send_frame("flow-pinned")  # 绑定 Eth1
        # Eth1 失效且门槛恢复为 2 -> 活动 0 条，拒发（即使有旧 pin）
        self.svc.set_threshold(2)
        self.svc.ingest(rep("SW-A", "Eth1", 20, "SW-B", "Eth1", "B1", False))
        r = self.svc.send_frame("flow-pinned")
        self.assertEqual(r["outcome"], "rejected")
        self.assertEqual(r["reason"], REASON_INSUFFICIENT)
        # 拒发不改变绑定
        self.assertEqual(self.svc.get_flow("flow-pinned")["pinned_link_id"],
                         "SW-A:Eth1 <-> SW-B:Eth1")

    def test_threshold_zero_without_any_active_link_rejects_structured(self):
        svc = LagService(min_active_links=0)
        r = svc.send_frame("flow-empty")
        self.assertEqual(r["outcome"], "rejected")
        self.assertEqual(r["reason"], "NO_ACTIVE_LINKS")
        self.assertIsNone(r["selected"])
        # 上报一条完整链路后即可转发
        pair(svc, 1)
        ok = svc.send_frame("flow-empty")
        self.assertEqual(ok["outcome"], "forwarded")

    def test_reset_clears_state_and_restores_default_threshold(self):
        self.svc.set_threshold(3)
        pair(self.svc, 1)
        self.svc.send_frame("flow-1")
        status = self.svc.reset()
        self.assertEqual(status["active_count"], 0)
        self.assertEqual(self.svc.list_ports(), [])
        self.assertEqual(self.svc.list_flows(), [])
        self.assertEqual(self.svc.get_config()["min_active_links"], 2)


class AuditLogTests(unittest.TestCase):
    def test_events_and_frames_recorded(self):
        svc = LagService(min_active_links=2)
        svc.ingest(rep("SW-A", "Eth1", 5, "SW-B", "Eth1"))
        svc.ingest(rep("SW-A", "Eth1", 0, "SW-B", "Eth1", hour=9))
        svc.send_frame("f")
        types = {e["type"] for e in svc.list_events(limit=50)}
        self.assertIn("report_accepted", types)
        self.assertIn("report_stale_ignored", types)
        frames = svc.list_frames()
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0]["outcome"], "rejected")  # 0 活动 < 2


if __name__ == "__main__":
    unittest.main(verbosity=2)
