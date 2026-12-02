"""送达凭证与到达确认规则单元测试（仅标准库，可直接 python3 -m unittest 运行）。

覆盖需求：
- 发帧成功响应附凭证，拒发不附凭证；
- 从发出到首次确认：原成员失效过一次（即使恢复）/换过接线批次 -> lost；
- 批量上报中的短暂失效算中断；未生效的旧报告不影响结果；
- 跌破门槛只拦新发帧，在途帧仍可 delivered；
- 凭证本轮有效、发帧记录滚出列表后仍可用、重复提交返回首次结果；
- reset 后旧凭证失效，未知凭证按未签发处理。
"""

import unittest
from datetime import datetime, timezone, timedelta

from app.lag import (
    LagService,
    ReportInput,
    OUTCOME_DELIVERED,
    OUTCOME_LOST,
    REASON_RECEIPT_UNKNOWN,
    REASON_RECEIPT_EXPIRED,
    REASON_LINK_WAS_INACTIVE,
    REASON_BATCH_CHANGED,
)

TZ = timezone(timedelta(hours=8))


def at(hour: int, minute: int) -> datetime:
    return datetime(2026, 12, 2, hour, minute, 0, tzinfo=TZ)


def rep(device: str, port: str, hour: int, minute: int, peer_device: str,
        peer_port: str, batch: str = "B1", ready: bool = True) -> ReportInput:
    return ReportInput(
        device=device, port=port, sampled_at=at(hour, minute),
        peer_device=peer_device, peer_port=peer_port, batch=batch, ready=ready,
    )


def build_service(links: int = 2, min_active_links: int = 2) -> LagService:
    """构造含 links 条活动成员（Eth1..EthN，批次 B1）的服务。"""
    svc = LagService(min_active_links=min_active_links)
    for i in range(1, links + 1):
        eth = f"Eth{i}"
        svc.ingest(rep("SW-A", eth, 10, i, "SW-B", eth))
        svc.ingest(rep("SW-B", eth, 10, i + 10, "SW-A", eth))
    return svc


def eth_of(link_id: str) -> str:
    return link_id.split(":")[1].split(" ")[0]


class ReceiptIssuanceTests(unittest.TestCase):
    def setUp(self):
        self.svc = build_service(links=2)

    def test_forwarded_frame_carries_receipt(self):
        rec = self.svc.send_frame("flow-1", "frame-1")
        self.assertEqual(rec["outcome"], "forwarded")
        receipt = rec["receipt"]
        self.assertIsNotNone(receipt)
        self.assertTrue(receipt["token"].startswith(f"rcp-{receipt['epoch']}-"))
        self.assertEqual(receipt["status"], "pending")
        self.assertEqual(receipt["link_id"], rec["selected"]["link_id"])
        self.assertIn(receipt["token"], receipt["confirm_endpoint"])

    def test_rejected_frame_has_no_receipt(self):
        self.svc.set_threshold(3)  # 活动 2 < 3
        rec = self.svc.send_frame("flow-1", "frame-rej")
        self.assertEqual(rec["outcome"], "rejected")
        self.assertIsNone(rec["receipt"])

    def test_clean_inflight_frame_delivered(self):
        rec = self.svc.send_frame("flow-1", "frame-ok")
        view = self.svc.confirm_arrival(rec["receipt"]["token"])
        self.assertEqual(view["outcome"], OUTCOME_DELIVERED)
        self.assertEqual(view["reasons"], [])
        self.assertFalse(view["repeat"])
        self.assertEqual(view["status"], OUTCOME_DELIVERED)
        self.assertIsNotNone(view["confirmed_at"])


class ArrivalLossRuleTests(unittest.TestCase):
    def setUp(self):
        self.svc = build_service(links=2)

    def _send_on_link(self, flow_id="flow-x", frame_id="f1"):
        rec = self.svc.send_frame(flow_id, frame_id)
        link = rec["selected"]["link_id"]
        return rec, link, eth_of(link)

    def test_member_flap_then_recovered_still_lost(self):
        rec, link, eth = self._send_on_link()
        # 失效后立刻用更新采样恢复
        self.svc.ingest(rep("SW-A", eth, 10, 20, "SW-B", eth, ready=False))
        self.svc.ingest(rep("SW-A", eth, 10, 30, "SW-B", eth, ready=True))
        # 确认时链路已恢复活动
        self.assertTrue(any(l.active and l.link_id == link for l in self.svc.compute_links()))
        view = self.svc.confirm_arrival(rec["receipt"]["token"])
        self.assertEqual(view["outcome"], OUTCOME_LOST)
        self.assertTrue(any(r.startswith(REASON_LINK_WAS_INACTIVE) for r in view["reasons"]))

    def test_brief_flap_inside_batch_report_counts(self):
        rec, link, eth = self._send_on_link()
        # 模拟批量上报：同一批里先置 false 再置 true，逐条裁决、短暂失效也落历史
        for report in (
            rep("SW-A", eth, 11, 0, "SW-B", eth, ready=False),
            rep("SW-A", eth, 11, 5, "SW-B", eth, ready=True),
        ):
            self.svc.ingest(report)
        view = self.svc.confirm_arrival(rec["receipt"]["token"])
        self.assertEqual(view["outcome"], OUTCOME_LOST)
        self.assertTrue(any(REASON_LINK_WAS_INACTIVE in r for r in view["reasons"]))

    def test_batch_change_means_lost_even_if_changed_back(self):
        rec, link, eth = self._send_on_link()
        self.svc.ingest(rep("SW-A", eth, 10, 40, "SW-B", eth, batch="B2", ready=True))
        self.svc.ingest(rep("SW-A", eth, 10, 45, "SW-B", eth, batch="B1", ready=True))
        view = self.svc.confirm_arrival(rec["receipt"]["token"])
        self.assertEqual(view["outcome"], OUTCOME_LOST)
        self.assertTrue(any(REASON_BATCH_CHANGED in r for r in view["reasons"]))

    def test_peer_side_down_also_lost(self):
        rec, link, eth = self._send_on_link()
        self.svc.ingest(rep("SW-B", eth, 10, 20, "SW-A", eth, ready=False))
        view = self.svc.confirm_arrival(rec["receipt"]["token"])
        self.assertEqual(view["outcome"], OUTCOME_LOST)

    def test_stale_report_does_not_affect_result(self):
        rec, link, eth = self._send_on_link()
        # 更早采样（09:xx）的旧报告，且声称未就绪/旧批次 -> 必须被忽略
        ack = self.svc.ingest(rep("SW-A", eth, 9, 0, "SW-B", eth, batch="B-OLD", ready=False))
        self.assertFalse(ack["applied"])
        view = self.svc.confirm_arrival(rec["receipt"]["token"])
        self.assertEqual(view["outcome"], OUTCOME_DELIVERED)

    def test_interruption_before_send_not_counted_against_later_frame(self):
        # 先制造一次“发帧前”的失效并恢复
        rec0 = self.svc.send_frame("flow-pre", "f0")
        link0 = rec0["selected"]["link_id"]
        eth0 = eth_of(link0)
        self.svc.ingest(rep("SW-A", eth0, 10, 20, "SW-B", eth0, ready=False))
        self.svc.ingest(rep("SW-A", eth0, 10, 30, "SW-B", eth0, ready=True))
        self.assertEqual(self.svc.confirm_arrival(rec0["receipt"]["token"])["outcome"], OUTCOME_LOST)
        # 失效恢复之后再发的新帧：发帧之后无新中断 -> delivered
        rec1 = self.svc.send_frame("flow-post", "f1")
        self.assertEqual(self.svc.confirm_arrival(rec1["receipt"]["token"])["outcome"], OUTCOME_DELIVERED)

    def test_other_member_interruption_does_not_affect_frame(self):
        # 两条成员；帧走其中一条，只破坏另一条 -> 本帧仍送达
        rec = self.svc.send_frame("flow-x", "f1")
        used = rec["selected"]["link_id"]
        other = next(lk.link_id for lk in self.svc.compute_links() if lk.link_id != used)
        other_eth = eth_of(other)
        self.svc.ingest(rep("SW-A", other_eth, 10, 20, "SW-B", other_eth, ready=False))
        self.assertEqual(self.svc.confirm_arrival(rec["receipt"]["token"])["outcome"], OUTCOME_DELIVERED)


class ThresholdAndInflightTests(unittest.TestCase):
    def test_below_threshold_blocks_new_sends_but_inflight_delivers(self):
        svc = build_service(links=2, min_active_links=2)
        rec = svc.send_frame("flow-inflight", "f1")
        token = rec["receipt"]["token"]
        svc.set_threshold(3)  # 活动 2 < 门槛 3，但两条链路本身都还活动
        blocked = svc.send_frame("flow-new", "f2")
        self.assertEqual(blocked["outcome"], "rejected")
        self.assertIsNone(blocked["receipt"])
        view = svc.confirm_arrival(token)
        self.assertEqual(view["outcome"], OUTCOME_DELIVERED)

    def test_member_loss_under_threshold_is_still_lost(self):
        # 门槛跌破本身不判丢，但在途期间原成员真的失效仍判丢
        svc = build_service(links=2, min_active_links=2)
        rec = svc.send_frame("flow-inflight", "f1")
        link = rec["selected"]["link_id"]
        eth = eth_of(link)
        svc.set_threshold(3)
        svc.ingest(rep("SW-A", eth, 10, 20, "SW-B", eth, ready=False))
        self.assertEqual(svc.confirm_arrival(rec["receipt"]["token"])["outcome"], OUTCOME_LOST)


class ReceiptLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.svc = build_service(links=2)

    def test_repeat_confirm_returns_first_result(self):
        rec = self.svc.send_frame("flow-1", "f1")
        token = rec["receipt"]["token"]
        first = self.svc.confirm_arrival(token)
        # 首次确认后再制造中断，不应改变已判定结果
        eth = eth_of(rec["selected"]["link_id"])
        self.svc.ingest(rep("SW-A", eth, 10, 20, "SW-B", eth, ready=False))
        second = self.svc.confirm_arrival(token)
        self.assertEqual(second["outcome"], first["outcome"])
        self.assertTrue(second["repeat"])
        self.assertEqual(second["confirm_count"], 2)
        self.assertEqual(second["confirmed_at"], first["confirmed_at"])

    def test_receipt_survives_frame_list_rotation(self):
        svc = LagService(min_active_links=1)
        eth = "Eth1"
        svc.ingest(rep("SW-A", eth, 10, 1, "SW-B", eth))
        svc.ingest(rep("SW-B", eth, 10, 11, "SW-A", eth))
        rec = svc.send_frame("flow-keep", "f-keep")
        token = rec["receipt"]["token"]
        # 发帧审计列表上限 200；发 205 帧后原记录滚出，但凭证库独立保留
        for i in range(205):
            svc.send_frame(f"flow-bulk-{i}", f"fb{i}")
        frame_ids = {fr["frame_id"] for fr in svc.list_frames(limit=500)}
        self.assertNotIn("f-keep", frame_ids)
        view = svc.confirm_arrival(token)
        self.assertEqual(view["outcome"], OUTCOME_DELIVERED)
        self.assertEqual(view["frame_id"], "f-keep")

    def test_unknown_token_raises_lookup_error(self):
        with self.assertRaises(LookupError) as ctx:
            self.svc.confirm_arrival("rcp-1-00000099-0123456789abcdef")
        self.assertIn(REASON_RECEIPT_UNKNOWN, str(ctx.exception))

    def test_reset_invalidates_old_receipts(self):
        rec = self.svc.send_frame("flow-1", "f1")
        token = rec["receipt"]["token"]
        old_epoch = rec["receipt"]["epoch"]
        status = self.svc.reset()
        self.assertEqual(status["epoch"], old_epoch + 1)
        with self.assertRaises(LookupError) as ctx:
            self.svc.confirm_arrival(token)
        self.assertIn(REASON_RECEIPT_EXPIRED, str(ctx.exception))
        # 重置后凭证库为空，列表接口也看不到旧凭证
        self.assertEqual(self.svc.list_receipts(), [])

    def test_empty_token_rejected(self):
        with self.assertRaises(ValueError):
            self.svc.confirm_arrival("  ")

    def test_get_and_list_receipt_views(self):
        rec = self.svc.send_frame("flow-1", "f1")
        token = rec["receipt"]["token"]
        listing = self.svc.list_receipts()
        self.assertEqual(len(listing), 1)
        self.assertEqual(listing[0]["token"], token)
        detail = self.svc.get_receipt(token)
        self.assertEqual(detail["status"], "pending")
        self.assertIsNone(self.svc.get_receipt("rcp-1-00000099-0123456789abcdef"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
