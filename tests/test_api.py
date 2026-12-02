"""FastAPI 路由层集成测试（使用 TestClient，需要 httpx）。"""

import unittest

from fastapi.testclient import TestClient

from app.main import app


class ApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(app)

    def setUp(self):
        self.client.post("/api/reset")
        self.client.put("/api/config", json={"min_active_links": 2})

    def test_health_and_root(self):
        r = self.client.get("/healthz")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["status"], "ok")
        self.assertEqual(r.json()["min_active_links"], 2)
        r = self.client.get("/")
        self.assertEqual(r.status_code, 200)
        self.assertIn("POST /api/reports", r.json()["endpoints"]["report"])

    def test_report_string_peer_and_stale_ordering(self):
        payload = {
            "device": "SW-A", "port": "Eth1",
            "sampled_at": "2026-12-02T10:05:00+08:00",
            "peer_port": "SW-B:Eth1", "batch": "B1", "ready": True,
        }
        r = self.client.post("/api/reports", json=payload)
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(r.json()["applied"])
        self.assertEqual(r.json()["stored"]["peer_port"], {"device": "SW-B", "port": "Eth1"})

        old = dict(payload, sampled_at="2026-12-02T09:00:00+08:00",
                   batch="OLD", ready=False)
        r = self.client.post("/api/reports", json=old)
        self.assertEqual(r.status_code, 200)
        body = r.json()
        self.assertFalse(body["applied"])
        self.assertEqual(body["reason"], "older_sampled_at")
        self.assertEqual(body["stored"]["batch"], "B1")

    def test_invalid_report_returns_422(self):
        r = self.client.post("/api/reports", json={
            "device": "SW-A", "port": "Eth1",
            "sampled_at": "not-a-time", "peer_port": {"device": "SW-B", "port": "Eth1"},
            "batch": "B1", "ready": True,
        })
        self.assertEqual(r.status_code, 422)

    def test_peer_string_without_colon_returns_422(self):
        r = self.client.post("/api/reports", json={
            "device": "SW-A", "port": "Eth1",
            "sampled_at": "2026-12-02T10:05:00Z",
            "peer_port": "Eth1", "batch": "B1", "ready": True,
        })
        self.assertEqual(r.status_code, 422)

    def test_full_arc_reject_recover_sticky_reassign(self):
        # 一条完整活动链路
        self.client.post("/api/reports", json={
            "device": "SW-A", "port": "Eth1", "sampled_at": "2026-12-02T10:05:00+08:00",
            "peer_port": {"device": "SW-B", "port": "Eth1"}, "batch": "B1", "ready": True})
        self.client.post("/api/reports", json={
            "device": "SW-B", "port": "Eth1", "sampled_at": "2026-12-02T10:05:00+08:00",
            "peer_port": {"device": "SW-A", "port": "Eth1"}, "batch": "B1", "ready": True})

        status = self.client.get("/api/status").json()
        self.assertEqual(status["active_count"], 1)
        self.assertFalse(status["forwarding_ready"])

        # 门槛不足 -> 拒发
        r = self.client.post("/api/flows/flow-x/send", json={"frame_id": "f1"})
        self.assertEqual(r.status_code, 200)
        body = r.json()
        self.assertEqual(body["outcome"], "rejected")
        self.assertEqual(body["reason"], "INSUFFICIENT_ACTIVE_LINKS")

        # 补齐第二、三条链路 -> 放行（活动数 3 >= 门槛 2）
        for eth in ("Eth2", "Eth3"):
            for dev, peer_dev in (("SW-A", "SW-B"), ("SW-B", "SW-A")):
                self.client.post("/api/reports", json={
                    "device": dev, "port": eth, "sampled_at": "2026-12-02T10:08:00+08:00",
                    "peer_port": {"device": peer_dev, "port": eth}, "batch": "B1", "ready": True})
        r = self.client.post("/api/flows/flow-demo-001/send", json={})
        body = r.json()
        self.assertEqual(body["outcome"], "forwarded", body)
        self.assertEqual(body["selection"], "new")
        first_link = body["selected"]["link_id"]
        first_ports = body["selected"]["selected_ports"]
        self.assertEqual(set(first_ports), {"SW-A", "SW-B"})
        # 返回的两端端口必须与链路端点一致
        endpoints = {(e["device"], e["port"]) for e in body["selected"]["endpoints"]}
        self.assertEqual(endpoints, {(d, p) for d, p in first_ports.items()})

        # 粘性
        r2 = self.client.post("/api/flows/flow-demo-001/send", json={})
        self.assertEqual(r2.json()["selection"], "sticky")
        self.assertEqual(r2.json()["selected"]["link_id"], first_link)

        # 让该流绑定的成员失效：按选中链路的 A 端端口上报未就绪
        a_dev, a_port = next((d, p) for d, p in first_ports.items() if d == "SW-A")
        self.client.post("/api/reports", json={
            "device": a_dev, "port": a_port, "sampled_at": "2026-12-02T10:20:00+08:00",
            "peer_port": {"device": "SW-B", "port": first_ports["SW-B"]},
            "batch": "B1", "ready": False})
        status_after = self.client.get("/api/status").json()
        self.assertGreaterEqual(status_after["active_count"], 2)  # 其余成员仍满足门槛
        r3 = self.client.post("/api/flows/flow-demo-001/send", json={})
        b3 = r3.json()
        self.assertEqual(b3["outcome"], "forwarded", b3)
        self.assertEqual(b3["selection"], "reassigned")
        self.assertEqual(b3["old_link_id"], first_link)
        self.assertNotEqual(b3["selected"]["link_id"], first_link)
        self.assertTrue(b3["selected"]["link_id"] in {
            l["link_id"] for l in status_after["links"] if l["active"]})

        # 流详情 404 与正常查询
        self.assertEqual(self.client.get("/api/flows/nope").status_code, 404)
        flow = self.client.get("/api/flows/flow-demo-001").json()
        self.assertEqual(flow["pinned_link_id"], b3["selected"]["link_id"])

        # 事件与帧审计接口
        events = self.client.get("/api/events?limit=5").json()
        self.assertGreaterEqual(events["count"], 1)
        frames = self.client.get("/api/frames").json()
        self.assertGreaterEqual(frames["count"], 3)

    def test_batch_endpoint_and_config(self):
        r = self.client.post("/api/reports/batch", json={"reports": [
            {"device": "SW-A", "port": "Eth1", "sampled_at": "2026-12-02T10:05:00Z",
             "peer_port": "SW-B:Eth1", "batch": "B1", "ready": True},
            {"device": "SW-B", "port": "Eth1", "sampled_at": "2026-12-02T10:05:00Z",
             "peer_port": "SW-A:Eth1", "batch": "B1", "ready": True},
        ]})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["count"], 2)
        self.assertEqual(r.json()["applied"], 2)

        r = self.client.put("/api/config", json={"min_active_links": 99})
        self.assertEqual(r.status_code, 422)
        r = self.client.put("/api/config", json={"min_active_links": 1})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["min_active_links"], 1)

    def test_invalid_flow_id_rejected(self):
        # 路径段存在但不满足 flow_id 字符规则 -> 422 校验错误
        r = self.client.post("/api/flows/bad!flow/send", json={})
        self.assertEqual(r.status_code, 422)
        # 不存在的流详情 -> 404
        self.assertEqual(self.client.get("/api/flows/does-not-exist").status_code, 404)


if __name__ == "__main__":
    unittest.main(verbosity=2)
