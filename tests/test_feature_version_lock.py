"""五场景验收测试：

1. 升每秒旧表（L/s, v1）与立方米每小时新表（m3/h, v2/v3）混用时，配水查询接口仍签发方案；
2. 单闸旧表补录只让引用该闸特征锁的凭据失效，不再连坐全灌区凭据；
3. 迟到的 v1 旧表补录后，现役流量特征/schema 版本单调不回退；
4. 同一笔流量用两种单位上报（含 meter 舍入）时，推荐顺序保持一致；
5. 目标闸口遥测版本升级后，核验拦截仍绑定旧特征摘要的凭据（HTTP 409 / 反馈拒绝）。
"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, Tuple

from hydrogate.db_store import IrrigationLedger
from hydrogate.seed_loader import load_hyd_baseline_seed
from hydrogate.pipeline import SluicePlanPipeline
from hydrogate.http_app import create_hyd_http_server
from hydrogate.flow_feature_bridge.unit_adapter import hyd_convert_to_canonical_unit
from hydrogate.dispatch_voucher.service import SluiceGateStaleReceiptError


class TestMixedUnitPlanIssuance(unittest.TestCase):
    """场景 1：新旧单位混用下查询链路照常出方案、签回执。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = IrrigationLedger(Path(self._tmp.name) / "mixed.sqlite3")
        load_hyd_baseline_seed(self.store.connection)
        self.pipe = SluicePlanPipeline(self.store)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_seed_mixed_units_query_issues_plan_and_feature_locks(self) -> None:
        res = self.pipe.execute_hyd_query(
            query_text="东干夜灌闸 错峰",
            at="2026-12-02T10:00:00Z",
            zone="东干渠",
        )
        self.assertEqual(res["outcome_code"], "HYD_OK")
        plan_ids = [p["sluice_id"] for p in res["sluice_plans"]]
        self.assertIn("HYD-901", plan_ids)  # 新表 m3/h v2
        self.assertIn("HYD-902", plan_ids)  # 旧表 L/s v1
        # 125 L/s 必须精确换算为 450 m3/h
        self.assertAlmostEqual(
            res["telemetry"]["signals"]["HYD-902"]["canonical_value"], 450.0, places=5
        )
        receipt = res["receipt"]
        self.assertTrue(bool(receipt["receipt_id"]))
        locks = receipt["feature_locks"]
        self.assertIn("HYD-901", locks)
        self.assertIn("HYD-902", locks)
        self.assertTrue(all(lock["feature_digest"] for lock in locks.values()))
        # 每个推荐条目都携带可核验的特征锁
        self.assertTrue(all("feature_lock" in p for p in res["sluice_plans"]))
        # 签发后立即核验必须有效
        chk = self.pipe.verify_hyd_receipt(receipt["receipt_id"])
        self.assertTrue(chk["valid"], chk)

    def test_legacy_chinese_unit_alias_accepted(self) -> None:
        val, unit = hyd_convert_to_canonical_unit(100.0, "升每秒")
        self.assertEqual(unit, "m3/h")
        self.assertAlmostEqual(val, 360.0, places=5)
        val2, _ = hyd_convert_to_canonical_unit(360.0, "立方米每小时")
        self.assertAlmostEqual(val2, 360.0, places=5)


class TestBackfillScopedVoucherInvalidation(unittest.TestCase):
    """场景 2：补录的凭据失效范围按闸口特征锁收敛。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = IrrigationLedger(Path(self._tmp.name) / "scope.sqlite3")
        load_hyd_baseline_seed(self.store.connection)
        self.pipe = SluicePlanPipeline(self.store)
        self.east = self.pipe.execute_hyd_query(
            query_text="东干夜灌闸 错峰", at="2026-12-02T10:00:00Z", zone="东干渠"
        )
        self.west = self.pipe.execute_hyd_query(
            query_text="西支渠高台扬水轮灌闸 补水", at="2026-12-02T10:00:00Z", zone="西支渠"
        )
        self.east_rid = self.east["receipt"]["receipt_id"]
        self.west_rid = self.west["receipt"]["receipt_id"]
        self.assertEqual([p["sluice_id"] for p in self.west["sluice_plans"]], ["HYD-905"])

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_one_gate_backfill_only_blocks_receipts_locking_that_gate(self) -> None:
        # 旧表 HYD-902 迟到补录（L/s, v1），全局 telemetry 世代照样 +1
        ing = self.pipe.ingest_hyd_telemetry(
            {
                "sluice_id": "HYD-902",
                "value": 128.0,
                "unit": "L/s",
                "schema_ver": "v1",
                "sampled_at": "2026-11-28T07:00:00Z",
                "ingested_at": "2026-12-03T08:00:00Z",
            },
            "2026-12-03T08:00:00Z",
        )
        self.assertEqual(ing["telemetry_generation"], 2)
        self.assertEqual(ing["gate_feature_version"], 2)

        # 西支渠凭据不引用 HYD-902：尽管全局 telemetry 世代已漂移，仍然有效、可反馈
        west_chk = self.pipe.verify_hyd_receipt(self.west_rid)
        self.assertTrue(west_chk["valid"], west_chk)
        self.assertNotEqual(
            west_chk["bound_editions"]["telemetry"], west_chk["live_editions"]["telemetry"]
        )  # 全局世代确实变了，但不再连坐
        fb = self.pipe.submit_hyd_feedback(self.west_rid, "west-still-valid", "2026-12-03T08:05:00Z")
        self.assertTrue(fb["accepted"])

        # 东干凭据引用 HYD-902：被闸口特征锁拦截
        east_chk = self.pipe.verify_hyd_receipt(self.east_rid)
        self.assertFalse(east_chk["valid"])
        self.assertEqual(east_chk["reason_code"], "HYD_FEATURE_DIGEST_MISMATCH")
        self.assertEqual(east_chk["feature_mismatches"], ["HYD-902"])
        self.assertIn("feature:HYD-902", east_chk["mismatched_slots"])
        self.assertNotIn("telemetry", east_chk["mismatched_slots"])
        with self.assertRaises(SluiceGateStaleReceiptError):
            self.pipe.submit_hyd_feedback(self.east_rid, "blocked", "2026-12-03T08:06:00Z")

        # 补录后重新查询签发的新凭据立即有效，正常配水不被耽误
        fresh = self.pipe.execute_hyd_query(
            query_text="东干夜灌闸 错峰", at="2026-12-03T08:10:00Z", zone="东干渠"
        )
        fresh_chk = self.pipe.verify_hyd_receipt(fresh["receipt"]["receipt_id"])
        self.assertTrue(fresh_chk["valid"], fresh_chk)


class TestActiveFeatureVersionMonotonic(unittest.TestCase):
    """场景 3：迟到旧表补录不得让现役流量特征退回旧版。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = IrrigationLedger(Path(self._tmp.name) / "mono.sqlite3")
        load_hyd_baseline_seed(self.store.connection)
        self.pipe = SluicePlanPipeline(self.store)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_district_schema_high_watermark_never_regresses(self) -> None:
        self.pipe.ingest_hyd_telemetry(
            {
                "sluice_id": "HYD-901", "value": 380.0, "unit": "m3/h", "schema_ver": "v3",
                "sampled_at": "2026-12-02T09:50:00Z", "ingested_at": "2026-12-02T09:51:00Z",
            },
            "2026-12-02T09:51:00Z",
        )
        self.assertEqual(self.pipe.hyd_telemetry.active_hyd_schema(), "v3")
        # 迟到的 v1 旧表补录（HYD-902）不得把全区现役 schema 拉回 v1
        self.pipe.ingest_hyd_telemetry(
            {
                "sluice_id": "HYD-902", "value": 130.0, "unit": "L/s", "schema_ver": "v1",
                "sampled_at": "2026-11-29T07:00:00Z", "ingested_at": "2026-12-03T09:00:00Z",
            },
            "2026-12-03T09:00:00Z",
        )
        self.assertEqual(self.pipe.hyd_telemetry.active_hyd_schema(), "v3")
        bundle = self.pipe.hyd_telemetry.resolve_hyd_bundle(
            self.pipe.hyd_catalog.list_hyd_items(), "2026-12-03T09:30:00Z"
        )
        self.assertEqual(bundle.hyd_active_schema, "v3")
        lock_902 = self.pipe.hyd_audit.hyd_feature_registry.read_hyd_lock("HYD-902")
        self.assertIsNotNone(lock_902)
        self.assertGreaterEqual(lock_902.hyd_gate_revision, 2)  # 修订号只增不减

    def test_late_legacy_reading_does_not_rollback_active_signal(self) -> None:
        # 干净受控流：HYD-901 现役为 v3 新表读数；随后补录一条更旧采样时刻的 v1 读数
        conn = self.store.connection
        conn.execute("DELETE FROM hyd_telemetry_feed")
        conn.execute(
            "INSERT INTO hyd_telemetry_feed "
            "(sluice_id,hyd_obs_val,hyd_obs_unit,hyd_schema_ver,hyd_sampled_at,hyd_arrived_at,hyd_exp_arm,hyd_arm_impr,hyd_arm_fail) "
            "VALUES ('HYD-901',380.0,'m3/h','v3','2026-12-02T09:50:00Z','2026-12-02T09:51:00Z','',0,0)"
        )
        conn.execute(
            "INSERT INTO hyd_telemetry_feed "
            "(sluice_id,hyd_obs_val,hyd_obs_unit,hyd_schema_ver,hyd_sampled_at,hyd_arrived_at,hyd_exp_arm,hyd_arm_impr,hyd_arm_fail) "
            "VALUES ('HYD-901',100.0,'L/s','v1','2026-11-20T07:00:00Z','2026-12-03T09:00:00Z','',0,0)"
        )
        conn.commit()
        bundle = self.pipe.hyd_telemetry.resolve_hyd_bundle(
            self.pipe.hyd_catalog.list_hyd_items(), "2026-12-03T09:30:00Z"
        )
        sig = bundle.hyd_signals["HYD-901"]
        self.assertEqual(sig.hyd_schema_ver, "v3")
        self.assertAlmostEqual(sig.hyd_canon_val, 380.0, places=5)


class TestDualUnitOrderStability(unittest.TestCase):
    """场景 4：同一笔流量两种单位上报（含舍入），推荐顺序不变。"""

    def test_exact_paired_conversions_share_canonical_value(self) -> None:
        pairs = [(100.0, "L/s", 360.0, "m3/h"), (125.0, "L/s", 450.0, "m3/h")]
        for ls_val, ls_unit, m3_val, m3_unit in pairs:
            q_ls, _ = hyd_convert_to_canonical_unit(ls_val, ls_unit)
            q_m3, _ = hyd_convert_to_canonical_unit(m3_val, m3_unit)
            self.assertEqual(q_ls, q_m3)
        # 浮点乘法噪声路径（28.3 L/s * 3.6 在 float 下为 101.88000000000001）
        q_ls, _ = hyd_convert_to_canonical_unit(28.3, "L/s")
        q_noisy, _ = hyd_convert_to_canonical_unit(28.3 * 3.6, "m3/h")
        self.assertEqual(q_ls, q_noisy)
        self.assertEqual(q_ls, 101.88)

    def _order_with_feed(self, mode: str, messy: bool = False) -> Tuple[list, list]:
        tmp = tempfile.TemporaryDirectory()
        try:
            store = IrrigationLedger(Path(tmp.name) / f"order_{mode}_{messy}.sqlite3")
            load_hyd_baseline_seed(store.connection)
            pipe = SluicePlanPipeline(store)
            conn = store.connection
            conn.execute("DELETE FROM hyd_telemetry_feed")
            canon = {"HYD-901": 378.0, "HYD-902": 450.0, "HYD-903": 288.0, "HYD-905": 310.0}
            for gid, q in canon.items():
                if mode == "m3h":
                    val, unit, schema = q, "m3/h", "v2"
                else:
                    # 同一物理流量经旧表上报：干净配对或带 0.1 L/s 分辨率舍入
                    ls_val = q / 3.6 + (0.07 if messy else 0.0)
                    val = round(ls_val, 1) if messy else ls_val
                    unit, schema = "L/s", "v1"
                conn.execute(
                    "INSERT INTO hyd_telemetry_feed "
                    "(sluice_id,hyd_obs_val,hyd_obs_unit,hyd_schema_ver,hyd_sampled_at,hyd_arrived_at,"
                    "hyd_exp_arm,hyd_arm_impr,hyd_arm_fail) VALUES (?,?,?,?,?,?,?,?,?)",
                    (gid, val, unit, schema, "2026-12-01T06:00:00Z", "2026-12-01T06:05:00Z", "", 0, 0),
                )
            conn.commit()
            res = pipe.execute_hyd_query(
                query_text="东干夜灌闸 错峰", at="2026-12-02T10:00:00Z", zone="东干渠", limit=5
            )
            order = [p["sluice_id"] for p in res["sluice_plans"]]
            scores = [(p["sluice_id"], p["final_score"]) for p in res["sluice_plans"]]
            store.close()
            return order, scores
        finally:
            tmp.cleanup()

    def test_ranking_order_and_scores_identical_for_exact_unit_pair(self) -> None:
        order_m3, scores_m3 = self._order_with_feed("m3h", messy=False)
        order_ls, scores_ls = self._order_with_feed("ls", messy=False)
        self.assertEqual(order_m3, order_ls)
        self.assertEqual(order_m3, ["HYD-902", "HYD-901"])
        self.assertEqual(scores_m3, scores_ls)

    def test_ranking_order_invariant_under_meter_rounding(self) -> None:
        order_m3, _ = self._order_with_feed("m3h", messy=True)
        order_ls, scores_ls = self._order_with_feed("ls", messy=True)
        self.assertEqual(order_m3, order_ls)
        self.assertEqual(order_ls, ["HYD-902", "HYD-901"])
        # 分档稳定排序下相邻推荐的分数差远大于舍入噪声，顺序由闸口主键兜底确定
        self.assertGreater(scores_ls[0][1], scores_ls[1][1])


class TestGateUpgradeBlocksOldFeatureDigest(unittest.TestCase):
    """场景 5：目标闸口遥测版本升级后，旧特征摘要凭据被核验拦截。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = IrrigationLedger(Path(self._tmp.name) / "upgrade.sqlite3")
        load_hyd_baseline_seed(self.store.connection)
        self.pipe = SluicePlanPipeline(self.store)
        self.plan = self.pipe.execute_hyd_query(
            query_text="东干夜灌闸 错峰", at="2026-12-02T10:00:00Z", zone="东干渠"
        )
        self.rid = self.plan["receipt"]["receipt_id"]
        self.old_901_lock = self.plan["receipt"]["feature_locks"]["HYD-901"]
        self.west = self.pipe.execute_hyd_query(
            query_text="西支渠高台扬水轮灌闸 补水", at="2026-12-02T10:00:00Z", zone="西支渠"
        )
        self.west_rid = self.west["receipt"]["receipt_id"]

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_upgrade_blocks_receipt_with_old_feature_digest(self) -> None:
        self.pipe.ingest_hyd_telemetry(
            {
                "sluice_id": "HYD-901",
                "value": 401.5,
                "unit": "m3/h",
                "schema_ver": "v3",
                "sampled_at": "2026-12-02T10:20:00Z",
                "ingested_at": "2026-12-02T10:21:00Z",
            },
            "2026-12-02T10:21:00Z",
        )
        chk = self.pipe.verify_hyd_receipt(self.rid)
        self.assertFalse(chk["valid"])
        self.assertEqual(chk["reason_code"], "HYD_FEATURE_DIGEST_MISMATCH")
        self.assertIn("HYD-901", chk["feature_mismatches"])
        old_digest = chk["bound_feature_locks"]["HYD-901"]["feature_digest"]
        new_digest = chk["live_feature_locks"]["HYD-901"]["feature_digest"]
        self.assertEqual(old_digest, self.old_901_lock["feature_digest"])
        self.assertNotEqual(old_digest, new_digest)
        self.assertEqual(chk["live_feature_locks"]["HYD-901"]["feature_version"],
                         self.old_901_lock["feature_version"] + 1)
        with self.assertRaises(SluiceGateStaleReceiptError):
            self.pipe.submit_hyd_feedback(self.rid, "old-digest", "2026-12-02T10:22:00Z")

        # 未升级的西支渠凭据不受影响
        west_chk = self.pipe.verify_hyd_receipt(self.west_rid)
        self.assertTrue(west_chk["valid"], west_chk)

        # 升级后重新查询签发的凭据绑定新摘要并通过核验
        fresh = self.pipe.execute_hyd_query(
            query_text="东干夜灌闸 错峰", at="2026-12-02T10:25:00Z", zone="东干渠"
        )
        fresh_chk = self.pipe.verify_hyd_receipt(fresh["receipt"]["receipt_id"])
        self.assertTrue(fresh_chk["valid"], fresh_chk)
        self.assertEqual(
            fresh["receipt"]["feature_locks"]["HYD-901"]["feature_digest"], new_digest
        )

    def test_feature_locks_survive_reopen(self) -> None:
        rid = self.rid
        db_path = self.store.hyd_db_path
        self.store.close()
        reopened = IrrigationLedger(db_path)
        try:
            pipe2 = SluicePlanPipeline(reopened)
            chk = pipe2.verify_hyd_receipt(rid)
            self.assertTrue(chk["valid"], chk)
            pipe2.ingest_hyd_telemetry(
                {"sluice_id": "HYD-902", "value": 470.0, "unit": "m3/h", "schema_ver": "v2",
                 "sampled_at": "2026-12-02T10:30:00Z", "ingested_at": "2026-12-02T10:31:00Z"},
                "2026-12-02T10:31:00Z",
            )
            chk2 = pipe2.verify_hyd_receipt(rid)
            self.assertFalse(chk2["valid"])
            self.assertIn("HYD-902", chk2["feature_mismatches"])
        finally:
            reopened.close()


class TestMixedUnitHttpAcceptance(unittest.TestCase):
    """场景 1/5 的 HTTP 接口验收：200 签发、旧摘要凭据 GET 409、反馈 409、无关凭据 200。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = IrrigationLedger(Path(self._tmp.name) / "http_lock.sqlite3")
        load_hyd_baseline_seed(self.store.connection)
        self.pipe = SluicePlanPipeline(self.store)
        self.server = create_hyd_http_server("127.0.0.1", 0, self.pipe)
        self.port = int(self.server.server_address[1])
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2.0)
        self.store.close()
        self._tmp.cleanup()

    def _http(self, method: str, path: str, body: Dict[str, Any] | None = None) -> Tuple[int, Dict[str, Any]]:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                return int(resp.status), json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            return int(err.code), json.loads(err.read().decode("utf-8"))

    def test_get_query_mixed_units_issues_receipt(self) -> None:
        st, qr = self._http(
            "GET",
            "/api/v1/sluices?query=%E4%B8%9C%E5%B9%B2%E5%A4%9C%E7%81%8C%E9%97%B8%20%E9%94%99%E5%B3%B0&at=2026-12-02T10%3A00%3A00Z&zone=%E4%B8%9C%E5%B9%B2%E6%B8%A0",
        )
        self.assertEqual(st, 200)
        self.assertGreaterEqual(len(qr["sluice_plans"]), 2)
        self.assertTrue(bool(qr["receipt"]["receipt_id"]))
        self.assertIn("HYD-902", qr["receipt"]["feature_locks"])

    def test_http_upgrade_returns_409_for_old_feature_digest_and_spares_other_gate(self) -> None:
        st, qr = self._http(
            "POST", "/api/v1/sluices",
            {"query": "东干夜灌闸 错峰", "at": "2026-12-02T10:00:00Z", "zone": "东干渠"},
        )
        self.assertEqual(st, 200)
        rid = qr["receipt"]["receipt_id"]

        st, qw = self._http(
            "POST", "/api/v1/sluices",
            {"query": "西支渠高台扬水轮灌闸 补水", "at": "2026-12-02T10:00:00Z", "zone": "西支渠"},
        )
        self.assertEqual(st, 200)
        west_rid = qw["receipt"]["receipt_id"]

        st, ing = self._http(
            "POST", "/api/v1/telemetry",
            {"sluice_id": "HYD-901", "value": 401.5, "unit": "m3/h", "schema_ver": "v3",
             "sampled_at": "2026-12-02T10:20:00Z", "ingested_at": "2026-12-02T10:21:00Z",
             "at": "2026-12-02T10:21:00Z"},
        )
        self.assertEqual(st, 200)
        self.assertEqual(ing["active_schema"], "v3")

        st, chk = self._http("GET", f"/api/v1/receipts/{rid}")
        self.assertEqual(st, 409)
        self.assertFalse(chk["valid"])
        self.assertEqual(chk["reason_code"], "HYD_FEATURE_DIGEST_MISMATCH")
        self.assertIn("HYD-901", chk["feature_mismatches"])

        st, fb = self._http("POST", f"/api/v1/receipts/{rid}/feedback", {"note": "old", "at": "2026-12-02T10:22:00Z"})
        self.assertEqual(st, 409)
        self.assertFalse(fb["check"]["valid"])

        st, west_chk = self._http("GET", f"/api/v1/receipts/{west_rid}")
        self.assertEqual(st, 200)
        self.assertTrue(west_chk["valid"])


if __name__ == "__main__":
    unittest.main()
