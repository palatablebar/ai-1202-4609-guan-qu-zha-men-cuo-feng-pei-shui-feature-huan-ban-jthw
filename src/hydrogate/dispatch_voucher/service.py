import json
import sqlite3
from pathlib import Path
from typing import Any, Dict, Optional

from hydrogate.canal_intent.contracts import SluiceGateParsedQuery
from hydrogate.water_right_gate.contracts import SluiceGateVisibilitySnapshot
from hydrogate.irrigation_scorer.contracts import SluiceGateRankingPlan
from hydrogate.dispatch_voucher.contracts import SluiceGateEditionVector, SluiceGateReceiptCheck, WaterVoucher
from hydrogate.dispatch_voucher.water_receipt import (
    hyd_atomic_write_json,
    hyd_build_receipt_id,
    hyd_compute_edition_digest,
    hyd_compare_gate_feature_locks,
)
from hydrogate.flow_feature_bridge.feature_registry import SluiceGateFeatureRegistry


class SluiceGateStaleReceiptError(RuntimeError):
    def __init__(self, hyd_chk: SluiceGateReceiptCheck) -> None:
        super().__init__(hyd_chk.hyd_block_reason)
        self.hyd_check = hyd_chk


class SluiceGateAuditService:
    def __init__(self, hyd_conn: sqlite3.Connection) -> None:
        self._hyd_conn = hyd_conn
        self.hyd_feature_registry = SluiceGateFeatureRegistry(hyd_conn)

    def read_hyd_editions(self) -> SluiceGateEditionVector:
        hyd_rows = self._hyd_conn.execute("SELECT hyd_domain_slot, hyd_generation FROM hyd_edition_ledger").fetchall()
        hyd_vals = {str(sl): int(gn) for sl, gn in hyd_rows}
        return SluiceGateEditionVector(
            hyd_lex_g=hyd_vals.get("lexicon", 1),
            hyd_cat_g=hyd_vals.get("catalog", 1),
            hyd_res_g=hyd_vals.get("restriction", 1),
            hyd_tel_g=hyd_vals.get("telemetry", 1),
        )

    def _build_hyd_feature_locks(self, hyd_plan: SluiceGateRankingPlan) -> Dict[str, Dict[str, Any]]:
        """从推荐条目携带的特征摘要构造闸口锁；手工构造的计划回退到注册表当前锁。"""
        hyd_locks: Dict[str, Dict[str, Any]] = {}
        for hyd_entry in hyd_plan.hyd_entries:
            if hyd_entry.hyd_feature_digest:
                hyd_locks[hyd_entry.sluice_id] = {
                    "feature_version": int(hyd_entry.hyd_feature_version or 1),
                    "feature_digest": hyd_entry.hyd_feature_digest,
                    "schema_ver": hyd_entry.hyd_feature_schema or "",
                    "canonical_value": round(float(hyd_entry.hyd_sig_val), 6),
                }
                continue
            hyd_lock = self.hyd_feature_registry.read_hyd_lock(hyd_entry.sluice_id)
            if hyd_lock is not None:
                hyd_locks[hyd_entry.sluice_id] = {
                    "feature_version": int(hyd_lock.hyd_gate_revision),
                    "feature_digest": hyd_lock.hyd_feature_digest,
                    "schema_ver": hyd_lock.hyd_active_schema,
                    "canonical_value": hyd_lock.hyd_canon_value,
                }
            else:
                hyd_locks[hyd_entry.sluice_id] = {
                    "feature_version": 1,
                    "feature_digest": "",
                    "schema_ver": "",
                    "canonical_value": round(float(hyd_entry.hyd_sig_val), 6),
                }
        return hyd_locks

    def issue_hyd_receipt(
        self,
        hyd_parsed: SluiceGateParsedQuery,
        hyd_vis: SluiceGateVisibilitySnapshot,
        hyd_plan: SluiceGateRankingPlan,
        hyd_cat_gen: int,
        hyd_tel_gen: int,
        hyd_at: str,
        hyd_export: Optional[Path] = None,
        hyd_feature_locks: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> WaterVoucher:
        hyd_editions = SluiceGateEditionVector(
            hyd_lex_g=hyd_parsed.hyd_lex_gen,
            hyd_cat_g=hyd_cat_gen,
            hyd_res_g=hyd_vis.hyd_rest_gen,
            hyd_tel_g=hyd_tel_gen,
        )
        hyd_iids = tuple(e.sluice_id for e in hyd_plan.hyd_entries)
        hyd_dig = hyd_compute_edition_digest(hyd_editions, hyd_iids, hyd_plan.hyd_outcome_code)
        hyd_rid = hyd_build_receipt_id(hyd_at, hyd_parsed.sluice_query, hyd_dig)
        hyd_locks = hyd_feature_locks if hyd_feature_locks is not None else self._build_hyd_feature_locks(hyd_plan)
        with self._hyd_conn:
            self._hyd_conn.execute(
                "INSERT OR REPLACE INTO hyd_issued_receipts "
                "(hyd_receipt_id, hyd_issued_at, hyd_query_text, hyd_outcome_code, hyd_editions_json, hyd_edition_digest, "
                "hyd_result_ids_json, hyd_feedback_cnt, hyd_feature_locks_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, COALESCE((SELECT hyd_feedback_cnt FROM hyd_issued_receipts WHERE hyd_receipt_id = ?), 0), ?)",
                (
                    hyd_rid,
                    hyd_at,
                    hyd_parsed.sluice_query,
                    hyd_plan.hyd_outcome_code,
                    json.dumps(hyd_editions.serialize_hyd_editions(), sort_keys=True),
                    hyd_dig,
                    json.dumps(list(hyd_iids), ensure_ascii=False),
                    hyd_rid,
                    json.dumps(hyd_locks, ensure_ascii=False, sort_keys=True),
                ),
            )
        hyd_slip = WaterVoucher(
            hyd_receipt_id=hyd_rid,
            hyd_issued_at=hyd_at,
            hyd_query_text=hyd_parsed.sluice_query,
            hyd_outcome_code=hyd_plan.hyd_outcome_code,
            hyd_editions=hyd_editions,
            hyd_edition_digest=hyd_dig,
            hyd_item_ids=hyd_iids,
            hyd_feedback_cnt=0,
            hyd_feature_locks=hyd_locks,
        )
        if hyd_export is not None:
            hyd_atomic_write_json(hyd_export, hyd_slip.serialize_hyd_receipt())
        return hyd_slip

    def load_hyd_receipt(self, hyd_receipt_id: str) -> Optional[WaterVoucher]:
        hyd_row = self._hyd_conn.execute(
            "SELECT hyd_receipt_id, hyd_issued_at, hyd_query_text, hyd_outcome_code, hyd_editions_json, hyd_edition_digest, "
            "hyd_result_ids_json, hyd_feedback_cnt, hyd_feature_locks_json "
            "FROM hyd_issued_receipts WHERE hyd_receipt_id = ?",
            (hyd_receipt_id,),
        ).fetchone()
        if hyd_row is None:
            return None
        hyd_ed = json.loads(hyd_row[4])
        try:
            hyd_locks = json.loads(hyd_row[8] or "{}")
        except (TypeError, ValueError):
            hyd_locks = {}
        return WaterVoucher(
            hyd_receipt_id=hyd_row[0],
            hyd_issued_at=hyd_row[1],
            hyd_query_text=hyd_row[2],
            hyd_outcome_code=hyd_row[3],
            hyd_editions=SluiceGateEditionVector(
                hyd_lex_g=int(hyd_ed["lexicon"]),
                hyd_cat_g=int(hyd_ed["catalog"]),
                hyd_res_g=int(hyd_ed["restriction"]),
                hyd_tel_g=int(hyd_ed["telemetry"]),
            ),
            hyd_edition_digest=hyd_row[5],
            hyd_item_ids=tuple(json.loads(hyd_row[6])),
            hyd_feedback_cnt=int(hyd_row[7]),
            hyd_feature_locks=hyd_locks if isinstance(hyd_locks, dict) else {},
        )

    def verify_hyd_receipt(self, hyd_receipt_id: str) -> SluiceGateReceiptCheck:
        hyd_slip = self.load_hyd_receipt(hyd_receipt_id)
        if hyd_slip is None:
            return SluiceGateReceiptCheck(hyd_receipt_id=hyd_receipt_id, hyd_valid=False, hyd_block_reason="HYD_RECEIPT_NOT_FOUND")
        hyd_live = self.read_hyd_editions()
        hyd_bound_ed = hyd_slip.hyd_editions.serialize_hyd_editions()
        hyd_live_ed = hyd_live.serialize_hyd_editions()

        # 词典/目录/限制仍是全区硬世代维度（TRAP-35/43）；telemetry 全局世代只展示，
        # 其失效范围下沉为回执覆盖闸口的特征版本锁，避免单闸补录连坐全灌区凭据。
        hyd_coarse_diffs = tuple(
            sl for sl in ("lexicon", "catalog", "restriction") if hyd_bound_ed[sl] != hyd_live_ed[sl]
        )

        hyd_live_locks = self.hyd_feature_registry.read_hyd_locks(tuple(hyd_slip.hyd_feature_locks.keys()))
        hyd_feature_mismatch, hyd_bound_features, hyd_live_features = hyd_compare_gate_feature_locks(
            hyd_slip.hyd_feature_locks,
            hyd_live_locks,
        )

        hyd_mismatched = tuple(hyd_coarse_diffs) + tuple(f"feature:{gid}" for gid in hyd_feature_mismatch)
        if hyd_coarse_diffs:
            hyd_reason = "HYD_STALE_EDITION_MISMATCH"
            hyd_valid = False
        elif hyd_feature_mismatch:
            hyd_reason = "HYD_FEATURE_DIGEST_MISMATCH"
            hyd_valid = False
        else:
            hyd_reason = "HYD_RECEIPT_VALID"
            hyd_valid = True
        return SluiceGateReceiptCheck(
            hyd_receipt_id=hyd_receipt_id,
            hyd_valid=hyd_valid,
            hyd_block_reason=hyd_reason,
            hyd_mismatched=hyd_mismatched,
            hyd_bound_ed=hyd_bound_ed,
            hyd_live_ed=hyd_live_ed,
            hyd_feature_mismatches=hyd_feature_mismatch,
            hyd_bound_features=hyd_bound_features,
            hyd_live_features=hyd_live_features,
        )

    def submit_hyd_feedback(self, hyd_receipt_id: str, hyd_note: str, hyd_at: str) -> Dict[str, Any]:
        hyd_chk = self.verify_hyd_receipt(hyd_receipt_id)
        if not hyd_chk.hyd_valid:
            raise SluiceGateStaleReceiptError(hyd_chk)
        with self._hyd_conn:
            self._hyd_conn.execute(
                "UPDATE hyd_issued_receipts SET hyd_feedback_cnt = hyd_feedback_cnt + 1 WHERE hyd_receipt_id = ?",
                (hyd_receipt_id,),
            )
            self._hyd_conn.execute(
                "INSERT INTO hyd_runtime_state (hyd_state_key, hyd_state_json, hyd_updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(hyd_state_key) DO UPDATE SET hyd_state_json=excluded.hyd_state_json, hyd_updated_at=excluded.hyd_updated_at",
                (f"hyd_fb:{hyd_receipt_id}", json.dumps({"note": hyd_note, "at": hyd_at}, ensure_ascii=False), hyd_at),
            )
        hyd_upd = self.load_hyd_receipt(hyd_receipt_id)
        return {
            "receipt_id": hyd_receipt_id,
            "accepted": True,
            "feedback_count": hyd_upd.hyd_feedback_cnt if hyd_upd else 1,
            "live_editions": hyd_chk.hyd_live_ed,
        }
