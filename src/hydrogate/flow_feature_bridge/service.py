import sqlite3
from typing import Any, Dict, List, Optional, Sequence

from hydrogate.sluice_catalog.contracts import SluiceGateCatalogItem
from hydrogate.flow_feature_bridge.contracts import SluiceGateSignalBundle, SluiceGateTelemetryPoint
from hydrogate.flow_feature_bridge.feature_registry import SluiceGateFeatureRegistry
from hydrogate.flow_feature_bridge.unit_adapter import (
    hyd_canonical_decimal,
    hyd_compute_srm_guardrail,
    hyd_convert_to_canonical_unit,
    hyd_feature_digest,
    hyd_monotonic_schema,
    hyd_resolve_point_in_time_signals,
)


class SluiceGateTelemetryService:
    def __init__(self, hyd_conn: sqlite3.Connection) -> None:
        self._hyd_conn = hyd_conn
        self.hyd_feature_registry = SluiceGateFeatureRegistry(hyd_conn)

    def current_hyd_tel_gen(self) -> int:
        hyd_row = self._hyd_conn.execute(
            "SELECT hyd_generation FROM hyd_edition_ledger WHERE hyd_domain_slot = ?",
            ("telemetry",),
        ).fetchone()
        return int(hyd_row[0]) if hyd_row else 1

    def active_hyd_schema(self) -> str:
        hyd_row = self._hyd_conn.execute(
            "SELECT hyd_state_json FROM hyd_runtime_state WHERE hyd_state_key = ?",
            ("hyd_telemetry_schema",),
        ).fetchone()
        return str(hyd_row[0]) if hyd_row else "v2"

    def list_hyd_points(self) -> List[SluiceGateTelemetryPoint]:
        hyd_rows = self._hyd_conn.execute(
            "SELECT sluice_id, hyd_obs_val, hyd_obs_unit, hyd_schema_ver, hyd_sampled_at, hyd_arrived_at, hyd_exp_arm, hyd_arm_impr, hyd_arm_fail "
            "FROM hyd_telemetry_feed ORDER BY hyd_sampled_at ASC, hyd_arrived_at ASC"
        ).fetchall()
        return [
            SluiceGateTelemetryPoint(
                sluice_id=r[0],
                hyd_obs_val=float(r[1]),
                hyd_obs_unit=r[2],
                hyd_schema_ver=r[3],
                hyd_sampled_at=r[4],
                hyd_arrived_at=r[5],
                hyd_exp_arm=r[6],
                hyd_arm_impr=int(r[7]),
                hyd_arm_fail=int(r[8]),
            )
            for r in hyd_rows
        ]

    def ingest_hyd_point(self, hyd_payload: Dict[str, Any], hyd_at: str) -> Dict[str, Any]:
        """写入单条（或 ``points``/``readings`` 批量）双时点遥测。

        每条读数都做精确单位换算；闸口特征修订号在同一事务内单调 +1，
        全区现役 schema 取版本高水位，迟到的 v1 旧表补录不会把 v2/v3 现役状态拉回旧版。
        """
        hyd_batch = hyd_payload.get("points", hyd_payload.get("readings"))
        if isinstance(hyd_batch, list) and hyd_batch:
            hyd_base = {k: v for k, v in hyd_payload.items() if k not in ("points", "readings")}
            hyd_results = []
            for hyd_point in hyd_batch:
                hyd_point_doc = hyd_point if isinstance(hyd_point, dict) else {"value": hyd_point}
                hyd_point_at = str(hyd_point_doc.get("at", hyd_at)).strip()
                hyd_single = {**hyd_base, **hyd_point_doc}
                hyd_results.append(self.ingest_hyd_point(hyd_single, hyd_point_at))
            return {
                "ingested": len(hyd_results),
                "points": hyd_results,
                "telemetry_generation": self.current_hyd_tel_gen(),
                "active_schema": self.active_hyd_schema(),
                "scope": "per_gate_feature_lock",
            }

        hyd_tid = str(hyd_payload.get("sluice_id", hyd_payload.get("item_id", ""))).strip()
        hyd_u = str(hyd_payload.get("unit", "m3/h")).strip()
        hyd_sv = str(hyd_payload.get("schema_ver", "v2")).strip()
        hyd_sa = str(hyd_payload.get("sampled_at", hyd_at)).strip()
        hyd_ia = str(hyd_payload.get("ingested_at", hyd_at)).strip()
        hyd_rv = float(hyd_payload.get("value", hyd_payload.get("raw_value", 0.0)))
        if not hyd_tid:
            raise ValueError("HYD_MISSING_TELEMETRY_ID")
        # 未知单位在此明确拒绝（与既有契约一致），换算使用 Decimal 精确倍率。
        hyd_cdec = hyd_canonical_decimal(hyd_rv, hyd_u)
        hyd_cv = float(hyd_cdec)
        hyd_cu = "m3/h"
        hyd_arm = str(hyd_payload.get("arm", "")).strip()
        hyd_exp = int(hyd_payload.get("exposures", 0))
        hyd_fl = int(hyd_payload.get("failures", 0))
        hyd_dig = hyd_feature_digest(
            hyd_tid,
            hyd_cdec,
            "telemetry_live",
            hyd_sv,
            hyd_sa,
            hyd_ia,
            hyd_raw_value=hyd_rv,
            hyd_raw_unit=hyd_u,
        )
        with self._hyd_conn:
            self._hyd_conn.execute(
                "INSERT INTO hyd_telemetry_feed "
                "(sluice_id, hyd_obs_val, hyd_obs_unit, hyd_schema_ver, hyd_sampled_at, hyd_arrived_at, hyd_exp_arm, hyd_arm_impr, hyd_arm_fail) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (hyd_tid, hyd_rv, hyd_u, hyd_sv, hyd_sa, hyd_ia, hyd_arm, hyd_exp, hyd_fl),
            )
            # 全区现役 schema 高水位单调推进：旧表补录的低版本 schema 不得覆盖升级后的现役版本。
            hyd_cur_schema = self.active_hyd_schema()
            hyd_next_schema = hyd_monotonic_schema(hyd_cur_schema, hyd_sv)
            self._hyd_conn.execute(
                "INSERT INTO hyd_runtime_state (hyd_state_key, hyd_state_json, hyd_updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(hyd_state_key) DO UPDATE SET hyd_state_json=excluded.hyd_state_json, hyd_updated_at=excluded.hyd_updated_at",
                ("hyd_telemetry_schema", hyd_next_schema, hyd_at),
            )
            # 闸口级特征版本锁：只有该闸口的凭据会因本次写入被判定为陈旧。
            hyd_lock = self.hyd_feature_registry.record_hyd_ingest(
                hyd_tid,
                hyd_sv,
                hyd_dig,
                str(hyd_cdec),
                "telemetry_live",
                hyd_at,
            )
            self._hyd_conn.execute(
                "UPDATE hyd_edition_ledger SET hyd_generation = hyd_generation + 1, hyd_updated_at = ? WHERE hyd_domain_slot = ?",
                (hyd_at, "telemetry"),
            )
        return {
            "sluice_id": hyd_tid,
            "canonical_value": hyd_cv,
            "canonical_unit": hyd_cu,
            "schema_ver": hyd_sv,
            "active_schema": self.active_hyd_schema(),
            "gate_feature_version": int(hyd_lock.hyd_gate_revision),
            "gate_feature_digest": hyd_lock.hyd_feature_digest,
            "telemetry_generation": self.current_hyd_tel_gen(),
            "scope": "per_gate_feature_lock",
        }

    def resolve_hyd_bundle(self, gate_units: Sequence[SluiceGateCatalogItem], hyd_at: str) -> SluiceGateSignalBundle:
        hyd_readings = self.list_hyd_points()
        hyd_res = hyd_resolve_point_in_time_signals(gate_units, hyd_readings, hyd_at)
        hyd_res = self.hyd_feature_registry.enrich_hyd_signals(hyd_res, hyd_at)
        hyd_grd = hyd_compute_srm_guardrail(hyd_readings, hyd_at)
        return SluiceGateSignalBundle(
            hyd_tel_gen=self.current_hyd_tel_gen(),
            hyd_active_schema=self.active_hyd_schema(),
            hyd_signals=hyd_res,
            hyd_guardrail=hyd_grd,
        )
