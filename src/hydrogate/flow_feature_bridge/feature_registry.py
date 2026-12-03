"""M5/M7 之间的闸口级流量特征版本锁注册表。

全局 ``telemetry`` 四维世代只用于观测与粗粒度版本传播；补录单个旧表闸口时，
凭据失效范围必须收敛到**该闸口的特征锁**：

- 每个 ``sluice_id`` 维护一个单调递增的 ``hyd_gate_revision``（特征版本号）；
- 每次该闸口有被接受的遥测写入，修订号 +1，并刷新现役特征摘要与 schema 高水位；
- 配水凭据在签发时把推荐闸口的 ``(feature_version, feature_digest, schema_ver)``
  锁进回执；核验时只校对回执覆盖的闸口，未涉及闸口的凭据继续有效。
"""

from __future__ import annotations

import dataclasses
import sqlite3
from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional, Sequence

from hydrogate.flow_feature_bridge.contracts import SluiceGateResolvedSignal
from hydrogate.flow_feature_bridge.unit_adapter import hyd_monotonic_schema


@dataclass(frozen=True)
class SluiceGateFeatureLock:
    sluice_id: str
    hyd_gate_revision: int
    hyd_feature_digest: str
    hyd_active_schema: str
    hyd_canon_value: str
    hyd_source_kind: str
    hyd_updated_at: str

    def serialize_hyd_lock(self) -> Dict[str, Any]:
        return {
            "sluice_id": self.sluice_id,
            "feature_version": int(self.hyd_gate_revision),
            "feature_digest": self.hyd_feature_digest,
            "active_schema": self.hyd_active_schema,
            "canonical_value": self.hyd_canon_value,
            "source_kind": self.hyd_source_kind,
            "updated_at": self.hyd_updated_at,
        }


class SluiceGateFeatureRegistry:
    """闸口特征锁的 SQLite 读写；所有方法可在调用方事务内使用（不自行提交写路径）。"""

    def __init__(self, hyd_conn: sqlite3.Connection) -> None:
        self._hyd_conn = hyd_conn

    def ensure_hyd_gate(self, hyd_sluice_id: str, hyd_schema: str = "v2", hyd_at: str = "") -> None:
        """确保闸口特征行存在，初始特征版本为 1（幂等，不覆盖既有修订号）。"""
        self._hyd_conn.execute(
            "INSERT OR IGNORE INTO hyd_gate_feature_state "
            "(sluice_id, hyd_gate_revision, hyd_feature_digest, hyd_active_schema, "
            "hyd_canon_value, hyd_source_kind, hyd_updated_at) "
            "VALUES (?, 1, '', ?, '', '', ?)",
            (hyd_sluice_id, str(hyd_schema or "v2"), hyd_at),
        )

    def bootstrap_hyd_versions(
        self,
        hyd_signals: Mapping[str, SluiceGateResolvedSignal],
        hyd_at: str = "2026-12-02T10:00:00Z",
    ) -> Dict[str, int]:
        """查询链路首次解析时为全部闸口补建特征行，并返回各闸口当前特征版本号。

        对尚未登记摘要的基线行，把本次解析出的现役特征摘要原样回填（不递增版本号），
        使凭据签发时绑定的摘要与注册表现役锁一致；已有写入摘要的行不被覆盖。
        """
        hyd_versions: Dict[str, int] = {}
        with self._hyd_conn:
            for hyd_iid, hyd_sig in hyd_signals.items():
                self.ensure_hyd_gate(
                    hyd_iid,
                    hyd_sig.hyd_schema_ver if hyd_sig.hyd_src_kind == "telemetry_live" else "v2",
                    hyd_at,
                )
                hyd_canon_text = f"{float(hyd_sig.hyd_canon_val):.6f}"
                self._hyd_conn.execute(
                    "UPDATE hyd_gate_feature_state SET hyd_feature_digest = ?, "
                    "hyd_canon_value = ?, hyd_source_kind = ?, hyd_active_schema = ? "
                    "WHERE sluice_id = ? AND hyd_feature_digest = ''",
                    (
                        hyd_sig.hyd_feature_digest,
                        hyd_canon_text,
                        hyd_sig.hyd_src_kind,
                        hyd_sig.hyd_schema_ver if hyd_sig.hyd_schema_ver != "nominal" else "v2",
                        hyd_iid,
                    ),
                )
            hyd_rows = self._hyd_conn.execute(
                "SELECT sluice_id, hyd_gate_revision FROM hyd_gate_feature_state"
            ).fetchall()
            hyd_versions = {str(r[0]): int(r[1]) for r in hyd_rows}
        return hyd_versions

    def enrich_hyd_signals(
        self,
        hyd_signals: Dict[str, SluiceGateResolvedSignal],
        hyd_at: str = "2026-12-02T10:00:00Z",
    ) -> Dict[str, SluiceGateResolvedSignal]:
        """把注册表中的单调特征版本号挂到解析信号上（摘要由解析器按精确量纲算出）。"""
        hyd_versions = self.bootstrap_hyd_versions(hyd_signals, hyd_at)
        hyd_out: Dict[str, SluiceGateResolvedSignal] = {}
        for hyd_iid, hyd_sig in hyd_signals.items():
            hyd_out[hyd_iid] = dataclasses.replace(
                hyd_sig,
                hyd_feature_version=hyd_versions.get(hyd_iid, int(hyd_sig.hyd_feature_version or 1)),
            )
        return hyd_out

    def read_hyd_lock(self, hyd_sluice_id: str) -> Optional[SluiceGateFeatureLock]:
        hyd_row = self._hyd_conn.execute(
            "SELECT sluice_id, hyd_gate_revision, hyd_feature_digest, hyd_active_schema, "
            "hyd_canon_value, hyd_source_kind, hyd_updated_at "
            "FROM hyd_gate_feature_state WHERE sluice_id = ?",
            (hyd_sluice_id,),
        ).fetchone()
        return self._hyd_row_to_lock(hyd_row) if hyd_row else None

    def read_hyd_locks(self, hyd_sluice_ids: Sequence[str]) -> Dict[str, SluiceGateFeatureLock]:
        hyd_ids = tuple(str(g) for g in hyd_sluice_ids)
        if not hyd_ids:
            return {}
        hyd_placeholders = ",".join("?" for _ in hyd_ids)
        hyd_rows = self._hyd_conn.execute(
            "SELECT sluice_id, hyd_gate_revision, hyd_feature_digest, hyd_active_schema, "
            "hyd_canon_value, hyd_source_kind, hyd_updated_at "
            f"FROM hyd_gate_feature_state WHERE sluice_id IN ({hyd_placeholders})",
            hyd_ids,
        ).fetchall()
        return {str(r[0]): self._hyd_row_to_lock(r) for r in hyd_rows}

    def record_hyd_ingest(
        self,
        hyd_sluice_id: str,
        hyd_schema_ver: str,
        hyd_feature_digest: str,
        hyd_canon_text: str,
        hyd_source_kind: str,
        hyd_at: str,
    ) -> SluiceGateFeatureLock:
        """登记一次闸口遥测写入：修订号单调 +1，schema 高水位只升不降。

        设计为在遥测写入事务内调用（不自行 commit），保证流水、世代与特征锁原子提交。
        """
        self.ensure_hyd_gate(hyd_sluice_id, hyd_schema_ver, hyd_at)
        hyd_row = self._hyd_conn.execute(
            "SELECT hyd_gate_revision, hyd_active_schema FROM hyd_gate_feature_state WHERE sluice_id = ?",
            (hyd_sluice_id,),
        ).fetchone()
        hyd_cur_rev = int(hyd_row[0]) if hyd_row else 1
        hyd_cur_schema = str(hyd_row[1]) if hyd_row else "v2"
        hyd_next_schema = hyd_monotonic_schema(hyd_cur_schema, hyd_schema_ver)
        self._hyd_conn.execute(
            "UPDATE hyd_gate_feature_state SET hyd_gate_revision = ?, hyd_feature_digest = ?, "
            "hyd_active_schema = ?, hyd_canon_value = ?, hyd_source_kind = ?, hyd_updated_at = ? "
            "WHERE sluice_id = ?",
            (
                hyd_cur_rev + 1,
                hyd_feature_digest,
                hyd_next_schema,
                str(hyd_canon_text),
                str(hyd_source_kind),
                hyd_at,
                hyd_sluice_id,
            ),
        )
        hyd_latest = self.read_hyd_lock(hyd_sluice_id)
        assert hyd_latest is not None
        return hyd_latest

    @staticmethod
    def _hyd_row_to_lock(hyd_row: sqlite3.Row | tuple) -> SluiceGateFeatureLock:
        return SluiceGateFeatureLock(
            sluice_id=str(hyd_row[0]),
            hyd_gate_revision=int(hyd_row[1]),
            hyd_feature_digest=str(hyd_row[2]),
            hyd_active_schema=str(hyd_row[3]),
            hyd_canon_value=str(hyd_row[4]),
            hyd_source_kind=str(hyd_row[5]),
            hyd_updated_at=str(hyd_row[6]),
        )
