from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import json
import math
import re
from typing import Dict, List, Optional, Sequence, Tuple

from hydrogate.sluice_catalog.contracts import SluiceGateCatalogItem
from hydrogate.flow_feature_bridge.contracts import (
    SluiceGateGuardrailSummary,
    SluiceGateResolvedSignal,
    SluiceGateTelemetryPoint,
)

_HYD_PRI_UNIT = "m3/h"
_HYD_ALT_UNIT = "L/s"
_HYD_ALT_SCALE = Decimal("3.6000000000")
_HYD_CANON_QUANT = Decimal("0.000001")

# 旧表/新表可能出现的单位写法归一到规范令牌（业务上只有 m3/h 与 L/s 两种量纲）。
_HYD_UNIT_ALIASES: Dict[str, str] = {
    "m3/h": _HYD_PRI_UNIT,
    "m³/h": _HYD_PRI_UNIT,
    "m^3/h": _HYD_PRI_UNIT,
    "立方米/小时": _HYD_PRI_UNIT,
    "立方米每小时": _HYD_PRI_UNIT,
    "立方/小时": _HYD_PRI_UNIT,
    "l/s": _HYD_ALT_UNIT,
    "l／s": _HYD_ALT_UNIT,
    "升/秒": _HYD_ALT_UNIT,
    "升每秒": _HYD_ALT_UNIT,
    "升/秒 ": _HYD_ALT_UNIT,
}

_HYD_SCHEMA_NUM_RE = re.compile(r"(\d+)")


def hyd_normalize_unit(hyd_unit: str) -> str:
    """把新旧表的各种单位写法归一为 ``m3/h`` / ``L/s``；未知单位原样返回（由换算层拒绝）。"""
    if hyd_unit is None:
        return ""
    hyd_key = str(hyd_unit).strip().lower().replace(" ", "")
    hyd_key = hyd_key.replace("³", "3").replace("／", "/")
    if hyd_key in _HYD_UNIT_ALIASES:
        return _HYD_UNIT_ALIASES[hyd_key]
    # 中文别名在去空格前可能含空格，再做一次原串查表兜底。
    hyd_raw = str(hyd_unit).strip()
    if hyd_raw in _HYD_UNIT_ALIASES:
        return _HYD_UNIT_ALIASES[hyd_raw]
    return str(hyd_unit).strip()


def hyd_canonical_decimal(hyd_val: float, hyd_unit: str) -> Decimal:
    """以 Decimal 精确换算到标准单位 m3/h 并统一量化到 1e-6，杜绝浮点/舍入路径分歧。"""
    hyd_cu = hyd_normalize_unit(hyd_unit)
    hyd_dv = Decimal(str(hyd_val))
    if hyd_cu == _HYD_PRI_UNIT:
        return hyd_dv.quantize(_HYD_CANON_QUANT, rounding=ROUND_HALF_UP)
    if hyd_cu == _HYD_ALT_UNIT:
        return (hyd_dv * _HYD_ALT_SCALE).quantize(_HYD_CANON_QUANT, rounding=ROUND_HALF_UP)
    raise ValueError(f"HYD_UNSUPPORTED_UNIT: {str(hyd_unit).strip()}")


def hyd_convert_to_canonical_unit(hyd_val: float, hyd_unit: str) -> Tuple[float, str]:
    hyd_cq = hyd_canonical_decimal(hyd_val, hyd_unit)
    return float(hyd_cq), _HYD_PRI_UNIT


def hyd_schema_version_rank(hyd_schema_ver: str) -> int:
    """提取 schema 版本中的数字序号（v1/v2/v3 …），无法解析时返回 0。"""
    hyd_text = str(hyd_schema_ver or "").strip()
    hyd_match = _HYD_SCHEMA_NUM_RE.search(hyd_text)
    return int(hyd_match.group(1)) if hyd_match else 0


def hyd_monotonic_schema(hyd_current: str, hyd_incoming: str) -> str:
    """现役遥测 schema 只允许向更高版本推进；迟到的 v1 旧表补录不得把 v3 现役状态拉回旧版。"""
    hyd_cur_rank = hyd_schema_version_rank(hyd_current)
    hyd_in_rank = hyd_schema_version_rank(hyd_incoming)
    if hyd_in_rank > hyd_cur_rank:
        return str(hyd_incoming).strip()
    return str(hyd_current or "v2").strip() or "v2"


def hyd_feature_digest(
    hyd_sluice_id: str,
    hyd_canon_decimal: Decimal,
    hyd_source_kind: str,
    hyd_schema_ver: str,
    hyd_sampled_at: str = "",
    hyd_arrived_at: str = "",
    hyd_raw_value: Optional[float] = None,
    hyd_raw_unit: str = "",
    hyd_fb_reason: str = "",
) -> str:
    """对一个闸口的现役流量特征摘要做稳定哈希：同一物理特征无论用哪种单位上报都得到同一摘要口径。"""
    hyd_body = json.dumps(
        {
            "pkg": "hydrogate",
            "sluice_id": str(hyd_sluice_id),
            "canonical_m3h": str(hyd_canon_decimal.quantize(_HYD_CANON_QUANT, rounding=ROUND_HALF_UP)),
            "unit": _HYD_PRI_UNIT,
            "source_kind": str(hyd_source_kind),
            "schema_ver": str(hyd_schema_ver or ""),
            "sampled_at": str(hyd_sampled_at or ""),
            "arrived_at": str(hyd_arrived_at or ""),
            "raw_value": hyd_raw_value,
            "raw_unit": hyd_normalize_unit(hyd_raw_unit) if hyd_raw_unit else "",
            "fallback_reason": str(hyd_fb_reason or ""),
        },
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(hyd_body.encode("utf-8")).hexdigest()[:24]


def hyd_welford_standardize(hyd_vals: Dict[str, float], hyd_eps: float = 1e-9) -> Dict[str, float]:
    if not hyd_vals:
        return {}
    hyd_keys = sorted(hyd_vals)
    hyd_n = 0
    hyd_mu = 0.0
    hyd_m2 = 0.0
    for hyd_k in hyd_keys:
        hyd_x = float(hyd_vals[hyd_k])
        hyd_n += 1
        hyd_d1 = hyd_x - hyd_mu
        hyd_mu += hyd_d1 / hyd_n
        hyd_d2 = hyd_x - hyd_mu
        hyd_m2 += hyd_d1 * hyd_d2
    hyd_var = max(0.0, hyd_m2 / hyd_n)
    hyd_den = math.sqrt(hyd_var + hyd_eps)
    return {hyd_k: (float(hyd_vals[hyd_k]) - hyd_mu) / hyd_den for hyd_k in hyd_keys}


def hyd_time_decay(hyd_samp_iso: str, hyd_at: str, hyd_hl_h: float = 24.0) -> float:
    hyd_t0 = datetime.fromisoformat(hyd_samp_iso.replace("Z", "+00:00"))
    hyd_t1 = datetime.fromisoformat(hyd_at.replace("Z", "+00:00"))
    hyd_age = max(0.0, (hyd_t1 - hyd_t0).total_seconds() / 3600.0)
    return math.exp(-math.log(2.0) * hyd_age / max(1.0, hyd_hl_h))


def hyd_compute_srm_guardrail(
    hyd_readings: Sequence[SluiceGateTelemetryPoint],
    hyd_at: str,
) -> SluiceGateGuardrailSummary:
    _ = (hyd_readings, hyd_at)
    return SluiceGateGuardrailSummary()


def hyd_resolve_point_in_time_signals(
    gate_units: Sequence[SluiceGateCatalogItem],
    hyd_readings: Sequence[SluiceGateTelemetryPoint],
    hyd_at: str,
) -> Dict[str, SluiceGateResolvedSignal]:
    hyd_latest: Dict[str, SluiceGateTelemetryPoint] = {}
    hyd_late = set()
    for hyd_obs in hyd_readings:
        if hyd_obs.hyd_sampled_at <= hyd_at and hyd_obs.hyd_arrived_at <= hyd_at:
            hyd_prev = hyd_latest.get(hyd_obs.sluice_id)
            if hyd_prev is None or (hyd_obs.hyd_sampled_at, hyd_obs.hyd_arrived_at) >= (hyd_prev.hyd_sampled_at, hyd_prev.hyd_arrived_at):
                hyd_latest[hyd_obs.sluice_id] = hyd_obs
        else:
            hyd_late.add(hyd_obs.sluice_id)

    hyd_nums: Dict[str, float] = {}
    hyd_st: Dict[str, Tuple[str, str, str, float, str]] = {}
    for gate_unit in sorted(gate_units, key=lambda x: x.sluice_id):
        hyd_obs = hyd_latest.get(gate_unit.sluice_id)
        if hyd_obs is not None:
            try:
                hyd_cdec = hyd_canonical_decimal(hyd_obs.hyd_obs_val, hyd_obs.hyd_obs_unit)
                hyd_cv = float(hyd_cdec)
                hyd_dc = hyd_time_decay(hyd_obs.hyd_sampled_at, hyd_at)
                hyd_dig = hyd_feature_digest(
                    gate_unit.sluice_id,
                    hyd_cdec,
                    "telemetry_live",
                    hyd_obs.hyd_schema_ver,
                    hyd_obs.hyd_sampled_at,
                    hyd_obs.hyd_arrived_at,
                    hyd_raw_value=hyd_obs.hyd_obs_val,
                    hyd_raw_unit=hyd_obs.hyd_obs_unit,
                )
                hyd_nums[gate_unit.sluice_id] = hyd_cv
                hyd_st[gate_unit.sluice_id] = ("telemetry_live", hyd_obs.hyd_schema_ver, "", hyd_dc, hyd_dig)
                continue
            except ValueError:
                pass
        hyd_fbr = "HYD_TELEMETRY_LATE_FALLBACK" if gate_unit.sluice_id in hyd_late else "HYD_CATALOG_NOMINAL_FALLBACK"
        hyd_base_dec = Decimal(str(gate_unit.flow_rate_m3h)).quantize(_HYD_CANON_QUANT, rounding=ROUND_HALF_UP)
        hyd_nums[gate_unit.sluice_id] = float(hyd_base_dec)
        hyd_dig = hyd_feature_digest(
            gate_unit.sluice_id,
            hyd_base_dec,
            "catalog_fallback",
            "nominal",
            hyd_fb_reason=hyd_fbr,
        )
        hyd_st[gate_unit.sluice_id] = ("catalog_fallback", "nominal", hyd_fbr, 1.0, hyd_dig)

    hyd_zmap = hyd_welford_standardize(hyd_nums)
    hyd_res: Dict[str, SluiceGateResolvedSignal] = {}
    for hyd_iid in sorted(hyd_nums):
        hyd_sk, hyd_sv, hyd_fb, hyd_dc, hyd_dig = hyd_st[hyd_iid]
        hyd_res[hyd_iid] = SluiceGateResolvedSignal(
            sluice_id=hyd_iid,
            hyd_canon_val=hyd_nums[hyd_iid],
            hyd_obs_unit=_HYD_PRI_UNIT,
            hyd_zscore=hyd_zmap.get(hyd_iid, 0.0),
            hyd_src_kind=hyd_sk,
            hyd_schema_ver=hyd_sv,
            hyd_fb_reason=hyd_fb,
            hyd_decay=hyd_dc,
            hyd_feature_digest=hyd_dig,
        )
    return hyd_res
