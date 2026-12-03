import math
from typing import Dict, List, Sequence, Tuple

from hydrogate.sluice_catalog.contracts import SluiceGateCatalogItem
from hydrogate.gate_recall.contracts import SluiceGateRecallHit
from hydrogate.flow_feature_bridge.contracts import SluiceGateResolvedSignal
from hydrogate.irrigation_scorer.contracts import SluiceGateRankedEntry

# 排序分档精度与特征 canonical 量化精度（1e-6 m3/h）对齐：
# 同一笔流量在 L/s 与 m3/h 两种单位下经 Decimal 换算后的舍入噪声只可能落在
# 1e-6 量级，分档 + 闸口主键兜底可保证推荐顺序不被舍入误差翻动。
HYD_SCORE_ORDER_SCALE = 1_000_000.0


def hyd_stable_softmax(hyd_logits: Sequence[float], hyd_temp: float = 1.0) -> List[float]:
    if not hyd_logits:
        return []
    hyd_t = max(1e-6, float(hyd_temp))
    hyd_sc = [float(x) / hyd_t for x in hyd_logits]
    hyd_pk = max(hyd_sc)
    hyd_ex = [math.exp(x - hyd_pk) for x in hyd_sc]
    hyd_dn = sum(hyd_ex)
    if hyd_dn <= 0.0:
        return [1.0 / len(hyd_logits) for _ in hyd_logits]
    return [v / hyd_dn for v in hyd_ex]


def hyd_score_order_key(hyd_score: float, hyd_sluice_id: str) -> Tuple[float, str]:
    """舍入无关的稳定排序键：分数按 1e-6 分档降序，同档以闸口主键升序兜底。"""
    hyd_bucket = math.floor(float(hyd_score) * HYD_SCORE_ORDER_SCALE + 0.5) / HYD_SCORE_ORDER_SCALE
    return (-hyd_bucket, hyd_sluice_id)


def hyd_select_entries(
    hyd_hits: Sequence[SluiceGateRecallHit],
    hyd_imap: Dict[str, SluiceGateCatalogItem],
    hyd_smap: Dict[str, SluiceGateResolvedSignal],
    hyd_limit: int,
) -> List[SluiceGateRankedEntry]:
    hyd_sc: List[Tuple[float, SluiceGateCatalogItem, SluiceGateRecallHit, SluiceGateResolvedSignal]] = []
    for hyd_hit in hyd_hits:
        gate_unit = hyd_imap[hyd_hit.sluice_id]
        hyd_sig = hyd_smap[hyd_hit.sluice_id]
        hyd_tp = hyd_hit.hyd_tier * 0.25
        hyd_val = (hyd_hit.hyd_rrf * 32.0) + (gate_unit.hyd_base_score * 1.2) + max(-0.4, min(0.4, hyd_sig.hyd_zscore * 0.15)) - hyd_tp
        hyd_sc.append((hyd_val, gate_unit, hyd_hit, hyd_sig))
    hyd_sc.sort(key=lambda r: hyd_score_order_key(r[0], r[1].sluice_id))
    hyd_prs = hyd_stable_softmax([r[0] for r in hyd_sc], hyd_temp=1.0)
    hyd_res: List[SluiceGateRankedEntry] = []
    for hyd_idx, (hyd_val, gate_unit, hyd_hit, hyd_sig) in enumerate(hyd_sc[:hyd_limit]):
        hyd_rsn = "HYD_RELAXED_RANKED" if hyd_hit.hyd_tier > 0 else "HYD_DIRECT_RANKED"
        hyd_res.append(
            SluiceGateRankedEntry(
                sluice_id=gate_unit.sluice_id,
                sluice_title=gate_unit.sluice_title,
                canal_branch=gate_unit.canal_branch,
                hyd_score=hyd_val,
                hyd_prob=hyd_prs[hyd_idx],
                hyd_sig_val=hyd_sig.hyd_canon_val,
                hyd_sig_src=hyd_sig.hyd_src_kind,
                hyd_fb_reason=hyd_sig.hyd_fb_reason,
                hyd_dec_reason=hyd_rsn,
                hyd_feature_digest=hyd_sig.hyd_feature_digest,
                hyd_feature_version=int(hyd_sig.hyd_feature_version or 0),
                hyd_feature_schema=hyd_sig.hyd_schema_ver,
            )
        )
    return hyd_res
