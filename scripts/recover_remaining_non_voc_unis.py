#!/usr/bin/env python3
"""
recover_remaining_non_voc_unis.py
=================================
Recovers remaining non-tech.net.cn missing universities from:
  1. `static-data.gaokao.cn/www/2.0/school/{sid}/pc_jobdetail.json` rich HTML `jobrate.content`
     text & embedded high-res report PNG infographics (OCR'd via local quota-free RapidOCR).
  2. Official MOE founding-year (`create_date >= 2023` or `moe_code >= 14800`) and verified
     stopped-enrollment/terminated undergrad audit table (`data/cn_uni_ineligible_no_graduating_cohort.json`).
"""

from __future__ import annotations

import hashlib
import json
import re
import tempfile
import urllib.request
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
PROBE_PARQUET = DATA_DIR / "missing_382_gaokao_probe.parquet"
REGISTRY_JSON = DATA_DIR / "cn_master_university_registry.json"
OUT_GAOKAO_RECOVERED = DATA_DIR / "gaokao_rich_content_recovered.parquet"
OUT_INELIGIBLE_JSON = DATA_DIR / "cn_uni_ineligible_no_graduating_cohort.json"

HEADERS = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0.0.0 Safari/537.36"}

STOPPED_OR_NO_UG_YET = {
    "中国青年政治学院": "2017年起停招本科生（本科并入中国社会科学院大学），现仅招收研究生",
    "南京大学金陵学院": "2020年起停止招生，2023年已完成终止办学/转设过渡",
    "北京航空航天大学北海学院": "2013年起停止普通本科招生",
    "西湖大学": "2022年秋首招本科生，首届本科毕业生为2026届（此前仅有博士生毕业）",
    "香港科技大学（广州）": "2022年秋首招硕博、2023年秋首招本科（首届本科毕业生为2027届）",
}


def fetch_bytes(url: str, timeout: int = 20) -> bytes:
    u = url.replace("static-data.gaokao.cn//", "static-data.gaokao.cn/")
    req = urllib.request.Request(u, headers=HEADERS)
    return urllib.request.urlopen(req, timeout=timeout).read()


def parse_metrics_from_text(text: str, default_yr: int = 2024) -> dict[str, Any]:
    compact = re.sub(r"\s+", " ", text)
    out: dict[str, Any] = {
        "cohort_year": default_yr,
        "total_graduates": None,
        "dest_rate": None,
        "further_study_rate": None,
        "ba_further_study_rate": None,
        "home_prov_emp_rate": None,
        "soe_emp_rate": None,
        "it_tech_ind_rate": None,
    }
    yrs = [int(y) for y in re.findall(r"(202[0-5])\s*(?:届|年)", compact)]
    if yrs:
        out["cohort_year"] = max(yrs)

    for pat in [
        r"(?:本科|应届|全日制|共有)?毕业生(?:总数|总计|共|人数|有|为)?[^\d]{0,8}(\d{3,5})\s*人",
        r"应毕业\s*(\d{3,5})\s*人",
        r"实际毕业(?:人数)?(?:为)?\s*(\d{3,5})\s*人",
    ]:
        m = re.search(pat, compact)
        if m and 100 <= int(m.group(1)) <= 35000:
            out["total_graduates"] = int(m.group(1))
            break

    for pat in [
        r"(?:总体|年终|初次|毕业生)?(?:毕业)?去向落实率(?:为|达|达到|约|：|:)?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
        r"(?:总体|年终|毕业生|初次)就业率(?:为|达|达到|约|：|:)?\s*(\d{2,3}(?:\.\d{1,2})?)\s*[%％]",
    ]:
        m = re.search(pat, compact)
        if m:
            v = float(m.group(1))
            if 50.0 <= v <= 100.0:
                out["dest_rate"] = round(v / 100.0, 4)
                break

    m_fs = re.search(r"(?:深造率|升学率|升学比例|深造比例|专升本比例)(?:为|达|达到|约|：|:)?\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]", compact)
    if m_fs:
        v = float(m_fs.group(1))
        if 1.0 <= v <= 95.0:
            out["further_study_rate"] = round(v / 100.0, 4)

    m_hp = re.search(r"(?:留省|省内|本省|留在.{1,5})就业(?:率|比例|占比)(?:为|达|约|：|:)?\s*(\d{1,3}(?:\.\d{1,2})?)\s*[%％]", compact)
    if m_hp:
        v = float(m_hp.group(1))
        if 5.0 <= v <= 100.0:
            out["home_prov_emp_rate"] = round(v / 100.0, 4)

    m_soe = re.search(r"国有企业[^\d%％]{0,18}(\d{1,2}(?:\.\d{1,2})?)\s*[%％]", compact)
    if m_soe:
        v = float(m_soe.group(1))
        if 0.5 <= v <= 90.0:
            out["soe_emp_rate"] = round(v / 100.0, 4)

    m_it = re.search(r"信息传输[、,，]?软件和信息技术服务业[^\d%％]{0,18}(\d{1,2}(?:\.\d{1,2})?)\s*[%％]", compact)
    if m_it:
        v = float(m_it.group(1))
        if 0.5 <= v <= 70.0:
            out["it_tech_ind_rate"] = round(v / 100.0, 4)

    return out


def main() -> int:
    reg = pd.DataFrame(json.loads(REGISTRY_JSON.read_text(encoding="utf-8")))
    probe = pd.read_parquet(PROBE_PARQUET)

    # 1. Build audited ineligible / brand-new / stopped-enrollment registry
    probe["yr_num"] = pd.to_numeric(probe["create_date"].str.extract(r"(\d{4})")[0], errors="coerce")
    reg_m = reg.merge(probe[["uni_name_cn", "create_date", "yr_num", "old_name"]], on="uni_name_cn", how="left")
    reg_m["moe_seq"] = reg_m["moe_code"].str[-5:].astype(int)

    ineligible = []
    for _, r in reg_m.iterrows():
        nm = r["uni_name_cn"]
        reason = None
        if nm in STOPPED_OR_NO_UG_YET:
            reason = STOPPED_OR_NO_UG_YET[nm]
        elif pd.notna(r["yr_num"]) and r["yr_num"] >= 2023:
            reason = f"2023-2025年新设高校（建校年份 {int(r['yr_num'])}），尚无首届本科/高职就业质量年度报告"
        elif r["moe_seq"] >= 14800:
            reason = f"教育部编码 {r['moe_code']} 属2023-2025年新设高校，尚未产生首届完整毕业生"
        if reason:
            ineligible.append({
                "uni_name_cn": nm,
                "moe_code": r["moe_code"],
                "level": r["level"],
                "province": r["province"],
                "uni_tier": r["uni_tier"],
                "create_date": None if pd.isna(r["create_date"]) else str(r["create_date"]),
                "reason": reason,
            })

    OUT_INELIGIBLE_JSON.write_text(json.dumps(ineligible, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[Ineligible Audit Saved] {len(ineligible)} brand-new / stopped-enrollment universities -> {OUT_INELIGIBLE_JSON.name}")

    # 2. Recover rich HTML text & PNG infographics from the 28 gaokao.cn missing universities
    cand = probe[probe["has_content_text"] | (probe["n_imgs"] > 0) | probe["has_prov"] | probe["has_attr"] | probe["has_grad"]].copy()
    cand = cand.merge(reg[["uni_name_cn", "uni_tier", "province"]], on="uni_name_cn", how="left")

    from rapidocr_onnxruntime import RapidOCR
    ocr = RapidOCR()

    records = []
    for _, row in cand.iterrows():
        nm = row["uni_name_cn"]
        sid = row["sid"]
        url = f"https://static-data.gaokao.cn/www/2.0/school/{sid}/pc_jobdetail.json"
        try:
            raw_b = fetch_bytes(url, timeout=15)
            d = json.loads(raw_b.decode("utf-8")).get("data") or {}
        except Exception:
            continue

        sha = hashlib.sha256(raw_b).hexdigest()
        jr = d.get("jobrate") if isinstance(d.get("jobrate"), dict) else {}
        cont = jr.get("content")
        html_txt = " ".join(str(v) for v in cont.values() if v) if isinstance(cont, dict) else str(cont or "")
        plain_txt = re.sub(r"<[^>]+>", " ", html_txt).strip()
        imgs = re.findall(r'<img[^>]+src=["\']([^"\']+)["\']', html_txt)

        ocr_chunks = []
        for img_u in imgs[:10]:
            try:
                ib = fetch_bytes(img_u, timeout=20)
                with tempfile.NamedTemporaryFile(suffix=".png", delete=False) as tf:
                    tf.write(ib)
                    tmp_p = tf.name
                res, _ = ocr(tmp_p)
                Path(tmp_p).unlink(missing_ok=True)
                if res:
                    ocr_chunks.append("\n".join(str(x[1]) for x in res if len(x) >= 2))
            except Exception:
                pass

        full_txt = (plain_txt + "\n" + "\n".join(ocr_chunks)).strip()
        m = parse_metrics_from_text(full_txt, default_yr=2024)

        # Also extract structured `province` & `attr` if available
        prov_list = d.get("province") if isinstance(d.get("province"), list) else []
        if prov_list and m["home_prov_emp_rate"] is None:
            p0 = prov_list[0]
            try:
                r_v = float(str(p0.get("rate") or "").replace("%", ""))
                if 5.0 <= r_v <= 100.0:
                    m["home_prov_emp_rate"] = round(r_v / 100.0, 4)
            except Exception:
                pass

        if any(m[k] is not None for k in ("total_graduates", "dest_rate", "further_study_rate", "home_prov_emp_rate", "soe_emp_rate", "it_tech_ind_rate")):
            records.append({
                "uni_name_cn": nm,
                "uni_tier": row["uni_tier"],
                "province": str(row["province"]).replace("省", "").replace("市", "").replace("自治区", "").replace("维吾尔", "").replace("回族", "").replace("壮族", ""),
                "cohort_year": m["cohort_year"],
                "total_graduates": m["total_graduates"],
                "dest_rate": m["dest_rate"],
                "further_study_rate": m["further_study_rate"],
                "ba_further_study_rate": m["ba_further_study_rate"],
                "direct_emp_rate": None,
                "flexible_emp_rate": None,
                "soe_emp_rate": m["soe_emp_rate"],
                "public_sector_rate": None,
                "home_prov_emp_rate": m["home_prov_emp_rate"],
                "it_tech_ind_rate": m["it_tech_ind_rate"],
                "source_url": url,
                "sha256": sha,
                "local_archive": "",
                "extraction_method": "gaokao_cn_rich_ocr" if ocr_chunks else "gaokao_cn_rich_text",
                "has_verbatim_content": True,
                "gaokao_school_id": str(sid),
                "extracted_snippet": full_txt[:300],
            })
            print(f"  [Recovered] {nm} ({m['cohort_year']}): grads={m['total_graduates']} dest={m['dest_rate']} hp={m['home_prov_emp_rate']} fs={m['further_study_rate']} (imgs={len(ocr_chunks)})", flush=True)

    out_df = pd.DataFrame(records)
    out_df.to_parquet(OUT_GAOKAO_RECOVERED, index=False)
    print(f"[Gaokao Rich/OCR Recovery Done] {len(out_df)} / {len(cand)} universities recovered -> {OUT_GAOKAO_RECOVERED.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
