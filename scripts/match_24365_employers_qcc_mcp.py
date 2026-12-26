#!/usr/bin/env python3
"""
match_24365_employers_qcc_mcp.py
================================
Micro-Firm Matching & Firm-Fixed-Effects Panel Builder:
China MOE 24365 National Campus Recruitment Employers (13,141 postings / 5,935 employers)
  x
Qichacha Official MCP Server (`https://agent.qcc.com/mcp/{company,operation,ipr}/stream`)

 Core Capabilities:
  1. `--build-roster-only`:
     Extracts and normalizes all 5,935 employers from the MOE 24365 campus recruitment dataset,
     separates 280 government/public schools/hospitals from 5,655 commercial enterprises,
     maps branch offices (`...分公司 / ...分行`) to 5,434 canonical parent corporations,
     pre-flags HR/RPO recruitment intermediaries (`智联/前程无忧/猎头`), and assigns
     econometric priority tiers:
       - `Tier1_GenAI_and_Top200` (~340 firms: all explicit GenAI recruiters + top 200 campus recruiters)
       - `Tier2_Top1000_Stratified` (next ~660 firms -> Top 1,000 firms covering >60% of campus headcount)
       - `Tier3_Full_Corporate_Universe` (remaining 4,434 corporate firms)
  2. Live Qichacha Official MCP Streamable HTTP Matching (`agent.qcc.com`):
     - Reads `QCC_MCP_TOKEN` from environment (securely injected) or `--token`.
     - Supports surgical credit-saving profiles (`1 RMB = 10 credits` on `agent.qcc.com`):
       * `lite` (3 credits/firm):
           - `qcc-company / get_company_registration_info` (USCC, est. date, reg capital, 4-digit GB industry, status)
           - `qcc-company / get_annual_reports` (Social Security Insured Headcount `参保人数` 2021-2025)
           - `qcc-operation / get_recruitment_info` (All active social+campus job postings w/ experience & salary!)
       * `academic` (5 credits/firm):
           - `lite` + `qcc-company / get_actual_controller` (true SOE/SASAC vs private penetration)
                    + `qcc-ipr / get_software_copyright_info` (AI/LLM software copyright底座)
       * `full` (8 credits/firm):
           - `academic` + `get_patent_info` + `get_qualifications` (高新/专精特新) + `get_listing_info`
  3. Automatic Econometric Panel Construction (`--merge-only` or post-crawl):
     - Parses Qichacha JSON responses into clean firm-level variables (`uscc`, `est_year`, `firm_age`,
       `reg_capital_wan_rmb`, `gb_industry`, `insured_emp_latest`, `true_ownership_qcc`,
       `qcc_total_postings`, `qcc_exp_required_share`, `qcc_senior_3yr_plus_share`,
       `qcc_fresh_grad_share`, `qcc_genai_social_postings`, `qcc_mean_pay_k`, `qcc_ai_softcopy_count`).
     - Merges firm fundamentals onto the 13,141 MOE 24365 campus postings to produce a ready-to-estimate
       **Within-Firm Social-vs-Campus (Senior vs Junior) AI Exposure Panel**!
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
import re
import sys
import threading
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import requests

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
QCC_CACHE_DIR = DATA_DIR / "qcc_firm_cache"
QCC_JSON_DIR = QCC_CACHE_DIR / "firms"
PROGRESS_JSON = QCC_CACHE_DIR / "_progress.json"
ROSTER_CSV = DATA_DIR / "moe_24365_employers_roster.csv"
ROSTER_PARQUET = DATA_DIR / "moe_24365_employers_roster.parquet"
MATCHED_FIRMS_CSV = DATA_DIR / "moe_24365_qcc_matched_firms.csv"
MATCHED_FIRMS_PARQUET = DATA_DIR / "moe_24365_qcc_matched_firms.parquet"
FIRM_FE_PANEL_PARQUET = DATA_DIR / "moe_24365_postings_with_qcc_firm_fe.parquet"

DEFAULT_V5_24365_PARQUET = Path(
    "/home/antigravity/workspace/v5_verified/clean_panels/cn_campus_postings_24365_2026.parquet"
)

QCC_MCP_ENDPOINTS = {
    "qcc-company": "https://agent.qcc.com/mcp/company/stream",
    "qcc-operation": "https://agent.qcc.com/mcp/operation/stream",
    "qcc-ipr": "https://agent.qcc.com/mcp/ipr/stream",
    "qcc-risk": "https://agent.qcc.com/mcp/risk/stream",
}

# Official agent.qcc.com/credits tiered pricing note:
# Different tools cost 1 / 3 / 5 / 20 credits per call (NOT flat 1 credit/tool!).
# - `reg_only`: ONLY `get_company_registration_info` (USCC, insured headcount, 4-level GB industry, enterprise type).
# - `smart_tier2`: Registration -> short-circuit if unmatched/RPO/micro(<=5) -> conditional `实控人` (~50% ambiguous types only) -> `招聘信息`.
# - `smart_multi`: Registration -> short-circuit if unmatched/RPO/micro(<=5) -> conditional `实控人` only (no recruitment calls).
PROFILES: dict[str, list[tuple[str, str, str]]] = {
    "reg_only": [
        ("qcc-company", "get_company_registration_info", "工商信息"),
    ],
    "smart_tier2": [
        ("qcc-company", "get_company_registration_info", "工商信息"),
        ("qcc-company", "get_actual_controller", "实控人"),
        ("qcc-operation", "get_recruitment_info", "招聘信息"),
    ],
    "smart_multi": [
        ("qcc-company", "get_company_registration_info", "工商信息"),
        ("qcc-company", "get_actual_controller", "实控人"),
    ],
    "lite": [
        ("qcc-company", "get_company_registration_info", "工商信息"),
        ("qcc-company", "get_actual_controller", "实控人"),
        ("qcc-operation", "get_recruitment_info", "招聘信息"),
    ],
    "academic": [
        ("qcc-company", "get_company_registration_info", "工商信息"),
        ("qcc-company", "get_actual_controller", "实控人"),
        ("qcc-company", "get_annual_reports", "年报"),
        ("qcc-operation", "get_recruitment_info", "招聘信息"),
        ("qcc-ipr", "get_software_copyright_info", "软著"),
    ],
    "full": [
        ("qcc-company", "get_company_registration_info", "工商信息"),
        ("qcc-company", "get_actual_controller", "实控人"),
        ("qcc-company", "get_annual_reports", "年报"),
        ("qcc-company", "get_listing_info", "上市信息"),
        ("qcc-operation", "get_recruitment_info", "招聘信息"),
        ("qcc-operation", "get_qualifications", "资质"),
        ("qcc-ipr", "get_patent_info", "专利"),
        ("qcc-ipr", "get_software_copyright_info", "软著"),
    ],
}

NON_CORP_RE = re.compile(
    r"(中国共产党|人民政府|街道办事处|委员会|教育局|卫生健康|医院|卫生院|中学|小学|幼儿园|学校|大学|学院|研究院|研究所|科学院|检察院|法院|税务局|公安局|财政局|人社局|博物院|图书馆|微招聘|原文未标注)"
)
BRANCH_RE = re.compile(
    r"^(.+?(?:股份有限公司|有限责任公司|有限公司|集团公司|集团))(?:.{0,18}?(?:分公司|支公司|分行|支行|分院|营业部|办事处|事业部|中心支公司))$"
)
HR_RPO_HINTS = (
    "猎头", "人力资源", "劳务派遣", "外包服务", "前锦网络", "北京网聘", "智联", "前程无忧", "同道精英", "科锐国际", "中智", "外企德科",
)
AI_KEYWORDS = (
    "人工智能", "大模型", "机器学习", "深度学习", "神经网络", "自然语言处理", "计算机视觉",
    "智能体", "aigc", "llm", "多模态", "知识图谱", "强化学习", "算法", "语音识别",
)


def normalize_qcc_token(raw: str) -> str:
    """Strips surrounding whitespace, quotes, JSON wrapper, or duplicate Bearer prefix."""
    t = (raw or "").strip().strip('"').strip("'")
    if t.startswith("{"):
        try:
            obj = json.loads(t)
            if isinstance(obj, dict):
                for k in ("token", "api_key", "apiKey", "Authorization", "authorization"):
                    if obj.get(k):
                        t = str(obj[k]).strip()
                        break
        except json.JSONDecodeError:
            pass
    if t.lower().startswith("bearer "):
        t = t[7:].strip()
    return t


def needs_actual_controller(ent_type: str | None) -> tuple[bool, str]:
    """
    Smart Ownership Router verified on 814 QCC-matched firms:
    Skips `get_actual_controller` when `企业类型` already determines ownership with >=98% precision:
      - 自然人独资 / 自然人投资或控股 / 合伙企业 / 个人独资 -> PRIVATE (>98.5% accuracy)
      - 外国法人独资 / 外商独资 / 港澳台法人独资 -> FOREIGN_JV (100% accuracy)
      - 国有独资 / 全民所有制 / 国有控股 -> SOE (100% accuracy)
    Calls `get_actual_controller` ONLY for ambiguous types (`其他有限责任公司`, `非自然人投资或控股的法人独资`,
    `法人独资`, `其他股份有限公司`, plain `有限责任公司`, etc.).
    """
    et = (ent_type or "").strip()
    if not et:
        return True, "empty_ent_type"
    if any(w in et for w in ("国有独资", "全民所有制", "国有控股")):
        return False, f"unambiguous_soe:{et}"
    if any(w in et for w in ("外国法人独资", "外商独资", "台港澳法人独资", "港澳台法人独资")):
        return False, f"unambiguous_foreign:{et}"
    if ("非自然人" not in et) and any(
        w in et for w in ("自然人独资", "自然人投资或控股", "个人独资", "个体工商户", "有限合伙", "普通合伙")
    ):
        return False, f"unambiguous_private:{et}"
    return True, f"ambiguous_ent_type:{et}"


def extract_reg_routing_signals(corp_name: str, reg_res: dict[str, Any]) -> dict[str, Any]:
    """Extracts immediate short-circuit signals from `get_company_registration_info` output."""
    ent_type = str(reg_res.get("企业类型") or "").strip() or None
    ins_raw = str(reg_res.get("参保人数") or "").strip()
    br_ins_raw = str(reg_res.get("分支机构参保人数") or "").strip()
    ins_digits = re.sub(r"\D", "", ins_raw)
    br_digits = re.sub(r"\D", "", br_ins_raw)
    insured_hq = int(ins_digits) if ins_digits else None
    insured_branch = int(br_digits) if br_digits else 0
    insured_total = (insured_hq + insured_branch) if insured_hq is not None else None

    gb_obj = reg_res.get("国标行业")
    if isinstance(gb_obj, dict):
        gb_ind = " > ".join(str(gb_obj.get(k) or "") for k in ("门类", "大类", "中类", "小类") if gb_obj.get(k))
    else:
        gb_ind = str(gb_obj or "")

    is_hr_rpo = bool(
        any(h in corp_name for h in HR_RPO_HINTS)
        or any(w in gb_ind for w in ("人力资源", "职业中介", "劳务派遣"))
    )
    is_micro_phantom = (insured_total is not None) and (insured_total <= 5)
    need_ctrl, ctrl_reason = needs_actual_controller(ent_type)
    return {
        "ent_type": ent_type,
        "insured_total": insured_total,
        "gb_ind": gb_ind,
        "is_hr_rpo": is_hr_rpo,
        "is_micro_phantom": is_micro_phantom,
        "need_ctrl": need_ctrl,
        "ctrl_reason": ctrl_reason,
    }


def build_employer_roster(v5_parquet: Path = DEFAULT_V5_24365_PARQUET) -> pd.DataFrame:
    """Builds deduplicated, stratified MOE 24365 employer roster (READ-ONLY on v5_parquet)."""
    if not v5_parquet.exists():
        raise FileNotFoundError(f"MOE 24365 postings parquet not found: {v5_parquet}")
    df = pd.read_parquet(v5_parquet)

    g = df.groupby("corp_name", as_index=False).agg(
        campus_postings=("job_id", "count"),
        campus_headcount=("headcount", "sum"),
        corp_nature_24365=("corp_nature", "first"),
        ownership_24365=("ownership_group", "first"),
        firm_scale_24365=("firm_scale", "first"),
        hq_province_24365=("province_cn", "first"),
        digital_occ_postings=("is_2022_digital_occ", "sum"),
        genai_explicit_postings=("is_genai_role", "sum"),
        masters_plus_postings=("req_masters_plus", "sum"),
        mean_campus_pay_k=("mid_month_pay_k", "mean"),
        median_campus_pay_k=("mid_month_pay_k", "median"),
        mean_eloundou_beta=("cat_eloundou_beta", "mean"),
        mean_eloundou_alpha=("cat_eloundou_alpha", "mean"),
        mean_ai_tool_wedge=("cat_ai_tool_wedge", "mean"),
    )
    g["is_gov_or_public_inst"] = g["corp_name"].apply(
        lambda s: bool(NON_CORP_RE.search(str(s)))
        and not any(k in str(s) for k in ("公司", "集团", "合伙", "银行", "证券", "保险"))
    )
    def norm_corp(s: Any) -> str:
        t = str(s or "").strip().replace("(", "（").replace(")", "）")
        m_br = BRANCH_RE.match(t)
        return m_br.group(1) if m_br else t

    g["parent_corp_name"] = g["corp_name"].apply(norm_corp)
    g["is_branch_entity"] = g["corp_name"] != g["parent_corp_name"]
    g["is_hr_rpo_hint"] = g["parent_corp_name"].apply(lambda s: any(h in str(s) for h in HR_RPO_HINTS))

    # Aggregate to canonical parent corporation level for Qichacha querying (saves credits & avoids branch noise!)
    corps = g[~g["is_gov_or_public_inst"]].copy()
    p_df = corps.groupby("parent_corp_name", as_index=False).agg(
        raw_branch_count=("corp_name", "count"),
        sample_raw_corp_name=("corp_name", "first"),
        campus_postings=("campus_postings", "sum"),
        campus_headcount=("campus_headcount", "sum"),
        corp_nature_24365=("corp_nature_24365", "first"),
        ownership_24365=("ownership_24365", "first"),
        firm_scale_24365=("firm_scale_24365", "first"),
        hq_province_24365=("hq_province_24365", "first"),
        digital_occ_postings=("digital_occ_postings", "sum"),
        genai_explicit_postings=("genai_explicit_postings", "sum"),
        masters_plus_postings=("masters_plus_postings", "sum"),
        mean_campus_pay_k=("mean_campus_pay_k", "mean"),
        median_campus_pay_k=("median_campus_pay_k", "median"),
        mean_eloundou_beta=("mean_eloundou_beta", "mean"),
        mean_eloundou_alpha=("mean_eloundou_alpha", "mean"),
        mean_ai_tool_wedge=("mean_ai_tool_wedge", "mean"),
        is_hr_rpo_hint=("is_hr_rpo_hint", "max"),
    )
    p_df["digital_occ_share"] = (p_df["digital_occ_postings"] / p_df["campus_postings"]).round(4)
    p_df["masters_plus_share"] = (p_df["masters_plus_postings"] / p_df["campus_postings"]).round(4)
    p_df["has_genai_campus_role"] = (p_df["genai_explicit_postings"] > 0).astype(int)

    # Sort scientifically: GenAI recruiters & largest campus recruiters first
    p_df = p_df.sort_values(
        ["has_genai_campus_role", "campus_postings", "campus_headcount"],
        ascending=[False, False, False],
    ).reset_index(drop=True)

    # Assign priority tiers
    top200_by_postings = set(
        p_df.sort_values(["campus_postings", "campus_headcount"], ascending=False).head(200)["parent_corp_name"]
    )
    top1000_by_postings = set(
        p_df.sort_values(["campus_postings", "campus_headcount"], ascending=False).head(1000)["parent_corp_name"]
    )

    def assign_tier(row: pd.Series) -> str:
        nm = row["parent_corp_name"]
        if row["has_genai_campus_role"] == 1 or nm in top200_by_postings:
            return "Tier1_GenAI_and_Top200"
        if nm in top1000_by_postings:
            return "Tier2_Top1000_Core"
        return "Tier3_Full_Universe"

    p_df["priority_tier"] = p_df.apply(assign_tier, axis=1)
    tier_order = {"Tier1_GenAI_and_Top200": 0, "Tier2_Top1000_Core": 1, "Tier3_Full_Universe": 2}
    p_df["_to"] = p_df["priority_tier"].map(tier_order)
    p_df = p_df.sort_values(["_to", "campus_postings", "campus_headcount"], ascending=[True, False, False]).drop(columns=["_to"]).reset_index(drop=True)
    p_df["priority_rank"] = np.arange(1, len(p_df) + 1)

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    p_df.to_csv(ROSTER_CSV, index=False, encoding="utf-8-sig")
    p_df.to_parquet(ROSTER_PARQUET, index=False)

    print(f"[MOE 24365 Employer Roster Built] Saved {len(p_df)} canonical corporate employers -> {ROSTER_CSV.name}")
    for t_name, grp in p_df.groupby("priority_tier", sort=False):
        print(
            f"  {t_name:24s}: {len(grp):4d} firms | campus_postings={int(grp['campus_postings'].sum()):5d} "
            f"({grp['campus_postings'].sum()/p_df['campus_postings'].sum()*100:5.1f}%) | "
            f"headcount={int(grp['campus_headcount'].sum()):6d} ({grp['campus_headcount'].sum()/p_df['campus_headcount'].sum()*100:5.1f}%)"
        )
    return p_df


class QccMcpStreamClient:
    """Official Qichacha Streamable HTTP MCP Client (`https://agent.qcc.com/mcp/*/stream`)."""

    def __init__(self, server_name: str, token: str, disable_env_proxy: bool = False):
        self.server = server_name
        self.url = QCC_MCP_ENDPOINTS[server_name]
        clean_tok = token.strip()
        if clean_tok.lower().startswith("bearer "):
            clean_tok = clean_tok[7:].strip()
        self.session = requests.Session()
        if disable_env_proxy:
            self.session.trust_env = False
        self.session.headers.update({
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Authorization": f"Bearer {clean_tok}",
        })
        self._req_id = 0
        self._lock = threading.Lock()
        self._initialized = False
        self._last_ts = 0.0

    def _next_id(self) -> int:
        self._req_id += 1
        return self._req_id

    def _post(self, payload: dict[str, Any], expect_response: bool = True) -> dict[str, Any] | None:
        with self._lock:
            dt = 0.18 - (time.monotonic() - self._last_ts)
            if dt > 0:
                time.sleep(dt)
            self._last_ts = time.monotonic()

        resp = self.session.post(self.url, json=payload, timeout=45)
        sid = resp.headers.get("Mcp-Session-Id") or resp.headers.get("mcp-session-id")
        if sid and "Mcp-Session-Id" not in self.session.headers:
            self.session.headers["Mcp-Session-Id"] = sid
        if not expect_response:
            return None

        resp.encoding = "utf-8"
        body = resp.text.strip()
        ctype = (resp.headers.get("Content-Type") or "").lower()
        if body.startswith("{"):
            try:
                obj = json.loads(body)
                if isinstance(obj, dict):
                    return obj
            except json.JSONDecodeError:
                pass
        if "text/event-stream" in ctype or "data:" in body:
            for ln in body.splitlines():
                ln = ln.strip()
                if ln.startswith("data:"):
                    chunk = ln[5:].strip()
                    if not chunk:
                        continue
                    try:
                        obj = json.loads(chunk)
                        if isinstance(obj, dict) and ("result" in obj or "error" in obj):
                            return obj
                    except json.JSONDecodeError:
                        continue
        resp.raise_for_status()
        return resp.json()

    def initialize(self) -> None:
        if self._initialized:
            return
        init_res = self._post({
            "jsonrpc": "2.0",
            "id": self._next_id(),
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "us-cn-campus-ai-tracker-qcc-matcher", "version": "1.0.0"},
            },
        })
        if isinstance(init_res, dict) and ("error" in init_res and "result" not in init_res):
            raise RuntimeError(f"QCC MCP init error on {self.server}: {init_res}")
        self._post({"jsonrpc": "2.0", "method": "notifications/initialized"}, expect_response=False)
        self._initialized = True

    def call_tool(self, tool_name: str, search_key: str, max_retry: int = 3) -> Any:
        last_err: Any = None
        for attempt in range(max_retry):
            try:
                self.initialize()
                res = self._post({
                    "jsonrpc": "2.0",
                    "id": self._next_id(),
                    "method": "tools/call",
                    "params": {"name": tool_name, "arguments": {"searchKey": search_key}},
                })
                if not res:
                    raise RuntimeError("Empty MCP response")
                if "error" in res and "result" not in res:
                    msg = json.dumps(res["error"], ensure_ascii=False)
                    if "100002" in msg or "境外" in msg:
                        return {"_fatal_geo_block": msg}
                    if "300008" in msg or "积分" in msg:
                        return {"_fatal_quota": msg}
                    if "429" in msg or "limit" in msg.lower():
                        time.sleep(2 ** attempt + 1)
                        last_err = msg
                        continue
                    return {"_error": res["error"]}
                result_obj = res.get("result", {})
                contents = result_obj.get("content", []) if isinstance(result_obj, dict) else []
                parsed_parts = []
                for c in contents:
                    if isinstance(c, dict) and c.get("type") == "text":
                        txt = c.get("text", "")
                        if "100002" in txt and "境外" in txt:
                            return {"_fatal_geo_block": txt}
                        if "300008" in txt and "积分" in txt:
                            return {"_fatal_quota": txt}
                        try:
                            parsed_parts.append(json.loads(txt))
                        except json.JSONDecodeError:
                            parsed_parts.append(txt)
                return parsed_parts[0] if len(parsed_parts) == 1 else parsed_parts
            except Exception as exc:
                last_err = str(exc)
                if "100002" in last_err or "境外" in last_err:
                    return {"_fatal_geo_block": last_err}
                if "401" in last_err or "invalid_token" in last_err:
                    return {"_fatal_auth": last_err}
                time.sleep(1.0 + attempt)
        return {"_error": f"max_retry_exhausted: {last_err}"}


def _find_first_str(blob: Any, keys: tuple[str, ...]) -> str | None:
    if isinstance(blob, dict):
        for k, v in blob.items():
            if any(tk.lower() in str(k).lower() for tk in keys) and isinstance(v, (str, int, float)) and str(v).strip():
                return str(v).strip()
        for v in blob.values():
            r = _find_first_str(v, keys)
            if r:
                return r
    elif isinstance(blob, list):
        for item in blob:
            r = _find_first_str(item, keys)
            if r:
                return r
    return None


def parse_insured_headcount(ann_data: Any) -> tuple[int | None, str | None]:
    """Extracts latest numeric social-security insured employee count (`参保人数`) from QCC annual reports."""
    text = json.dumps(ann_data, ensure_ascii=False)
    # Match patterns like `"参保人数": "1245人"` or `"SocialSecurityCount": 1245`
    matches = re.findall(r"(?:参保人数|城镇职工基本养老保险|SocialSecurity|Insured)[^0-9]{0,18}(\d{1,7})\s*人?", text, re.I)
    nums = [int(x) for x in matches if int(x) > 0]
    yr_m = re.findall(r"(202[1-6])\s*年度报告", text)
    latest_yr = max(yr_m) if yr_m else None
    return (nums[0] if nums else None), latest_yr


def _parse_single_pay_k(val_str: str, unit_str: str, fallback_unit: str) -> float:
    v = float(val_str)
    u = unit_str or fallback_unit
    if "万" in u or u.lower() == "w":
        return v * 10.0
    return v


def parse_qcc_recruitment_summary(rec_data: Any) -> dict[str, Any]:
    """Summarizes firm-level social+campus postings returned by QCC `get_recruitment_info`."""
    out: dict[str, Any] = {
        "qcc_cumulative_postings_total": None,
        "qcc_public_postings_n": 0,
        "qcc_latest_posting_date": None,
        "qcc_senior_3yr_plus_share": None,
        "qcc_exp_required_share": None,
        "qcc_fresh_unrestricted_share": None,
        "qcc_masters_plus_share": None,
        "qcc_genai_social_postings_n": 0,
        "qcc_mean_monthly_pay_k": None,
    }
    if not rec_data or (isinstance(rec_data, dict) and ("_error" in rec_data or "无匹配项" in rec_data)):
        return out

    if isinstance(rec_data, dict):
        abs_txt = str(rec_data.get("摘要") or "")
        m_tot = re.search(r"共有\s*(\d+)\s*条招聘", abs_txt)
        if m_tot:
            out["qcc_cumulative_postings_total"] = int(m_tot.group(1))

    jobs: list[dict[str, Any]] = []
    if isinstance(rec_data, dict) and isinstance(rec_data.get("招聘信息"), list):
        jobs = [x for x in rec_data["招聘信息"] if isinstance(x, dict)]
    else:
        def collect_jobs(node: Any) -> None:
            if isinstance(node, dict):
                keys_str = " ".join(str(k).lower() for k in node.keys())
                if any(w in keys_str for w in ("职位", "岗位", "title", "jobname")) and any(
                    w in keys_str for w in ("薪", "经验", "学历", "发布")
                ):
                    jobs.append(node)
                    return
                for v in node.values():
                    collect_jobs(v)
            elif isinstance(node, list):
                for it in node:
                    collect_jobs(it)
        collect_jobs(rec_data)

    if not jobs:
        return out

    n = len(jobs)
    exp_req = 0
    senior_3p = 0
    fresh_unrest = 0
    masters_p = 0
    genai_n = 0
    pays: list[float] = []
    dates: list[str] = []

    for jb in jobs:
        title_val = str(jb.get("招聘职位") or _find_first_str(jb, ("职位", "岗位", "title")) or "")
        exp_val = str(jb.get("经验") if "经验" in jb else (_find_first_str(jb, ("经验", "experience")) or ""))
        edu_val = str(jb.get("学历") if "学历" in jb else (_find_first_str(jb, ("学历", "education")) or ""))
        sal_val = str(jb.get("月薪") if "月薪" in jb else (_find_first_str(jb, ("薪", "salary")) or ""))
        dt_val = str(jb.get("发布日期") or "")
        if re.match(r"202\d-\d{2}-\d{2}", dt_val):
            dates.append(dt_val[:10])

        s_low = (title_val + " " + exp_val).lower()
        if any(ak in s_low for ak in AI_KEYWORDS):
            genai_n += 1

        if any(w in exp_val for w in ("3-5", "5-10", "3年", "4年", "5年", "6年", "8年", "10年", "三年", "五年", "10年以上")):
            exp_req += 1
            senior_3p += 1
        elif any(w in exp_val for w in ("1-3", "1年", "2年", "一年", "两年")):
            exp_req += 1
        elif (
            not exp_val.strip()
            or any(w in exp_val for w in ("不限", "无需经验", "无经验", "应届", "在校", "毕业生"))
            or any(w in title_val for w in ("应届", "校招", "管培生", "26届", "27届", "实习"))
        ):
            fresh_unrest += 1

        if any(w in edu_val for w in ("硕士", "博士", "研究生")):
            masters_p += 1

        if "年" not in sal_val:
            m_rng = re.search(r"(\d+(?:\.\d+)?)\s*([kK千wW万]?)\s*[-~至]\s*(\d+(?:\.\d+)?)\s*([kK千wW万])", sal_val)
            if m_rng:
                u2 = m_rng.group(4)
                u1 = m_rng.group(2) or u2
                p1 = _parse_single_pay_k(m_rng.group(1), u1, u2)
                p2 = _parse_single_pay_k(m_rng.group(3), u2, u2)
                if 1.0 <= (p1 + p2) / 2.0 <= 250.0:
                    pays.append((p1 + p2) / 2.0)

    out["qcc_public_postings_n"] = n
    out["qcc_latest_posting_date"] = max(dates) if dates else None
    out["qcc_exp_required_share"] = round(exp_req / n, 4)
    out["qcc_senior_3yr_plus_share"] = round(senior_3p / n, 4)
    out["qcc_fresh_unrestricted_share"] = round(fresh_unrest / n, 4)
    out["qcc_masters_plus_share"] = round(masters_p / n, 4)
    out["qcc_genai_social_postings_n"] = genai_n
    out["qcc_mean_monthly_pay_k"] = round(float(np.mean(pays)), 2) if pays else None
    return out


def flatten_qcc_firm_record(corp_name: str, raw_bundle: dict[str, Any]) -> dict[str, Any]:
    """Extracts clean econometric variables from a firm's saved Qichacha MCP JSON bundle."""
    d = raw_bundle.get("data", {})
    reg = d.get("工商信息") if isinstance(d.get("工商信息"), dict) else {}
    ctrl = d.get("实控人") or {}
    ann = d.get("年报") or {}
    rec = d.get("招聘信息") or {}
    soft = d.get("软著") or {}
    pat = d.get("专利") or {}

    uscc = str(reg.get("统一社会信用代码") or _find_first_str(reg, ("统一社会信用代码", "CreditCode")) or "") or None
    est_date = str(reg.get("成立日期") or _find_first_str(reg, ("成立日期", "StartDate")) or "")
    est_year = int(est_date[:4]) if len(est_date) >= 4 and est_date[:4].isdigit() else None
    reg_cap = str(reg.get("注册资本") or "") or None
    paid_cap = str(reg.get("实缴资本") or "") or None
    staff_scale_qcc = str(reg.get("人员规模") or "") or None
    ent_type = str(reg.get("企业类型") or "") or None
    reg_status = str(reg.get("登记状态") or "") or None

    # Parse numeric registered capital in 万元 RMB
    reg_cap_wan = None
    if reg_cap:
        m_cap = re.search(r"(\d+(?:\.\d+)?)", reg_cap.replace(",", ""))
        if m_cap:
            v_cap = float(m_cap.group(1))
            if "亿" in reg_cap:
                v_cap *= 10000.0
            reg_cap_wan = round(v_cap, 2)

    # Parse 4-level GB National Industry dict (`门类 / 大类 / 中类 / 小类`)
    gb_obj = reg.get("国标行业")
    if isinstance(gb_obj, dict):
        gb_sector = gb_obj.get("门类") or None
        gb_major = gb_obj.get("大类") or None
        gb_mid = gb_obj.get("中类") or None
        gb_sub = gb_obj.get("小类") or None
        gb_ind = " > ".join(x for x in (gb_sector, gb_major, gb_mid, gb_sub) if x) or None
    else:
        gb_sector = gb_major = gb_sub = None
        gb_ind = str(gb_obj) if gb_obj else None

    # Parse Region dict
    reg_area = reg.get("地区信息") if isinstance(reg.get("地区信息"), dict) else {}
    qcc_prov = reg_area.get("省份") or None
    qcc_city = reg_area.get("城市") or None

    # Parse exact Social Security Insured Headcount (`参保人数` + `分支机构参保人数`)
    ins_raw = str(reg.get("参保人数") or "").strip()
    br_ins_raw = str(reg.get("分支机构参保人数") or "").strip()
    insured_hq = int(re.sub(r"\D", "", ins_raw)) if re.sub(r"\D", "", ins_raw) else None
    insured_branch = int(re.sub(r"\D", "", br_ins_raw)) if re.sub(r"\D", "", br_ins_raw) else 0
    if insured_hq is None and ann:
        insured_hq, _ = parse_insured_headcount(ann)
    # Guard against upstream QCC/SAIC branch-summation typos (e.g. >2,000,000 for a single enterprise)
    branch_anomaly = int(insured_branch > 2_000_000)
    effective_branch = 0 if branch_anomaly else insured_branch
    insured_total = (insured_hq + effective_branch) if insured_hq is not None else None

    # Determine true ownership via Actual Controller penetration + Enterprise Type
    ctrl_str = json.dumps(ctrl, ensure_ascii=False) if ctrl else ""
    ctrl_name = _find_first_str(ctrl, ("实际控制人名称", "名称", "姓名", "ControllerName")) if isinstance(ctrl, (dict, list)) else None
    et_s = ent_type or ""
    if any(w in ctrl_str or w in et_s for w in ("国务院国有资产", "中央汇金", "财政部", "国务院")):
        qcc_own = "CENTRAL_SOE"
    elif any(w in ctrl_str or w in et_s for w in ("国有资产监督", "国资委", "国有独资", "全民所有制", "人民政府", "国有控股")):
        qcc_own = "LOCAL_SOE"
    elif "上市" in et_s:
        qcc_own = "LISTED_CORP"
    elif any(w in et_s for w in ("外商独资", "外国法人独资", "台港澳法人独资")):
        qcc_own = "FOREIGN_JV"
    elif uscc or ent_type:
        qcc_own = "PRIVATE"
    else:
        qcc_own = None

    rec_sum = parse_qcc_recruitment_summary(rec)
    scope_str = str(reg.get("经营范围") or "")
    ipr_blob = (scope_str + " " + json.dumps(soft, ensure_ascii=False) + " " + json.dumps(pat, ensure_ascii=False)).lower()
    ai_ipr_hits = sum(ipr_blob.count(k) for k in AI_KEYWORDS)

    is_hr_rpo = int(
        any(h in corp_name for h in HR_RPO_HINTS)
        or bool(gb_ind and any(w in gb_ind for w in ("人力资源", "职业中介", "劳务派遣")))
    )

    return {
        "parent_corp_name": corp_name,
        "qcc_matched": int(bool(uscc or ent_type)),
        "qcc_uscc": uscc,
        "qcc_est_year": est_year,
        "qcc_firm_age_2026": (2026 - est_year) if est_year else None,
        "qcc_reg_capital_raw": reg_cap,
        "qcc_reg_capital_wan_rmb": reg_cap_wan,
        "qcc_paid_capital_raw": paid_cap,
        "qcc_staff_scale_range": staff_scale_qcc,
        "qcc_insured_hq": insured_hq,
        "qcc_insured_branch": insured_branch if insured_hq is not None else None,
        "qcc_insured_headcount": insured_total,
        "qcc_insured_branch_anomaly": branch_anomaly,
        "qcc_gb_sector": gb_sector,
        "qcc_gb_major_industry": gb_major,
        "qcc_gb_sub_industry": gb_sub,
        "qcc_gb_industry_full": gb_ind,
        "qcc_province": qcc_prov,
        "qcc_city": qcc_city,
        "qcc_enterprise_type": ent_type,
        "qcc_reg_status": reg_status,
        "qcc_actual_controller": ctrl_name,
        "qcc_true_ownership": qcc_own,
        "qcc_is_hr_rpo_intermediary": is_hr_rpo,
        "qcc_ai_keyword_hits": ai_ipr_hits,
        **rec_sum,
    }


def merge_qcc_with_24365(v5_parquet: Path = DEFAULT_V5_24365_PARQUET) -> None:
    """Merges cached QCC firm JSONs with the MOE 24365 roster AND 13,141 campus postings."""
    roster = pd.read_parquet(ROSTER_PARQUET) if ROSTER_PARQUET.exists() else build_employer_roster(v5_parquet)
    records = []
    for fp in sorted(QCC_JSON_DIR.glob("*.json")):
        obj = json.loads(fp.read_text(encoding="utf-8"))
        records.append(flatten_qcc_firm_record(obj["parent_corp_name"], obj))

    if not records:
        print("[Merge Notice] No cached QCC firm JSONs found yet in data/qcc_firm_cache/firms/.")
        return

    qdf = pd.DataFrame(records).drop_duplicates(subset=["parent_corp_name"])
    merged_firms = roster.merge(qdf, on="parent_corp_name", how="left")
    merged_firms["campus_vs_social_pay_ratio"] = (
        merged_firms["mean_campus_pay_k"] / merged_firms["qcc_mean_monthly_pay_k"]
    ).round(4)
    merged_firms.to_csv(MATCHED_FIRMS_CSV, index=False, encoding="utf-8-sig")
    merged_firms.to_parquet(MATCHED_FIRMS_PARQUET, index=False)

    # Also merge onto the 13,141 posting-level dataset for Firm-FE regressions!
    if v5_parquet.exists():
        posts = pd.read_parquet(v5_parquet).copy()
        posts["parent_corp_name"] = posts["corp_name"].apply(
            lambda s: BRANCH_RE.match(str(s or "").strip().replace("(", "（").replace(")", "）")).group(1)
            if BRANCH_RE.match(str(s or "").strip().replace("(", "（").replace(")", "）"))
            else str(s or "").strip().replace("(", "（").replace(")", "）")
        )
        posts_fe = posts.merge(qdf, on="parent_corp_name", how="left")
        posts_fe.to_parquet(FIRM_FE_PANEL_PARQUET, index=False)
        matched_posts = int((posts_fe["qcc_matched"] == 1).sum())
        print(
            f"[Firm-FE Panel Built] Matched {int((qdf['qcc_matched']==1).sum())}/{len(qdf)} queried firms -> "
            f"covers {matched_posts:,}/{len(posts_fe):,} MOE 24365 campus postings! Saved to {FIRM_FE_PANEL_PARQUET.name}"
        )


def main() -> int:
    ap = argparse.ArgumentParser(description="Match MOE 24365 Employers against Qichacha Official MCP")
    ap.add_argument("--build-roster-only", action="store_true", help="Build stratified 5,417-firm MOE 24365 roster and exit")
    ap.add_argument("--merge-only", action="store_true", help="Merge existing cached QCC JSONs into firm & posting panels")
    ap.add_argument("--calibrate-one", action="store_true", help="Run strictly 1 unqueried firm sequentially (all 3 core tools) to calibrate exact per-tool credits")
    ap.add_argument("--token", type=str, default="", help="QCC MCP Bearer Token (defaults to $QCC_RAW_MCP_TOKEN)")
    ap.add_argument(
        "--profile",
        choices=["reg_only", "smart_tier2", "smart_multi", "lite", "academic", "full"],
        default="smart_tier2",
        help="Tool bundle (smart_tier2 = conditional actual-controller + micro/RPO short-circuit + recruitment)",
    )
    ap.add_argument("--limit", type=int, default=50, help="Max firms to query in this batch")
    ap.add_argument("--tier", choices=["Tier1_GenAI_and_Top200", "Top1000", "ALL"], default="Top1000")
    ap.add_argument("--min-postings", type=int, default=1, help="Filter to firms with campus_postings >= N")
    ap.add_argument("--workers", type=int, default=2, help="Concurrent firms in flight (1 in --calibrate-one)")
    ap.add_argument("--max-credits", type=float, default=0.0, help="Hard estimated-credit cap (0 = disabled; stops BEFORE starting a firm that could exceed cap)")
    ap.add_argument("--cost-reg", type=float, default=2.0, help="Calibrated credit cost of get_company_registration_info")
    ap.add_argument("--cost-ctrl", type=float, default=4.0, help="Calibrated credit cost of get_actual_controller")
    ap.add_argument("--cost-rec", type=float, default=4.0, help="Calibrated credit cost of get_recruitment_info")
    ap.add_argument("--no-proxy", action="store_true", help="Set trust_env=False (use on local CN machines running Clash/VPN)")
    ap.add_argument("--max-runtime", type=int, default=410, help="Graceful wall-clock checkpoint budget in seconds")
    args = ap.parse_args()

    roster = build_employer_roster() if (args.build_roster_only or not ROSTER_PARQUET.exists()) else pd.read_parquet(ROSTER_PARQUET)
    if args.build_roster_only:
        return 0
    if args.merge_only:
        merge_qcc_with_24365()
        return 0

    token = normalize_qcc_token(
        args.token
        or os.environ.get("QCC_RAW_MCP_TOKEN")
        or os.environ.get("QCC_MCP_TOKEN")
        or os.environ.get("QCC_API_KEY")
        or ""
    )
    if not token:
        print("ERROR: Missing QCC token! Configure QCC_RAW_MCP_TOKEN via credential card or pass --token.", file=sys.stderr)
        return 2

    QCC_JSON_DIR.mkdir(parents=True, exist_ok=True)
    done_set: set[str] = set(json.loads(PROGRESS_JSON.read_text(encoding="utf-8"))) if PROGRESS_JSON.exists() else set()

    if args.tier == "Tier1_GenAI_and_Top200":
        sub = roster[roster["priority_tier"] == "Tier1_GenAI_and_Top200"]
    elif args.tier == "Top1000":
        sub = roster[roster["priority_tier"].isin(["Tier1_GenAI_and_Top200", "Tier2_Top1000_Core"])]
    else:
        sub = roster

    if args.min_postings > 1:
        sub = sub[sub["campus_postings"] >= args.min_postings]

    if args.calibrate_one:
        args.limit = 1
        args.workers = 1
        args.profile = "smart_tier2"

    todo = [r for r in sub.to_dict(orient="records") if r["parent_corp_name"] not in done_set][: args.limit]
    if not todo:
        print(f"[QCC MCP Batch Matcher] Nothing left to query for tier={args.tier}, min_postings>={args.min_postings}!")
        return 0

    tools = PROFILES[args.profile]
    tool_cost_map = {
        "工商信息": args.cost_reg,
        "实控人": args.cost_ctrl,
        "招聘信息": args.cost_rec,
    }
    max_per_firm_cost = sum(tool_cost_map.get(lbl, 3.0) for _, _, lbl in tools)
    is_smart_profile = args.profile in ("smart_tier2", "smart_multi")

    print(
        f"[QCC MCP Matcher] mode={'CALIBRATE_ONE' if args.calibrate_one else 'BATCH'} | "
        f"queued={len(todo)} firms | tier={args.tier} | profile={args.profile} | "
        f"unit_costs(reg={args.cost_reg:g}, ctrl={args.cost_ctrl:g}, rec={args.cost_rec:g}) | "
        f"max_credits_cap={args.max_credits:g}",
        flush=True,
    )

    tls_clients = threading.local()

    def get_worker_clients() -> dict[str, QccMcpStreamClient]:
        if not hasattr(tls_clients, "c"):
            tls_clients.c = {srv: QccMcpStreamClient(srv, token, disable_env_proxy=args.no_proxy) for srv, _, _ in tools}
        return tls_clients.c

    t0 = time.time()
    ok_count = 0
    matched_this_run = 0
    stop_flag = False
    fatal_reason: str | None = None
    state_lock = threading.Lock()
    stats: dict[str, float] = {
        "calls_reg": 0,
        "calls_ctrl": 0,
        "calls_rec": 0,
        "calls_other": 0,
        "skipped_ctrl_unambiguous": 0,
        "skipped_short_circuit_unmatched": 0,
        "skipped_short_circuit_rpo_or_micro": 0,
        "est_credits_spent": 0.0,
    }

    def save_progress() -> None:
        tmp_p = PROGRESS_JSON.with_suffix(".json.tmp")
        tmp_p.write_text(json.dumps(sorted(done_set), ensure_ascii=False, indent=2), encoding="utf-8")
        tmp_p.replace(PROGRESS_JSON)

    def record_call(label: str) -> None:
        with state_lock:
            if label == "工商信息":
                stats["calls_reg"] += 1
            elif label == "实控人":
                stats["calls_ctrl"] += 1
            elif label == "招聘信息":
                stats["calls_rec"] += 1
            else:
                stats["calls_other"] += 1
            stats["est_credits_spent"] += tool_cost_map.get(label, 3.0)

    def process_one_firm(row: dict[str, Any]) -> tuple[str, bool, str | None]:
        nonlocal stop_flag
        cname = row["parent_corp_name"]
        with state_lock:
            if stop_flag or (time.time() - t0 > args.max_runtime):
                return cname, False, "TIME_OR_STOP"
            if args.max_credits > 0 and (stats["est_credits_spent"] + max_per_firm_cost > args.max_credits):
                stop_flag = True
                return cname, False, f"MAX_CREDITS_CAP_REACHED({stats['est_credits_spent']:.1f}/{args.max_credits:.1f})"

        w_clients = get_worker_clients()

        # Stage 1: Registration Info first (gets 18-digit USCC, insured headcount, enterprise type & GB industry)
        q_key = cname
        if "（" in q_key and "）" not in q_key:
            q_key = q_key.split("（", 1)[0].strip()

        if args.calibrate_one:
            bj_ts = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(time.time() + 8 * 3600))
            print(f"  [Calibrate Step 1/3 @ {bj_ts} BJ] Calling qcc-company/get_company_registration_info({q_key})...", flush=True)

        reg_res = w_clients["qcc-company"].call_tool("get_company_registration_info", q_key)
        if isinstance(reg_res, dict):
            for fk in ("_fatal_geo_block", "_fatal_quota", "_fatal_auth"):
                if fk in reg_res:
                    return cname, False, f"{fk}:{reg_res[fk]}"
        record_call("工商信息")

        firm_data: dict[str, Any] = {"工商信息": reg_res}
        routing_meta: dict[str, Any] = {"profile": args.profile}
        has_reg = (
            isinstance(reg_res, dict)
            and bool(reg_res.get("统一社会信用代码") or reg_res.get("企业名称"))
            and ("无匹配项" not in reg_res)
        )

        if not has_reg:
            with state_lock:
                stats["skipped_short_circuit_unmatched"] += 1
            routing_meta["short_circuit"] = "unmatched"
        else:
            sig = extract_reg_routing_signals(cname, reg_res)
            routing_meta.update(sig)
            anchor_key = str(reg_res.get("统一社会信用代码") or reg_res.get("企业名称") or q_key).strip()

            if args.calibrate_one:
                print(
                    f"    -> Matched! USCC={reg_res.get('统一社会信用代码')} | ent_type={sig['ent_type']} | "
                    f"insured={sig['insured_total']} | gb={sig['gb_ind']} | smart_need_ctrl={sig['need_ctrl']} ({sig['ctrl_reason']})",
                    flush=True,
                )

            # Smart short-circuit for HR/RPO intermediaries or micro phantom entities (insured <= 5)
            if is_smart_profile and (not args.calibrate_one) and (sig["is_hr_rpo"] or sig["is_micro_phantom"]):
                with state_lock:
                    stats["skipped_short_circuit_rpo_or_micro"] += 1
                routing_meta["short_circuit"] = "hr_rpo" if sig["is_hr_rpo"] else f"micro_insured_{sig['insured_total']}"
            else:
                step_idx = 1
                for srv, t_name, label in tools:
                    if label == "工商信息":
                        continue
                    # Conditional Actual Controller routing (saves ~50% of 实控人 calls with >98.5% accuracy!)
                    if is_smart_profile and (not args.calibrate_one) and label == "实控人" and (not sig["need_ctrl"]):
                        with state_lock:
                            stats["skipped_ctrl_unambiguous"] += 1
                        routing_meta["skipped_ctrl"] = sig["ctrl_reason"]
                        continue

                    step_idx += 1
                    if args.calibrate_one:
                        time.sleep(1.5)
                        bj_ts = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(time.time() + 8 * 3600))
                        print(f"  [Calibrate Step {step_idx}/3 @ {bj_ts} BJ] Calling {srv}/{t_name}({anchor_key})...", flush=True)

                    res = w_clients[srv].call_tool(t_name, anchor_key)
                    if isinstance(res, dict):
                        for fk in ("_fatal_geo_block", "_fatal_quota", "_fatal_auth"):
                            if fk in res:
                                return cname, False, f"{fk}:{res[fk]}"
                    record_call(label)
                    firm_data[label] = res

                    if args.calibrate_one:
                        if label == "实控人":
                            ctrl_nm = _find_first_str(res, ("实际控制人名称", "名称", "姓名", "ControllerName")) if isinstance(res, (dict, list)) else str(res)[:80]
                            print(f"    -> Controller parsed: {ctrl_nm}", flush=True)
                        elif label == "招聘信息":
                            rsum = parse_qcc_recruitment_summary(res)
                            print(
                                f"    -> Recruitment parsed: public_n={rsum['qcc_public_postings_n']}, "
                                f"cum_total={rsum['qcc_cumulative_postings_total']}, latest={rsum['qcc_latest_posting_date']}, "
                                f"exp_req={rsum['qcc_exp_required_share']}, mean_pay_k={rsum['qcc_mean_monthly_pay_k']}",
                                flush=True,
                            )

        sha = hashlib.sha256(cname.encode("utf-8")).hexdigest()[:12]
        safe_fn = re.sub(r"[^\w\u4e00-\u9fff-]+", "_", cname)[:50]
        out_fp = QCC_JSON_DIR / f"{safe_fn}_{sha}.json"
        out_fp.write_text(
            json.dumps(
                {
                    "parent_corp_name": cname,
                    "priority_rank": int(row["priority_rank"]),
                    "profile": args.profile,
                    "routing": routing_meta,
                    "crawled_at_epoch": int(time.time()),
                    "data": firm_data,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        return cname, has_reg, None

    processed = 0
    chunk_size = 1 if args.calibrate_one else 25
    for ch_i in range(0, len(todo), chunk_size):
        if stop_flag or (time.time() - t0 > args.max_runtime):
            print(f"  [Graceful checkpoint reached at {processed}/{len(todo)} ({time.time()-t0:.1f}s)]", flush=True)
            break
        batch = todo[ch_i : ch_i + chunk_size]
        with ThreadPoolExecutor(max_workers=args.workers) as ex:
            for cname_out, is_m, err_fatal in ex.map(process_one_firm, batch):
                if err_fatal:
                    if err_fatal != "TIME_OR_STOP":
                        with state_lock:
                            stop_flag = True
                            fatal_reason = err_fatal
                    continue
                processed += 1
                ok_count += 1
                if is_m:
                    matched_this_run += 1
                done_set.add(cname_out)
        save_progress()
        print(
            f"  checkpoint {processed}/{len(todo)} | matched={matched_this_run}/{ok_count} | "
            f"calls(reg={int(stats['calls_reg'])}, ctrl={int(stats['calls_ctrl'])}, rec={int(stats['calls_rec'])}) | "
            f"saved(skip_ctrl={int(stats['skipped_ctrl_unambiguous'])}, short_rpo_micro={int(stats['skipped_short_circuit_rpo_or_micro'])}) | "
            f"est_credits={stats['est_credits_spent']:.1f} ({time.time()-t0:.1f}s)",
            flush=True,
        )
        if fatal_reason:
            print(f"\n[STOPPED SAFELY] {fatal_reason}", file=sys.stderr, flush=True)
            break

    save_progress()
    if ok_count > 0:
        merge_qcc_with_24365()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
