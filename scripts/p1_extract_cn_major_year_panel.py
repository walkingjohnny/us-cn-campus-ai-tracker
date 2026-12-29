#!/usr/bin/env python3
"""
p1_extract_cn_major_year_panel.py
=================================
Campaign F — Track P1 (Zero-Cost Local Micro-Table Extraction):
Builds China's first large-scale verifiable `School × Major × Year` employment &
further-study panel (`data/cn_uni_major_year_panel.{parquet,csv}`) directly from
all 1,631 official first-party university PDFs archived locally:
  - `data/cn_uni_archive/*.pdf` (696 dedicated employment quality reports)
  - `data/eol_emp_reports/pdfs/*.pdf` (8 elite dedicated employment reports)
  - `data/undergrad_quality/raw_pdfs/**/*.pdf` (927 undergrad quality reports)

Every extracted major is mapped to:
  1. MOE 12 Disciplines (`discipline_cn`)
  2. NYFed 73-Major Granular Equivalent (`nyfed_major_en`)
  3. V5-Consistent Eloundou AI Exposure (`eloundou_alpha`, `eloundou_beta`,
     `eloundou_tool_wedge`, `felten_lm_aioe`, `dingel_teleworkable`)

Strict anti-noise rules:
  - Only parses inside explicitly identified major-level employment/destination table blocks
  - Rejects college/faculty totals, headers, summary rows, and out-of-[0, 1] rates
  - Preserves `sha256` and exact `source_pdf` provenance for every single row
"""

from __future__ import annotations

import concurrent.futures
import glob
import hashlib
import json
import os
import re
import subprocess
from collections import Counter
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
NYFED_CW = Path("/home/antigravity/workspace/v5_verified/clean_panels/nyfed73_ai_exposure_crosswalk.csv")
DISC12_CW = Path("/home/antigravity/workspace/v5_verified/02_data/11_stata_ready_cn_moe_12disciplines_panel_2018_2022_v5.csv")

OUT_PQ = ROOT / "data" / "cn_uni_major_year_panel.parquet"
OUT_CSV = ROOT / "data" / "cn_uni_major_year_panel.csv"
OUT_SUMMARY = ROOT / "data" / "cn_uni_major_year_panel_summary.json"

# Ordered keyword rules: (regex_pattern, nyfed_major_en, discipline_cn)
MAJOR_CROSSWALK_RULES: list[tuple[str, str, str]] = [
    # Computer / AI / Data / Software
    (r"计算机|软件工程|人工智能|智能科学|数据科学|大数据|网络空间安全|信息安全|物联网|数字媒体技术|区块链|智能计算", "Computer Science", "工学"),
    (r"电子信息|通信工程|微电子|集成电路|光电信息|光电子|信息工程|信号|电路|电子科学|电子封装|电磁|遥感", "Computer Engineering", "工学"),
    (r"信息管理|电子商务|信息系统|管理科学|大数据管理", "Information Systems & Management", "管理学"),
    # Engineering granular
    (r"电气工程|自动化|智能电网|电机|轨道交通信号|机器人|测控技术|控制科学|仪器", "Electrical Engineering", "工学"),
    (r"机械|车辆工程|汽车|智能制造|机电|模具|工业设计|能源与动力|热能|动力工程|焊接|过程装备|农业机械|飞行器制造", "Mechanical Engineering", "工学"),
    (r"航空|航天|飞行器|飞行技术|民航|导航", "Aerospace Engineering", "工学"),
    (r"土木|建筑工程|道路|桥梁|交通工程|交通运输|铁道|给排水|水利|水电|港口|海洋工程|地下空间|城市地下|工程力学|安全工程|采矿|地质工程|石油工程|油气", "Civil Engineering", "工学"),
    (r"工程管理|工程造价|房地产", "Construction Services", "管理学"),
    (r"建筑学|城乡规划|风景园林|城市规划", "Architecture", "工学"),
    (r"化学工程|化工|制药工程|高分子|材料科学|材料化学|材料物理|材料成型|冶金|新能源材料|复合材料|无机非金属|纺织|轻化|印刷|包装工程|食品科学|食品质量|酿酒|粮食|生物工程|生物医学工程", "Chemical Engineering", "工学"),
    (r"工业工程|物流工程|物流管理|供应链|质量管理|标准化", "Industrial Engineering", "工学"),
    (r"环境工程|环境科学|环保|生态|资源循环|资源环境|水土保持", "Environmental Studies", "工学"),
    # Business / Econ / Finance / Accounting
    (r"会计|财务管理|审计|资产评估|税收|税务", "Accounting", "管理学"),
    (r"金融|保险|投资|精算|信用管理|金融工程|金融科技", "Finance", "经济学"),
    (r"经济学|经济统计|国际经济|国际贸易|国际商务|财政|贸易经济|数字经济|国民经济|区域经济|政治经济学", "Economics", "经济学"),
    (r"市场营销|营销", "Marketing", "管理学"),
    (r"工商管理|人力资源|行政管理|公共事业管理|公共管理|劳动与社会保障|土地资源管理|城市管理|农林经济|企业管理|物业管理|会展|体育经济", "Business Management", "管理学"),
    (r"旅游管理|酒店管理|烹饪|航空服务|空中乘务|乘务|会展经济", "Leisure and Hospitality", "管理学"),
    (r"商业分析|商务数据|数量经济", "Business Analytics", "管理学"),
    # Law / Politics / Sociology / Psych
    (r"法学|法律|知识产权|国际法|刑法|民商法|经济法|司法|纪检监察", "Public Policy and Law", "法学"),
    (r"治安|侦查|公安|警务|刑事科学|边防|禁毒|监狱|犯罪|网络安全与执法", "Criminal Justice", "法学"),
    (r"政治学|马克思主义|思想政治|中共党史|科学社会主义|党史", "Political Science", "法学"),
    (r"国际政治|外交|国际关系", "International Affairs", "法学"),
    (r"社会学|人口学|民俗学", "Sociology", "法学"),
    (r"社会工作|家政|老年服务|养老|社区管理", "Social Services", "法学"),
    (r"民族学|人类学", "Anthropology", "法学"),
    (r"心理学|应用心理", "Psychology", "理学"),
    # Languages / Journalism / Comm / Humanities
    (r"英语|翻译|商务英语", "English Language", "文学"),
    (r"日语|俄语|德语|法语|西班牙语|朝鲜语|韩语|阿拉伯语|葡萄牙语|意大利语|泰语|越南语|外国语言|小语种|外语", "Foreign Language", "文学"),
    (r"新闻|编辑出版|网络与新媒体|新媒体|融媒体", "Journalism", "文学"),
    (r"广告|公共关系|会展策划", "Advertising and Public Relations", "文学"),
    (r"传播|广播电视|播音|主持|数字出版|文化产业", "Communications", "文学"),
    (r"汉语言|中国语言|汉语国际|古典文献|秘书学|文秘|写作|中文", "Liberal Arts", "文学"),
    (r"历史|考古|文物|博物馆|世界史|中国史", "History", "历史学"),
    (r"哲学|逻辑学|伦理学", "Philosophy", "哲学"),
    (r"宗教学", "Theology and Religion", "哲学"),
    # Education
    (r"学前教育|早期教育|幼儿", "Early Childhood Education", "教育学"),
    (r"小学教育", "Elementary Education", "教育学"),
    (r"特殊教育", "Special Education", "教育学"),
    (r"教育技术|教育学|科学教育|体育教育|运动训练|武术|社会体育|休闲体育|运动康复|汉语国际教育|职业技术教育|人文教育|艺术教育", "General Education", "教育学"),
    # Sciences
    (r"数学|统计学|应用统计|信息与计算科学|运筹", "Mathematics", "理学"),
    (r"物理学|应用物理|光电|核物理|声学|天文学|力学", "Physics", "理学"),
    (r"化学|应用化学|化学生物|分子科学", "Chemistry", "理学"),
    (r"生物化学|分子生物", "Biochemistry", "理学"),
    (r"生物科学|生物技术|生命科学|生态学|遗传|微生物|细胞|神经科学", "Biology", "理学"),
    (r"地理|测绘|自然地理|人文地理|地质学|地球物理|地球化学|大气科学|海洋科学|气象", "Earth Sciences", "理学"),
    # Medicine & Health
    (r"护理|助产", "Nursing", "医学"),
    (r"药学|中药|药物制剂|临床药学|制药|药事", "Pharmacy", "医学"),
    (r"康复治疗|言语听觉|作业治疗|物理治疗|针灸推拿|中医康复", "Treatment Therapy", "医学"),
    (r"医学检验|医学影像|口腔医学技术|眼视光|放射|卫生检验|生物医学", "Medical Technicians", "医学"),
    (r"营养|食品卫生", "Nutrition Sciences", "医学"),
    (r"临床医学|口腔医学|中医学|中西医|预防医学|公共卫生|麻醉|儿科|精神医学|基础医学|法医学|卫生事业|健康服务|医疗保险|医院管理", "Health Services", "医学"),
    # Agriculture
    (r"农学|园艺|植物保护|种子|草业|林学|森林|茶学|烟草|设施农业|农业资源|水产|动物科学|动物医学|兽医|蚕学|蜂学", "Agriculture", "农学"),
    # Art & Design
    (r"视觉传达|环境设计|产品设计|服装与服饰|服装设计|数字媒体艺术|动画|工艺美术|包装设计|艺术设计|室内设计|平面设计|珠宝|陶瓷|工业设计", "Commercial Art & Graphic Design", "艺术学"),
    (r"音乐|舞蹈|表演|戏剧|影视|播音|导演|录音|曲艺|作曲|声乐|器乐|戏曲", "Performing Arts", "艺术学"),
    (r"美术|绘画|雕塑|摄影|书法|中国画|油画|版画|壁画|文物保护", "Fine Arts", "艺术学"),
    (r"艺术史|美术学|艺术理论", "Art History", "艺术学"),
]

COMPILED_CW = [(re.compile(pat), ny_m, disc) for pat, ny_m, disc in MAJOR_CROSSWALK_RULES]

# Strict noise rejection for table rows
NOISE_RE = re.compile(
    r"^(?:合计|总计|小计|汇总|全校|平均|总计|序号|专业|专业名称|本科专业|硕士专业|博士专业|专科专业|"
    r"学历|层次|培养层次|学院|院系|学部|系别|所在学院|毕业人数|毕业生人数|毕业生数|落实率|就业率|去向落实率|"
    r"升学率|深造率|人数|比例|占比|备注|说明|注[:：]|表\s*\d|图\s*\d|数据来源|资料来源|其中|其他|未就业|待就业|"
    r"男|女|男生|女生|应届|往届|省内|省外|京内|京外|国内|国外|国有企业|民营企业|三资企业|党政机关|事业单位|"
    r"签订就业协议|灵活就业|自主创业|自由职业|科研助理|基层项目|参军入伍|应征入伍|博士生|硕士生|本科生|专科生|"
    r"研究生|全日制|非全日制|定向|非定向|师范|非师范|文科|理科|工科|医科|农科|艺术类|体育类|合计/平均)$"
)
COLLEGE_SUFFIX_RE = re.compile(r"(?:学院|学部|研究生院|研究生处|研究院|分院|教学部|书院|中心|委员会|办公室|医院|研究所)$")
TABLE_TRIGGER_RE = re.compile(r"(?:各专业|分专业|专业毕业去向|专业就业|专业落实率|专业深造|本科各专业|研究生各专业|毕业生专业)")
STOP_SECTION_RE = re.compile(r"(?:^|\n)\s*(?:[二三四五六七八九十]、|第[二三四五六七八九十]章|\d+\.\d+\s+(?:就业单位|就业行业|就业地区|用人单位|满意度|薪资|薪酬|升学去向|流向分布|区域分布|行业分布|单位性质))")

# Row match patterns on pdftotext -layout lines
# Pattern A: [optional seq] [optional degree] MajorName   [grads] [employed]  95.12% [optional further%]
ROW_RE = re.compile(
    r"^\s*(?:(?P<seq>\d{1,3})\s+)?"
    r"(?:(?P<deg>本科|硕士|博士|专科|高职|研究生)\s+)?"
    r"(?P<major>[\u4e00-\u9fff][\u4e00-\u9fffA-Za-z0-9（）()·、\-—]{1,36}?)"
    r"\s{2,}(?P<rest>.*\d.*)$"
)
# Pattern B: Single-space fallback when major is clean CJK followed by numbers and %
ROW_FALLBACK_RE = re.compile(
    r"^\s*(?:(?P<seq>\d{1,3})\s+)?"
    r"(?:(?P<deg>本科|硕士|博士|专科|高职|研究生)\s+)?"
    r"(?P<major>[\u4e00-\u9fff]{2,18}(?:[（(][\u4e00-\u9fffA-Za-z0-9\-·]{1,14}[）)])?)"
    r"\s+(?P<rest>(?:\d{1,5}\s+){0,3}\d{1,3}(?:\.\d{1,2})?\s*[%％].*)$"
)


def _infer_pdf_meta(pdf_path: str, reg_names_sorted: list[str]) -> tuple[str | None, int | None]:
    stem = Path(pdf_path).stem
    yr_m = re.search(r"(201[7-9]|202[0-6])", stem)
    yr = int(yr_m.group(1)) if yr_m else None
    uni = None
    # Fast prefix match before first '_'
    prefix = stem.split("_")[0].strip()
    if prefix in reg_names_sorted:
        uni = prefix
    else:
        for u in reg_names_sorted:
            if u in stem:
                uni = u
                break
    return uni, yr


def _clean_major_name(raw: str) -> tuple[str, str]:
    s = re.sub(r"\s+", "", raw).strip("·-—:：,，;；")
    # Strip leading degree markers glued onto major
    s = re.sub(r"^(?:本科|硕士|博士|专科|高职)", "", s)
    note = ""
    m = re.search(r"[（(]([^）)]{1,20})[）)]$", s)
    if m:
        note = m.group(1)
        base = s[: m.start()].strip()
        if len(base) >= 2:
            s = base
    return s, note


def _classify_major(major_cn: str) -> tuple[str, str]:
    for rx, ny_m, disc in COMPILED_CW:
        if rx.search(major_cn):
            return ny_m, disc
    # Fallback discipline heuristics
    if major_cn.endswith(("工程", "技术", "制造", "设计")):
        return "General Engineering", "工学"
    if major_cn.endswith(("管理", "商务")):
        return "Business Management", "管理学"
    if major_cn.endswith("学"):
        return "Interdisciplinary Studies", "交叉/其他"
    return "Interdisciplinary Studies", "交叉/其他"


def _parse_single_pdf(args: tuple[str, str, int]) -> list[dict[str, Any]]:
    pdf_path, uni_name, cohort_year = args
    try:
        txt = subprocess.check_output(
            ["pdftotext", "-layout", pdf_path, "-"], stderr=subprocess.DEVNULL, timeout=20
        ).decode("utf-8", "ignore")
    except Exception:
        return []
    if len(txt) < 400 or not TABLE_TRIGGER_RE.search(txt):
        return []

    sha = hashlib.sha256(Path(pdf_path).read_bytes()).hexdigest()[:16]
    rel_pdf = str(Path(pdf_path).relative_to(ROOT))

    lines = txt.splitlines()
    results: list[dict[str, Any]] = []
    in_major_block = False
    block_lines_since_hit = 0
    cur_degree = "全体"
    has_further_col = False
    has_grads_col = False

    for ln in lines:
        s_ln = ln.strip()
        if not s_ln:
            if in_major_block:
                block_lines_since_hit += 1
                if block_lines_since_hit > 35:
                    in_major_block = False
            continue

        # Detect degree context switches
        if re.search(r"表\s*[\d\-]+\s*.*?(本科|硕士|博士|研究生|专科|高职)", s_ln):
            if "本科" in s_ln and "研究生" not in s_ln:
                cur_degree = "本科"
            elif "硕士" in s_ln:
                cur_degree = "硕士"
            elif "博士" in s_ln:
                cur_degree = "博士"
            elif "研究生" in s_ln:
                cur_degree = "研究生"
            elif "专科" in s_ln or "高职" in s_ln:
                cur_degree = "专科"

        # Trigger entering a major table block
        if TABLE_TRIGGER_RE.search(s_ln) and len(s_ln) < 90:
            # Exclude TOC lines with dotted leaders
            if not re.search(r"[\.·…]{5,}", s_ln):
                in_major_block = True
                block_lines_since_hit = 0
                has_further_col = False
                has_grads_col = False
                if "本科" in s_ln and "研究生" not in s_ln:
                    cur_degree = "本科"
                elif "硕士" in s_ln:
                    cur_degree = "硕士"
                elif "博士" in s_ln:
                    cur_degree = "博士"
                elif "研究生" in s_ln:
                    cur_degree = "研究生"
                elif "专科" in s_ln or "高职" in s_ln:
                    cur_degree = "专科"
                else:
                    cur_degree = "全体"
                continue

        if not in_major_block:
            continue

        # Exit block if a clearly non-major chapter/section starts
        if re.match(r"^(?:[二三四五六七八九十]、|第[二三四五六七八九十]章|\d+\.\d+\s+(?:就业单位|就业行业|就业地区|用人单位|满意度|薪资|薪酬|升学去向|流向分布|单位性质|区域分布|行业分布))", s_ln):
            in_major_block = False
            continue

        # Inspect table header lines for column hints
        if "专业" in s_ln and any(k in s_ln for k in ("落实率", "就业率", "毕业生", "人数", "深造", "升学")):
            if any(k in s_ln for k in ("深造", "升学")):
                has_further_col = True
            if any(k in s_ln for k in ("毕业人数", "毕业生数", "毕业生人数", "总人数", "人数")):
                has_grads_col = True
            block_lines_since_hit = 0
            continue

        # Standalone degree label line (common in merged-cell layout tables)
        if s_ln in ("本科", "硕士", "博士", "专科", "高职", "研究生"):
            cur_degree = s_ln
            continue

        # Skip TOC / figure / page numbers
        if re.search(r"[\.·…]{4,}", s_ln) or re.match(r"^[-—\s\d]+$", s_ln):
            continue

        m = ROW_RE.match(ln) or ROW_FALLBACK_RE.match(ln)
        if not m:
            block_lines_since_hit += 1
            if block_lines_since_hit > 45:
                in_major_block = False
            continue

        deg_inline = m.group("deg")
        if deg_inline:
            cur_degree = deg_inline

        raw_major = m.group("major").strip()
        rest = m.group("rest").strip()

        # Must contain at least one percentage OR clear decimal rate <= 100
        pcts = [float(x) for x in re.findall(r"(\d{1,3}(?:\.\d{1,2})?)\s*[%％]", rest)]
        if not pcts:
            # Allow un-suffixed decimal like 95.45 if header already confirmed a rate column
            dec_toks = re.findall(r"(?<!\d)(\d{2,3}\.\d{1,2})(?!\d)", rest)
            pcts = [float(x) for x in dec_toks if 20.0 <= float(x) <= 100.0]
        if not pcts:
            continue

        major_cn, major_note = _clean_major_name(raw_major)
        if len(major_cn) < 2 or len(major_cn) > 22:
            continue
        if NOISE_RE.match(major_cn) or COLLEGE_SUFFIX_RE.search(major_cn):
            continue
        # Reject sentences / prose fragments accidentally matched
        if any(ch in major_cn for ch in "，。；：？！的在是有为与和及达到占比例同比高于低于"):
            # Allow genuine major names containing 与/和/及 like 计算机科学与技术, 信息与计算科学, 视觉传达与设计
            if not re.search(r"(?:科学|技术|工程|管理|设计|教育|医学|经济|贸易|语言|文学|艺术|制造|自动化|安全|保障|康复|服务|传媒|媒体|体育|表演|物理|化学|生物|地理|历史|哲学|法学|统计|金融|会计|护理|药学|临床|口腔|中医学|园艺|农学|林学|畜牧|水产|食品|纺织|轻化|环境|能源|动力|材料|测绘|地质|采矿|石油|建筑|土木|水利|交通|航空|航天|船舶|兵器|核|通信|电子|电气|机械|车辆|仪器|软件|网络|数据|智能|物流|旅游|酒店|广告|新闻|传播|广播|电视|动画|音乐|舞蹈|美术|绘画|雕塑|摄影|书法)", major_cn):
                continue

        # Validate destination rate in [10%, 100%] (exclude tiny structural shares unless 0-100)
        dest_pct = None
        for p in pcts:
            if 15.0 <= p <= 100.0:
                dest_pct = p
                break
        if dest_pct is None:
            continue

        # Optional graduates integer (first plausible integer before first %)
        before_pct = re.split(r"\d{1,3}(?:\.\d{1,2})?\s*[%％]", rest)[0]
        ints = [int(x) for x in re.findall(r"(?<![\d\.])(\d{1,5})(?![\d\.])", before_pct)]
        grads = None
        if ints:
            # First integer in [1, 4000] is usually total graduates (or employed if only 1 int and has_grads_col)
            cand = ints[0]
            if 1 <= cand <= 4000:
                grads = cand

        # Optional further study rate if table explicitly has further-study column and >=2 percentages
        fs_rate = None
        if has_further_col and len(pcts) >= 2:
            # Usually dest_rate is first (or last high rate) and further_study_rate is a smaller %
            for p in pcts[1:]:
                if 0.0 <= p <= dest_pct and p <= 95.0:
                    fs_rate = round(p / 100.0, 4)
                    break

        block_lines_since_hit = 0
        results.append({
            "uni_name_cn": uni_name,
            "cohort_year": cohort_year,
            "degree_level": cur_degree,
            "major_name_cn": major_cn,
            "major_note": major_note or None,
            "major_graduates": grads,
            "major_dest_rate": round(dest_pct / 100.0, 4),
            "major_further_study_rate": fs_rate,
            "source_pdf": rel_pdf,
            "sha256_16": sha,
        })

    return results


def main() -> int:
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--incremental", action="store_true", help="Keep existing P1 parquet rows and only scan newly added PDFs")
    ap.add_argument("--only-j", action="store_true", help="With --incremental, only scan data/campaign_j and data/provenance_backfill PDFs")
    ap.add_argument("--only-k", action="store_true", help="With --incremental, only scan data/campaign_k PDFs")
    ap.add_argument("--only-l", action="store_true", help="With --incremental, only scan data/campaign_l PDFs")
    ap.add_argument("--only-m", action="store_true", help="With --incremental, only scan data/campaign_m PDFs")
    ap.add_argument("--only-dir", type=str, default="", help="With --incremental, only scan PDFs under this relative directory")
    args = ap.parse_args()

    reg = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg}
    reg_names_sorted = sorted(reg_map.keys(), key=len, reverse=True)
    reg_name_set = set(reg_map.keys())

    existing_rows: list[dict[str, Any]] = []
    seen_sha: set[str] = set()
    if args.incremental and OUT_PQ.exists():
        old_df = pd.read_parquet(OUT_PQ)
        existing_rows = old_df.to_dict(orient="records")
        if not args.only_j and not args.only_k and not args.only_l and not args.only_m and not args.only_dir:
            orig_pdfs = (
                glob.glob(str(ROOT / "data/cn_uni_archive/*.pdf"))
                + glob.glob(str(ROOT / "data/eol_emp_reports/pdfs/*.pdf"))
                + glob.glob(str(ROOT / "data/undergrad_quality/raw_pdfs/**/*.pdf"), recursive=True)
            )
            for op in orig_pdfs:
                try:
                    seen_sha.add(hashlib.sha256(Path(op).read_bytes()).hexdigest()[:16])
                except Exception:
                    pass
        for r in existing_rows:
            if r.get("sha256_16"):
                seen_sha.add(str(r["sha256_16"]))
        print(f"[P1 Incremental] Loaded {len(existing_rows)} existing verified rows; skipping {len(seen_sha)} already-scanned PDFs.", flush=True)

    # Gather local official PDFs
    if args.only_dir:
        raw_pdf_files = sorted(glob.glob(str(ROOT / args.only_dir / "**/*.pdf"), recursive=True))
    elif args.only_m:
        raw_pdf_files = sorted(glob.glob(str(ROOT / "data/campaign_m/**/*.pdf"), recursive=True))
    elif args.only_l:
        raw_pdf_files = sorted(glob.glob(str(ROOT / "data/campaign_l/**/*.pdf"), recursive=True))
    elif args.only_k:
        raw_pdf_files = sorted(glob.glob(str(ROOT / "data/campaign_k/**/*.pdf"), recursive=True))
    elif args.only_j:
        raw_pdf_files = sorted(
            glob.glob(str(ROOT / "data/campaign_j/**/*.pdf"), recursive=True)
            + glob.glob(str(ROOT / "data/provenance_backfill/**/*.pdf"), recursive=True)
        )
    else:
        raw_pdf_files = sorted(
            ([] if args.incremental else glob.glob(str(ROOT / "data/cn_uni_archive/*.pdf")))
            + ([] if args.incremental else glob.glob(str(ROOT / "data/eol_emp_reports/pdfs/*.pdf")))
            + ([] if args.incremental else glob.glob(str(ROOT / "data/undergrad_quality/raw_pdfs/**/*.pdf"), recursive=True))
            + glob.glob(str(ROOT / "data/undergrad_quality/campaign_a_pdfs/**/*.pdf"), recursive=True)
            + glob.glob(str(ROOT / "data/undergrad_quality/campaign_f/**/*.pdf"), recursive=True)
            + glob.glob(str(ROOT / "data/vocational_2024_2025/**/*.pdf"), recursive=True)
            + glob.glob(str(ROOT / "data/campaign_e_pdfs/**/*.pdf"), recursive=True)
            + glob.glob(str(ROOT / "data/campaign_g/**/*.pdf"), recursive=True)
            + glob.glob(str(ROOT / "data/campaign_h/**/*.pdf"), recursive=True)
            + glob.glob(str(ROOT / "data/campaign_i/**/*.pdf"), recursive=True)
            + glob.glob(str(ROOT / "data/campaign_j/**/*.pdf"), recursive=True)
            + glob.glob(str(ROOT / "data/campaign_k/**/*.pdf"), recursive=True)
            + glob.glob(str(ROOT / "data/campaign_l/**/*.pdf"), recursive=True)
            + glob.glob(str(ROOT / "data/campaign_m/**/*.pdf"), recursive=True)
            + glob.glob(str(ROOT / "data/provenance_backfill/**/*.pdf"), recursive=True)
        )
    pdf_files: list[str] = []
    for p in raw_pdf_files:
        try:
            h = hashlib.sha256(Path(p).read_bytes()).hexdigest()[:16]
        except Exception:
            continue
        if h not in seen_sha:
            seen_sha.add(h)
            pdf_files.append(p)

    jobs: list[tuple[str, str, int]] = []
    for p in pdf_files:
        stem = Path(p).stem
        yr_m = re.search(r"(201[7-9]|202[0-6])", stem)
        if not yr_m:
            continue
        yr = int(yr_m.group(1))
        prefix = stem.split("_")[0].strip()
        uni = prefix if prefix in reg_name_set else None
        if not uni:
            for u in reg_names_sorted:
                if u in stem:
                    uni = u
                    break
        if uni:
            jobs.append((p, uni, yr))

    print(f"[P1] Scanning {len(jobs)} new unique matched official PDFs across {os.cpu_count()} cores...", flush=True)

    new_rows: list[dict[str, Any]] = []
    done = 0
    with concurrent.futures.ProcessPoolExecutor(max_workers=min(8, os.cpu_count() or 2)) as ex:
        futs = [ex.submit(_parse_single_pdf, j) for j in jobs]
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            try:
                res = fut.result()
                if res:
                    new_rows.extend(res)
            except Exception:
                pass
            if done % 100 == 0 or done == len(jobs):
                print(f"  [P1 {done}/{len(jobs)}] new_major_rows={len(new_rows)}", flush=True)

    print(f"[P1] Newly extracted raw major-level rows: {len(new_rows)} (existing={len(existing_rows)})", flush=True)
    all_rows = existing_rows + new_rows
    if not all_rows:
        print("ERROR: Zero rows extracted!")
        return 1

    # Load V5 NYFed-73 & MOE 12-discipline Eloundou AI exposure crosswalks
    ny_df = pd.read_csv(NYFED_CW).set_index("major_en")
    d12_df = pd.read_csv(DISC12_CW).drop_duplicates("discipline_cn").set_index("discipline_cn")

    # Deduplicate on (uni_name_cn, cohort_year, degree_level, major_name_cn), preferring rows with graduates & further_study_rate
    dedup: dict[tuple[str, int, str, str], dict[str, Any]] = {}
    for r in all_rows:
        key = (str(r["uni_name_cn"]), int(r["cohort_year"]), str(r["degree_level"]), str(r["major_name_cn"]))
        cur = dedup.get(key)
        mg = r.get("major_graduates")
        mf = r.get("major_further_study_rate")
        score_new = int(mg is not None and not pd.isna(mg)) + int(mf is not None and not pd.isna(mf))
        if cur is None:
            dedup[key] = r
        else:
            cmg = cur.get("major_graduates")
            cmf = cur.get("major_further_study_rate")
            score_cur = int(cmg is not None and not pd.isna(cmg)) + int(cmf is not None and not pd.isna(cmf))
            if score_new > score_cur:
                dedup[key] = r

    clean_rows = []
    for r in dedup.values():
        rm = reg_map.get(r["uni_name_cn"], {})
        ny_m, disc_cn = _classify_major(r["major_name_cn"])
        r["uni_tier"] = rm.get("uni_tier", "Unknown")
        r["province"] = rm.get("province", "")
        r["discipline_cn"] = disc_cn
        r["nyfed_major_en"] = ny_m

        if ny_m in ny_df.index:
            nyr = ny_df.loc[ny_m]
            r["eloundou_alpha"] = round(float(nyr["major_eloundou_alpha"]), 4)
            r["eloundou_beta"] = round(float(nyr["major_eloundou_beta"]), 4)
            r["eloundou_tool_wedge"] = round(float(nyr["major_eloundou_tool_wedge"]), 4)
            r["felten_lm_aioe"] = round(float(nyr["major_felten_lm_aioe"]), 4)
            r["dingel_teleworkable"] = round(float(nyr["major_dingel_teleworkable"]), 4)
        elif disc_cn in d12_df.index:
            dr = d12_df.loc[disc_cn]
            r["eloundou_alpha"] = round(float(dr["disc_eloundou_alpha"]), 4)
            r["eloundou_beta"] = round(float(dr["disc_eloundou_beta"]), 4)
            r["eloundou_tool_wedge"] = round(float(dr["disc_tool_wedge"]), 4)
            r["felten_lm_aioe"] = None
            r["dingel_teleworkable"] = round(float(dr["disc_teleworkable"]), 4)
        else:
            r["eloundou_alpha"] = None
            r["eloundou_beta"] = None
            r["eloundou_tool_wedge"] = None
            r["felten_lm_aioe"] = None
            r["dingel_teleworkable"] = None

        clean_rows.append(r)

    df = pd.DataFrame(clean_rows)
    df = df.sort_values(["uni_name_cn", "cohort_year", "degree_level", "major_name_cn"]).reset_index(drop=True)

    # Strict invariants
    assert (df["major_dest_rate"].between(0.0, 1.0)).all(), "dest_rate out of [0,1]"
    fs_ok = df["major_further_study_rate"].dropna().between(0.0, 1.0).all()
    assert fs_ok, "further_study_rate out of [0,1]"

    df.to_parquet(OUT_PQ, index=False)
    df.to_csv(OUT_CSV, index=False, encoding="utf-8-sig")

    summary = {
        "total_major_year_rows": int(len(df)),
        "unique_universities": int(df["uni_name_cn"].nunique()),
        "unique_school_years": int(df.groupby(["uni_name_cn", "cohort_year"]).ngroups),
        "unique_majors_cn": int(df["major_name_cn"].nunique()),
        "rows_with_graduates": int(df["major_graduates"].notna().sum()),
        "rows_with_further_study_rate": int(df["major_further_study_rate"].notna().sum()),
        "rows_with_eloundou_alpha": int(df["eloundou_alpha"].notna().sum()),
        "year_breakdown": {str(int(k)): int(v) for k, v in df["cohort_year"].value_counts().sort_index().items()},
        "degree_breakdown": {str(k): int(v) for k, v in df["degree_level"].value_counts().items()},
        "discipline_breakdown": {str(k): int(v) for k, v in df["discipline_cn"].value_counts().items()},
        "tier_breakdown": {str(k): int(v) for k, v in df["uni_tier"].value_counts().items()},
    }
    OUT_SUMMARY.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n=== P1 CHINA SCHOOL × MAJOR × YEAR PANEL COMPLETE ===", flush=True)
    for k, v in summary.items():
        print(f"  {k}: {v}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
