#!/usr/bin/env python3
"""
crawl_cn_universities_wave4_direct.py
=====================================
Targeted Wave 4 sweep over 56 Google-verified direct `.edu.cn` 《毕业生就业质量年度报告》
list pages and PDFs covering missing 985/211 schools, Western/Northeastern/Central provinces,
and Vocational/Private colleges — plus queuing any non-encrypted scanned PDFs for MinerU 4.5.3.
"""

from __future__ import annotations

import concurrent.futures
import datetime
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from crawl_cn_universities_wave2 import AUDIT_JSON, PANEL_JSON, SCANNED_QUEUE_JSON  # noqa: E402
from crawl_cn_universities_wave3_deep import crawl_one_deep  # noqa: E402

WAVE4_DIRECT_SEEDS: list[tuple[str, str, str, list[str]]] = [
    ("青海大学", "211_DoubleFirstClass", "青海省", [
        "https://xxgk.qhu.edu.cn/xxgklm/jxzlxx/bysjyzlndbg/index.htm",
    ]),
    ("宁夏大学", "211_DoubleFirstClass", "宁夏回族自治区", [
        "https://office.nxu.edu.cn/xxgk/dwzwgk/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("宁夏职业技术大学", "Vocational_Undergrad_Public", "宁夏回族自治区", [
        "https://www.nxtc.edu.cn/zsjy.htm",
    ]),
    ("云南中医药大学", "Regional_Applied_Public", "云南省", [
        "https://www.ynucm.edu.cn/virtual_attach_file.vsb?afc=5nzQCfLzW7LRr2LQ4Q2nmNsU8CPMmNq4U8-4L7LaLmUbnNU0gihFp2hmCIa0okysU1yanSyZU8-8LNnknRv8Ul-in7UZoznfnmL8nl-4LRTFUmUioRlsM4VFU4nRoRvJv2nto4OeosTJ_jTbQd90qIbtpYyxLYyxLYbw62p8c&oid=2127979981&e=.pdf",
    ]),
    ("贵州大学", "211_DoubleFirstClass", "贵州省", [
        "https://www.gzu.edu.cn/2024/0516/c18097a218175/page.htm",
        "https://www.gzu.edu.cn/18097/list.htm",
    ]),
    ("晋中学院", "Regional_Applied_Public", "山西省", [
        "https://zjb.jzxy.edu.cn/uploads/zjb/file/20240104/659667f424786.pdf",
    ]),
    ("皖江工学院", "Regional_Applied_Private", "安徽省", [
        "https://www.wjut.edu.cn/xin-xi-gong-kai/gong-kai-mu-lu/jiaoxuezhiliangxinxi/gaoxiaobiyeshengjiuyezhiliangniandubaogao/",
    ]),
    ("广州城建职业学院", "Vocational_College_Private", "广东省", [
        "https://jypd.gzccc.edu.cn/__local/E/E9/7D/8CFFB09C9F27EB57EA73FB4522B_40A3F2F6_123065.pdf",
    ]),
    ("中国美术学院", "DoubleFirstClass", "浙江省", [
        "https://jiuye.caa.edu.cn/virtual_attach_file.vsb?afc=8M8lisU8WVnmGZLDm7PUmM2oRA7MllsZL4V7LNlYolr7U8l0gihFp2hmCIa0MkyDLkhkLSy8L8-4MR7DnmNYn7W2L4r2o77DL47ZM8-PLRQFMmUiLmUPolMFM4UsMzCJv2nto4O8Mmf1LzU4CmL8LzQtozWNCtC4MICZCzC4Lz9sCm7aM1baQ2CeoDXb_tnmgDTJQty0LzGDoSyPoRNigtA8pUZcc&oid=2144891920&tid=1069&nid=1895&e=.pdf",
    ]),
    ("中国药科大学", "211_DoubleFirstClass", "江苏省", [
        "https://zjc.cpu.edu.cn/gxbysjyzlndbg/list.htm",
    ]),
    ("泰州职业技术学院", "Vocational_College_Public", "江苏省", [
        "https://xxgk.tzpc.edu.cn/gxbysjyzlndbg/list.htm",
    ]),
    ("上海商学院", "Regional_Applied_Public", "上海市", [
        "https://xxgk.sbs.edu.cn/xxgklm/xsswgl/bysjyzlndbg/index.htm",
    ]),
    ("北京外国语大学", "211_DoubleFirstClass", "北京市", [
        "https://xxgk.bfsu.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("西北工业大学", "985_DoubleFirstClass_A", "陕西省", [
        "https://xxgk.nwpu.edu.cn/gksx/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("武汉科技大学", "Provincial_Key_Public", "湖北省", [
        "https://xxgk.wust.edu.cn/kjfw/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("复旦大学", "985_DoubleFirstClass_A", "上海市", [
        "https://xxgk.fudan.edu.cn/bysjyzlndbg/list.htm",
    ]),
    ("华东师范大学", "985_DoubleFirstClass_A", "上海市", [
        "https://xxgk.ecnu.edu.cn/11889/list.htm",
    ]),
    ("中国地质大学（武汉）", "211_DoubleFirstClass", "湖北省", [
        "https://xxgk.cug.edu.cn/xxgkqd/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("上海电力大学", "Provincial_Key_Public", "上海市", [
        "https://xxgk.shiep.edu.cn/453/list.htm",
        "https://xxgk.shiep.edu.cn/30/13/c6185a274451/page.htm",
    ]),
    ("上海立信会计金融学院", "Provincial_Key_Public", "上海市", [
        "https://www.lixin.edu.cn/info/iList.jsp?isSd=false&node_id=GKlxgk&cat_id=12826",
    ]),
    ("上海中侨职业技术大学", "Vocational_Undergrad_Private", "上海市", [
        "https://dzb.shzq.edu.cn/jygzzjyfx/list.htm",
    ]),
    ("广州软件学院", "Regional_Applied_Private", "广东省", [
        "https://www.gzus.edu.cn/xxgkw/ksdhlm/jxzlxx/bysjyzlndbg.htm",
    ]),
    ("温州大学", "Provincial_Key_Public", "浙江省", [
        "https://job.wzu.edu.cn/news/view/aid/156386/tag/jyzlbg",
    ]),
    ("许昌学院", "Regional_Applied_Public", "河南省", [
        "https://www.xcu.edu.cn/info/1136/200818.htm",
    ]),
    ("鲁迅美术学院", "Provincial_Key_Public", "辽宁省", [
        "https://www.lumei.edu.cn/info/1192/6681.htm",
    ]),
    ("郑州航空工业管理学院", "Provincial_Key_Public", "河南省", [
        "https://zsjyc.zua.edu.cn/info/1022/2661.htm",
    ]),
    ("黄冈师范学院", "Regional_Applied_Public", "湖北省", [
        "https://xxgk.hgnu.edu.cn/up/file/20240418/20240418150028712871.pdf",
    ]),
    ("广东科技学院", "Regional_Applied_Private", "广东省", [
        "https://www.gdust.edu.cn/yyx/yyx/20241205/16101.html",
    ]),
    ("武汉交通职业学院", "Vocational_College_Public", "湖北省", [
        "https://xxgk.whtcc.edu.cn/__local/2/F1/C0/A082768B6C9CA9FC4420773547D_F5905836_194245D.pdf",
    ]),
    ("北京服装学院", "Provincial_Key_Public", "北京市", [
        "https://www.bift.edu.cn/xwgg/tzgg/6097f493a9ee401c8f201611fa681485.htm",
    ]),
    ("湖北科技学院", "Regional_Applied_Public", "湖北省", [
        "https://xxgkw.hbust.edu.cn/info/1179/2839.htm",
    ]),
    ("广东工商职业技术大学", "Vocational_Undergrad_Private", "广东省", [
        "https://jyzd.gdbtu.edu.cn/info/1402/5952.htm",
    ]),
    ("浙江财经大学", "Provincial_Key_Public", "浙江省", [
        "https://zccareer.zufe.edu.cn/news/view/aid/417589/tag/cyxz",
    ]),
    ("常州纺织服装职业技术学院", "Vocational_College_Public", "江苏省", [
        "https://www.cztgi.edu.cn/_t138/gxbysjyzlndbg/list.htm",
    ]),
    ("江苏财经职业技术学院", "Vocational_College_Public", "江苏省", [
        "https://xxgk.jscj.edu.cn/gxbysjyzlndbg/list.htm",
    ]),
    ("湖北美术学院", "Provincial_Key_Public", "湖北省", [
        "https://xxgk.hifa.edu.cn/index/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("重庆城市职业学院", "Vocational_College_Public", "重庆市", [
        "https://www.cqcvc.edu.cn/notice.thtml?t=12288",
    ]),
    ("石河子大学", "211_DoubleFirstClass", "新疆维吾尔自治区", [
        "https://scc.shzu.edu.cn/news/view/aid/327707/tag/tzgg",
    ]),
    ("河南师范大学", "Provincial_Key_Public", "河南省", [
        "https://www.htu.edu.cn/_upload/article/files/96/1b/09f4907640f0ab072fed06a6e3aa/b6e76c50-c5d6-4c25-b16e-37ceb371ea38.pdf",
    ]),
    ("河南工业贸易职业学院", "Vocational_College_Public", "河南省", [
        "https://www.hngm.edu.cn/__local/6/AC/54/6477E3E3D44467CBED88338A37D_F494F0AC_D8E3F5.pdf",
        "https://www.hngm.edu.cn/jyc/info/1014/4104.htm",
    ]),
    ("江苏安全技术职业学院", "Vocational_College_Public", "江苏省", [
        "https://xxgk.jscst.edu.cn/_upload/article/files/f9/e2/2f0cf8a0496eb961af6f6477c42d/68aa0fa4-975d-4349-b6ff-66eae784781c.pdf",
    ]),
    ("焦作工贸职业学院", "Vocational_College_Private", "河南省", [
        "https://www.jzcit.edu.cn/321/list.htm",
    ]),
    ("沈阳城市学院", "Regional_Applied_Private", "辽宁省", [
        "https://www.shenyangcu.edu.cn/gd/jyfw/xwgg/202211/t20221114_43437.html",
    ]),
    ("辽宁轨道交通职业学院", "Vocational_College_Public", "辽宁省", [
        "https://www.lngpi.edu.cn/info/1131/34821.htm",
    ]),
    ("大连理工大学城市学院", "Regional_Applied_Private", "辽宁省", [
        "https://www.dlutci.edu.cn/xxgk/xxgk/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("长春工业大学", "Provincial_Key_Public", "吉林省", [
        "https://www.ccut.edu.cn/zsjyw/info/1097/1616.htm",
        "https://www.ccut.edu.cn/zsjyw/info/1097/1256.htm",
    ]),
    ("长春大学", "Provincial_Key_Public", "吉林省", [
        "https://jyzx.ccu.edu.cn/jyzlbg/index.jhtml",
        "https://jyzx.ccu.edu.cn/jyzlbg/1031.jhtml",
    ]),
    ("长春科技学院", "Regional_Applied_Private", "吉林省", [
        "https://www.cstu.edu.cn/info/1812/81791.htm",
    ]),
    ("辽宁大学", "211_DoubleFirstClass", "辽宁省", [
        "https://econ.lnu.edu.cn/info/1012/1267.htm",
    ]),
    ("大连工业大学", "Provincial_Key_Public", "辽宁省", [
        "https://jygl.dep.dlpu.edu.cn/news/index/tag/zlbg",
    ]),
    ("厦门大学", "985_DoubleFirstClass_A", "福建省", [
        "https://gk.xmu.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm",
        "https://gk.xmu.edu.cn/info/1061/35852.htm",
    ]),
    ("天津工业大学", "DoubleFirstClass", "天津市", [
        "https://jobs.tiangong.edu.cn/Upload/file/20211231/1640947099317274.pdf",
    ]),
    ("陕西科技大学", "Provincial_Key_Public", "陕西省", [
        "https://xxgk.sust.edu.cn/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("西安理工大学", "Provincial_Key_Public", "陕西省", [
        "https://job.xaut.edu.cn/zlxz/bysjyzlbg.htm",
    ]),
    ("北京建筑大学", "Provincial_Key_Public", "北京市", [
        "https://jzxy.bucea.edu.cn/docs/2020-03/20200328215215044566.pdf",
    ]),
    ("蚌埠学院", "Regional_Applied_Public", "安徽省", [
        "https://web.bbc.edu.cn/_upload/article/files/fc/f8/bbed637240f386a39e1e903b8f2e/194e42ef-b29d-4f18-ab15-4750e4610e39.pdf",
    ]),
    ("成都东软学院", "Regional_Applied_Private", "四川省", [
        "https://img.nsu.edu.cn/WSG/Files/6/62C488CF5A10A59AE663363A3C72B43D.pdf",
        "https://img.nsu.edu.cn/WSG/Files/0/0D60BCEA6848899F4E921B34BD3A40C4.pdf",
    ]),
    ("内蒙古工业大学", "Provincial_Key_Public", "内蒙古自治区", [
        "https://xxgk.imut.edu.cn/",
    ]),
    ("包头医学院", "Regional_Applied_Public", "内蒙古自治区", [
        "https://www.btmc.edu.cn/dzbgs/info/1994/5803.htm",
        "https://www.btmc.edu.cn/dzbgs/info/1994/5804.htm",
        "https://www.btmc.edu.cn/dzbgs/info/1994/5813.htm",
        "https://www.btmc.edu.cn/dzbgs/info/1994/5851.htm",
    ]),
    ("内蒙古师范大学", "Provincial_Key_Public", "内蒙古自治区", [
        "https://xxgk.imnu.edu.cn/info/1065/5777.htm",
    ]),
    ("呼和浩特民族学院", "Regional_Applied_Public", "内蒙古自治区", [
        "https://www.imnc.edu.cn/jy/info/1131/1808.htm",
        "https://www.imnc.edu.cn/info/1156/12077.htm",
    ]),
    ("海南热带海洋学院", "Regional_Applied_Public", "海南省", [
        "http://jyc.hntou.edu.cn/news/index/tag/jyzlbg",
    ]),
    ("江西职业技术大学", "Vocational_Undergrad_Public", "江西省", [
        "https://xxgk.jxpu.edu.cn/info/1161/1977.htm",
        "https://jyw.jxpu.edu.cn/info/1113/11332.htm",
        "https://jyw.jxpu.edu.cn/info/1012/2476.htm",
    ]),
    ("江西理工大学", "Provincial_Key_Public", "江西省", [
        "https://nshpg.jxust.edu.cn/zyzx/bysjyzlbg.htm",
    ]),
    ("江西科技学院", "Regional_Applied_Private", "江西省", [
        "https://zjc.jxut.edu.cn/info/1264/27888.htm",
    ]),
    ("兰州理工大学", "Provincial_Key_Public", "甘肃省", [
        "https://xxgkw.lut.edu.cn/xxgksxqd/jxzlxx1/gxbysjyzlndbg.htm",
    ]),
    ("兰州资源环境职业技术大学", "Vocational_Undergrad_Public", "甘肃省", [
        "https://zsc.lzre.edu.cn/zjzh/jyzlbg.htm",
        "https://www.lzre.edu.cn/info/1202/13781.htm",
    ]),
    ("兰州交通大学", "Provincial_Key_Public", "甘肃省", [
        "https://lzjtu.edu.cn/info/1062/5967.htm",
    ]),
    ("黄山学院", "Regional_Applied_Public", "安徽省", [
        "https://xs.hsu.edu.cn/_upload/article/files/7b/99/9ca98769450fbbbc43f210094fcd/5c003544-87db-4403-9f73-14544fc39721.pdf",
    ]),
    ("芜湖学院", "Regional_Applied_Private", "安徽省", [
        "https://www.uwh.edu.cn/jyw/uploads/article/20250211/5c955d0706f8202654df6b7e6e384af1.pdf",
    ]),
    ("安徽文达信息工程学院", "Regional_Applied_Private", "安徽省", [
        "https://www.wenda.edu.cn/jy/upload/file/20250218/20250218104513_80043.pdf",
    ]),
    ("广西大学", "211_DoubleFirstClass", "广西壮族自治区", [
        "https://dwxwgk.gxu.edu.cn/info/1108/8590.htm",
    ]),
    ("苏州工业职业技术学院", "Vocational_College_Public", "江苏省", [
        "https://www.siit.edu.cn/_upload/article/files/32/16/f58315f8470b906949dbb2af012e/fef47e51-f535-4e78-924a-6a314591c5be.pdf",
    ]),
    ("苏州工业园区职业技术学院", "Vocational_College_Public", "江苏省", [
        "https://www.ivt.edu.cn/xinxigongkai/ndbg.htm",
    ]),
    ("上海海洋大学", "DoubleFirstClass", "上海市", [
        "https://xxgk.shou.edu.cn/_upload/article/files/ab/a8/af0adcb94608aef53efdb8ea2b6f/38864921-b25a-4037-b1da-c7c5e5c8dd91.pdf",
    ]),
    ("武汉工商学院", "Regional_Applied_Private", "湖北省", [
        "https://xxgk.wtbu.edu.cn/_upload/article/files/55/6a/97d4795043dc925d7d77612305e7/29b3c6a0-3ccc-4324-8cb7-09dbbf2deef1.pdf",
    ]),
    ("黄冈职业技术学院", "Vocational_College_Public", "湖北省", [
        "https://www.hgpu.edu.cn/upload/history/main/article/2018/12/2018122617280101.pdf",
    ]),
    ("云南国土资源职业学院", "Vocational_College_Public", "云南省", [
        "http://www.yngtxy.edu.cn/__local/8/CF/ED/6741C625F8C3C1140F66AB9B2C7_869E2E18_18B000.pdf",
    ]),
    ("黑龙江大学", "Provincial_Key_Public", "黑龙江省", [
        "https://xxgk.hlju.edu.cn/info/2006/4931.htm",
    ]),
    ("浙江工商大学", "Provincial_Key_Public", "浙江省", [
        "https://xxgk.zjgsu.edu.cn/1970/0101/c4885a202449/page.htm",
    ]),
    ("贵州商学院", "Regional_Applied_Public", "贵州省", [
        "https://www.gzcc.edu.cn/zsjyc/contents/1906/5378.html",
    ]),
    ("湖南财政经济学院", "Regional_Applied_Public", "湖南省", [
        "https://www.hufe.edu.cn/jyzx/info/1061/4741.htm",
    ]),
    ("武夷学院", "Regional_Applied_Public", "福建省", [
        "https://www.wuyiu.edu.cn/xsc/2025/0325/c450a104222/page.htm",
    ]),
    ("广西物流职业技术学院", "Vocational_College_Public", "广西壮族自治区", [
        "https://www.gxlvtc.edu.cn/info/1084/34431.htm",
    ]),
    ("贵州健康职业学院", "Vocational_College_Public", "贵州省", [
        "https://www.gzjkzy.edu.cn/html/917/2025-05-22/content-5589.html",
    ]),
    ("北京理工大学", "985_DoubleFirstClass_A", "北京市", [
        "https://xxgk.bit.edu.cn/docs//2021-09/19c6a580920742a7aff092316431c5b1.pdf",
        "https://xxgk.bit.edu.cn/jxzlxx/bysjyzlndbg/index.htm",
    ]),
    ("电子科技大学", "985_DoubleFirstClass_A", "四川省", [
        "https://xxgkw.uestc.edu.cn/info/1078/6257.htm",
        "https://xxgkw.uestc.edu.cn/info/1078/5869.htm",
    ]),
]


def main() -> int:
    t0 = time.time()
    existing: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    have_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in existing}
    have_unis = {r["uni_name_cn"] for r in existing}

    # Probe schools not yet in panel OR priority schools with < 2 reports
    counts: dict[str, int] = {}
    for r in existing:
        counts[r["uni_name_cn"]] = counts.get(r["uni_name_cn"], 0) + 1

    targets = [s for s in WAVE4_DIRECT_SEEDS if counts.get(s[0], 0) < 2]
    print(f"[Wave 4 Direct] Starting from {len(have_unis)} unis / {len(existing)} reports. Probing {len(targets)} verified direct URLs...", flush=True)

    all_new: list[dict[str, Any]] = []
    scanned_queue: list[dict[str, Any]] = json.loads(SCANNED_QUEUE_JSON.read_text(encoding="utf-8")) if SCANNED_QUEUE_JSON.exists() else []

    ex = concurrent.futures.ThreadPoolExecutor(max_workers=20)
    futs = {ex.submit(crawl_one_deep, spec): spec[0] for spec in targets}
    done = 0
    try:
        for fut in concurrent.futures.as_completed(futs, timeout=120):
            done += 1
            try:
                r = fut.result()
            except Exception:
                continue
            if r["records"]:
                all_new.extend(r["records"])
            if r["scanned_pdfs"]:
                scanned_queue.extend(r["scanned_pdfs"])
            if done % 10 == 0 or done == len(targets):
                new_u = len({x["uni_name_cn"] for x in all_new} - have_unis)
                print(f"  Progress {done}/{len(targets)} ({time.time()-t0:.1f}s) | new_records={len(all_new)} | brand_new_unis={new_u} | total_unis={len(have_unis)+new_u} | mineru_queue={len(scanned_queue)}", flush=True)
    except concurrent.futures.TimeoutError:
        print(f"  [Timeout guard triggered at {done}/{len(targets)}; saving completed]", flush=True)
    finally:
        ex.shutdown(wait=False, cancel_futures=True)

    merged = list(existing)
    added = 0
    for rec in all_new:
        key = (rec["uni_name_cn"], int(rec["cohort_year"]))
        if key not in have_keys:
            have_keys.add(key)
            merged.append(rec)
            added += 1

    merged.sort(key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(merged, ensure_ascii=False, indent=2), encoding="utf-8")

    df = pd.DataFrame(merged)
    df.to_csv(ROOT / "data" / "cn_uni_employment_panel_expanded.csv", index=False, encoding="utf-8-sig")
    df.to_parquet(ROOT / "data" / "cn_uni_employment_panel_expanded.parquet", index=False)

    dedup_scan = {item["sha256"]: item for item in scanned_queue}
    SCANNED_QUEUE_JSON.write_text(json.dumps(list(dedup_scan.values()), ensure_ascii=False, indent=2), encoding="utf-8")

    audit = json.loads(AUDIT_JSON.read_text(encoding="utf-8")) if AUDIT_JSON.exists() else {}
    audit["wave4_direct_finished_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    audit["wave4_direct_elapsed_sec"] = round(time.time() - t0, 1)
    audit["wave4_direct_probed"] = len(targets)
    audit["wave4_direct_new_records_added"] = added
    audit["mineru_scanned_queue_total"] = len(dedup_scan)
    audit["total_verified_universities"] = int(df["uni_name_cn"].nunique())
    audit["total_verified_school_years"] = int(len(df))
    audit["provinces_covered"] = int(df["province"].nunique())
    audit["tier_breakdown"] = {str(k): int(v) for k, v in df.groupby("uni_tier")["uni_name_cn"].nunique().items()}
    audit["year_breakdown"] = {str(k): int(v) for k, v in df["cohort_year"].value_counts().sort_index().items()}
    AUDIT_JSON.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"\n[Wave 4 Direct DONE in {time.time()-t0:.1f}s]")
    print(f"  Total verified universities: {df['uni_name_cn'].nunique()}")
    print(f"  Total verified school-years: {len(df)} (+{added} new)")
    print(f"  Provinces covered: {df['province'].nunique()}")
    print(f"  Scanned PDFs queued for MinerU OCR: {len(dedup_scan)}")
    print("  Tier breakdown:", audit["tier_breakdown"], flush=True)
    os._exit(0)


if __name__ == "__main__":
    raise SystemExit(main())
