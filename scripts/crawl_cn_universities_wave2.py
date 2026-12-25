#!/usr/bin/env python3
"""
crawl_cn_universities_wave2.py
==============================
Wave-2 National Chinese University `.edu.cn` 《毕业生就业质量年度报告》
Compliant Multi-Tier Crawler + Scanned-PDF Queue Builder for MinerU OCR.

Features:
  1. Preserves & merges all existing verified records in `config/cn_uni_employment_panel.json` (73 unis / 219 reports).
  2. Probes 230+ additional multi-tier universities across all 31 mainland provinces
     (remaining 985/211, provincial key, normal/medical/finance/agri/tech, applied, and vocational colleges).
  3. Strict Zero-Bypass Compliance (never bypasses WAF JS challenges, CAPTCHAs, login walls, or encrypted PDFs).
  4. Built-in Audit-Hardened Extraction:
     - Cohort year anchored strictly to PDF body title (never URL upload timestamp or hex hash).
     - `dest_rate` prioritizes overall (`总体/整体/全校/总`) over subgroup rates.
     - `further_study_rate` excludes undergraduate-only matches via negative lookbehind.
     - `it_tech_ind_rate` avoids multi-item sentence drift (e.g. grabbing Manufacturing or Healthcare % before IT).
  5. Automatic Scanned-PDF Capture for MinerU:
     - Any valid non-encrypted employment PDF whose `pdftotext` output is sparse (< 250 Chinese chars)
       is archived under `data/cn_uni_scanned/` and queued in `data/cn_uni_scanned_queue.json`
       for subsequent high-accuracy OCR parsing via MinerU 4.5.3.
"""

from __future__ import annotations

import concurrent.futures
import datetime
import hashlib
import json
import re
import ssl
import subprocess
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
ARCHIVE_DIR = ROOT / "data" / "cn_uni_archive"
SCANNED_DIR = ROOT / "data" / "cn_uni_scanned"
ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
SCANNED_DIR.mkdir(parents=True, exist_ok=True)

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
SCANNED_QUEUE_JSON = ROOT / "data" / "cn_uni_scanned_queue.json"
AUDIT_JSON = ROOT / "data" / "cn_uni_crawl_audit.json"

UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
CTX = ssl.create_default_context()
CTX.check_hostname = False
CTX.verify_mode = ssl.CERT_NONE


def dom_seeds(domain: str, extras: list[str] | None = None) -> list[str]:
    urls = list(extras or [])
    for sub in ("xxgk", "info", "gk"):
        u = f"https://{sub}.{domain}/"
        if u not in urls:
            urls.append(u)
    return urls


# ---------------------------------------------------------------------------
# Wave 2 National Registry: (uni_name_cn, uni_tier, province, seed_urls[])
# ---------------------------------------------------------------------------
WAVE2_SEEDS: list[tuple[str, str, str, list[str]]] = [
    # === Priority Missing 985 / 211 / Double First-Class (exact portals + scanned PDF capture) ===
    ("北京大学", "985_DoubleFirstClass_A", "北京市", [
        "https://scc.pku.edu.cn/userfiles/ff80808158467de901584bc7b814030d/files/cms/article/attachment/2024/10/%E5%8C%97%E4%BA%AC%E5%A4%A7%E5%AD%A62023%E5%B9%B4%E6%AF%95%E4%B8%9A%E7%94%9F%E5%B0%B1%E4%B8%9A%E8%B4%A8%E9%87%8F%E5%B9%B4%E5%BA%A6%E6%8A%A5%E5%91%8A.pdf",
        "https://xxgk.pku.edu.cn/",
    ]),
    ("上海交通大学", "985_DoubleFirstClass_A", "上海市", [
        "https://gk.sjtu.edu.cn/phone/list/gxbysjyzlndbg",
        "https://gk.sjtu.edu.cn/Phone/List/gxbysjyzlndbg1",
    ]),
    ("东南大学", "985_DoubleFirstClass_A", "江苏省", [
        "https://xxgk.seu.edu.cn/gxbysjyzlndbg/list.htm",
        "https://xxgk.seu.edu.cn/12586/list.htm",
    ]),
    ("四川大学", "985_DoubleFirstClass_A", "四川省", [
        "https://xxgk.scu.edu.cn/index/xsgl/xsjy/gxbysjyzlndbg.htm",
        "https://xxgk.scu.edu.cn/index/xsgl/xsjy.htm",
    ]),
    ("山东大学", "985_DoubleFirstClass_A", "山东省", [
        "https://www.xxgk.sdu.edu.cn/gkml1/jxzlxx.htm",
        "https://www.xxgk.sdu.edu.cn/",
    ]),
    ("吉林大学", "985_DoubleFirstClass_A", "吉林省", [
        "https://jdjyw.jlu.edu.cn/portal/article/details?id=6095b09efcd04380afefc6dd34c72d57",
        "https://xxgk.jlu.edu.cn/",
    ]),
    ("华中科技大学", "985_DoubleFirstClass_A", "湖北省", [
        "http://xxgk.hust.edu.cn/",
    ]),
    ("中国农业大学", "985_DoubleFirstClass_A", "北京市", [
        "http://xxgk.cau.edu.cn/col/col25327/index.html",
        "https://xxgk.cau.edu.cn/",
    ]),
    ("北京理工大学", "985_DoubleFirstClass_A", "北京市", [
        "https://xxgk.bit.edu.cn/jxzlxx/bysjyzlndbg/index.htm",
        "https://xxgk.bit.edu.cn/docs//2021-09/19c6a580920742a7aff092316431c5b1.pdf",
    ]),
    ("电子科技大学", "985_DoubleFirstClass_A", "四川省", [
        "https://xxgkw.uestc.edu.cn/info/1078/6257.htm",
        "https://xxgkw.uestc.edu.cn/info/1078/5869.htm",
        "https://xxgkw.uestc.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("上海财经大学", "211_DoubleFirstClass", "上海市", [
        "https://gongkai.sufe.edu.cn/jyzlndbg/list.htm",
    ]),
    ("海南大学", "211_DoubleFirstClass", "海南省", [
        "https://info.hainanu.edu.cn/gksx/jiaoxue/jx8.htm",
        "https://info.hainanu.edu.cn/",
    ]),
    ("宁夏大学", "211_DoubleFirstClass", "宁夏回族自治区", [
        "https://office.nxu.edu.cn/xxgk/dwzwgk/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("中国地质大学（武汉）", "211_DoubleFirstClass", "湖北省", [
        "https://xxgk.cug.edu.cn/xxgkqd/jxzlxx/gxbysjyzlndbg.htm",
        "https://xxgk.cug.edu.cn/info/1054/3489.htm",
    ]),
    ("北京邮电大学", "211_DoubleFirstClass", "北京市", [
        "https://xxgk.bupt.edu.cn/xxgksxqd1/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("华东师范大学", "985_DoubleFirstClass_A", "上海市", [
        "https://xxgk.ecnu.edu.cn/11889/list.htm",
    ]),
    ("华东政法大学", "Provincial_Key_Public", "上海市", [
        "https://xxgk.ecupl.edu.cn/",
        "https://www.ecupl.edu.cn/",
    ]),
    ("上海中医药大学", "DoubleFirstClass", "上海市", [
        "https://xxgk.shutcm.edu.cn/7441/list.htm",
    ]),
    ("上海商学院", "Regional_Applied_Public", "上海市", [
        "https://xxgk.sbs.edu.cn/xxgklm/xsswgl/bysjyzlndbg/index.htm",
    ]),
    ("上海应用技术大学", "Provincial_Key_Public", "上海市", [
        "https://info.sit.edu.cn/",
    ]),
    ("上海中侨职业技术大学", "Vocational_Undergrad_Private", "上海市", [
        "https://dzb.shzq.edu.cn/jygzzjyfx/list.htm",
    ]),

    # === Exact Google-Discovered Regional / Provincial / Vocational Portals ===
    ("河北科技大学", "Provincial_Key_Public", "河北省", [
        "https://www.hebust.edu.cn/xxgkzt/xwgkml/jxzlxx/gxbysjyzlndbg/index.htm",
    ]),
    ("河北旅游职业学院", "Vocational_College_Public", "河北省", [
        "https://www.hbly.edu.cn/jyw/xxzx/jyzlnb.htm",
        "https://www.hbly.edu.cn/xxgk/xxgkml/zsjyxx/gxbysjyzlndbg.htm",
    ]),
    ("中北大学", "Provincial_Key_Public", "山西省", [
        "https://zbxxgk.nuc.edu.cn/xxgk/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("内蒙古工业大学", "Provincial_Key_Public", "内蒙古自治区", [
        "https://xxgk.imut.edu.cn/",
    ]),
    ("大连理工大学城市学院", "Regional_Applied_Private", "辽宁省", [
        "https://www.dlutci.edu.cn/xxgk/xxgk/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("吉林农业科技学院", "Regional_Applied_Public", "吉林省", [
        "http://hjiuye.jlnku.edu.cn/tzgg/7646.jhtml",
        "https://xxgk.jlnku.edu.cn/",
    ]),
    ("黑龙江工业学院", "Regional_Applied_Public", "黑龙江省", [
        "https://www.hljut.edu.cn/info/2142/8372.htm",
    ]),
    ("徐州工程学院", "Regional_Applied_Public", "江苏省", [
        "https://xxgk.xzit.edu.cn/3183/list.htm",
    ]),
    ("徐州医科大学", "Provincial_Key_Public", "江苏省", [
        "https://xxgk.xzhmu.edu.cn/xxgkqd/jxzl/bysjyzlndbg.htm",
    ]),
    ("江苏财经职业技术学院", "Vocational_College_Public", "江苏省", [
        "https://xxgk.jscj.edu.cn/gxbysjyzlndbg/list.htm",
    ]),
    ("江苏安全技术职业学院", "Vocational_College_Public", "江苏省", [
        "https://xxgk.jscst.edu.cn/jyzlndbg/list.htm",
    ]),
    ("江苏旅游职业学院", "Vocational_College_Public", "江苏省", [
        "https://www.jstc.edu.cn/xxgk/gkml.htm",
    ]),
    ("浙江理工大学", "Provincial_Key_Public", "浙江省", [
        "https://jyb.zstu.edu.cn/attachment/zstu/ueditor/file/20240229/6278_%E6%B5%99%E6%B1%9F%E7%90%86%E5%B7%A5%E5%A4%A7%E5%AD%A62023%E5%B1%8A%E6%AF%95%E4%B8%9A%E7%94%9F%E5%B0%B1%E4%B8%9A%E8%B4%A8%E9%87%8F%E5%B9%B4%E5%BA%A6%E6%8A%A5%E5%91%8A.pdf",
        "https://xxgk.zstu.edu.cn/",
    ]),
    ("浙江万里学院", "Regional_Applied_Public", "浙江省", [
        "https://career.zwu.edu.cn/jyzlbg/list.htm",
    ]),
    ("浙江机电职业技术大学", "Vocational_Undergrad_Public", "浙江省", [
        "https://jy.zime.edu.cn/UpLoadFiels/pdf/2021-1/20210114145656473.pdf",
        "https://xxgk.zime.edu.cn/",
    ]),
    ("安徽职业技术学院", "Vocational_College_Public", "安徽省", [
        "https://www.uta.edu.cn/fzxy/2024/0423/c267a144766/page.htm",
        "https://xxgk.uta.edu.cn/",
    ]),
    ("安徽城市管理职业学院", "Vocational_College_Public", "安徽省", [
        "https://www.cua.edu.cn/xxgkw/gxbysjyzlndbg/list.htm",
    ]),
    ("华东交通大学", "Provincial_Key_Public", "江西省", [
        "https://www.ecjtu.edu.cn/xyfw/xxgk1.htm",
        "https://xxgk.ecjtu.edu.cn/",
    ]),
    ("山东城市建设职业学院", "Vocational_College_Public", "山东省", [
        "https://www.sduc.edu.cn/xxgk/jxzl1/jyzl.htm",
    ]),
    ("郑州航空工业管理学院", "Provincial_Key_Public", "河南省", [
        "https://zsjyc.zua.edu.cn/info/1022/2661.htm",
        "https://xxgk.zua.edu.cn/",
    ]),
    ("新乡工程学院", "Regional_Applied_Private", "河南省", [
        "https://www.xxgc.edu.cn/xxgk/bysjyzlbg.htm",
    ]),
    ("河南工业贸易职业学院", "Vocational_College_Public", "河南省", [
        "https://www.hngm.edu.cn/__local/6/AC/54/6477E3E3D44467CBED88338A37D_F494F0AC_D8E3F5.pdf",
    ]),
    ("焦作工贸职业学院", "Vocational_College_Private", "河南省", [
        "https://www.jzcit.edu.cn/321/list.htm",
    ]),
    ("武汉交通职业学院", "Vocational_College_Public", "湖北省", [
        "https://xxgk.whtcc.edu.cn/__local/2/F1/C0/A082768B6C9CA9FC4420773547D_F5905836_194245D.pdf",
        "https://xxgk.whtcc.edu.cn/",
    ]),
    ("湖南科技大学潇湘学院", "Regional_Applied_Private", "湖南省", [
        "https://www.hnust.edu.cn/docs//2021-10/f8fea523484b4cf8a3c15e7be6ce78ec.pdf",
    ]),
    ("广东工业大学", "Provincial_Key_Public", "广东省", [
        "https://career.gdut.edu.cn/news/index/tag/jyzlbg",
        "https://xxgk.gdut.edu.cn/",
    ]),
    ("深圳职业技术大学", "Vocational_Undergrad_Public", "广东省", [
        "https://www.szpu.edu.cn/xxgk1/jxzl/zlnb.htm",
    ]),
    ("广东轻工职业技术大学", "Vocational_Undergrad_Public", "广东省", [
        "https://xxgk.gdipu.edu.cn/zlbg.htm",
    ]),
    ("广东建设职业技术学院", "Vocational_College_Public", "广东省", [
        "https://xxgk.gdcvi.edu.cn/gkml/jxzlxx/gxbysjyzwndbg/index.htm",
    ]),
    ("广州软件学院", "Regional_Applied_Private", "广东省", [
        "https://www.gzus.edu.cn/xxgkw/ksdhlm/jxzlxx/bysjyzlndbg.htm",
    ]),
    ("广东科技学院", "Regional_Applied_Private", "广东省", [
        "https://www.gdust.edu.cn/yyx/yyx/20241205/16101.html",
    ]),
    ("广州城建职业学院", "Vocational_College_Private", "广东省", [
        "https://jxjc2024.gzccc.edu.cn/__local/F/D0/06/99B66756B870F332534C84145FD_5C9F63FA_18EDC0.pdf",
    ]),
    ("广西科技大学", "Provincial_Key_Public", "广西壮族自治区", [
        "https://www.gxust.edu.cn/xxgk/xxgk/xxgknr/jxzlxx/gxbysjyzlndbg.htm",
    ]),
    ("重庆理工大学", "Provincial_Key_Public", "重庆市", [
        "https://xxgk.cqut.edu.cn/xxgklm1/xsgl/bysjyzlndbg.htm",
    ]),
    ("重庆人文科技学院", "Regional_Applied_Private", "重庆市", [
        "https://site.cqrk.edu.cn/ewebeditor/uploadfile/2024010910250924049.pdf",
    ]),
    ("重庆城市职业学院", "Vocational_College_Public", "重庆市", [
        "https://www.cqcvc.edu.cn/notice.thtml?t=12288",
    ]),
    ("重庆化工职业学院", "Vocational_College_Public", "重庆市", [
        "https://jyb.cqcivc.edu.cn/article_29436.html",
    ]),
    ("四川文理学院", "Regional_Applied_Public", "四川省", [
        "https://zjc.sasu.edu.cn/info/1020/4883.htm",
    ]),
    ("四川信息职业技术学院", "Vocational_College_Public", "四川省", [
        "https://xxgk.scitc.edu.cn/_img/dwyw/2024/11/06/2024110615285653783.pdf",
    ]),
    ("四川建筑职业技术学院", "Vocational_College_Public", "四川省", [
        "https://www.scac.edu.cn/info/1013/13995.htm",
    ]),
    ("四川工商职业技术学院", "Vocational_College_Public", "四川省", [
        "https://qg.sctbc.edu.cn/info/2063/2732.htm",
    ]),
    ("昆明理工大学", "Provincial_Key_Public", "云南省", [
        "https://www.kmust.edu.cn/info/1363/47983.htm",
        "https://xxgk.kmust.edu.cn/",
    ]),
    ("西安理工大学", "Provincial_Key_Public", "陕西省", [
        "https://xxgk.xaut.edu.cn/jxzlxx/gxbysjyzlndbg.htm",
        "https://job.xaut.edu.cn/zlxz/bysjyzlbg.htm",
    ]),
    ("西安工程大学", "Provincial_Key_Public", "陕西省", [
        "https://xxgk.xpu.edu.cn/info/1008/1521.htm",
        "https://xxgk.xpu.edu.cn/info/1008/1471.htm",
        "https://xxgk.xpu.edu.cn/",
    ]),
    ("宁夏职业技术大学", "Vocational_Undergrad_Public", "宁夏回族自治区", [
        "https://www.nxtc.edu.cn/zsjy.htm",
        "https://xxgk.nxtc.edu.cn/",
    ]),

    # === Systematic National 31-Province Multi-Tier Sweep (Standard xxgk/info/gk Portals) ===
    # --- Beijing & Tianjin ---
    ("北京工商大学", "Provincial_Key_Public", "北京市", dom_seeds("btbu.edu.cn")),
    ("首都经济贸易大学", "Provincial_Key_Public", "北京市", dom_seeds("cueb.edu.cn")),
    ("北京信息科技大学", "Provincial_Key_Public", "北京市", dom_seeds("bistu.edu.cn")),
    ("北方工业大学", "Provincial_Key_Public", "北京市", dom_seeds("ncut.edu.cn")),
    ("北京物资学院", "Regional_Applied_Public", "北京市", dom_seeds("bwu.edu.cn")),
    ("北京第二外国语学院", "Provincial_Key_Public", "北京市", dom_seeds("bisu.edu.cn")),
    ("北京语言大学", "Provincial_Key_Public", "北京市", dom_seeds("blcu.edu.cn")),
    ("北京电子科技职业学院", "Vocational_College_Public", "北京市", dom_seeds("bpi.edu.cn")),
    ("天津师范大学", "Provincial_Key_Public", "天津市", dom_seeds("tjnu.edu.cn")),
    ("天津理工大学", "Provincial_Key_Public", "天津市", dom_seeds("tjut.edu.cn")),
    ("天津科技大学", "Provincial_Key_Public", "天津市", dom_seeds("tust.edu.cn")),
    ("天津财经大学", "Provincial_Key_Public", "天津市", dom_seeds("tjufe.edu.cn")),
    ("天津商业大学", "Provincial_Key_Public", "天津市", dom_seeds("tjcu.edu.cn")),
    ("天津外国语大学", "Provincial_Key_Public", "天津市", dom_seeds("tjfsu.edu.cn")),
    ("天津城建大学", "Regional_Applied_Public", "天津市", dom_seeds("tcu.edu.cn")),
    ("天津职业大学", "Vocational_College_Public", "天津市", dom_seeds("tjtc.edu.cn")),

    # --- Hebei, Shanxi, Inner Mongolia ---
    ("河北大学", "Provincial_Key_Public", "河北省", dom_seeds("hbu.edu.cn")),
    ("燕山大学", "Provincial_Key_Public", "河北省", dom_seeds("ysu.edu.cn")),
    ("河北师范大学", "Provincial_Key_Public", "河北省", dom_seeds("hebtu.edu.cn")),
    ("石家庄铁道大学", "Provincial_Key_Public", "河北省", dom_seeds("stdu.edu.cn")),
    ("河北农业大学", "Provincial_Key_Public", "河北省", dom_seeds("hebau.edu.cn")),
    ("河北经贸大学", "Provincial_Key_Public", "河北省", dom_seeds("hueb.edu.cn")),
    ("华北理工大学", "Provincial_Key_Public", "河北省", dom_seeds("ncst.edu.cn")),
    ("河北地质大学", "Regional_Applied_Public", "河北省", dom_seeds("hgu.edu.cn")),
    ("河北工程大学", "Provincial_Key_Public", "河北省", dom_seeds("hebeu.edu.cn")),
    ("山西大学", "DoubleFirstClass", "山西省", dom_seeds("sxu.edu.cn")),
    ("太原理工大学", "211_DoubleFirstClass", "山西省", dom_seeds("tyut.edu.cn")),
    ("山西财经大学", "Provincial_Key_Public", "山西省", dom_seeds("sxufe.edu.cn")),
    ("山西师范大学", "Provincial_Key_Public", "山西省", dom_seeds("sxnu.edu.cn")),
    ("太原科技大学", "Provincial_Key_Public", "山西省", dom_seeds("tyust.edu.cn")),
    ("山西农业大学", "Provincial_Key_Public", "山西省", dom_seeds("sxau.edu.cn")),
    ("山西医科大学", "Provincial_Key_Public", "山西省", dom_seeds("sxmu.edu.cn")),
    ("内蒙古大学", "211_DoubleFirstClass", "内蒙古自治区", dom_seeds("imu.edu.cn")),
    ("内蒙古师范大学", "Provincial_Key_Public", "内蒙古自治区", dom_seeds("imnu.edu.cn")),
    ("内蒙古农业大学", "Provincial_Key_Public", "内蒙古自治区", dom_seeds("imau.edu.cn")),
    ("内蒙古科技大学", "Provincial_Key_Public", "内蒙古自治区", dom_seeds("imust.edu.cn")),

    # --- Liaoning, Jilin, Heilongjiang ---
    ("辽宁大学", "211_DoubleFirstClass", "辽宁省", dom_seeds("lnu.edu.cn")),
    ("大连海事大学", "211_DoubleFirstClass", "辽宁省", dom_seeds("dlmu.edu.cn")),
    ("东北财经大学", "Provincial_Key_Public", "辽宁省", dom_seeds("dufe.edu.cn")),
    ("辽宁师范大学", "Provincial_Key_Public", "辽宁省", dom_seeds("lnnu.edu.cn")),
    ("沈阳工业大学", "Provincial_Key_Public", "辽宁省", dom_seeds("sut.edu.cn")),
    ("沈阳航空航天大学", "Provincial_Key_Public", "辽宁省", dom_seeds("sau.edu.cn")),
    ("沈阳建筑大学", "Provincial_Key_Public", "辽宁省", dom_seeds("sjzu.edu.cn")),
    ("沈阳农业大学", "Provincial_Key_Public", "辽宁省", dom_seeds("syau.edu.cn")),
    ("沈阳化工大学", "Provincial_Key_Public", "辽宁省", dom_seeds("syuct.edu.cn")),
    ("大连工业大学", "Provincial_Key_Public", "辽宁省", dom_seeds("depu.edu.cn", ["https://xxgk.dlpu.edu.cn/"])),
    ("大连外国语大学", "Provincial_Key_Public", "辽宁省", dom_seeds("dlufl.edu.cn")),
    ("中国医科大学", "Provincial_Key_Public", "辽宁省", dom_seeds("cmu.edu.cn")),
    ("延边大学", "211_DoubleFirstClass", "吉林省", dom_seeds("ybu.edu.cn")),
    ("东北师范大学", "211_DoubleFirstClass", "吉林省", dom_seeds("nenu.edu.cn")),
    ("长春理工大学", "Provincial_Key_Public", "吉林省", dom_seeds("cust.edu.cn")),
    ("长春工业大学", "Provincial_Key_Public", "吉林省", dom_seeds("ccut.edu.cn")),
    ("吉林财经大学", "Provincial_Key_Public", "吉林省", dom_seeds("jlufe.edu.cn")),
    ("吉林农业大学", "Provincial_Key_Public", "吉林省", dom_seeds("jlau.edu.cn")),
    ("东北电力大学", "Provincial_Key_Public", "吉林省", dom_seeds("neepu.edu.cn")),
    ("北华大学", "Regional_Applied_Public", "吉林省", dom_seeds("beihua.edu.cn")),
    ("黑龙江大学", "Provincial_Key_Public", "黑龙江省", dom_seeds("hlju.edu.cn")),
    ("哈尔滨理工大学", "Provincial_Key_Public", "黑龙江省", dom_seeds("hrbust.edu.cn")),
    ("哈尔滨师范大学", "Provincial_Key_Public", "黑龙江省", dom_seeds("hrbnu.edu.cn")),
    ("东北农业大学", "211_DoubleFirstClass", "黑龙江省", dom_seeds("neau.edu.cn")),
    ("东北石油大学", "Provincial_Key_Public", "黑龙江省", dom_seeds("nepu.edu.cn")),
    ("哈尔滨商业大学", "Provincial_Key_Public", "黑龙江省", dom_seeds("hrbcu.edu.cn")),

    # --- Shanghai, Jiangsu, Zhejiang, Anhui ---
    ("上海海事大学", "Provincial_Key_Public", "上海市", dom_seeds("shmtu.edu.cn")),
    ("上海工程技术大学", "Provincial_Key_Public", "上海市", dom_seeds("sues.edu.cn")),
    ("上海对外经贸大学", "Provincial_Key_Public", "上海市", dom_seeds("suibe.edu.cn")),
    ("上海立信会计金融学院", "Regional_Applied_Public", "上海市", dom_seeds("lixin.edu.cn")),
    ("上海第二工业大学", "Regional_Applied_Public", "上海市", dom_seeds("sspu.edu.cn")),
    ("南京工业大学", "Provincial_Key_Public", "江苏省", dom_seeds("njtech.edu.cn")),
    ("扬州大学", "Provincial_Key_Public", "江苏省", dom_seeds("yzu.edu.cn")),
    ("南京林业大学", "DoubleFirstClass", "江苏省", dom_seeds("njfu.edu.cn")),
    ("南京财经大学", "Provincial_Key_Public", "江苏省", dom_seeds("nufe.edu.cn")),
    ("南京审计大学", "Provincial_Key_Public", "江苏省", dom_seeds("nau.edu.cn")),
    ("南通大学", "Provincial_Key_Public", "江苏省", dom_seeds("ntu.edu.cn")),
    ("常州大学", "Provincial_Key_Public", "江苏省", dom_seeds("cczu.edu.cn")),
    ("江苏师范大学", "Provincial_Key_Public", "江苏省", dom_seeds("jsnu.edu.cn")),
    ("江苏科技大学", "Provincial_Key_Public", "江苏省", dom_seeds("just.edu.cn")),
    ("苏州科技大学", "Provincial_Key_Public", "江苏省", dom_seeds("usts.edu.cn")),
    ("南京工业职业技术大学", "Vocational_Undergrad_Public", "江苏省", dom_seeds("niit.edu.cn")),
    ("无锡职业技术学院", "Vocational_College_Public", "江苏省", dom_seeds("wxit.edu.cn")),
    ("常州信息职业技术学院", "Vocational_College_Public", "江苏省", dom_seeds("ccit.js.cn", ["https://xxgk.czie.edu.cn/"])),
    ("浙江工业大学", "Provincial_Key_Public", "浙江省", dom_seeds("zjut.edu.cn")),
    ("杭州电子科技大学", "Provincial_Key_Public", "浙江省", dom_seeds("hdu.edu.cn")),
    ("宁波大学", "DoubleFirstClass", "浙江省", dom_seeds("nbu.edu.cn")),
    ("浙江师范大学", "Provincial_Key_Public", "浙江省", dom_seeds("zjnu.edu.cn")),
    ("中国计量大学", "Provincial_Key_Public", "浙江省", dom_seeds("cjlu.edu.cn")),
    ("浙江财经大学", "Provincial_Key_Public", "浙江省", dom_seeds("zufe.edu.cn")),
    ("温州大学", "Provincial_Key_Public", "浙江省", dom_seeds("wzu.edu.cn")),
    ("杭州师范大学", "Provincial_Key_Public", "浙江省", dom_seeds("hznu.edu.cn")),
    ("温州医科大学", "Provincial_Key_Public", "浙江省", dom_seeds("wmu.edu.cn")),
    ("嘉兴大学", "Regional_Applied_Public", "浙江省", dom_seeds("zjxu.edu.cn")),
    ("金华职业技术大学", "Vocational_Undergrad_Public", "浙江省", dom_seeds("jhc.cn")),
    ("宁波职业技术学院", "Vocational_College_Public", "浙江省", dom_seeds("nbpt.edu.cn")),
    ("安徽大学", "211_DoubleFirstClass", "安徽省", dom_seeds("ahu.edu.cn")),
    ("安徽师范大学", "Provincial_Key_Public", "安徽省", dom_seeds("ahnu.edu.cn")),
    ("安徽工业大学", "Provincial_Key_Public", "安徽省", dom_seeds("ahut.edu.cn")),
    ("安徽理工大学", "Provincial_Key_Public", "安徽省", dom_seeds("aust.edu.cn")),
    ("安徽财经大学", "Provincial_Key_Public", "安徽省", dom_seeds("aufe.edu.cn")),
    ("安徽农业大学", "Provincial_Key_Public", "安徽省", dom_seeds("ahau.edu.cn")),
    ("安徽工程大学", "Provincial_Key_Public", "安徽省", dom_seeds("ahpu.edu.cn")),
    ("安徽建筑大学", "Provincial_Key_Public", "安徽省", dom_seeds("ahjzu.edu.cn")),
    ("安徽医科大学", "Provincial_Key_Public", "安徽省", dom_seeds("ahmu.edu.cn")),

    # --- Fujian, Jiangxi, Shandong ---
    ("福州大学", "211_DoubleFirstClass", "福建省", dom_seeds("fzu.edu.cn")),
    ("福建师范大学", "Provincial_Key_Public", "福建省", dom_seeds("fjnu.edu.cn")),
    ("福建农林大学", "Provincial_Key_Public", "福建省", dom_seeds("fafu.edu.cn")),
    ("集美大学", "Provincial_Key_Public", "福建省", dom_seeds("jmu.edu.cn")),
    ("华侨大学", "Provincial_Key_Public", "福建省", dom_seeds("hqu.edu.cn")),
    ("福建理工大学", "Provincial_Key_Public", "福建省", dom_seeds("fjut.edu.cn")),
    ("闽南师范大学", "Regional_Applied_Public", "福建省", dom_seeds("mnnu.edu.cn")),
    ("厦门理工学院", "Regional_Applied_Public", "福建省", dom_seeds("xmut.edu.cn")),
    ("南昌大学", "211_DoubleFirstClass", "江西省", dom_seeds("ncu.edu.cn")),
    ("江西财经大学", "Provincial_Key_Public", "江西省", dom_seeds("jxufe.edu.cn")),
    ("江西师范大学", "Provincial_Key_Public", "江西省", dom_seeds("jxnu.edu.cn")),
    ("江西理工大学", "Provincial_Key_Public", "江西省", dom_seeds("jxust.edu.cn")),
    ("南昌航空大学", "Provincial_Key_Public", "江西省", dom_seeds("nchu.edu.cn")),
    ("江西农业大学", "Provincial_Key_Public", "江西省", dom_seeds("jxau.edu.cn")),
    ("东华理工大学", "Provincial_Key_Public", "江西省", dom_seeds("ecut.edu.cn")),
    ("景德镇陶瓷大学", "Provincial_Key_Public", "江西省", dom_seeds("jcu.edu.cn")),
    ("山东师范大学", "Provincial_Key_Public", "山东省", dom_seeds("sdnu.edu.cn")),
    ("青岛大学", "Provincial_Key_Public", "山东省", dom_seeds("qdu.edu.cn")),
    ("山东科技大学", "Provincial_Key_Public", "山东省", dom_seeds("sdust.edu.cn")),
    ("济南大学", "Provincial_Key_Public", "山东省", dom_seeds("ujn.edu.cn")),
    ("青岛科技大学", "Provincial_Key_Public", "山东省", dom_seeds("qust.edu.cn")),
    ("山东财经大学", "Provincial_Key_Public", "山东省", dom_seeds("sdufe.edu.cn")),
    ("曲阜师范大学", "Provincial_Key_Public", "山东省", dom_seeds("qfnu.edu.cn")),
    ("齐鲁工业大学", "Provincial_Key_Public", "山东省", dom_seeds("qlu.edu.cn")),
    ("烟台大学", "Provincial_Key_Public", "山东省", dom_seeds("ytu.edu.cn")),
    ("山东理工大学", "Provincial_Key_Public", "山东省", dom_seeds("sdut.edu.cn")),
    ("山东农业大学", "Provincial_Key_Public", "山东省", dom_seeds("sdau.edu.cn")),
    ("青岛理工大学", "Provincial_Key_Public", "山东省", dom_seeds("qut.edu.cn")),
    ("山东建筑大学", "Provincial_Key_Public", "山东省", dom_seeds("sdjzu.edu.cn")),
    ("鲁东大学", "Regional_Applied_Public", "山东省", dom_seeds("ldu.edu.cn")),
    ("聊城大学", "Regional_Applied_Public", "山东省", dom_seeds("lcu.edu.cn")),
    ("淄博职业学院", "Vocational_College_Public", "山东省", dom_seeds("zbvc.edu.cn")),

    # --- Henan, Hubei, Hunan ---
    ("郑州大学", "211_DoubleFirstClass", "河南省", dom_seeds("zzu.edu.cn")),
    ("河南大学", "DoubleFirstClass", "河南省", dom_seeds("henu.edu.cn")),
    ("河南工业大学", "Provincial_Key_Public", "河南省", dom_seeds("haut.edu.cn")),
    ("河南科技大学", "Provincial_Key_Public", "河南省", dom_seeds("haust.edu.cn")),
    ("河南理工大学", "Provincial_Key_Public", "河南省", dom_seeds("hpu.edu.cn")),
    ("郑州轻工业大学", "Provincial_Key_Public", "河南省", dom_seeds("zzuli.edu.cn")),
    ("华北水利水电大学", "Provincial_Key_Public", "河南省", dom_seeds("ncwu.edu.cn")),
    ("河南财经政法大学", "Provincial_Key_Public", "河南省", dom_seeds("huel.edu.cn")),
    ("河南农业大学", "Provincial_Key_Public", "河南省", dom_seeds("henau.edu.cn")),
    ("黄河水利职业技术学院", "Vocational_College_Public", "河南省", dom_seeds("yrcti.edu.cn")),
    ("华中师范大学", "211_DoubleFirstClass", "湖北省", dom_seeds("ccnu.edu.cn")),
    ("中南财经政法大学", "211_DoubleFirstClass", "湖北省", dom_seeds("zuel.edu.cn")),
    ("华中农业大学", "211_DoubleFirstClass", "湖北省", dom_seeds("hzau.edu.cn")),
    ("湖北大学", "Provincial_Key_Public", "湖北省", dom_seeds("hubu.edu.cn")),
    ("湖北工业大学", "Provincial_Key_Public", "湖北省", dom_seeds("hbut.edu.cn")),
    ("武汉工程大学", "Provincial_Key_Public", "湖北省", dom_seeds("wit.edu.cn")),
    ("武汉纺织大学", "Provincial_Key_Public", "湖北省", dom_seeds("wtu.edu.cn")),
    ("三峡大学", "Provincial_Key_Public", "湖北省", dom_seeds("ctgu.edu.cn")),
    ("长江大学", "Provincial_Key_Public", "湖北省", dom_seeds("yangtzeu.edu.cn")),
    ("中南民族大学", "Provincial_Key_Public", "湖北省", dom_seeds("scuec.edu.cn")),
    ("湖南师范大学", "211_DoubleFirstClass", "湖南省", dom_seeds("hunnu.edu.cn")),
    ("湘潭大学", "DoubleFirstClass", "湖南省", dom_seeds("xtu.edu.cn")),
    ("长沙理工大学", "Provincial_Key_Public", "湖南省", dom_seeds("csust.edu.cn")),
    ("南华大学", "Provincial_Key_Public", "湖南省", dom_seeds("usc.edu.cn")),
    ("湖南工业大学", "Provincial_Key_Public", "湖南省", dom_seeds("hut.edu.cn")),
    ("中南林业科技大学", "Provincial_Key_Public", "湖南省", dom_seeds("csuft.edu.cn")),
    ("湖南工商大学", "Provincial_Key_Public", "湖南省", dom_seeds("hutb.edu.cn")),
    ("长沙民政职业技术学院", "Vocational_College_Public", "湖南省", dom_seeds("csmzxy.edu.cn")),

    # --- Guangdong, Guangxi, Hainan ---
    ("深圳大学", "Provincial_Key_Public", "广东省", dom_seeds("szu.edu.cn")),
    ("广州大学", "Provincial_Key_Public", "广东省", dom_seeds("gzhu.edu.cn")),
    ("广东外语外贸大学", "Provincial_Key_Public", "广东省", dom_seeds("gdufs.edu.cn")),
    ("华南农业大学", "DoubleFirstClass", "广东省", dom_seeds("scau.edu.cn")),
    ("南方医科大学", "Provincial_Key_Public", "广东省", dom_seeds("smu.edu.cn")),
    ("广东财经大学", "Provincial_Key_Public", "广东省", dom_seeds("gdufe.edu.cn")),
    ("汕头大学", "Provincial_Key_Public", "广东省", dom_seeds("stu.edu.cn")),
    ("东莞理工学院", "Regional_Applied_Public", "广东省", dom_seeds("dgut.edu.cn")),
    ("佛山大学", "Regional_Applied_Public", "广东省", dom_seeds("fosu.edu.cn")),
    ("广东海洋大学", "Provincial_Key_Public", "广东省", dom_seeds("gdou.edu.cn")),
    ("广东技术师范大学", "Regional_Applied_Public", "广东省", dom_seeds("gpnu.edu.cn")),
    ("五邑大学", "Regional_Applied_Public", "广东省", dom_seeds("wyu.edu.cn")),
    ("广州番禺职业技术学院", "Vocational_College_Public", "广东省", dom_seeds("gzpyp.edu.cn")),
    ("顺德职业技术学院", "Vocational_College_Public", "广东省", dom_seeds("sdpt.edu.cn")),
    ("深圳信息职业技术学院", "Vocational_College_Public", "广东省", dom_seeds("sziit.edu.cn")),
    ("广西师范大学", "Provincial_Key_Public", "广西壮族自治区", dom_seeds("gxnu.edu.cn")),
    ("桂林电子科技大学", "Provincial_Key_Public", "广西壮族自治区", dom_seeds("guet.edu.cn")),
    ("桂林理工大学", "Provincial_Key_Public", "广西壮族自治区", dom_seeds("glut.edu.cn")),
    ("广西民族大学", "Provincial_Key_Public", "广西壮族自治区", dom_seeds("gxmzu.edu.cn")),
    ("南宁师范大学", "Regional_Applied_Public", "广西壮族自治区", dom_seeds("nnnu.edu.cn")),
    ("海南师范大学", "Provincial_Key_Public", "海南省", dom_seeds("hainnu.edu.cn")),

    # --- Chongqing, Sichuan, Guizhou, Yunnan, Tibet ---
    ("西南大学", "211_DoubleFirstClass", "重庆市", dom_seeds("swu.edu.cn")),
    ("西南政法大学", "Provincial_Key_Public", "重庆市", dom_seeds("swupl.edu.cn")),
    ("重庆邮电大学", "Provincial_Key_Public", "重庆市", dom_seeds("cqupt.edu.cn")),
    ("重庆交通大学", "Provincial_Key_Public", "重庆市", dom_seeds("cqjtu.edu.cn")),
    ("重庆师范大学", "Provincial_Key_Public", "重庆市", dom_seeds("cqnu.edu.cn")),
    ("重庆工商大学", "Provincial_Key_Public", "重庆市", dom_seeds("ctbu.edu.cn")),
    ("重庆医科大学", "Provincial_Key_Public", "重庆市", dom_seeds("cqmu.edu.cn")),
    ("重庆电子科技职业大学", "Vocational_Undergrad_Public", "重庆市", dom_seeds("cqcet.edu.cn")),
    ("西南财经大学", "211_DoubleFirstClass", "四川省", dom_seeds("swufe.edu.cn")),
    ("四川农业大学", "211_DoubleFirstClass", "四川省", dom_seeds("sicau.edu.cn")),
    ("四川师范大学", "Provincial_Key_Public", "四川省", dom_seeds("sicnu.edu.cn")),
    ("成都理工大学", "DoubleFirstClass", "四川省", dom_seeds("cdut.edu.cn")),
    ("西南石油大学", "DoubleFirstClass", "四川省", dom_seeds("swpu.edu.cn")),
    ("西南科技大学", "Provincial_Key_Public", "四川省", dom_seeds("swust.edu.cn")),
    ("成都信息工程大学", "Provincial_Key_Public", "四川省", dom_seeds("cuit.edu.cn")),
    ("西华大学", "Provincial_Key_Public", "四川省", dom_seeds("xhu.edu.cn")),
    ("成都航空职业技术学院", "Vocational_College_Public", "四川省", dom_seeds("cap.edu.cn")),
    ("贵州师范大学", "Provincial_Key_Public", "贵州省", dom_seeds("gznu.edu.cn")),
    ("贵州财经大学", "Provincial_Key_Public", "贵州省", dom_seeds("gufe.edu.cn")),
    ("贵州民族大学", "Provincial_Key_Public", "贵州省", dom_seeds("gzmu.edu.cn")),
    ("云南大学", "211_DoubleFirstClass", "云南省", dom_seeds("ynu.edu.cn")),
    ("云南师范大学", "Provincial_Key_Public", "云南省", dom_seeds("ynnu.edu.cn")),
    ("云南财经大学", "Provincial_Key_Public", "云南省", dom_seeds("ynufe.edu.cn")),
    ("云南民族大学", "Provincial_Key_Public", "云南省", dom_seeds("ynni.edu.cn")),
    ("云南农业大学", "Provincial_Key_Public", "云南省", dom_seeds("ynau.edu.cn")),
    ("西藏大学", "211_DoubleFirstClass", "西藏自治区", dom_seeds("utibet.edu.cn")),

    # --- Shaanxi, Gansu, Qinghai, Ningxia, Xinjiang ---
    ("西安电子科技大学", "211_DoubleFirstClass", "陕西省", dom_seeds("xidian.edu.cn")),
    ("长安大学", "211_DoubleFirstClass", "陕西省", dom_seeds("chd.edu.cn")),
    ("西北大学", "211_DoubleFirstClass", "陕西省", dom_seeds("nwu.edu.cn")),
    ("西安建筑科技大学", "Provincial_Key_Public", "陕西省", dom_seeds("xauat.edu.cn")),
    ("西安科技大学", "Provincial_Key_Public", "陕西省", dom_seeds("xust.edu.cn")),
    ("西安邮电大学", "Provincial_Key_Public", "陕西省", dom_seeds("xupt.edu.cn")),
    ("西北政法大学", "Provincial_Key_Public", "陕西省", dom_seeds("nwupl.edu.cn")),
    ("西安工业大学", "Provincial_Key_Public", "陕西省", dom_seeds("xatu.edu.cn")),
    ("西安石油大学", "Provincial_Key_Public", "陕西省", dom_seeds("xsyu.edu.cn")),
    ("陕西工业职业技术学院", "Vocational_College_Public", "陕西省", dom_seeds("sxpi.edu.cn")),
    ("西北师范大学", "Provincial_Key_Public", "甘肃省", dom_seeds("nwnu.edu.cn")),
    ("兰州理工大学", "Provincial_Key_Public", "甘肃省", dom_seeds("lut.edu.cn")),
    ("兰州交通大学", "Provincial_Key_Public", "甘肃省", dom_seeds("lzjtu.edu.cn")),
    ("甘肃农业大学", "Provincial_Key_Public", "甘肃省", dom_seeds("gsau.edu.cn")),
    ("西北民族大学", "Provincial_Key_Public", "甘肃省", dom_seeds("xbmu.edu.cn")),
    ("青海大学", "211_DoubleFirstClass", "青海省", dom_seeds("qhu.edu.cn")),
    ("青海师范大学", "Provincial_Key_Public", "青海省", dom_seeds("qhnu.edu.cn")),
    ("宁夏医科大学", "Provincial_Key_Public", "宁夏回族自治区", dom_seeds("nxmu.edu.cn")),
    ("新疆大学", "211_DoubleFirstClass", "新疆维吾尔自治区", dom_seeds("xju.edu.cn")),
    ("石河子大学", "211_DoubleFirstClass", "新疆维吾尔自治区", dom_seeds("shzu.edu.cn")),
    ("新疆师范大学", "Provincial_Key_Public", "新疆维吾尔自治区", dom_seeds("xjnu.edu.cn")),
    ("新疆财经大学", "Provincial_Key_Public", "新疆维吾尔自治区", dom_seeds("xjufe.edu.cn")),
    ("新疆农业大学", "Provincial_Key_Public", "新疆维吾尔自治区", dom_seeds("xjau.edu.cn")),
]


def safe_fetch(url: str, timeout: int = 9, max_bytes: int = 25_000_000) -> tuple[bytes | None, str, str]:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": UA,
            "Accept": "text/html,application/xhtml+xml,application/pdf,*/*;q=0.8",
            "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        },
    )
    try:
        read_deadline = time.time() + max(timeout + 10, 18)
        with urllib.request.urlopen(req, timeout=timeout, context=CTX) as resp:
            ctype = (resp.headers.get("Content-Type") or "").lower()
            final_url = resp.geturl()
            if any(w in final_url.lower() for w in ["cas/login", "authserver", "webvpn", "sso/login"]):
                return None, ctype, "LOGIN_REDIRECT_SKIPPED"
            chunks: list[bytes] = []
            total = 0
            while total < max_bytes:
                if time.time() > read_deadline:
                    return None, ctype, "READ_DEADLINE_EXCEEDED"
                chunk = resp.read(min(65536, max_bytes - total))
                if not chunk:
                    break
                chunks.append(chunk)
                total += len(chunk)
            data = b"".join(chunks)
            if len(data) < 200:
                return None, ctype, "TOO_SMALL"
            if b"%PDF-" not in data[:64]:
                head = data[:4096].decode("utf-8", errors="ignore").lower()
                if any(w in head for w in ["enter the password", "challenge-platform", "waf", "人机验证", "统一身份认证", "请输入验证码", "滑动验证"]):
                    return None, ctype, "WAF_OR_AUTH_SKIPPED"
            return data, ctype, "OK"
    except Exception as exc:
        return None, "", f"ERR:{type(exc).__name__}"


def decode_html(b: bytes) -> str:
    for enc in ("utf-8", "gb18030", "gbk"):
        try:
            return b.decode(enc)
        except Exception:
            continue
    return b.decode("utf-8", errors="ignore")


def extract_year_from_body(text: str) -> int | None:
    """Strictly extract cohort year from report title / opening body (never random hex/upload date)."""
    head = text[:2800]
    for pat in [
        r"(201[89]|202[0-6])\s*届\s*(?:普通)?(?:高校)?(?:本专科|本科|研究生)?毕业生就业质量",
        r"(201[89]|202[0-6])\s*(?:届|年度|年)\s*毕业生就业质量(?:年度)?报告",
        r"毕业生就业质量(?:年度)?报告[（(]\s*(201[89]|202[0-6])\s*(?:届|年度|年)?\s*[)）]",
        r"《[^》]{0,28}(201[89]|202[0-6])\s*(?:届|年度|年)[^》]{0,16}就业质量[^》]{0,10}》",
        r"(201[89]|202[0-6])\s*届毕业生",
    ]:
        m = re.search(pat, head)
        if m:
            return int(m.group(1))
    return None


def extract_year_from_title(title: str) -> int | None:
    m = re.search(r"(201[89]|202[0-6])\s*(?:届|年度|年)", title)
    return int(m.group(1)) if m else None


def is_employment_report_title(title: str) -> bool:
    t = re.sub(r"\s+", "", title)
    if any(bad in t for bad in ["教学质量", "本科教育教学", "艺术教育", "信息公开工作", "信息公开年度", "财务", "招生", "学位", "预算", "决算", "体育", "美育", "实验室", "双高", "高职教育质量", "高等职业教育质量"]):
        return False
    return any(k in t for k in ["就业质量", "就业报告", "就业年报", "就业情况", "就业数据", "毕业去向", "就业工作情况", "就业白皮书"])


def find_links(html_text: str, base_url: str) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
    soup = BeautifulSoup(html_text, "lxml")
    pdfs: list[tuple[str, str]] = []
    pages: list[tuple[str, str]] = []
    seen = set()

    for a in soup.find_all("a", href=True):
        href = a.get("href", "").strip()
        if not href or href.startswith(("javascript:", "#", "mailto:")):
            continue
        full = urllib.parse.urljoin(base_url, href)
        if full in seen:
            continue
        title = a.get_text(" ", strip=True) or a.get("title", "").strip() or Path(urllib.parse.urlparse(full).path).name
        low = full.lower()
        if ".pdf" in low or "virtual_attach_file" in low or "download.jsp" in low or "downfile.jsp" in low:
            seen.add(full)
            pdfs.append((full, title))
        elif is_employment_report_title(title) or any(k in low for k in ["gxbysjyzl", "bysjyzl", "jyzlndbg", "jyzlbg", "jyzlnb"]):
            seen.add(full)
            pages.append((full, title))

    for m in re.finditer(r"""['"]([^'"]+?\.pdf(?:\?[^'"]*)?)['"]""", html_text, re.I):
        raw_u = m.group(1).strip()
        if raw_u.startswith("http") or raw_u.startswith("/"):
            full = urllib.parse.urljoin(base_url, raw_u)
            if full not in seen:
                seen.add(full)
                pdfs.append((full, Path(urllib.parse.urlparse(full).path).name))

    return pdfs, pages


def extract_pdf_text(pdf_path: Path) -> tuple[str, bool]:
    """Returns (text, is_encrypted)."""
    try:
        r = subprocess.run(
            ["pdftotext", "-enc", "UTF-8", str(pdf_path), "-"],
            capture_output=True,
            timeout=20,
        )
        err = r.stderr.decode("utf-8", errors="ignore").lower()
        if "incorrect password" in err or "encrypted" in err:
            return "", True
        if r.returncode != 0:
            return "", False
        return r.stdout.decode("utf-8", errors="ignore"), False
    except Exception:
        return "", False


def parse_metrics_hardened(text: str, uni_name: str, fallback_title_year: int | None) -> dict[str, Any] | None:
    """Audit-hardened extractor with zero fabrication and strict multi-item guards."""
    if not text or len(text) < 400:
        return None
    clean = re.sub(r"[ \t\r\f\v]+", " ", text)
    compact = re.sub(r"(?<=[\u4e00-\u9fff])\s+(?=[\u4e00-\u9fff])", "", clean)
    compact = re.sub(r"(?<=[\u4e00-\u9fff])\s+(?=\d)", "", compact)
    compact = re.sub(r"(?<=\d)\s+(?=[\u4e00-\u9fff%％])", "", compact)
    compact = re.sub(r"\s+", " ", compact)

    head_sample = compact[:3000]
    if ("本科教学质量报告" in head_sample or "本科教育教学质量报告" in head_sample) and "毕业生就业质量" not in head_sample:
        return None
    if ("信息公开工作年度报告" in head_sample or "信息公开年度报告" in head_sample) and "毕业生就业质量" not in head_sample:
        return None
    if not any(k in compact[:7000] for k in ["毕业生", "就业质量", "去向落实", "就业率"]):
        return None

    yr = extract_year_from_body(compact) or fallback_title_year
    if yr is None or yr < 2018 or yr > 2026:
        return None

    evidence: dict[str, str] = {}

    def first_int(patterns: list[str], lo: int, hi: int, key: str) -> int | None:
        for pat in patterns:
            for m in re.finditer(pat, compact):
                raw_num = m.group(1).replace(",", "").replace("，", "")
                try:
                    val = int(raw_num)
                except Exception:
                    continue
                if lo <= val <= hi:
                    s = max(0, m.start() - 14)
                    e = min(len(compact), m.end() + 18)
                    ctx = compact[s:e]
                    # Reject study-abroad / western-region / survey-sample false positives
                    if key == "total_graduates" and any(b in ctx for b in ["留学", "出国", "西部", "选调", "问卷", "回收", "调研", "用人单位", "困难", "少数民族"]):
                        continue
                    evidence[key] = ctx.strip()
                    return val
        return None

    def first_pct(patterns: list[str], lo: float, hi: float, key: str) -> float | None:
        for pat in patterns:
            for m in re.finditer(pat, compact):
                try:
                    val = float(m.group(1))
                except Exception:
                    continue
                if lo <= val <= hi:
                    s = max(0, m.start() - 16)
                    e = min(len(compact), m.end() + 16)
                    evidence[key] = compact[s:e].strip()
                    return round(val / 100.0, 4)
        return None

    # 1. Total graduates
    total_grad = first_int([
        r"(?:20\d{2}\s*(?:届|年))?(?:全日制)?(?:普通)?毕业生(?:总人数|总数|总计|规模)(?:为|达|达到|共计|共有|共|合计)?\s*([1-9]\d{2,4}(?:[,，]\d{3})?)\s*(?:人|名)",
        r"(?:我校|学校|全校|学院)(?:20\d{2}\s*(?:届|年))?(?:全日制)?(?:普通)?毕业生(?:（[^）]{1,18}）)?(?:共计|共有|共|总计|合计|人数为|为)\s*([1-9]\d{2,4}(?:[,，]\d{3})?)\s*(?:人|名)",
        r"共有(?:20\d{2}\s*(?:届|年))?(?:全日制)?(?:普通)?毕业生\s*([1-9]\d{2,4}(?:[,，]\d{3})?)\s*(?:人|名)",
    ], 350, 26000, "total_graduates")

    ba_grad = first_int([
        r"本科(?:毕业生|生)(?:共有|共计|共|为)?\s*([1-9]\d{2,4}(?:[,，]\d{3})?)\s*(?:人|名)",
    ], 100, 20000, "ba_graduates")
    ma_grad = first_int([
        r"硕士(?:研究生|毕业生|生)(?:共有|共计|共|为)?\s*([1-9]\d{1,4}(?:[,，]\d{3})?)\s*(?:人|名)",
    ], 10, 15000, "ma_graduates")
    phd_grad = first_int([
        r"博士(?:研究生|毕业生|生)(?:共有|共计|共|为)?\s*([1-9]\d{0,3}(?:[,，]\d{3})?)\s*(?:人|名)",
    ], 1, 5000, "phd_graduates")

    if total_grad is None and ba_grad and (ma_grad or phd_grad):
        total_grad = ba_grad + (ma_grad or 0) + (phd_grad or 0)
    if total_grad and ba_grad and ba_grad > total_grad:
        ba_grad = None

    # 2. Overall destination rate (strict priority: overall first)
    dest_rate = first_pct([
        r"(?:总体|整体|全校|总)(?:初次|年终)?(?:毕业)?去向落实率(?:为|达到|达|高达|是)\s*(\d{2}(?:\.\d{1,2})?)\s*[%％]",
        r"(?:总体|整体|全校|全员)(?:初次|年终)?就业率(?:为|达到|达|高达|是)\s*(\d{2}(?:\.\d{1,2})?)\s*[%％]",
        r"(?:20\d{2}届)?毕业生(?:总体|整体|初次|年终)?(?:毕业)?去向落实率(?:为|达到|达|高达|是)\s*(\d{2}(?:\.\d{1,2})?)\s*[%％]",
        r"(?:初次|年终)?毕业去向落实率(?:为|达到|达|高达|是)\s*(\d{2}(?:\.\d{1,2})?)\s*[%％]",
        r"毕业生(?:初次|年终)?就业率(?:为|达到|达|高达|是)\s*(\d{2}(?:\.\d{1,2})?)\s*[%％]",
    ], 60.0, 100.0, "dest_rate")

    # 3. Further study rate (undergrad vs overall separated strictly)
    ba_fs_rate = first_pct([
        r"本科(?:毕业生|生)?(?:总体|整体)?深造率(?:为|达到|达|高达|是)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"本科(?:毕业生|生)?(?:国内)?升学(?:及|与|和)?出国(?:（境）|\(境\))?(?:深造)?(?:率|比例)(?:为|达到|达|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"本科(?:毕业生|生)?深造(?:比例|比率)(?:为|达到|达|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
    ], 2.0, 95.0, "ba_further_study_rate")

    fs_rate = first_pct([
        r"(?<!本科)(?<!本科生)(?<!本科毕业)(?:总体|整体|全校|毕业生)?深造率(?:为|达到|达|高达|是)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"(?<!本科)(?<!本科生)(?:国内)?升学(?:及|与|和)?出国(?:（境）|\(境\))?(?:深造)?(?:总)?(?:比例|率)(?:为|达到|达|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
    ], 2.0, 95.0, "further_study_rate")

    # 4. Direct / flexible / SOE
    direct_emp = first_pct([
        r"(?:直接就业|签约就业|协议和合同就业|签就业协议形式就业|单位就业)(?:比例|率|占比)(?:为|达到|达|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
    ], 5.0, 98.0, "direct_emp_rate")

    flex_emp = first_pct([
        r"灵活就业(?:比例|率|占比)?(?:为|达到|达|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
    ], 0.1, 60.0, "flexible_emp_rate")

    soe_rate = first_pct([
        r"国有企业(?:就业)?(?:人数)?(?:占比|比例)(?:为|达到|达|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"(?:到|进入)国有企业(?:就业)?(?:的)?(?:比例|占比)?(?:为|占)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"国有企业\s+(?:\d{1,5}\s+)?(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
    ], 1.0, 85.0, "soe_emp_rate")

    # 5. IT / Software sector (strictly guarded against grabbing preceding Manufacturing/Healthcare % in multi-item lists!)
    it_rate = first_pct([
        r"信息传输[、,，/]?软件和信息技术服务业[”\"'）)]?\s*[（(]\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]\s*[)）]",
        r"信息传输[、,，/]?软件和信息技术服务业[”\"']?(?:占比|比例|就业比例)(?:为|占|达到|达)\s*(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"信息传输[、,，/]?软件和信息技术服务业\s+\d{1,5}\s+(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
        r"信息传输[、,，/]?软件和信息技术服务业\s+(\d{1,2}(?:\.\d{1,2})?)\s*[%％]",
    ], 0.5, 65.0, "it_tech_ind_rate")

    if total_grad is None and dest_rate is None and ba_fs_rate is None and fs_rate is None and it_rate is None:
        return None

    pg_share = None
    if total_grad and ba_grad and total_grad > ba_grad:
        pg_share = round((total_grad - ba_grad) / total_grad, 4)

    return {
        "cohort_year": yr,
        "total_graduates": total_grad,
        "ba_graduates": ba_grad,
        "ma_graduates": ma_grad,
        "phd_graduates": phd_grad,
        "pg_grad_share": pg_share,
        "dest_rate": dest_rate,
        "further_study_rate": fs_rate,
        "ba_further_study_rate": ba_fs_rate,
        "direct_emp_rate": direct_emp,
        "flexible_emp_rate": flex_emp,
        "soe_emp_rate": soe_rate,
        "it_tech_ind_rate": it_rate,
        "evidence": evidence,
    }


def crawl_one(spec: tuple[str, str, str, list[str]]) -> dict[str, Any]:
    uni_name, tier, province, seed_urls = spec
    res: dict[str, Any] = {
        "uni_name_cn": uni_name,
        "uni_tier": tier,
        "province": province,
        "status": "NO_PUBLIC_REPORTS",
        "notes": [],
        "records": [],
        "scanned_pdfs": [],
    }
    candidate_pdfs: list[tuple[str, str, int | None]] = []
    candidate_htmls: list[tuple[str, str, int | None]] = []
    seen_urls: set[str] = set()

    def add_pdf(u: str, t: str, y: int | None = None):
        if u not in seen_urls:
            seen_urls.add(u)
            candidate_pdfs.append((u, t, y or extract_year_from_title(t)))

    def walk(url: str, depth: int = 0):
        if url in seen_urls or depth > 2:
            return
        seen_urls.add(url)
        raw, ctype, st = safe_fetch(url, timeout=9)
        if st != "OK" or raw is None:
            res["notes"].append(f"{url} -> {st}")
            return
        if b"%PDF-" in raw[:64] or "pdf" in ctype:
            add_pdf(url, Path(urllib.parse.urlparse(url).path).name)
            return
        html = decode_html(raw)
        pdfs, pages = find_links(html, url)
        low_u = url.lower()
        in_emp_section = any(k in low_u for k in ["jyzl", "bysjy", "ndbg", "zlnb", "jybg", "gxbys", "jx8", "7441", "3183", "11889", "12586", "25327"])
        for pu, pt in pdfs:
            if is_employment_report_title(pt) or depth >= 1 or in_emp_section:
                add_pdf(pu, pt)

        def score(item: tuple[str, str]) -> tuple[int, int]:
            u2, t2 = item
            y = extract_year_from_title(t2) or 0
            hit = 1 if ("就业质量" in t2 or "就业报告" in t2 or "就业年报" in t2 or "gxbysjyzl" in u2.lower() or "bysjyzl" in u2.lower()) else 0
            return (hit, y)

        pages.sort(key=score, reverse=True)
        for p_u, p_t in pages[:8]:
            if depth == 0:
                walk(p_u, depth + 1)
            elif depth == 1:
                y = extract_year_from_title(p_t)
                if y is None or 2018 <= y <= 2026:
                    r2, ct2, st2 = safe_fetch(p_u, timeout=9)
                    if st2 != "OK" or r2 is None:
                        continue
                    if b"%PDF-" in r2[:64] or "pdf" in ct2:
                        add_pdf(p_u, p_t, y)
                    else:
                        h2 = decode_html(r2)
                        p2, _ = find_links(h2, p_u)
                        if p2:
                            for pu2, pt2 in p2[:3]:
                                add_pdf(pu2, pt2 or p_t, y or extract_year_from_title(pt2))
                        else:
                            candidate_htmls.append((p_u, h2, y))

    for s in seed_urls:
        walk(s, 0)
        if len(candidate_pdfs) >= 6:
            break

    # Prioritize 2018-2026 PDFs, max 6 per school
    candidate_pdfs.sort(key=lambda x: x[2] or 0, reverse=True)
    by_year: dict[int, dict[str, Any]] = {}
    scanned_added = 0

    for pu, pt, py in candidate_pdfs[:8]:
        if len(by_year) >= 6:
            break
        if py is not None and (py < 2018 or py > 2026):
            continue
        raw, ctype, st = safe_fetch(pu, timeout=14)
        if st != "OK" or raw is None or b"%PDF-" not in raw[:64]:
            continue
        sha = hashlib.sha256(raw).hexdigest()
        tmp_path = ARCHIVE_DIR / f"{uni_name}_{py or 'unk'}_{sha[:8]}.pdf"
        tmp_path.write_bytes(raw)
        txt, is_enc = extract_pdf_text(tmp_path)
        if is_enc:
            tmp_path.unlink(missing_ok=True)
            res["notes"].append(f"ENCRYPTED_PDF_SKIPPED {pu[:80]}")
            continue
        zh_chars = len(re.findall(r"[\u4e00-\u9fff]", txt))
        if zh_chars < 250:
            # Likely image-scanned PDF! Save to scanned queue for MinerU (max 2 per school to keep OCR fast & focused)
            if scanned_added < 2 and len(raw) >= 150_000 and (is_employment_report_title(pt) or is_employment_report_title(urllib.parse.unquote(pu)) or py is not None):
                sc_path = SCANNED_DIR / f"{uni_name}_{py or 'unk'}_{sha[:8]}.pdf"
                if not sc_path.exists():
                    sc_path.write_bytes(raw)
                res["scanned_pdfs"].append({
                    "uni_name_cn": uni_name,
                    "uni_tier": tier,
                    "province": province,
                    "guessed_year": py,
                    "title": pt[:120],
                    "source_url": pu,
                    "sha256": sha,
                    "local_path": str(sc_path),
                    "bytes": len(raw),
                })
                scanned_added += 1
            tmp_path.unlink(missing_ok=True)
            continue

        parsed = parse_metrics_hardened(txt, uni_name, py)
        if parsed is None:
            tmp_path.unlink(missing_ok=True)
            continue
        yr = parsed["cohort_year"]
        final_path = ARCHIVE_DIR / f"{uni_name}_{yr}_{sha[:8]}.pdf"
        if final_path != tmp_path:
            tmp_path.rename(final_path)
        if yr not in by_year or sum(v is not None for v in parsed.values()) > sum(v is not None for v in by_year[yr].values()):
            by_year[yr] = {
                "uni_name_cn": uni_name,
                "uni_tier": tier,
                "province": province,
                **{k: v for k, v in parsed.items() if k != "evidence"},
                "source_url": pu,
                "sha256": sha,
                "local_archive": final_path.name,
                "extraction_method": "pdftotext_wave2",
                "evidence": parsed["evidence"],
            }

    # HTML fallback if few PDFs parsed
    if len(by_year) < 2:
        for hu, htxt, hy in candidate_htmls[:4]:
            soup = BeautifulSoup(htxt, "lxml")
            plain = soup.get_text("\n", strip=True)
            parsed = parse_metrics_hardened(plain, uni_name, hy)
            if parsed is None:
                continue
            yr = parsed["cohort_year"]
            if yr in by_year:
                continue
            sha = hashlib.sha256(htxt.encode("utf-8", errors="ignore")).hexdigest()
            hp = ARCHIVE_DIR / f"{uni_name}_{yr}_{sha[:8]}.html"
            hp.write_text(htxt, encoding="utf-8", errors="ignore")
            by_year[yr] = {
                "uni_name_cn": uni_name,
                "uni_tier": tier,
                "province": province,
                **{k: v for k, v in parsed.items() if k != "evidence"},
                "source_url": hu,
                "sha256": sha,
                "local_archive": hp.name,
                "extraction_method": "html_wave2",
                "evidence": parsed["evidence"],
            }

    res["records"] = list(by_year.values())
    if res["records"]:
        res["status"] = f"EXTRACTED_{len(res['records'])}"
    elif res["scanned_pdfs"]:
        res["status"] = f"QUEUED_MINERU_{len(res['scanned_pdfs'])}"
    return res


def main() -> int:
    t0 = time.time()
    existing: list[dict[str, Any]] = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    have_keys = {(r["uni_name_cn"], int(r["cohort_year"])) for r in existing}
    have_unis = {r["uni_name_cn"] for r in existing}
    print(f"[Wave 2] Starting from {len(have_unis)} verified unis / {len(existing)} reports. Probing {len(WAVE2_SEEDS)} universities...")

    all_new_records: list[dict[str, Any]] = []
    scanned_queue: list[dict[str, Any]] = []
    wave2_audit: list[dict[str, Any]] = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
        futs = {ex.submit(crawl_one, spec): spec[0] for spec in WAVE2_SEEDS}
        done = 0
        for fut in concurrent.futures.as_completed(futs):
            done += 1
            uname = futs[fut]
            try:
                r = fut.result()
            except Exception as exc:
                wave2_audit.append({"uni_name_cn": uname, "status": f"ERR:{type(exc).__name__}"})
                continue
            if r["records"]:
                all_new_records.extend(r["records"])
            if r["scanned_pdfs"]:
                scanned_queue.extend(r["scanned_pdfs"])
            wave2_audit.append({
                "uni_name_cn": r["uni_name_cn"],
                "uni_tier": r["uni_tier"],
                "province": r["province"],
                "status": r["status"],
                "n_extracted": len(r["records"]),
                "n_scanned_queued": len(r["scanned_pdfs"]),
                "notes": r["notes"][:4],
            })
            if done % 25 == 0 or done == len(WAVE2_SEEDS):
                new_u = len({x["uni_name_cn"] for x in all_new_records} - have_unis)
                print(f"  Progress {done}/{len(WAVE2_SEEDS)} ({time.time()-t0:.1f}s) | new_records={len(all_new_records)} | brand_new_unis={new_u} | mineru_queue={len(scanned_queue)}", flush=True)

    # Merge with existing protected panel (keep existing records untouched, add new school-years)
    merged = list(existing)
    added = 0
    for rec in all_new_records:
        key = (rec["uni_name_cn"], int(rec["cohort_year"]))
        if key not in have_keys:
            have_keys.add(key)
            clean_rec = {k: v for k, v in rec.items() if k != "evidence"}
            merged.append(clean_rec)
            added += 1

    merged.sort(key=lambda r: (r["uni_name_cn"], int(r["cohort_year"])))
    PANEL_JSON.write_text(json.dumps(merged, ensure_ascii=False, indent=2), encoding="utf-8")

    df = pd.DataFrame(merged)
    df.to_csv(ROOT / "data" / "cn_uni_employment_panel_expanded.csv", index=False, encoding="utf-8-sig")
    df.to_parquet(ROOT / "data" / "cn_uni_employment_panel_expanded.parquet", index=False)

    # Deduplicate scanned queue by sha256
    dedup_scan = {}
    for item in scanned_queue:
        dedup_scan[item["sha256"]] = item
    SCANNED_QUEUE_JSON.write_text(json.dumps(list(dedup_scan.values()), ensure_ascii=False, indent=2), encoding="utf-8")

    # Update audit file
    audit = json.loads(AUDIT_JSON.read_text(encoding="utf-8")) if AUDIT_JSON.exists() else {}
    audit["wave2_finished_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    audit["wave2_elapsed_sec"] = round(time.time() - t0, 1)
    audit["wave2_probed"] = len(WAVE2_SEEDS)
    audit["wave2_new_school_years_added"] = added
    audit["wave2_mineru_scanned_queue"] = len(dedup_scan)
    audit["total_verified_universities"] = int(df["uni_name_cn"].nunique())
    audit["total_verified_school_years"] = int(len(df))
    audit["provinces_covered"] = int(df["province"].nunique())
    audit["tier_breakdown"] = {str(k): int(v) for k, v in df.groupby("uni_tier")["uni_name_cn"].nunique().items()}
    audit["year_breakdown"] = {str(k): int(v) for k, v in df["cohort_year"].value_counts().sort_index().items()}
    audit["wave2_per_university_audit"] = wave2_audit
    AUDIT_JSON.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"\n[Wave 2 DONE in {time.time()-t0:.1f}s]")
    print(f"  Total verified universities: {df['uni_name_cn'].nunique()}")
    print(f"  Total verified school-years: {len(df)} (+{added} new)")
    print(f"  Provinces covered: {df['province'].nunique()}")
    print(f"  Scanned PDFs queued for MinerU OCR: {len(dedup_scan)}")
    print("  Tier breakdown:", audit["tier_breakdown"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
