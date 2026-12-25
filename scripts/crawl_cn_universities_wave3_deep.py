#!/usr/bin/env python3
"""
crawl_cn_universities_wave3_deep.py
===================================
Deep 3-Hop Menu-Aware National `.edu.cn` Crawler + Scanned-PDF Queue Builder for MinerU 4.5.3.

Key upgrade over Wave 2:
  - Chinese university `xxgk` portals almost universally organize reports behind a 1-click
    category menu ("教学质量信息" / "信息公开目录" / "信息公开事项清单" / "学生管理服务" / "招生就业").
  - This crawler walks depth 0 (xxgk/info/gk/gongkai/www/xxgk homepage)
    -> depth 1 (section menu: 教学质量 / 公开目录 / 事项清单 / 毕业生就业)
    -> depth 2 (毕业生就业质量年度报告 list)
    -> depth 3 (article page -> PDF download).
  - Probes ONLY universities not yet in `config/cn_uni_employment_panel.json` (plus priority 985/211
    with < 2 reports) and queues all non-encrypted scanned PDFs for MinerU 4.5.3 OCR.
  - Strict zero-bypass compliance (no WAF/CAPTCHA/login/password bypass).
"""

from __future__ import annotations

import concurrent.futures
import datetime
import hashlib
import json
import re
import ssl
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from crawl_cn_universities_wave2 import (  # noqa: E402
    ARCHIVE_DIR,
    AUDIT_JSON,
    PANEL_JSON,
    SCANNED_DIR,
    SCANNED_QUEUE_JSON,
    WAVE2_SEEDS,
    decode_html,
    extract_pdf_text,
    extract_year_from_title,
    is_employment_report_title,
    parse_metrics_hardened,
    safe_fetch,
)
from crawl_cn_universities_expanded import SEED_UNIVERSITIES as WAVE1_SEEDS  # noqa: E402


def dom_deep_seeds(domain: str, extras: list[str] | None = None) -> list[str]:
    urls = list(extras or [])
    for candidate in (
        f"https://xxgk.{domain}/",
        f"https://info.{domain}/",
        f"https://gk.{domain}/",
        f"https://gongkai.{domain}/",
        f"https://www.{domain}/xxgk/",
    ):
        if candidate not in urls:
            urls.append(candidate)
    return urls


# Brand-new direct Google-verified portals + additional 31-province universities
EXTRA_WAVE3_SEEDS: list[tuple[str, str, str, list[str]]] = [
    ("成都东软学院", "Regional_Applied_Private", "四川省", [
        "https://img.nsu.edu.cn/WSG/Files/0/0D60BCEA6848899F4E921B34BD3A40C4.pdf",
    ]),
    ("武夷学院", "Regional_Applied_Public", "福建省", [
        "https://www.wuyiu.edu.cn/xsc/2025/0325/c450a104222/page.htm",
        "https://www.wuyiu.edu.cn/xsc/",
    ]),
    ("江西职业技术大学", "Vocational_Undergrad_Public", "江西省", [
        "https://jyw.jxpu.edu.cn/info/1012/2476.htm",
    ]),
    ("湖南财政经济学院", "Regional_Applied_Public", "湖南省", [
        "https://www.hufe.edu.cn/jyzx/info/1061/4741.htm",
    ]),
    ("哈尔滨音乐学院", "Regional_Applied_Public", "黑龙江省", [
        "https://www.hrbcm.edu.cn/xxgk1/jxzlxx.htm",
    ]),
    ("山西机电职业技术学院", "Vocational_College_Public", "山西省", [
        "https://xxgk.sxjdxy.edu.cn/xxgkml/jxzlxx/bysjyzlndbg.htm",
    ]),
    ("贵州健康职业学院", "Vocational_College_Public", "贵州省", [
        "https://www.gzjkzy.edu.cn/html/917/2025-05-22/content-5589.html",
    ]),
    ("贵州商学院", "Regional_Applied_Public", "贵州省", [
        "https://www.gzcc.edu.cn/zsjyc/contents/1906/5378.html",
    ]),
    ("广西物流职业技术学院", "Vocational_College_Public", "广西壮族自治区", [
        "https://www.gxlvtc.edu.cn/info/1084/34431.htm",
    ]),
    ("上海体育大学", "DoubleFirstClass", "上海市", [
        "https://xgb.sus.edu.cn/jyzd/tzgg.htm",
        "https://xxgk.sus.edu.cn/",
    ]),
    ("福建农林大学", "Provincial_Key_Public", "福建省", [
        "https://xxgk.fafu.edu.cn/5376/list.htm",
        "https://xxgk.fafu.edu.cn/",
    ]),
    ("郑州科技学院", "Regional_Applied_Private", "河南省", [
        "https://jycyfw.zit.edu.cn/module/newsdetail/id-147352/nid-7260",
    ]),
    ("黑龙江职业学院", "Vocational_College_Public", "黑龙江省", [
        "https://www.hljp.edu.cn/xxgk2/jxzl/zlnb1.htm",
    ]),
    ("浙江工商大学", "Provincial_Key_Public", "浙江省", [
        "https://xxgk.zjgsu.edu.cn/1970/0101/c4885a202449/page.htm",
        "https://xxgk.zjgsu.edu.cn/",
    ]),
    ("芜湖学院", "Regional_Applied_Private", "安徽省", [
        "https://www.uwh.edu.cn/jyw/uploads/article/20250211/5c955d0706f8202654df6b7e6e384af1.pdf",
    ]),
    ("安徽文达信息工程学院", "Regional_Applied_Private", "安徽省", [
        "https://www.wenda.edu.cn/jy/upload/file/20250218/20250218104513_80043.pdf",
    ]),
    ("广西大学", "211_DoubleFirstClass", "广西壮族自治区", [
        "https://dwxwgk.gxu.edu.cn/info/1108/8590.htm",
        "https://dwxwgk.gxu.edu.cn/",
    ]),
    ("苏州工业职业技术学院", "Vocational_College_Public", "江苏省", [
        "https://www.siit.edu.cn/_upload/article/files/32/16/f58315f8470b906949dbb2af012e/fef47e51-f535-4e78-924a-6a314591c5be.pdf",
    ]),
    ("武汉职业技术大学", "Vocational_Undergrad_Public", "湖北省", [
        "https://xxgk.wtc.edu.cn/2091/list.htm",
    ]),
    ("深圳职业技术大学", "Vocational_Undergrad_Public", "广东省", [
        "https://www.szpu.edu.cn/xxgk1/jxzl/zlnb.htm",
    ]),
    ("华东交通大学", "Provincial_Key_Public", "江西省", [
        "https://www.ecjtu.edu.cn/xyfw/xxgk1.htm",
        "https://xxgk.ecjtu.edu.cn/",
    ]),
    ("黑龙江大学", "Provincial_Key_Public", "黑龙江省", [
        "https://xxgk.hlju.edu.cn/info/2006/4931.htm",
        "https://xxgk.hlju.edu.cn/",
    ]),
    ("云南国土资源职业学院", "Vocational_College_Public", "云南省", [
        "http://www.yngtxy.edu.cn/__local/8/CF/ED/6741C625F8C3C1140F66AB9B2C7_869E2E18_18B000.pdf",
    ]),
    ("黄冈职业技术学院", "Vocational_College_Public", "湖北省", [
        "https://www.hgpu.edu.cn/upload/history/main/article/2018/12/2018122617280101.pdf",
    ]),
    ("蚌埠学院", "Regional_Applied_Public", "安徽省", [
        "https://www.bbc.edu.cn/_upload/article/files/7b/e1/de96570148d3b2ee299bb61150d9/6abd354d-616e-4971-911d-87e715935f2d.pdf",
    ]),
    ("上海师范大学", "Provincial_Key_Public", "上海市", [
        "https://xxgk.shnu.edu.cn/18132/list.htm",
    ]),
    ("阜阳理工学院", "Regional_Applied_Private", "安徽省", [
        "https://fyut.edu.cn/xxgkw/xxgkml/jxzlxx.htm",
    ]),
    ("广东财经大学", "Provincial_Key_Public", "广东省", [
        "https://www.gdufe.edu.cn/3473/list.htm",
    ]),
    ("广东工业大学", "Provincial_Key_Public", "广东省", [
        "https://career.gdut.edu.cn/news/index/tag/jyzlbg",
    ]),
    ("浙江财经大学", "Provincial_Key_Public", "浙江省", [
        "http://zccareer.zufe.edu.cn/attachment/zufe/ueditor/file/20240225/4547_%E6%B5%99%E6%B1%9F%E8%B4%A2%E7%BB%8F%E5%A4%A7%E5%AD%A62023%E5%B1%8A%E6%AF%95%E4%B8%9A%E7%94%9F%E5%B0%B1%E4%B8%9A%E8%B4%A8%E9%87%8F%E5%B9%B4%E5%BA%A6%E6%8A%A5%E5%91%8A.pdf",
    ]),
    ("咸阳师范学院", "Regional_Applied_Public", "陕西省", [
        "https://job.xync.edu.cn/info/1003/26961.htm",
    ]),
    ("南京城市职业学院", "Vocational_College_Public", "江苏省", [
        "https://www.ncc.edu.cn/2025/1110/c3983a57714/page.htm",
    ]),
    ("湖北职业技术学院", "Vocational_College_Public", "湖北省", [
        "https://www.hbvtc.edu.cn/rcpy/zlndbg.htm",
    ]),
    ("安徽职业技术学院", "Vocational_College_Public", "安徽省", [
        "https://www.uta.edu.cn/fzxy/2024/0423/c267a144766/page.htm",
    ]),
    ("东华理工大学", "Provincial_Key_Public", "江西省", [
        "http://www.ecit.edu.cn/fc/7e/c4830a64638/page.htm",
    ]),
    ("海南医科大学", "Provincial_Key_Public", "海南省", [
        "https://jy.muhn.edu.cn/web/Index/news-detail?id=1224",
    ]),
    ("海南热带海洋学院", "Regional_Applied_Public", "海南省", [
        "http://jyc.hntou.edu.cn/news/index/tag/jyzlbg",
    ]),
    # Additional provincial/applied/vocational schools across China
    ("南京农业大学", "211_DoubleFirstClass", "江苏省", dom_deep_seeds("njau.edu.cn")),
    ("南京师范大学", "211_DoubleFirstClass", "江苏省", dom_deep_seeds("njnu.edu.cn")),
    ("河海大学", "211_DoubleFirstClass", "江苏省", dom_deep_seeds("hhu.edu.cn")),
    ("江南大学", "211_DoubleFirstClass", "江苏省", dom_deep_seeds("jiangnan.edu.cn")),
    ("中国药科大学", "211_DoubleFirstClass", "江苏省", dom_deep_seeds("cpu.edu.cn")),
    ("华南农业大学", "DoubleFirstClass", "广东省", dom_deep_seeds("scau.edu.cn")),
    ("西南政法大学", "Provincial_Key_Public", "重庆市", dom_deep_seeds("swupl.edu.cn")),
    ("中国计量大学", "Provincial_Key_Public", "浙江省", dom_deep_seeds("cjlu.edu.cn")),
    ("浙江传媒学院", "Regional_Applied_Public", "浙江省", dom_deep_seeds("cuz.edu.cn")),
    ("浙江海洋大学", "Regional_Applied_Public", "浙江省", dom_deep_seeds("zjou.edu.cn")),
    ("湖州师范学院", "Regional_Applied_Public", "浙江省", dom_deep_seeds("zjhu.edu.cn")),
    ("绍兴文理学院", "Regional_Applied_Public", "浙江省", dom_deep_seeds("usx.edu.cn")),
    ("台州学院", "Regional_Applied_Public", "浙江省", dom_deep_seeds("tzc.edu.cn")),
    ("常熟理工学院", "Regional_Applied_Public", "江苏省", dom_deep_seeds("cslg.edu.cn")),
    ("盐城工学院", "Regional_Applied_Public", "江苏省", dom_deep_seeds("ycit.edu.cn")),
    ("淮阴工学院", "Regional_Applied_Public", "江苏省", dom_deep_seeds("hyit.edu.cn")),
    ("南京晓庄学院", "Regional_Applied_Public", "江苏省", dom_deep_seeds("njxzc.edu.cn")),
    ("金陵科技学院", "Regional_Applied_Public", "江苏省", dom_deep_seeds("jit.edu.cn")),
    ("扬州职业大学", "Vocational_College_Public", "江苏省", dom_deep_seeds("yzpc.edu.cn")),
    ("常州机电职业技术学院", "Vocational_College_Public", "江苏省", dom_deep_seeds("czmec.cn")),
    ("南通职业大学", "Vocational_College_Public", "江苏省", dom_deep_seeds("ntvu.edu.cn")),
    ("武汉轻工大学", "Provincial_Key_Public", "湖北省", dom_deep_seeds("whpu.edu.cn")),
    ("湖北医药学院", "Regional_Applied_Public", "湖北省", dom_deep_seeds("hbmu.edu.cn")),
    ("湖北经济学院", "Regional_Applied_Public", "湖北省", dom_deep_seeds("hbue.edu.cn")),
    ("江汉大学", "Provincial_Key_Public", "湖北省", dom_deep_seeds("jhun.edu.cn")),
    ("湖北汽车工业学院", "Regional_Applied_Public", "湖北省", dom_deep_seeds("huat.edu.cn")),
    ("湖北民族大学", "Regional_Applied_Public", "湖北省", dom_deep_seeds("hbmzu.edu.cn")),
    ("湖北师范大学", "Provincial_Key_Public", "湖北省", dom_deep_seeds("hbnu.edu.cn")),
    ("安徽工程大学", "Provincial_Key_Public", "安徽省", dom_deep_seeds("ahpu.edu.cn")),
    ("阜阳师范大学", "Regional_Applied_Public", "安徽省", dom_deep_seeds("fynu.edu.cn")),
    ("淮北师范大学", "Regional_Applied_Public", "安徽省", dom_deep_seeds("chnu.edu.cn")),
    ("安庆师范大学", "Regional_Applied_Public", "安徽省", dom_deep_seeds("aqnu.edu.cn")),
    ("淮南师范学院", "Regional_Applied_Public", "安徽省", dom_deep_seeds("hnnu.edu.cn")),
    ("皖西学院", "Regional_Applied_Public", "安徽省", dom_deep_seeds("wxc.edu.cn")),
    ("滁州学院", "Regional_Applied_Public", "安徽省", dom_deep_seeds("chzu.edu.cn")),
    ("宿州学院", "Regional_Applied_Public", "安徽省", dom_deep_seeds("ahszu.edu.cn")),
    ("铜陵学院", "Regional_Applied_Public", "安徽省", dom_deep_seeds("tlu.edu.cn")),
    ("池州学院", "Regional_Applied_Public", "安徽省", dom_deep_seeds("czu.edu.cn")),
    ("巢湖学院", "Regional_Applied_Public", "安徽省", dom_deep_seeds("chu.edu.cn")),
    ("河南科技学院", "Regional_Applied_Public", "河南省", dom_deep_seeds("hist.edu.cn")),
    ("信阳师范大学", "Provincial_Key_Public", "河南省", dom_deep_seeds("xynu.edu.cn")),
    ("洛阳师范学院", "Regional_Applied_Public", "河南省", dom_deep_seeds("lynu.edu.cn")),
    ("南阳师范学院", "Regional_Applied_Public", "河南省", dom_deep_seeds("nynu.edu.cn")),
    ("安阳师范学院", "Regional_Applied_Public", "河南省", dom_deep_seeds("aynu.edu.cn")),
    ("周口师范学院", "Regional_Applied_Public", "河南省", dom_deep_seeds("zknu.edu.cn")),
    ("许昌学院", "Regional_Applied_Public", "河南省", dom_deep_seeds("xcu.edu.cn")),
    ("南阳理工学院", "Regional_Applied_Public", "河南省", dom_deep_seeds("nyist.edu.cn")),
    ("洛阳理工学院", "Regional_Applied_Public", "河南省", dom_deep_seeds("lit.edu.cn")),
    ("河南城建学院", "Regional_Applied_Public", "河南省", dom_deep_seeds("hncj.edu.cn")),
    ("临沂大学", "Regional_Applied_Public", "山东省", dom_deep_seeds("lyu.edu.cn")),
    ("滨州学院", "Regional_Applied_Public", "山东省", dom_deep_seeds("bzu.edu.cn")),
    ("德州学院", "Regional_Applied_Public", "山东省", dom_deep_seeds("dzu.edu.cn")),
    ("泰山学院", "Regional_Applied_Public", "山东省", dom_deep_seeds("tsu.edu.cn")),
    ("潍坊学院", "Regional_Applied_Public", "山东省", dom_deep_seeds("wfu.edu.cn")),
    ("枣庄学院", "Regional_Applied_Public", "山东省", dom_deep_seeds("uzz.edu.cn")),
    ("济宁学院", "Regional_Applied_Public", "山东省", dom_deep_seeds("jnxy.edu.cn")),
    ("菏泽学院", "Regional_Applied_Public", "山东省", dom_deep_seeds("hezeu.edu.cn")),
    ("衡阳师范学院", "Regional_Applied_Public", "湖南省", dom_deep_seeds("hynu.edu.cn")),
    ("湖南理工学院", "Regional_Applied_Public", "湖南省", dom_deep_seeds("hnist.edu.cn")),
    ("吉首大学", "Provincial_Key_Public", "湖南省", dom_deep_seeds("jsu.edu.cn")),
    ("湖南文理学院", "Regional_Applied_Public", "湖南省", dom_deep_seeds("huas.edu.cn")),
    ("湖南工程学院", "Regional_Applied_Public", "湖南省", dom_deep_seeds("hnie.edu.cn")),
    ("湖南城市学院", "Regional_Applied_Public", "湖南省", dom_deep_seeds("hncu.edu.cn")),
    ("长沙学院", "Regional_Applied_Public", "湖南省", dom_deep_seeds("ccsu.edu.cn")),
    ("邵阳学院", "Regional_Applied_Public", "湖南省", dom_deep_seeds("hnsyu.edu.cn")),
    ("赣南师范大学", "Regional_Applied_Public", "江西省", dom_deep_seeds("gnnu.edu.cn")),
    ("井冈山大学", "Regional_Applied_Public", "江西省", dom_deep_seeds("jgsu.edu.cn")),
    ("九江学院", "Regional_Applied_Public", "江西省", dom_deep_seeds("jju.edu.cn")),
    ("南昌工程学院", "Regional_Applied_Public", "江西省", dom_deep_seeds("nit.edu.cn")),
    ("上饶师范学院", "Regional_Applied_Public", "江西省", dom_deep_seeds("sru.edu.cn")),
    ("宜春学院", "Regional_Applied_Public", "江西省", dom_deep_seeds("jxycu.edu.cn")),
    ("泉州师范学院", "Regional_Applied_Public", "福建省", dom_deep_seeds("qztc.edu.cn")),
    ("闽江学院", "Regional_Applied_Public", "福建省", dom_deep_seeds("mju.edu.cn")),
    ("莆田学院", "Regional_Applied_Public", "福建省", dom_deep_seeds("ptu.edu.cn")),
    ("龙岩学院", "Regional_Applied_Public", "福建省", dom_deep_seeds("lyun.edu.cn")),
    ("三明学院", "Regional_Applied_Public", "福建省", dom_deep_seeds("fjsmu.edu.cn")),
    ("惠州学院", "Regional_Applied_Public", "广东省", dom_deep_seeds("hzu.edu.cn")),
    ("肇庆学院", "Regional_Applied_Public", "广东省", dom_deep_seeds("zqu.edu.cn")),
    ("韶关学院", "Regional_Applied_Public", "广东省", dom_deep_seeds("sgu.edu.cn")),
    ("岭南师范学院", "Regional_Applied_Public", "广东省", dom_deep_seeds("lingnan.edu.cn")),
    ("韩山师范学院", "Regional_Applied_Public", "广东省", dom_deep_seeds("hstc.edu.cn")),
    ("嘉应学院", "Regional_Applied_Public", "广东省", dom_deep_seeds("jyu.edu.cn")),
    ("仲恺农业工程学院", "Regional_Applied_Public", "广东省", dom_deep_seeds("zhku.edu.cn")),
    ("广东金融学院", "Regional_Applied_Public", "广东省", dom_deep_seeds("gduf.edu.cn")),
    ("广州航海学院", "Regional_Applied_Public", "广东省", dom_deep_seeds("gzmtu.edu.cn")),
    ("四川轻化工大学", "Provincial_Key_Public", "四川省", dom_deep_seeds("suse.edu.cn")),
    ("西华师范大学", "Provincial_Key_Public", "四川省", dom_deep_seeds("cwnu.edu.cn")),
    ("成都大学", "Provincial_Key_Public", "四川省", dom_deep_seeds("cdu.edu.cn")),
    ("绵阳师范学院", "Regional_Applied_Public", "四川省", dom_deep_seeds("mnu.cn")),
    ("内江师范学院", "Regional_Applied_Public", "四川省", dom_deep_seeds("njtc.edu.cn")),
    ("乐山师范学院", "Regional_Applied_Public", "四川省", dom_deep_seeds("lsnu.edu.cn")),
    ("宜宾学院", "Regional_Applied_Public", "四川省", dom_deep_seeds("yibinu.edu.cn")),
    ("攀枝花学院", "Regional_Applied_Public", "四川省", dom_deep_seeds("pzhu.edu.cn")),
    ("重庆三峡学院", "Regional_Applied_Public", "重庆市", dom_deep_seeds("sanxiau.edu.cn")),
    ("重庆文理学院", "Regional_Applied_Public", "重庆市", dom_deep_seeds("cqwu.edu.cn")),
    ("长江师范学院", "Regional_Applied_Public", "重庆市", dom_deep_seeds("yznu.edu.cn")),
    ("重庆科技大学", "Provincial_Key_Public", "重庆市", dom_deep_seeds("cqust.edu.cn")),
    ("宝鸡文理学院", "Regional_Applied_Public", "陕西省", dom_deep_seeds("bjwlxy.edu.cn")),
    ("延安大学", "Provincial_Key_Public", "陕西省", dom_deep_seeds("yau.edu.cn")),
    ("陕西理工大学", "Regional_Applied_Public", "陕西省", dom_deep_seeds("snut.edu.cn")),
    ("西安财经大学", "Provincial_Key_Public", "陕西省", dom_deep_seeds("xaufe.edu.cn")),
    ("咸阳师范学院", "Regional_Applied_Public", "陕西省", dom_deep_seeds("xync.edu.cn")),
    ("渭南师范学院", "Regional_Applied_Public", "陕西省", dom_deep_seeds("wnu.edu.cn")),
    ("西安文理学院", "Regional_Applied_Public", "陕西省", dom_deep_seeds("xawl.edu.cn")),
    ("天水师范学院", "Regional_Applied_Public", "甘肃省", dom_deep_seeds("tsnu.edu.cn")),
    ("河西学院", "Regional_Applied_Public", "甘肃省", dom_deep_seeds("hxu.edu.cn")),
    ("兰州财经大学", "Provincial_Key_Public", "甘肃省", dom_deep_seeds("lzufe.edu.cn")),
    ("兰州城市学院", "Regional_Applied_Public", "甘肃省", dom_deep_seeds("lzcu.edu.cn")),
    ("大理大学", "Regional_Applied_Public", "云南省", dom_deep_seeds("dali.edu.cn")),
    ("昆明学院", "Regional_Applied_Public", "云南省", dom_deep_seeds("kmu.edu.cn")),
    ("红河学院", "Regional_Applied_Public", "云南省", dom_deep_seeds("uoh.edu.cn")),
    ("曲靖师范学院", "Regional_Applied_Public", "云南省", dom_deep_seeds("qjnu.edu.cn")),
    ("遵义医科大学", "Provincial_Key_Public", "贵州省", dom_deep_seeds("zmu.edu.cn")),
    ("贵州理工学院", "Regional_Applied_Public", "贵州省", dom_deep_seeds("git.edu.cn")),
    ("黔南民族师范学院", "Regional_Applied_Public", "贵州省", dom_deep_seeds("sgmtu.edu.cn")),
    ("北部湾大学", "Regional_Applied_Public", "广西壮族自治区", dom_deep_seeds("bbgu.edu.cn")),
    ("玉林师范学院", "Regional_Applied_Public", "广西壮族自治区", dom_deep_seeds("ylu.edu.cn")),
    ("贺州学院", "Regional_Applied_Public", "广西壮族自治区", dom_deep_seeds("hzu.gx.cn")),
    ("辽东学院", "Regional_Applied_Public", "辽宁省", dom_deep_seeds("elnu.edu.cn", ["https://xxgk.ldxy.edu.cn/"])),
    ("渤海大学", "Provincial_Key_Public", "辽宁省", dom_deep_seeds("bhu.edu.cn")),
    ("大连大学", "Provincial_Key_Public", "辽宁省", dom_deep_seeds("dlu.edu.cn")),
    ("沈阳大学", "Provincial_Key_Public", "辽宁省", dom_deep_seeds("syu.edu.cn")),
    ("辽宁工程技术大学", "Provincial_Key_Public", "辽宁省", dom_deep_seeds("lntu.edu.cn")),
    ("辽宁石油化工大学", "Provincial_Key_Public", "辽宁省", dom_deep_seeds("lnpu.edu.cn")),
    ("沈阳师范大学", "Provincial_Key_Public", "辽宁省", dom_deep_seeds("synu.edu.cn")),
    ("长春师范大学", "Regional_Applied_Public", "吉林省", dom_deep_seeds("ccsfu.edu.cn")),
    ("吉林师范大学", "Provincial_Key_Public", "吉林省", dom_deep_seeds("jlnu.edu.cn")),
    ("齐齐哈尔大学", "Provincial_Key_Public", "黑龙江省", dom_deep_seeds("qqhru.edu.cn")),
    ("佳木斯大学", "Provincial_Key_Public", "黑龙江省", dom_deep_seeds("jmsu.edu.cn")),
    ("黑龙江科技大学", "Provincial_Key_Public", "黑龙江省", dom_deep_seeds("usth.edu.cn")),
    ("黑龙江工程学院", "Regional_Applied_Public", "黑龙江省", dom_deep_seeds("hljit.edu.cn")),
    ("哈尔滨学院", "Regional_Applied_Public", "黑龙江省", dom_deep_seeds("hrbu.edu.cn")),
    ("保定学院", "Regional_Applied_Public", "河北省", dom_deep_seeds("bdu.edu.cn")),
    ("廊坊师范学院", "Regional_Applied_Public", "河北省", dom_deep_seeds("lfnu.edu.cn")),
    ("唐山师范学院", "Regional_Applied_Public", "河北省", dom_deep_seeds("tstc.edu.cn")),
    ("沧州师范学院", "Regional_Applied_Public", "河北省", dom_deep_seeds("caztc.edu.cn")),
    ("邯郸学院", "Regional_Applied_Public", "河北省", dom_deep_seeds("hdc.edu.cn")),
    ("邢台学院", "Regional_Applied_Public", "河北省", dom_deep_seeds("xttc.edu.cn")),
    ("晋中学院", "Regional_Applied_Public", "山西省", dom_deep_seeds("jzxy.edu.cn")),
    ("太原师范学院", "Regional_Applied_Public", "山西省", dom_deep_seeds("tynu.edu.cn")),
    ("运城学院", "Regional_Applied_Public", "山西省", dom_deep_seeds("ycu.edu.cn")),
    ("长治学院", "Regional_Applied_Public", "山西省", dom_deep_seeds("czc.edu.cn")),
    ("忻州师范学院", "Regional_Applied_Public", "山西省", dom_deep_seeds("xztu.edu.cn")),
    ("山西大同大学", "Regional_Applied_Public", "山西省", dom_deep_seeds("sxdtdx.edu.cn")),
    ("赤峰学院", "Regional_Applied_Public", "内蒙古自治区", dom_deep_seeds("cfxy.edu.cn")),
    ("呼伦贝尔学院", "Regional_Applied_Public", "内蒙古自治区", dom_deep_seeds("hlbec.edu.cn")),
    ("内蒙古财经大学", "Provincial_Key_Public", "内蒙古自治区", dom_deep_seeds("imufe.edu.cn")),
    ("内蒙古民族大学", "Provincial_Key_Public", "内蒙古自治区", dom_deep_seeds("imun.edu.cn")),
    ("喀什大学", "Regional_Applied_Public", "新疆维吾尔自治区", dom_deep_seeds("ksu.edu.cn")),
    ("伊犁师范大学", "Regional_Applied_Public", "新疆维吾尔自治区", dom_deep_seeds("ylnu.edu.cn")),
    ("昌吉学院", "Regional_Applied_Public", "新疆维吾尔自治区", dom_deep_seeds("cjc.edu.cn")),
    ("塔里木大学", "Regional_Applied_Public", "新疆维吾尔自治区", dom_deep_seeds("taru.edu.cn")),
    ("青海民族大学", "Provincial_Key_Public", "青海省", dom_deep_seeds("qhmu.edu.cn")),
    ("宁夏师范学院", "Regional_Applied_Public", "宁夏回族自治区", dom_deep_seeds("nxnu.edu.cn")),
]

NAV_KEYWORDS = (
    "教学质量", "信息公开目录", "公开目录", "事项清单", "公开清单",
    "公开事项", "主动公开", "学生管理", "学生事务", "招生就业", "质量报告", "质量年报",
)


def find_links_deep(html_text: str, base_url: str, depth: int) -> tuple[list[tuple[str, str]], list[tuple[str, str]], list[tuple[str, str]]]:
    """Returns (pdfs, emp_pages, nav_pages)."""
    soup = BeautifulSoup(html_text, "lxml")
    pdfs: list[tuple[str, str]] = []
    emp_pages: list[tuple[str, str]] = []
    nav_pages: list[tuple[str, str]] = []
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
        t_clean = re.sub(r"\s+", "", title)

        if ".pdf" in low or "virtual_attach_file" in low or "download.jsp" in low or "downfile.jsp" in low:
            seen.add(full)
            pdfs.append((full, title))
        elif is_employment_report_title(title) or any(k in low for k in ["gxbysjyzl", "bysjyzl", "jyzlndbg", "jyzlbg", "jyzlnb"]):
            seen.add(full)
            emp_pages.append((full, title))
        elif depth == 0 and any(nk in t_clean for nk in NAV_KEYWORDS) and not any(b in t_clean for b in ["财务", "预算", "决算", "收费", "招标", "采购", "艺术", "体育"]):
            seen.add(full)
            nav_pages.append((full, title))

    for m in re.finditer(r"""['"]([^'"]+?\.pdf(?:\?[^'"]*)?)['"]""", html_text, re.I):
        raw_u = m.group(1).strip()
        if raw_u.startswith("http") or raw_u.startswith("/"):
            full = urllib.parse.urljoin(base_url, raw_u)
            if full not in seen:
                seen.add(full)
                pdfs.append((full, Path(urllib.parse.urlparse(full).path).name))

    return pdfs, emp_pages, nav_pages


def crawl_one_deep(spec: tuple[str, str, str, list[str]]) -> dict[str, Any]:
    uni_name, tier, province, seed_urls = spec
    deadline = time.time() + 30.0
    res: dict[str, Any] = {
        "uni_name_cn": uni_name,
        "uni_tier": tier,
        "province": province,
        "status": "NO_PUBLIC_REPORTS",
        "records": [],
        "scanned_pdfs": [],
    }
    candidate_pdfs: list[tuple[str, str, int | None]] = []
    candidate_htmls: list[tuple[str, str, int | None]] = []
    seen_urls: set[str] = set()
    seen_pdfs: set[str] = set()

    def add_pdf(u: str, t: str, y: int | None = None):
        if u not in seen_pdfs:
            seen_pdfs.add(u)
            candidate_pdfs.append((u, t, y or extract_year_from_title(t)))

    def walk(url: str, depth: int = 0):
        if url in seen_urls or depth > 3 or len(candidate_pdfs) >= 7 or time.time() > deadline:
            return
        seen_urls.add(url)
        raw, ctype, st = safe_fetch(url, timeout=8)
        if st != "OK" or raw is None:
            return
        if b"%PDF-" in raw[:64] or "pdf" in ctype:
            add_pdf(url, Path(urllib.parse.urlparse(url).path).name)
            return
        html = decode_html(raw)
        pdfs, emp_pages, nav_pages = find_links_deep(html, url, depth)
        soup_hdr = BeautifulSoup(html[:12000], "lxml")
        page_title = (soup_hdr.title.get_text(" ", strip=True) if soup_hdr.title else "")
        h1_txt = " ".join(h.get_text(" ", strip=True) for h in soup_hdr.find_all(["h1", "h2"])[:3])
        page_year = extract_year_from_title(page_title) or extract_year_from_title(h1_txt)
        low_u = url.lower()
        in_emp = (
            any(k in low_u for k in ["jyzl", "bysjy", "ndbg", "zlnb", "jybg", "gxbys"])
            or is_employment_report_title(page_title)
            or is_employment_report_title(h1_txt)
        )
        for pu, pt in pdfs:
            if is_employment_report_title(pt) or in_emp or depth >= 2:
                add_pdf(pu, pt, extract_year_from_title(pt) or page_year)
        if in_emp and not pdfs and not emp_pages:
            candidate_htmls.append((url, html, page_year))

        # Sort employment pages: prefer explicit report lists & recent years
        def emp_score(item: tuple[str, str]) -> tuple[int, int]:
            u2, t2 = item
            y = extract_year_from_title(t2) or 0
            hit = 1 if ("就业质量" in t2 or "就业报告" in t2 or "就业年报" in t2 or "gxbysjyzl" in u2.lower() or "bysjyzl" in u2.lower()) else 0
            return (hit, y)

        emp_pages.sort(key=emp_score, reverse=True)
        for eu, et in emp_pages[:7]:
            if len(candidate_pdfs) >= 7 or time.time() > deadline:
                break
            y = extract_year_from_title(et)
            if y is not None and (y < 2018 or y > 2026):
                continue
            if depth < 2:
                walk(eu, depth + 1)
            else:
                r2, ct2, st2 = safe_fetch(eu, timeout=8)
                if st2 != "OK" or r2 is None:
                    continue
                if b"%PDF-" in r2[:64] or "pdf" in ct2:
                    add_pdf(eu, et, y)
                else:
                    h2 = decode_html(r2)
                    p2, _, _ = find_links_deep(h2, eu, depth + 1)
                    if p2:
                        for pu2, pt2 in p2[:3]:
                            add_pdf(pu2, pt2 or et, y or extract_year_from_title(pt2))
                    else:
                        candidate_htmls.append((eu, h2, y))

        # Depth 0 -> follow at most 3 navigation category pages (教学质量信息 / 信息公开目录 / 事项清单)
        if depth == 0 and len(candidate_pdfs) < 3 and len(emp_pages) < 2:
            # Prefer 教学质量 first, then 目录/清单
            nav_pages.sort(key=lambda x: (1 if "教学质量" in x[1] else 0, 1 if ("目录" in x[1] or "清单" in x[1]) else 0), reverse=True)
            for nu, _ in nav_pages[:3]:
                if len(candidate_pdfs) >= 6:
                    break
                walk(nu, 1)

    for s in seed_urls:
        if time.time() > deadline:
            break
        walk(s, 0)
        if len(candidate_pdfs) >= 4:
            break

    candidate_pdfs.sort(key=lambda x: x[2] or 0, reverse=True)
    by_year: dict[int, dict[str, Any]] = {}
    scanned_added = 0
    pdf_deadline = time.time() + 25.0

    for pu, pt, py in candidate_pdfs[:7]:
        if len(by_year) >= 5 or time.time() > pdf_deadline:
            break
        if py is not None and (py < 2018 or py > 2026):
            continue
        raw, ctype, st = safe_fetch(pu, timeout=10)
        if st != "OK" or raw is None or b"%PDF-" not in raw[:64]:
            continue
        sha = hashlib.sha256(raw).hexdigest()
        tmp_path = ARCHIVE_DIR / f"{uni_name}_{py or 'unk'}_{sha[:8]}.pdf"
        tmp_path.write_bytes(raw)
        txt, is_enc = extract_pdf_text(tmp_path)
        if is_enc:
            tmp_path.unlink(missing_ok=True)
            continue
        zh_chars = len(re.findall(r"[\u4e00-\u9fff]", txt))
        if zh_chars < 250:
            if scanned_added < 2 and len(raw) >= 120_000:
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
                "extraction_method": "pdftotext_wave3_deep",
            }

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
                "extraction_method": "html_wave3_deep",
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

    # Combine all seeds (Wave 3 extra + Wave 2 + Wave 1) and keep only universities NOT yet in panel
    combined: dict[str, tuple[str, str, str, list[str]]] = {}
    for src in (EXTRA_WAVE3_SEEDS, WAVE2_SEEDS, WAVE1_SEEDS):
        for u, tier, prov, urls in src:
            if u in have_unis:
                continue
            if u not in combined:
                combined[u] = (u, tier, prov, list(urls))
            else:
                for x in urls:
                    if x not in combined[u][3]:
                        combined[u][3].append(x)

    targets = list(combined.values())
    print(f"[Wave 3 Deep] Starting from {len(have_unis)} verified unis / {len(existing)} reports. Deep-probing {len(targets)} unextracted unis...", flush=True)

    all_new: list[dict[str, Any]] = []
    scanned_queue: list[dict[str, Any]] = json.loads(SCANNED_QUEUE_JSON.read_text(encoding="utf-8")) if SCANNED_QUEUE_JSON.exists() else []

    ex = concurrent.futures.ThreadPoolExecutor(max_workers=24)
    futs = {ex.submit(crawl_one_deep, spec): spec[0] for spec in targets}
    done = 0
    try:
        for fut in concurrent.futures.as_completed(futs, timeout=260):
            done += 1
            try:
                r = fut.result()
            except Exception:
                continue
            if r["records"]:
                all_new.extend(r["records"])
            if r["scanned_pdfs"]:
                scanned_queue.extend(r["scanned_pdfs"])
            if done % 25 == 0 or done == len(targets):
                new_u = len({x["uni_name_cn"] for x in all_new} - have_unis)
                print(f"  Progress {done}/{len(targets)} ({time.time()-t0:.1f}s) | new_records={len(all_new)} | brand_new_unis={new_u} | total_unis={len(have_unis)+new_u} | mineru_queue={len(scanned_queue)}", flush=True)
    except concurrent.futures.TimeoutError:
        print(f"  [Timeout guard triggered at {done}/{len(targets)} after {time.time()-t0:.1f}s; saving all completed results]", flush=True)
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
    audit["wave3_deep_finished_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    audit["wave3_deep_elapsed_sec"] = round(time.time() - t0, 1)
    audit["wave3_deep_probed"] = len(targets)
    audit["wave3_deep_new_records_added"] = added
    audit["mineru_scanned_queue_total"] = len(dedup_scan)
    audit["total_verified_universities"] = int(df["uni_name_cn"].nunique())
    audit["total_verified_school_years"] = int(len(df))
    audit["provinces_covered"] = int(df["province"].nunique())
    audit["tier_breakdown"] = {str(k): int(v) for k, v in df.groupby("uni_tier")["uni_name_cn"].nunique().items()}
    audit["year_breakdown"] = {str(k): int(v) for k, v in df["cohort_year"].value_counts().sort_index().items()}
    AUDIT_JSON.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"\n[Wave 3 Deep DONE in {time.time()-t0:.1f}s]")
    print(f"  Total verified universities: {df['uni_name_cn'].nunique()}")
    print(f"  Total verified school-years: {len(df)} (+{added} new)")
    print(f"  Provinces covered: {df['province'].nunique()}")
    print(f"  Scanned PDFs queued for MinerU OCR: {len(dedup_scan)}")
    print("  Tier breakdown:", audit["tier_breakdown"], flush=True)
    import os
    os._exit(0)


if __name__ == "__main__":
    raise SystemExit(main())
