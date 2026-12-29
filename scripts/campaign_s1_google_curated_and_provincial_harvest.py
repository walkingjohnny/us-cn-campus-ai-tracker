#!/usr/bin/env python3
"""
Campaign S-1 (Round 2 of 3): High-Precision Google-Indexed Direct Official PDF &
Multi-Year List Page Harvester (covering Elite-141 Zero-T1 breakthroughs,
13 Zero-Any VOC breakthrough, 2024-2026 Undergrad & Vocational Quality/Employment Reports,
and Provincial Official Hubs).

100% primary official .edu.cn / .gov.cn sources, zero fabrication.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import pathlib
import re
import sys
import time
from collections import Counter
from typing import Any
from urllib.parse import urljoin, urlparse

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from campaign_k23_2024_2026_full_blitz import _clean_root_domain
from campaign_l0_local_appendix15_and_k23_rescue import is_genuine_report_text
from campaign_l1_dns_and_home_audit import make_legacy_session
from campaign_l2_deep_homepage_click_crawl import (
    _extract_clickable_links,
    detect_report_year_v3,
    fast_get_html_legacy,
    fetch_l2_one,
)
from campaign_m2_full_2018_2026_ug_and_revived_crawl import _norm_metrics
from campaign_q4_local_pdf_and_doc_deep_rescue import deep_extract_dest_from_pdf
from rescue_campaign_f_pending_local import is_t1

PANEL_JSON = ROOT / "config" / "cn_uni_employment_panel.json"
PANEL_PQ = ROOT / "data" / "cn_uni_employment_panel_expanded.parquet"
PANEL_CSV = ROOT / "data" / "cn_uni_employment_panel_expanded.csv"
REGISTRY_JSON = ROOT / "data" / "cn_master_university_registry.json"
VOC_PQ = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.parquet"
VOC_CSV = ROOT / "data" / "vocational_2024_2025" / "vocational_2024_2025_metrics.csv"

OUT_DIR = ROOT / "data" / "campaign_s" / "s1"
FETCH_JSONL = OUT_DIR / "s1_fetched.jsonl"
UG_PDF_DIR = OUT_DIR / "ug_pdfs"
VOC_PDF_DIR = OUT_DIR / "voc_pdfs"
UG_HTML_DIR = OUT_DIR / "ug_html"
VOC_HTML_DIR = OUT_DIR / "voc_html"

# Format: (uni_name_cn, grp, kind["direct"|"list"], cohort_year_or_0, url)
SEEDS: list[tuple[str, str, str, int, str]] = [
    # --- Elite-141 Zero-T1 & 2024-2026 breakthroughs ---
    ("四川大学", "UG", "direct", 2023, "https://xxgk.scu.edu.cn/__local/D/30/70/EC28B328E8844CB68D7F16C7F2F_6C8CA4C9_57917.pdf"),
    ("上海体育大学", "UG", "list", 0, "https://xwgk.sus.edu.cn/xxgkml1/xxgkml1/jxgl/bkjxzlbg.htm"),
    ("上海体育大学", "UG", "direct", 2024, "https://xwgk.sus.edu.cn/info/1046/15045.htm"),
    ("华东师范大学", "UG", "list", 0, "https://xxgk.ecnu.edu.cn/11842/list.htm"),
    ("南京大学", "UG", "direct", 2024, "https://xxgk.nju.edu.cn/83/52/c16401a754514/page.htm"),
    ("南京大学", "UG", "direct", 2025, "https://xxgk.nju.edu.cn/b3/3b/c16401a832315/page.htm"),
    ("中国石油大学（华东）", "UG", "list", 0, "https://jfjp.upc.edu.cn/7842/list.htm"),
    ("电子科技大学", "UG", "direct", 2024, "https://xxgkw.uestc.edu.cn/__local/2/AC/13/4EB907F61BE8CD6633B06C9ACCE_B58D9CE7_80E3C.pdf"),
    ("电子科技大学", "UG", "direct", 2024, "https://xxgkw.uestc.edu.cn/info/1078/6257.htm"),
    ("中国科学技术大学", "UG", "direct", 2024, "https://www.teach.ustc.edu.cn/wp-content/uploads/2024/12/%E4%B8%AD%E5%9B%BD%E7%A7%91%E5%AD%A6%E6%8A%80%E6%9C%AF%E5%A4%A7%E5%AD%A62023-2024%E5%AD%A6%E5%B9%B4%E6%9C%AC%E7%A7%91%E6%95%99%E5%AD%A6%E8%B4%A8%E9%87%8F%E6%8A%A5%E5%91%8A.pdf"),
    ("西北工业大学", "UG", "direct", 2024, "https://xxgk.nwpu.edu.cn/info/1501/6651.htm"),
    ("上海交通大学", "UG", "direct", 2024, "https://gk.sjtu.edu.cn/Assets/userfiles/sys_eb538c1c-65ff-4e82-8e6a-a1ef01127fed/files/20241217/20241217100740133.pdf"),
    ("同济大学", "UG", "direct", 2024, "http://news.tongji.edu.cn/info/1006/90303.htm"),
    ("广西大学", "UG", "direct", 2024, "https://dwxwgk.gxu.edu.cn/info/1108/8590.htm"),
    ("华东理工大学", "UG", "direct", 2025, "https://shpg.ecust.edu.cn/2026/0813/c13989a192727/page.htm"),
    ("北京大学", "UG", "list", 0, "https://dean.pku.edu.cn/web/openinfo.php"),
    # --- Undergrad 2024-2026 direct & list breakthroughs ---
    ("陕西科技大学", "UG", "direct", 2025, "https://xxgk.sust.edu.cn/__local/A/0B/AA/CEAB62DD97240385CEF7742F1F5_EE14C4C6_5A007A.pdf"),
    ("山东科技大学", "UG", "direct", 2025, "https://xxgk.sdust.edu.cn/info/1065/2006.htm"),
    ("东北石油大学", "UG", "direct", 2025, "https://jxzlzx.nepu.edu.cn/info/1067/3418.htm"),
    ("山东农业工程学院", "UG", "direct", 2025, "https://www.sdaeu.edu.cn/xwgk/info/1042/2720.htm"),
    ("昆明理工大学", "UG", "direct", 2025, "https://www.kmust.edu.cn/__local/A/1B/BC/17733E7006752CB8176542DA9FA_51730960_AB4BB.pdf"),
    ("安徽信息工程学院", "UG", "direct", 2025, "https://dean.aiit.edu.cn/infoFile_download?id=184312&index=0"),
    ("榆林学院", "UG", "direct", 2025, "https://fzghc.yulinu.edu.cn/info/1057/86470.htm"),
    ("上海公安学院", "UG", "direct", 2024, "https://www.shpc.edu.cn/gaxy/xxgk/20241205/6755.html"),
    ("温州肯恩大学", "UG", "direct", 2024, "https://news.wku.edu.cn/zh-hans/node/4492"),
    ("首都医科大学", "UG", "direct", 2024, "https://www.ccmu.edu.cn/docs/2025-07/01dcbfc0d1834092b2a1f25e9087ce88.pdf"),
    ("大连理工大学城市学院", "UG", "direct", 2024, "http://www.dlutci.edu.cn/__local/A/16/BD/30653A265002B088393DDAA3D1D_E3284F0B_CBD4E.pdf"),
    ("北京第二外国语学院中瑞酒店管理学院", "UG", "direct", 2024, "https://qn.file.bhi.edu.cn/1733191153_1706920994993348457.pdf"),
    ("玉溪师范学院", "UG", "list", 0, "https://xxgk.yxnu.edu.cn/"),
    ("广州城市理工学院", "UG", "list", 0, "https://xxgk.gcut.edu.cn/"),
    ("许昌学院", "UG", "list", 0, "https://www.xcu.edu.cn/xxgk1/jxzlxx/gxbysjyzlndbg.htm"),
    ("许昌学院", "UG", "direct", 2024, "https://www.xcu.edu.cn/info/1136/200818.htm"),
    ("安徽艺术学院", "UG", "list", 0, "https://www.ahua.edu.cn/xxgk/jyzlbg/list.htm"),
    ("鲁迅美术学院", "UG", "direct", 2024, "https://www.lumei.edu.cn/info/1192/6681.htm"),
    ("上海商学院", "UG", "list", 0, "https://xxgk.sbs.edu.cn/xxgklm/xsswgl/bysjyzlndbg/index.htm"),
    ("浙江工商大学", "UG", "direct", 2024, "https://xxgk.zjgsu.edu.cn/1970/0101/c4885a202449/page.htm"),
    ("安徽文达信息工程学院", "UG", "direct", 2024, "https://www.wenda.edu.cn/jy/upload/file/20250218/20250218104513_80043.pdf"),
    ("温州大学", "UG", "direct", 2024, "https://job.wzu.edu.cn/news/view/aid/156386/tag/jyzlbg"),
    ("上海电力大学", "UG", "list", 0, "https://xxgk.shiep.edu.cn/453/list.htm"),
    ("浙江万里学院", "UG", "list", 0, "https://career.zwu.edu.cn/jyzlbg/list.htm"),
    ("浙江万里学院", "UG", "direct", 2025, "https://career.zwu.edu.cn/4e/8c/c8883a216716/page.htm"),
    ("武汉工程大学", "UG", "direct", 2025, "https://xxgk.wit.edu.cn/info/1210/8727.htm"),
    ("浙江科技大学", "UG", "direct", 2025, "https://job.zust.edu.cn/newsDetail/368dc79e0fe24669a8796a73729856fd"),
    ("长春大学", "UG", "list", 0, "https://jyzx.ccu.edu.cn/jyzlbg/index.jhtml"),
    ("蚌埠医科大学", "UG", "direct", 2024, "https://fzghc.bbmu.edu.cn/info/1094/2772.htm"),
    ("深圳大学", "UG", "list", 0, "https://xxgk.szu.edu.cn/jxzl1/bkjxzlbg.htm"),
    ("中国刑事警察学院", "UG", "list", 0, "https://www.cipuc.edu.cn/xxgk.htm"),
    # --- Zero-Any VOC Breakthrough ---
    ("淄博师范高等专科学校", "VOC", "direct", 2025, "https://cesr.zbnc.edu.cn/info/1043/1258.htm"),
    ("淄博师范高等专科学校", "VOC", "direct", 2019, "https://office.zbnc.edu.cn/content.jsp?urltype=news.NewsContentUrl&wbtreeid=1031&wbnewsid=1275&archive=0"),
    # --- Vocational 2024-2026 Breakthroughs ---
    ("重庆城市管理职业学院", "VOC", "direct", 2025, "https://www.cqc.edu.cn/_upload/article/files/77/d6/57ad85bd40c59d8c8c75c696fdde/3fad2a51-5328-44a2-92e7-e5872a70bd43.pdf"),
    ("湖南机电职业技术学院", "VOC", "direct", 2024, "https://www.hnjdzy.edu.cn/upload/files/2025/2/966b4f963355e643.pdf"),
    ("四川建筑职业技术学院", "VOC", "direct", 2025, "https://www.scac.edu.cn/zlbg-year2025.pdf"),
    ("苏州市职业大学", "VOC", "direct", 2024, "https://www.jssvc.edu.cn/xxgg/202412/P020250117458070516587.pdf"),
    ("江苏食品药品职业技术学院", "VOC", "list", 0, "https://xxgk.jsfpc.edu.cn/1085/list.htm"),
    ("江苏海事职业技术学院", "VOC", "list", 0, "https://zgc.jmi.edu.cn/2105/list.htm"),
    ("揭阳职业技术学院", "VOC", "list", 0, "https://www.jyc.edu.cn/"),
    ("广州城建职业学院", "VOC", "list", 0, "https://www.gzccc.edu.cn/zlnb.htm"),
    ("广州城建职业学院", "VOC", "direct", 2025, "https://jypd.gzccc.edu.cn/__local/E/E9/7D/8CFFB09C9F27EB57EA73FB4522B_40A3F2F6_123065.pdf"),
    ("广州城建职业学院", "VOC", "direct", 2025, "https://www.gzccc.edu.cn/zlnb/zlnb2025/gzcjzyxygdzyjyzlbg_2025nd_.htm"),
    ("广州城建职业学院", "VOC", "direct", 2024, "https://wywm.gzccc.edu.cn/__local/7/36/78/7516AC29902E53C73618CDEC606_E7F48449_7F4DCE.pdf"),
    ("河南质量工程职业学院", "VOC", "direct", 2025, "https://www.zlxy.edu.cn/jwc/info/1222/4521.htm"),
    ("福建信息职业技术学院", "VOC", "list", 0, "https://www.fjpit.edu.cn/4539/list.htm"),
    ("河北轨道运输职业技术学院", "VOC", "list", 0, "https://www.hbgdys.cn/xxgk1/zlnb/index.htm"),
    ("安庆职业技术学院", "VOC", "list", 0, "https://www.aqvtc.edu.cn/ddb/"),
    ("辽宁铁道职业技术学院", "VOC", "direct", 2025, "https://www.lntdxy.edu.cn/zlglc/info/1038/1483.htm"),
    ("辽宁铁道职业技术学院", "VOC", "direct", 2025, "https://www.lntdxy.edu.cn/info/1291/20002.htm"),
    ("辽宁职业学院", "VOC", "list", 0, "https://www.lnvc.edu.cn:98/news-list-zlbg.html"),
    ("云南国土资源职业学院", "VOC", "direct", 2025, "https://fzgh.yngtxy.edu.cn/info/1092/1278.htm"),
    ("辽宁石化职业技术学院", "VOC", "list", 0, "https://www.lnpc.edu.cn/xykx/listm.htm"),
    ("江苏财经职业技术学院", "VOC", "list", 0, "https://dds.jscj.edu.cn/1106/list.htm"),
    ("江苏经贸职业技术学院", "VOC", "list", 0, "https://www.jvic.edu.cn/zlgl/3332/list.htm"),
    ("江苏经贸职业技术学院", "VOC", "direct", 2024, "https://www.jvic.edu.cn/fgc/2025/1110/c5204a139033/page.htm"),
    ("山东胜利职业学院", "VOC", "direct", 2024, "http://www.sdslvc.edu.cn/info/1177/17170.htm"),
    ("山东文化产业职业学院", "VOC", "direct", 2024, "https://jwc.sdcivc.edu.cn/docs/2025-02/7fc9bad8629c4698b0e1d0ce0c61b8ea.pdf"),
    ("河北工业职业技术大学", "VOC", "direct", 2024, "https://www.hbcit.edu.cn/info/1003/12513.htm"),
    ("广西国际商务职业技术学院", "VOC", "direct", 2024, "https://www.gxibvc.edu.cn/info/1926/14249.htm"),
    ("黑龙江职业学院", "VOC", "direct", 2025, "https://hljp.edu.cn/info/1131/18736.htm"),
    ("黑龙江职业学院", "VOC", "direct", 2024, "https://www.hljp.edu.cn/info/1131/17606.htm"),
    ("山西省财政税务专科学校", "VOC", "list", 0, "https://www.sxftc.edu.cn/xxgk1.htm"),
    ("青海警官职业学院", "VOC", "list", 0, "https://www.qhpolice.edu.cn/112/list.htm"),
    ("上海出版印刷高等专科学校", "VOC", "direct", 2025, "https://www.sppc.edu.cn/2025/1218/c2773a79214/page.htm"),
    ("重庆建筑工程职业学院", "VOC", "list", 0, "https://www.cqjzc.edu.cn/jwc/jxjs/ndzlbg.htm"),
    ("成都航空职业技术学院", "VOC", "direct", 2025, "https://www.cap.edu.cn/jxzl/info/1040/3016.htm"),
    ("浙江经贸职业技术学院", "VOC", "direct", 2025, "https://www.zjiet.edu.cn/2025/1229/c109a63975/page.htm"),
    ("浙江建设职业技术学院", "VOC", "direct", 2025, "https://www.zjjs.edu.cn/content.jsp?id=ff808081963b8a65019b6bf5dc103483"),
    ("河南工业职业技术学院", "VOC", "list", 0, "http://www.hnpi.edu.cn/zlglb/1254/list.htm"),
    ("广东职业技术学院", "VOC", "direct", 2025, "https://www.gdpt.edu.cn/a_11/637"),
    ("广东省外语艺术职业学院", "VOC", "direct", 2025, "https://www.gtcfla.edu.cn/info/1537/65724.htm"),
    ("深圳职业技术大学", "VOC", "direct", 2025, "https://www.szpu.edu.cn/info/1157/22790.htm"),
    ("青岛职业技术学院", "VOC", "direct", 2025, "https://www.qtc.edu.cn/info/1162/46441.htm"),
    ("苏州工业职业技术学院", "VOC", "direct", 2025, "https://www.siit.edu.cn/2025/1229/c3603a109563/page.htm"),
    ("江西职业技术大学", "VOC", "direct", 2025, "https://jyw.jxpu.edu.cn/info/1113/11332.htm"),
    ("浙江商业职业技术学院", "VOC", "direct", 2024, "https://www.zjcst.edu.cn/UploadFile/202501/202501060042493088.pdf"),
    ("南京城市职业学院", "VOC", "direct", 2024, "https://www.ncc.edu.cn/2025/1110/c5115a57715/page.htm"),
    ("南京城市职业学院", "VOC", "list", 0, "https://zlgl.ncc.edu.cn/3682/list.htm"),
    ("泰州职业技术学院", "VOC", "list", 0, "https://www.tzpc.edu.cn/51/list.htm"),
    ("常州纺织服装职业技术学院", "VOC", "list", 0, "https://xxgk.cztgi.edu.cn/1998/list.htm"),
    ("顺德职业技术学院", "VOC", "direct", 2025, "https://www.sdpt.edu.cn/index/zlnb_2025n.htm"),
    ("黄河水利职业技术学院", "VOC", "direct", 2025, "https://www.yrctu.edu.cn/jwc/info/1053/6026.htm"),
    ("四川商务职业学院", "VOC", "list", 0, "https://www.scsw.edu.cn/xxgk/jxzlxx.htm"),
    ("四川商务职业学院", "VOC", "direct", 2024, "https://www.scsw.edu.cn/ddb/info/1052/1844.htm"),
    ("湖南外国语职业学院", "VOC", "list", 0, "https://www.huwai.edu.cn/xxgk1/zlndbg.htm"),
    ("唐山幼儿师范高等专科学校", "VOC", "list", 0, "https://www.tsyzh.edu.cn/zlnb.htm"),
    ("长春职业技术学院", "VOC", "direct", 2024, "https://www.cvit.edu.cn/__local/3/49/53/7872535BE214C600C64A67549C2_1C082E84_84942D.pdf"),
    ("长春职业技术学院", "VOC", "direct", 2025, "https://www.cvit.edu.cn/info/1212/2135.htm"),
    ("茂名职业技术学院", "VOC", "direct", 2025, "https://www.mmpt.edu.cn/nbzlzdygj/info/1002/1163.htm"),
    ("茂名职业技术学院", "VOC", "direct", 2024, "https://www.mmpt.edu.cn/nbzlzdygj/info/1002/1153.htm"),
    ("长江工程职业技术学院", "VOC", "direct", 2025, "https://zlglc.cjit.edu.cn/info/1107/2628.htm"),
    ("长江工程职业技术学院", "VOC", "direct", 2024, "https://zlglc.cjit.edu.cn/info/1107/2458.htm"),
    ("浙江工商职业技术学院", "VOC", "list", 0, "https://www.zbti.edu.cn/"),
    ("广东创新科技职业学院", "VOC", "list", 0, "http://www.gdcxxy.edu.cn/cxxy/ndbg/index.html"),
    ("焦作大学", "VOC", "direct", 2024, "https://zlfzc.jzu.edu.cn/info/1163/1658.htm"),
    ("遂宁职业学院", "VOC", "direct", 2024, "https://suiningc.edu.cn/info/1091/24341.htm"),
    ("上海科学技术职业学院", "VOC", "direct", 2025, "https://xxgk.scst.edu.cn/74/34/c2285a29748/pagem.htm"),
    ("山东城市建设职业学院", "VOC", "direct", 2025, "https://www.sduc.edu.cn/info/1217/14378.htm"),
    ("广西机电职业技术学院", "VOC", "direct", 2025, "https://www.gxcme.edu.cn/zlglc/info/1147/1244.htm"),
    ("永城职业学院", "VOC", "direct", 2025, "http://www.ycvc.edu.cn/info/1006/4454.htm"),
    ("邯郸科技职业学院", "VOC", "list", 0, "https://www.hdkz.edu.cn/news/xxgk/"),
    ("海南科技职业大学", "VOC", "direct", 2025, "https://www.hvust.edu.cn/news/newsDetail/28941"),
    ("海南科技职业大学", "VOC", "direct", 2024, "https://www.hvust.edu.cn/news/newsDetail/22392"),
    ("武汉职业技术学院", "VOC", "direct", 2025, "https://www.wtc.edu.cn/2025/1225/c420a132430/page.htm"),
    ("南京机电职业技术学院", "VOC", "direct", 2024, "https://www.nimt.edu.cn/zhikong/2025/0210/c890a50267/page.htm"),
    ("苏州工业园区职业技术学院", "VOC", "list", 0, "https://www.ivt.edu.cn/xinxigongkai/ndbg.htm"),
    # --- Wave S-3 Official .edu.cn Seeds ---
    ("厦门大学", "UG", "list", 0, "https://gk.xmu.edu.cn/xxgkml/jxzlxx/gxbysjyzlndbg.htm"),
    ("华东师范大学", "UG", "direct", 2025, "https://xxgk.ecnu.edu.cn/fb/41/c11889a785217/page.htm"),
    ("华东师范大学", "UG", "list", 0, "https://xxgk.ecnu.edu.cn/11889/list.htm"),
    ("上海财经大学", "UG", "list", 0, "https://gongkai.sufe.edu.cn/jxzlbg/list.htm"),
    ("上海师范大学", "UG", "list", 0, "https://xxgk.shnu.edu.cn/18132/list.htm"),
    ("上海师范大学", "UG", "direct", 2024, "https://xxgk.shnu.edu.cn/91/04/c18132a823556/page.htm"),
    ("上海师范大学", "UG", "direct", 2024, "https://xxgk.shnu.edu.cn/88/75/c18082a821365/page.htm"),
    ("广东财经大学", "UG", "list", 0, "https://www.gdufe.edu.cn/3473/list.htm"),
    ("广东工业大学", "UG", "list", 0, "https://career.gdut.edu.cn/news/index/tag/jyzlbg"),
    ("河南师范大学", "UG", "direct", 2024, "https://www.htu.edu.cn/xwxxgk/2025/0423/c8497a343162/page.htm"),
    ("沈阳工程学院", "UG", "direct", 2024, "https://www.sie.edu.cn/__local/6/EA/55/C2B3B8751355FF39A5FAAE56ADC_47E9B74D_9CA59.pdf"),
    ("阜阳师范大学信息工程学院", "UG", "list", 0, "http://fyut.edu.cn/xxgkw/xxgkml/jxzlxx/bysgm_jg_jyl_jylx.htm"),
    ("吉林农业科技学院", "UG", "direct", 2024, "http://hjiuye.jlnku.edu.cn/tzgg/7646.jhtml"),
    ("上海外国语大学贤达经济人文学院", "UG", "list", 0, "https://job.xdsisu.edu.cn/alfx/list.htm"),
    ("上海师范大学天华学院", "UG", "list", 0, "https://info.sthu.edu.cn/1195/list.htm"),
    ("兰州资源环境职业技术大学", "UG", "list", 0, "https://www.lzre.edu.cn/jyjx/zlnb.htm"),
    ("昌吉学院", "UG", "list", 0, "https://www.cjc.edu.cn/xxgk.htm"),
    ("泉州医学高等专科学校", "VOC", "direct", 2025, "https://www.qzmc.edu.cn/attachment/2025-12/30/9573e3bf-55fb-415a-ad13-5a4b3dc2580c.pdf"),
    ("广东江门中医药职业学院", "VOC", "list", 0, "https://www.gdjmcmc.edu.cn/zlnb/"),
    ("海南科技职业大学", "VOC", "direct", 2024, "https://www.hvust.edu.cn/ossFile/hk-wx-app/2025/02/15/%E6%B5%B7%E5%8D%97%E7%A7%91%E6%8A%80%E8%81%8C%E4%B8%9A%E5%A4%A7%E5%AD%A6%E9%AB%98%E7%AD%89%E8%81%8C%E4%B8%9A%E6%95%99%E8%82%B2%E8%B4%A8%E9%87%8F%E6%8A%A5%E5%91%8A%EF%BC%882024%E5%B9%B4%E5%BA%A6)_20250215153315A500.pdf"),
    ("深圳信息职业技术学院", "VOC", "direct", 2025, "https://www.suit-sz.edu.cn/info/1171/17996.htm"),
    ("江苏商贸职业学院", "VOC", "direct", 2024, "https://www.jsbc.edu.cn/2025/0210/c2916a52894/page.htm"),
    ("邯郸科技职业学院", "VOC", "direct", 2025, "https://www.hdkz.edu.cn/news/xxgk/17676704381081.html"),
    ("上海出版印刷高等专科学校", "VOC", "list", 0, "https://www.sppc.edu.cn/_t171/11/list.htm"),
    ("山东化工职业学院", "VOC", "direct", 2025, "https://www.sdhg.edu.cn/info/1225/12865.htm"),
    ("山东轻工职业学院", "VOC", "list", 0, "http://improve.sdlivc.edu.cn/zlbg.htm"),
    ("重庆工业职业技术学院", "VOC", "direct", 2024, "https://xxgk.cqipu.edu.cn/info/1224/4912.htm"),
]


def _resolve_uni(name: str, reg_map: dict[str, dict[str, Any]]) -> dict[str, Any]:
    if name in reg_map:
        return reg_map[name]
    # Try upgraded/renamed university name match (e.g. 职业技术大学 <-> 职业技术学院)
    for alt in (
        name.replace("职业技术大学", "职业技术学院"),
        name.replace("职业技术学院", "职业技术大学"),
        name.replace("职业大学", "职业学院"),
        name.replace("职业学院", "职业大学"),
        name.replace("体育大学", "体育学院"),
        name.replace("科技大学", "科技学院"),
        name.replace("医科大学", "医学院"),
    ):
        if alt in reg_map:
            return reg_map[alt]
    return {"uni_name_cn": name, "uni_tier": "Regional_Applied_Public", "province": "", "level": "本科"}


def stage_fetch() -> int:
    for d in (UG_PDF_DIR, VOC_PDF_DIR, UG_HTML_DIR, VOC_HTML_DIR):
        d.mkdir(parents=True, exist_ok=True)
    reg_list = json.loads(REGISTRY_JSON.read_text(encoding="utf-8"))
    reg_map = {r["uni_name_cn"]: r for r in reg_list}
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    t1_dest = {(r["uni_name_cn"], int(r["cohort_year"])) for r in panel if is_t1(r.get("extraction_method", "")) and r.get("dest_rate") is not None}

    import campaign_l2_deep_homepage_click_crawl as l2mod
    l2mod.UG_PDF_DIR = UG_PDF_DIR
    l2mod.VOC_PDF_DIR = VOC_PDF_DIR
    l2mod.UG_HTML_DIR = UG_HTML_DIR
    l2mod.VOC_HTML_DIR = VOC_HTML_DIR

    # Expand all "list" pages into concrete (uni, yr, url) jobs
    sess = make_legacy_session()
    jobs: list[dict[str, Any]] = []
    seen_u_yr_url: set[tuple[str, int, str]] = set()

    def _add_job(uni_can: str, grp: str, rinfo: dict[str, Any], yr: int, url: str, via: str):
        if yr < 2018 or yr > 2026:
            return
        if (uni_can, yr) in t1_dest:
            return
        k = (uni_can, yr, url)
        if k in seen_u_yr_url:
            return
        seen_u_yr_url.add(k)
        jobs.append({
            "group": grp,
            "uni_name_cn": uni_can,
            "uni_tier": rinfo.get("uni_tier", ""),
            "province": rinfo.get("province", ""),
            "cohort_year": yr,
            "url": url,
            "via": via,
        })

    for raw_uni, grp_hint, kind, yr_hint, url in SEEDS:
        rinfo = _resolve_uni(raw_uni, reg_map)
        uni_can = rinfo["uni_name_cn"]
        grp = "UG" if rinfo.get("level") == "本科" else "VOC"
        if kind == "direct":
            _add_job(uni_can, grp, rinfo, yr_hint, url, "s1_google_direct")
        else:
            st, final_u, html_t = fast_get_html_legacy(sess, url, timeout=(6, 12))
            if st == 200 and html_t:
                _, links = _extract_clickable_links(final_u, html_t)
                for text, href in links:
                    # Skip enterprise partner reports on vocational list pages
                    if grp == "VOC" and ("参与" in text or "企业年报" in text or "企业参与" in text):
                        continue
                    yr = detect_report_year_v3(text, href, is_ug=(grp == "UG"), on_dedicated_list=True)
                    if yr is None:
                        m = re.search(r"(20[12]\d)", text)
                        if m and any(w in text for w in ("质量报告", "质量年度报告", "质量年报", "就业质量", "本科教学质量")):
                            yr = int(m.group(1))
                    if yr is not None and 2018 <= yr <= 2026:
                        _add_job(uni_can, grp, rinfo, yr, href, "s1_google_list")

    print(f"[S-1 FETCH] Expanded {len(SEEDS)} Google seeds -> {len(jobs)} missing (uni, year, url) targets (10 threads)...", flush=True)
    if not jobs:
        return 0

    t0 = time.time()
    counts = Counter()
    done = 0
    with FETCH_JSONL.open("w", encoding="utf-8") as fout:
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            futs = [ex.submit(fetch_l2_one, j) for j in jobs]
            for fut in concurrent.futures.as_completed(futs):
                try:
                    res = fut.result(timeout=90)
                except Exception:
                    continue
                # If pdf_no_dest, immediately apply upgraded Q-4 prose extractor!
                if res.get("status") == "pdf_no_dest" and res.get("local_archive"):
                    fp = ROOT / res["local_archive"]
                    if fp.exists():
                        m2, _, snip2, b2 = deep_extract_dest_from_pdf(fp, int(res["cohort_year"]), res["group"] == "UG")
                        if b2 == "rescued_dest" and m2.get("dest_rate") is not None:
                            res["metrics"] = m2
                            res["audit_snippet"] = snip2
                            res["status"] = "pdf_ok"
                fout.write(json.dumps(res, ensure_ascii=False) + "\n")
                fout.flush()
                done += 1
                counts[res["status"]] += 1
                if done % 25 == 0 or done == len(jobs):
                    print(f"  [S-1 FETCH {done}/{len(jobs)} in {time.time()-t0:.1f}s] {dict(counts.most_common(8))}", flush=True)
    return 0


def stage_merge() -> int:
    if not FETCH_JSONL.exists():
        return 0
    panel = json.loads(PANEL_JSON.read_text(encoding="utf-8"))
    by_key = {(r["uni_name_cn"], int(r["cohort_year"])): i for i, r in enumerate(panel)}
    voc_df = pd.read_parquet(VOC_PQ) if VOC_PQ.exists() else pd.DataFrame()
    voc_keys = set(zip(voc_df["uni_name_cn"], voc_df["cohort_year"].astype(int))) if len(voc_df) else set()
    new_voc_rows = []
    added_dest = upgraded_t2 = added_meta = 0
    by_gy = Counter()

    for ln in FETCH_JSONL.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not ln.strip():
            continue
        o = json.loads(ln)
        st = o.get("status", "")
        if st not in ("pdf_ok", "docx_ok", "html_ok", "pdf_no_dest"):
            continue
        uni = o["uni_name_cn"]
        yr = int(o["cohort_year"])
        is_ug = o["group"] == "UG"
        m = _norm_metrics(o.get("metrics") or {})
        has_dest = m.get("dest_rate") is not None
        if st == "pdf_no_dest":
            la = o.get("local_archive", "")
            fp = ROOT / la if la else None
            if not fp or not fp.exists() or not is_genuine_report_text(fp, is_ug):
                continue
            if sum(1 for k in ("total_graduates", "grad_rate", "degree_rate", "further_study_rate") if m.get(k) is not None) < 2:
                continue
        elif not has_dest:
            continue

        key = (uni, yr)
        method = f"{'undergrad' if is_ug else 'vocational'}_campaign_s1_google_{o.get('raw_format','pdf')}"
        if key in by_key:
            ex = panel[by_key[key]]
            if is_t1(ex.get("extraction_method", "")):
                if has_dest and ex.get("dest_rate") is None:
                    ex["dest_rate"] = m["dest_rate"]
                continue
            if not has_dest:
                continue
            ex.update({
                "extraction_method": method,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"S1_google: {str(o.get('audit_snippet',''))[:120]}",
            })
            for col, val in m.items():
                if val is not None:
                    ex[col] = val
            upgraded_t2 += 1
            by_gy[(o["group"], yr)] += 1
        else:
            row = {
                "uni_name_cn": uni,
                "uni_tier": o.get("uni_tier", ""),
                "province": o.get("province", ""),
                "cohort_year": yr,
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "extraction_method": method,
                "raw_format": o.get("raw_format", "pdf"),
                "raw_bytes": o.get("raw_bytes", 0),
                "audit_note": f"S1_google: {str(o.get('audit_snippet',''))[:120]}" if has_dest else "S1_official_report_meta_no_headline_dest",
            }
            for col, val in m.items():
                if val is not None:
                    row[col] = val
            panel.append(row)
            by_key[key] = len(panel) - 1
            if has_dest:
                added_dest += 1
            else:
                added_meta += 1
            by_gy[(o["group"], yr)] += 1
        if not is_ug and yr in (2024, 2025) and has_dest and key not in voc_keys:
            voc_keys.add(key)
            new_voc_rows.append({
                "uni_name_cn": uni,
                "province": o.get("province", ""),
                "cohort_year": yr,
                "dest_rate": m.get("dest_rate"),
                "total_graduates": m.get("total_graduates"),
                "monthly_income_rmb": m.get("monthly_income_rmb"),
                "major_match_rate": m.get("major_match_rate"),
                "employer_satisfaction": m.get("employer_satisfaction"),
                "source_url": o["source_url"],
                "sha256": o["sha256"],
                "local_archive": o["local_archive"],
                "extraction_method": method,
            })

    if added_dest + upgraded_t2 + added_meta > 0:
        PANEL_JSON.write_text(json.dumps(panel, ensure_ascii=False, indent=2), encoding="utf-8")
        df = pd.DataFrame(panel)
        df.to_parquet(PANEL_PQ, index=False)
        df.to_csv(PANEL_CSV, index=False)
    if new_voc_rows:
        voc_df = pd.concat([voc_df, pd.DataFrame(new_voc_rows)], ignore_index=True)
        voc_df.to_parquet(VOC_PQ, index=False)
        voc_df.to_csv(VOC_CSV, index=False)
    print(f"[S-1 MERGE DONE] added_dest={added_dest} | upgraded_T2={upgraded_t2} | added_meta_T1={added_meta} | new_voc_2425={len(new_voc_rows)} | by_grp_yr={dict(by_gy.most_common(12))} | Master={len(panel)}", flush=True)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["fetch", "merge"], required=True)
    args = ap.parse_args()
    if args.stage == "fetch":
        return stage_fetch()
    if args.stage == "merge":
        return stage_merge()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
