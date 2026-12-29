#!/usr/bin/env python3
"""
p1_clean_and_verify_major_panel.py
==================================
Strict post-extraction audit & enrichment for P1 (`data/cn_uni_major_year_panel.{parquet,csv}`):
  1. Purges non-major summary/KPI/survey/faculty/industry/ethnic/standalone-discipline rows.
  2. Upgrades Chinese-to-NYFed73 & MOE-12-Discipline mapping for graduate clinical medicine,
     theoretical/condensed-matter physics, Chinese literature subfields, sports/subject education,
     landscape architecture, design, materials, and statistics.
  3. Verifies 100% [0, 1] rate bounds and zero duplicate keys.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
IN_PQ = ROOT / "data" / "cn_uni_major_year_panel.parquet"
OUT_CSV = ROOT / "data" / "cn_uni_major_year_panel.csv"
OUT_SUMMARY = ROOT / "data" / "cn_uni_major_year_panel_summary.json"
NYFED_CW = Path("/home/antigravity/workspace/v5_verified/clean_panels/nyfed73_ai_exposure_crosswalk.csv")
DISC12_CW = Path("/home/antigravity/workspace/v5_verified/02_data/11_stata_ready_cn_moe_12disciplines_panel_2018_2022_v5.csv")

# Strict non-major noise patterns (KPIs, faculty titles, industries, demographics, summary totals)
BAD_EXACT = {
    "全校整体", "全校", "总体", "总计", "合计", "小计", "平均", "本校平均", "本校本科平均", "本校专科平均",
    "本校硕士平均", "本校博士平均", "本校研究生平均", "全国平均", "全省平均", "全院", "全校平均",
    "毕业生", "应届毕业生", "往届毕业生", "本科生", "硕士生", "博士生", "专科生", "研究生", "留学生",
    "学士", "硕士", "博士", "大专", "高职", "中专", "全日制", "非全日制", "定向", "非定向",
    "文学", "工学", "理学", "管理学", "艺术学", "经济学", "法学", "教育学", "历史学", "哲学", "农学", "医学",
    "教育", "体育", "艺术", "理工", "文史", "经管", "综合", "其他", "其它", "未知", "合计", "总计",
    "升学", "深造", "出国", "出境", "国内升学", "出国境", "就业", "直接就业", "灵活就业", "自主创业",
    "自由职业", "未就业", "待就业", "签就业协议形式就业", "签劳动合同形式就业", "其他录用形式就业",
    "科研助理", "基层项目", "国家基层项目", "地方基层项目", "应征入伍", "参军入伍", "第二学士学位",
    "国有企业", "民营企业", "三资企业", "其他企业", "党政机关", "机关", "事业单位", "其他事业单位",
    "高等教育单位", "中初教育单位", "医疗卫生单位", "科研设计单位", "部队", "部队单位", "中小微企业",
    "城镇社区", "农村建制村", "民营及其他企业", "外资企业", "合资企业", "股份制企业", "私营企业",
    "汉族", "少数民族", "回族", "满族", "蒙古族", "藏族", "维吾尔族", "壮族", "苗族", "彝族", "土家族",
    "中共党员", "共青团员", "群众", "民主党派", "预备党员", "男生", "女生", "男", "女",
    "职称", "教授", "副教授", "讲师", "助教", "正高级", "副高级", "中级", "初级", "其中教授", "其中副教授", "其中讲师",
    "创新能力", "实践能力", "专业知识", "沟通能力", "学习能力", "团队合作", "基本工作能力", "核心知识",
    "非常满意", "比较满意", "满意", "一般", "不满意", "非常符合", "比较符合", "符合", "不符合", "很满意",
    "月收入", "平均月收入", "起薪", "薪资", "满意度", "对口率", "相关度", "离职率", "毕业率", "学位授予率",
    "上学年", "本学年", "下学年", "求职中", "待定", "暂缓就业", "准备考研", "拟升学", "拟出国",
    "北京", "天津", "河北", "山西", "内蒙古", "辽宁", "吉林", "黑龙江", "上海", "江苏", "浙江", "安徽",
    "福建", "江西", "山东", "河南", "湖北", "湖南", "广东", "广西", "海南", "重庆", "四川", "贵州",
    "云南", "西藏", "陕西", "甘肃", "青海", "宁夏", "新疆",
    "未评级", "专业课", "单位就业", "上海市", "北京市", "天津市", "重庆市", "学位", "专业前沿知识", "专业技能",
    "跨学科专业知识", "公共必修课", "专业必修课", "通识必修课", "专业选修课", "公共选修课",
    "非困难生", "困难生", "师范生", "非师范生", "毕业研究生", "毕业本科生", "公务员", "教育业", "制造业", "服务业",
}

BAD_SUBSTR_RE = re.compile(
    r"(?:^全校|^本校|^总体|^其中|^平均|^应届|^生均|^学生学习|^用人单位|^毕业生对|^对母校|^母校|^个人发展|"
    r"^完善|^提升|^增加|^加强|^直接向|^对就业|^参加|^通过|^建议|^希望|^优化|^开展|^拓宽|^举办|^建立|^提高|"
    r"满意度|毕业率|授予率|就业率|落实率|达标率|通过率|报到率|对口率|相关度|离职率|留省率|升学率|深造率|"
    r"图书数|教学经费|实验经费|实习经费|实践教学|选修课|主讲本科|生师比|专任教师|外聘教师|双师型|"
    r"形式就业|录用形式|基层项目|自主创业|灵活就业|自由职业|科研助理|服务业$|制造业$|建筑业$|批发和零售业|教育业$|"
    r"交通运输、仓储|住宿和餐饮|金融业$|房地产业$|租赁和商务|科学研究和技术服务|水利、环境和公共设施|"
    r"居民服务|卫生和社会工作|文化、体育和娱乐|公共管理、社会保障|农、林、牧、渔业|采矿业$|电力、热力|"
    r"信息传输、软件|企业$|单位$|机关$|民族$|党员$|团员$|省内$|省外$|京内$|京外$|沪内$|沪外$|省$|自治区$|直辖市$|大类$|"
    r"人员$|工人$|干部$|职员$|不够$|偏低$|不高$|不好$|困难$|不足$|原因$|渠道$|方式$|途径$|不了解|宣传|场地设施|效率$|"
    r"元以下|元以上|及以上|及以下|占比|人数$|比例$|指标$|项目$|合计$|总计$|小计$|能力$|素养$|态度$|服务$|评价$|大赛$|"
    r"201\d|202\d|第[一二三四五六七八九十]|表\d|图\d|^\d+)"
)

# Expanded granular major crosswalk (fixes graduate clinical medicine, physics, Chinese lit, design, vocational majors, etc.)
EXTRA_CW_RULES: list[tuple[str, str, str]] = [
    # Clinical & Basic Medicine subfields (Master/PhD)
    (r"外科学|内科学|急诊医学|妇产科学|儿科学|肿瘤学|神经病学|眼科学|耳鼻咽喉|麻醉学|皮肤病|影像医学|核医学|临床检验|老年医学|重症医学|全科医学|运动医学|康复医学|骨外|普外|心内|呼吸内|消化内|肾内|血液内|内分泌|精神病|病理学|免疫学|病原生物|生理学|解剖学|组织胚胎|流行病|劳动卫生|营养与食品|中医|针灸|推拿|中西医结合|口腔|临床医学|医学技术|护理|助产|卫生毒理|方剂学|临床类", "Health Services", "医学"),
    (r"药理学|药物化学|药剂学|生药学|药物分析|微生物与生化药学|中药学|药学|药品质量|药品生产|药品经营", "Pharmacy", "医学"),
    # Physics / Math / Bio / Earth graduate subfields
    (r"凝聚态物理|理论物理|粒子物理|原子与分子|等离子体|光学|声学|无线电物理|天体物理|物理学|光电", "Physics", "理学"),
    (r"概率论|数理统计|基础数学|计算数学|应用数学|运筹学|控制论|数学|统计学", "Mathematics", "理学"),
    (r"生物学|生物信息|动物学|植物学|微生物学|遗传学|发育生物|细胞生物|生物化学|分子生物|神经生物|水生生物|生态学|生理学", "Biology", "理学"),
    (r"有机化学|无机化学|分析化学|物理化学|高分子化学|化学", "Chemistry", "理学"),
    (r"地图学|自然地理|人文地理|地质|地球|气象|大气|海洋|测绘", "Earth Sciences", "理学"),
    # Literature / Languages / Media subfields
    (r"中国古代文学|中国现当代文学|比较文学|世界文学|文艺学|语言学及应用语言学|汉语言文字学|中国古典文献|中国少数民族语言|中国语言文学|汉语|中文|秘书|写作", "Liberal Arts", "文学"),
    (r"外国语言|英语|日语|俄语|德语|法语|西班牙语|朝鲜语|韩语|阿拉伯语|翻译|商务英语", "Foreign Language", "文学"),
    (r"新闻|传播|广播|电视|编辑|出版|新媒体|融媒体", "Journalism", "文学"),
    # Education & Sports
    (r"学科教学|课程与教学|高等教育学|比较教育|教育史|教育经济|职业技术教育|体育教学|运动训练|民族传统体育|体育人文|运动人体|体育教育|教育硕士|小学教育|学前教育|特殊教育|教育技术|心理健康教育|语文教育|数学教育|英语教育|思想政治教育", "General Education", "教育学"),
    # Art & Design
    (r"设计学|艺术设计|公共艺术|艺术与科技|视觉传达|环境设计|产品设计|服装|数字媒体艺术|动画|动漫|工业设计|工艺美术|室内设计|平面设计", "Commercial Art & Graphic Design", "艺术学"),
    (r"美术|绘画|雕塑|摄影|书法|艺术学理论", "Fine Arts", "艺术学"),
    (r"音乐|舞蹈|戏剧|影视|表演|播音|主持|录音|导演|作曲", "Performing Arts", "艺术学"),
    # Agriculture / Forestry / Landscape
    (r"园林|风景园林|林学|森林|园艺|农学|作物|果树|蔬菜|茶学|植物保护|草业|草学|畜牧|兽医|水产|农业|农村区域发展|农村发展|动植物检疫", "Agriculture", "农学"),
    # Engineering subfields
    (r"计算机|软件|人工智能|智能科学|大数据|数据科学|网络空间|信息安全|物联网|数字媒体技术|模式识别|智能技术|云计算|移动应用开发|移动互联", "Computer Science", "工学"),
    (r"电子|通信|微电子|集成电路|光电子|信号|电路|电磁|信息与通信|遥感", "Computer Engineering", "工学"),
    (r"电气|电力|电机|高压|自动化|控制工程|控制科学|检测技术|仪器|测控|机器人", "Electrical Engineering", "工学"),
    (r"机械|机电|车辆|汽车|制造|模具|动力|热能|制冷|流体|焊接|过程装备|能源", "Mechanical Engineering", "工学"),
    (r"航空|航天|飞行|民航|导航|兵器|船舶", "Aerospace Engineering", "工学"),
    (r"土木|结构工程|岩土|防灾|桥梁|隧道|道路|交通|铁道|市政|供热|水利|水电|港口|海岸|安全工程|采矿|矿业|石油|油气|测绘工程|地质工程|工程力学|工程监理|工程造价|建设工程", "Civil Engineering", "工学"),
    (r"建筑学|城乡规划|城市规划", "Architecture", "工学"),
    (r"材料|冶金|化工|化学工程|制药|高分子|纺织|轻工|食品|酿酒|包装|印刷|生物工程|生物医学工程|工业催化", "Chemical Engineering", "工学"),
    (r"环境工程|环境科学|资源与环境|生态工程|水文学及水资源", "Environmental Studies", "工学"),
    (r"工业工程|物流|供应链|项目管理", "Industrial Engineering", "工学"),
    # Business / Econ / Law / Management
    (r"会计|财务|审计|资产评估|税务|税收", "Accounting", "管理学"),
    (r"金融|保险|投资|精算", "Finance", "经济学"),
    (r"经济|贸易|国际商务|财政|统计|财经商贸", "Economics", "经济学"),
    (r"社会保障|行政管理|公共管理|公共事业|土地资源|工商管理|企业管理|人力资源|技术经济|农林经济|图书馆|情报|档案|管理科学|信息管理|电子商务", "Business Management", "管理学"),
    (r"市场营销|营销", "Marketing", "管理学"),
    (r"旅游|酒店|会展|烹饪|空乘|乘务", "Leisure and Hospitality", "管理学"),
    (r"法学|法律|宪法|刑法|民商法|诉讼法|经济法|国际法|知识产权|法理|法制史", "Public Policy and Law", "法学"),
    (r"公安|警务|侦查|治安|刑事|禁毒|边防", "Criminal Justice", "法学"),
    (r"马克思主义|思想政治|政治学|中共党史|科学社会主义|中国近现代史基本问题|中外政治制度|政治制度", "Political Science", "法学"),
    (r"国际关系|国际政治|外交", "International Affairs", "法学"),
    (r"社会学|社会工作|人口学|人类学|民族学", "Sociology", "法学"),
    (r"心理学|应用心理", "Psychology", "理学"),
    (r"历史|考古|文物|博物馆|专门史|中国史|世界史|中国近现代史|科学技术史", "History", "历史学"),
    (r"哲学|伦理学|逻辑学|美学|宗教学", "Philosophy", "哲学"),
]
COMPILED_EXTRA = [(re.compile(p), ny, d) for p, ny, d in EXTRA_CW_RULES]


def _is_valid_major(name: str) -> bool:
    s = (name or "").strip()
    if len(s) < 2 or len(s) > 22:
        return False
    if s in BAD_EXACT:
        return False
    if BAD_SUBSTR_RE.search(s):
        # Allow legitimate majors containing 服务/管理/技术 like 健康服务与管理, 现代家政服务, 养老服务管理
        if not re.search(r"(?:服务与管理|服务管理|家政服务|航空服务|汽车服务|金融服务|医疗服务|养老服务)", s):
            return False
    # Reject trailing punctuation or pure non-CJK
    if not re.search(r"[\u4e00-\u9fff]{2,}", s):
        return False
    return True


def main() -> int:
    df = pd.read_parquet(IN_PQ)
    before = len(df)
    df = df[df["major_name_cn"].apply(_is_valid_major)].copy()

    # Re-classify majors currently in '交叉/其他' or needing upgraded granular NYFed mapping
    ny_df = pd.read_csv(NYFED_CW).set_index("major_en")
    d12_df = pd.read_csv(DISC12_CW).drop_duplicates("discipline_cn").set_index("discipline_cn")

    upgraded_disc = 0
    for idx, row in df.iterrows():
        if row["discipline_cn"] == "交叉/其他":
            mcn = row["major_name_cn"]
            for rx, ny_m, disc_cn in COMPILED_EXTRA:
                if rx.search(mcn):
                    df.at[idx, "discipline_cn"] = disc_cn
                    df.at[idx, "nyfed_major_en"] = ny_m
                    if ny_m in ny_df.index:
                        nyr = ny_df.loc[ny_m]
                        df.at[idx, "eloundou_alpha"] = round(float(nyr["major_eloundou_alpha"]), 4)
                        df.at[idx, "eloundou_beta"] = round(float(nyr["major_eloundou_beta"]), 4)
                        df.at[idx, "eloundou_tool_wedge"] = round(float(nyr["major_eloundou_tool_wedge"]), 4)
                        df.at[idx, "felten_lm_aioe"] = round(float(nyr["major_felten_lm_aioe"]), 4)
                        df.at[idx, "dingel_teleworkable"] = round(float(nyr["major_dingel_teleworkable"]), 4)
                    upgraded_disc += 1
                    break

    df = df.drop_duplicates(subset=["uni_name_cn", "cohort_year", "degree_level", "major_name_cn"]).reset_index(drop=True)
    assert df["major_dest_rate"].between(0.0, 1.0).all()
    assert df["major_further_study_rate"].dropna().between(0.0, 1.0).all()

    df.to_parquet(IN_PQ, index=False)
    df.to_csv(OUT_CSV, index=False, encoding="utf-8-sig")

    summary = {
        "total_major_year_rows": int(len(df)),
        "purged_noise_rows": int(before - len(df)),
        "upgraded_discipline_rows": int(upgraded_disc),
        "unique_universities": int(df["uni_name_cn"].nunique()),
        "unique_school_years": int(df.groupby(["uni_name_cn", "cohort_year"]).ngroups),
        "unique_majors_cn": int(df["major_name_cn"].nunique()),
        "rows_with_graduates": int(df["major_graduates"].notna().sum()),
        "rows_with_further_study_rate": int(df["major_further_study_rate"].notna().sum()),
        "rows_with_eloundou_alpha": int(df["eloundou_alpha"].notna().sum()),
        "year_breakdown": {str(int(k)): int(v) for k, v in df["cohort_year"].value_counts().sort_index().items()},
        "degree_breakdown": {str(k): int(v) for k, v in df["degree_level"].value_counts().items()},
        "discipline_breakdown": {str(k): int(v) for k, v in df["discipline_cn"].value_counts().items()},
    }
    OUT_SUMMARY.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"[P1 CLEAN AUDIT DONE] {before} -> {len(df)} clean major-year rows (purged {before - len(df)} non-major rows, upgraded {upgraded_disc} graduate/specialty majors)")
    print(f"  Unique unis={summary['unique_universities']} | school-years={summary['unique_school_years']} | unique majors={summary['unique_majors_cn']}")
    print(f"  Disciplines: {summary['discipline_breakdown']}")
    oth_top = df[df["discipline_cn"] == "交叉/其他"]["major_name_cn"].value_counts().head(20).to_dict()
    print(f"  Top remaining '交叉/其他': {oth_top}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
