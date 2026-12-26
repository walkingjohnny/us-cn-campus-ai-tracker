# 中美大学生校招与 AI 冲击实时监测看板 (US-China College Graduate & GenAI Job Tracker)

零服务器成本、100% 合规一手官方数据源、带不可篡改 **SHA-256 日度审计回执** 的全自动每日更新学术监测看板（GitHub Actions + GitHub Pages 架构）。

## 1. 数据来源与合规边界（零登录绕过、零验证码破解）

| 监测模块 | 官方数据源 | 更新频率 | 核心观测维度 |
| :--- | :--- | :--- | :--- |
| **中国校招需求侧** | 教育部 24365 国家大学生就业服务平台公开接口 (`ncss.cn`) | 每日自动分层采集 (`00:30` 北京时间) | 29 职业大类 × 7 类企业所有制（含国聘央国企）× 5 级学历门槛 × 33 省 × 人社部 97 数字职业 × GenAI 显性岗位 × 月薪分位数 × Eloundou AI 暴露度 |
| **美国高频招聘侧** | Indeed Hiring Lab 官方 GitHub 仓库 (`hiring-lab/job_postings_tracker` & `ai-tracker`) | 每日自动拉取官方 CSV | 全美总岗位/新发岗位 SA 指数（2020 至今）× 47 行业按 Eloundou AI 暴露度四分位（Q4 高 AI vs Q1 低 AI 极化剪刀差）× 美国/全球 AI 岗位占比 |
| **中国高校就业基准** | 全国多层次高校毕业生就业质量双轨核验面板（2018–2026，已完成全国 **2,715 所** 教育部登记高校全量普查 + 3,059 份原版 PDF 档案馆 100% 扫描 + 教育部 24365 报告目录 + 掌上高考 V2 全维度核验，已验证 **2,338 所高校（全国覆盖率 86.11%）/ 4,916 份报告 / 31/31 省（100% 全覆盖）**） | 年度/季度归档校验 + 高校官微长图纵向切片 RapidOCR | 去向落实率（3,864 份）、毕业生规模（3,169 份）、国企就业率（1,877 份，其中 Tier 1 原件 1,063 份）、本科/全口径深造率（1,384 / 1,002 份）、IT/软件行业去向（1,188 份，Tier 1 原件 1,178 份）、本省留存率（1,000 份）、体制内就业率（844 份）。实现 **38/38 所 985（100%）**、**141/141 所双一流及 211（100%）**、**1,233/1,276 所普通本科（96.63%）** 覆盖，含 309 所省属重点、738 所地方公/民办本科、1,140 所职业本科与高职高专、10 所中外合办（含新疆 34 校、西藏 2 校）；100% 附原始 URL 与 SHA-256 哈希 |

## 2. 自动化流水线与 SHA-256 审计链

- **每日 `00:30`（北京时间）**：`.github/workflows/update-tracker.yml` 自动运行 `scripts/collect_daily_snapshot.py`，采集最新一手数据，校验非负与模式完整性，写入 `data/ingestion/YYYY-MM-DD.json`（含 `payload_sha256` 哈希指纹），合并更新 `data/tracker-data.json` 并自动提交推送至 GitHub Pages。
- **每日 `03:17`（北京时间）**：自动执行 `--check-freshness` 只读核验，若昨日回执缺失或哈希不匹配则立即报错告警。
- **双轨证据体系、全量扫描件 OCR 清零与高校官微（`mp.weixin.qq.com`）长图解析**：
  - **Tier 1（原版官方 PDF / `.edu.cn` 官网 / 高校官方微信公众号 / 教育部 24365 直链，1,068 校 / 2,333 份）**：涵盖 `.edu.cn` 官网直采、`pdftotext -layout` 多列表格重提取、本地零配额 `RapidOCR`（PaddleOCR-v4 ONNX）对全部 106 份 `.edu.cn` 与 `s27.jiuye.net` 扫描版原版 PDF 100% 清零识别，以及高校官方微信公众号（`mp.weixin.qq.com/s/...`）万像素“一图读懂”长图纵向分片（`1650px` 窗口 + `150px` 重叠区）OCR；
  - **Tier 2（中国教育在线 `news.eol.cn` 官微转摘 + `static-data.gaokao.cn` V2 全国库，2,583 份补充记录）**：严格按 `province[0].year` 年份锚定提取 `attr`（国企/体制内）与 `province`（本省留存）并映射 `old_name` 历史更名校名；经与 Tier 1 原版 PDF 重叠样本（`N=309`）交叉核验，**去向落实率（`N=121`）、本科深造率（`N=5`）、国企就业率（`N=31`）中位绝对误差均为 `0.00 pp`**，且严格遵循“Tier 1 优先、Tier 2 绝不覆盖 Tier 1”原则。

## 3. 在线访问与 GitHub Actions 触发

- **公开看板地址**：<https://walkingjohnny.github.io/us-cn-campus-ai-tracker/>
- **代码仓库**：<https://github.com/walkingjohnny/us-cn-campus-ai-tracker>
- 在仓库 **Actions → Update US-China Campus AI Job Tracker** 页面可随时点击 **Run workflow** 立即触发实时采集（支持 `fast` / `full` 模式）。

## 4. 本地运行、微信公众号增量采集与审计命令

```bash
# 运行快速实采测试（约 40–60 秒）并同步独立离线看板
python3 scripts/collect_daily_snapshot.py --mode fast
python3 scripts/collect_daily_snapshot.py --check-freshness

# 云端/本地一键采集高校官方微信公众号 (mp.weixin.qq.com) 与教育部 24365 就业质量报告目录
python3 scripts/ingest_wechat_official_reports.py

# 导入本地通过 agent-reach / wechat-article-for-ai / we-mp-rss 获取的公众号链接列表或 Markdown 目录
python3 scripts/ingest_wechat_official_reports.py --urls-file my_wechat_urls.tsv --skip-curated --skip-ncss
python3 scripts/ingest_wechat_official_reports.py --markdown-dir ./exported_wechat_mds --skip-curated --skip-ncss

# 运行全国面板 Tier-1 + Tier-2 V2 合并与科学异常值审计
python3 scripts/merge_and_audit_national_panel.py --merge-gaokao --auto-null-impossible
```
