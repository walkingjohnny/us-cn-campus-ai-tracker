# 中美大学生校招与 AI 冲击实时监测看板 (US-China College Graduate & GenAI Job Tracker)

零服务器成本、100% 合规一手官方数据源、带不可篡改 **SHA-256 日度审计回执** 的全自动每日更新学术监测看板（GitHub Actions + GitHub Pages 架构）。

## 1. 数据来源与合规边界（零登录绕过、零验证码破解）

| 监测模块 | 官方数据源 | 更新频率 | 核心观测维度 |
| :--- | :--- | :--- | :--- |
| **中国校招需求侧** | 教育部 24365 国家大学生就业服务平台公开接口 (`ncss.cn`) | 每日自动分层采集 (`00:30` 北京时间) | 29 职业大类 × 7 类企业所有制（含国聘央国企）× 5 级学历门槛 × 33 省 × 人社部 97 数字职业 × GenAI 显性岗位 × 月薪分位数 × Eloundou AI 暴露度 |
| **美国高频招聘侧** | Indeed Hiring Lab 官方 GitHub 仓库 (`hiring-lab/job_postings_tracker` & `ai-tracker`) | 每日自动拉取官方 CSV | 全美总岗位/新发岗位 SA 指数（2020 至今）× 47 行业按 Eloundou AI 暴露度四分位（Q4 高 AI vs Q1 低 AI 极化剪刀差）× 美国/全球 AI 岗位占比 |
| **中国高校就业基准** | 全国多层次高校 `.edu.cn` 官网就业质量年度报告（2018–2026，持续扩容至 73→150+ 所） | 年度/季度归档校验 + MinerU OCR | 去向落实率、本科深造率、直接就业率、灵活就业率、国企/IT 行业去向（附原始 PDF SHA-256 哈希与直链） |

## 2. 自动化流水线与 SHA-256 审计链

- **每日 `00:30`（北京时间）**：`.github/workflows/update-tracker.yml` 自动运行 `scripts/collect_daily_snapshot.py`，采集最新一手数据，校验非负与模式完整性，写入 `data/ingestion/YYYY-MM-DD.json`（含 `payload_sha256` 哈希指纹），合并更新 `data/tracker-data.json` 并自动提交推送至 GitHub Pages。
- **每日 `03:17`（北京时间）**：自动执行 `--check-freshness` 只读核验，若昨日回执缺失或哈希不匹配则立即报错告警。

## 3. 在线访问与 GitHub Actions 触发

- **公开看板地址**：<https://walkingjohnny.github.io/us-cn-campus-ai-tracker/>
- **代码仓库**：<https://github.com/walkingjohnny/us-cn-campus-ai-tracker>
- 在仓库 **Actions → Update US-China Campus AI Job Tracker** 页面可随时点击 **Run workflow** 立即触发实时采集（支持 `fast` / `full` 模式）。

## 4. 本地运行与校验命令

```bash
# 运行快速实采测试（约 40–60 秒）
python3 scripts/collect_daily_snapshot.py --mode fast

# 运行全国全量分层实采（360 组分层查询）
python3 scripts/collect_daily_snapshot.py --mode full

# 执行只读新鲜度与 SHA-256 完整性校验
python3 scripts/collect_daily_snapshot.py --check-freshness
```
