# 中国高校就业质量报告 · 线下国内 IP + 公众号补缺工具包 (Offline Gap-Filling Kit v1)

> **架构设计（方案 A）**：云端保持唯一“单一事实来源”（主面板 `14,629` 条 / P1 微观专业面板 `142,274` 行 / SHA-256 溯源台账 / MinerU VLM 精修 / GitHub Pages 线上看板），**线下仅负责利用国内网络与微信生态把云端受限的缺失原件采下来**，打包上传至指定 Google Drive 回收文件夹，云端一键完成 MinerU VLM 解析、逐字审计、去重合并与上线发布。

- **Google Drive 专用回收文件夹 (`00_Offline_China_IP_Dropoff`)**：
  https://drive.google.com/drive/folders/1nZzzWhvLDHrvkSB4v9UeZ8PzG3LNPwqq

---

## 一、工具包目录与 3 批精准缺口清单（基于云端提交 `afe0840`）

| 批次 | 清单文件 | 覆盖高校数 | 优先目标 |
| :--- | :--- | ---: | :--- |
| **第 1 批（最优先）** | `queues/batch1_waf8_and_elite141_2024_2025.csv` | **118 所** | ① **8 所海外 WAF 拦截高校**（含仅剩的 5 所零一手双一流：哈工大、川大、重大、中国人民公安大学、西藏大学 + 华东师大等）；② **110 所缺 2024/2025 一手报告的 Elite-141 双一流高校** |
| **第 2 批（普通本科）** | `queues/batch2_undergrad_zerot1_and_2024_2025.csv` | **907 所** | `162` 所普通本科零一手（优先补零）+ 其余缺 2024/2025 一手报告的普通本科（按省份排好序，支持分省运行） |
| **第 3 批（高职专科）** | `queues/batch3_vocational_zerot1_and_2024_2025.csv` | **1,135 所** | `53` 所高职零一手 + 缺 2024/2025 一手年报的高职院校 |

---

## 二、3 分钟快速上手（macOS / Windows 通用）

### 第 1 步：安装轻量依赖（只需 10 秒）
确保电脑已安装 Python 3.10+，在 `offline_kit` 目录下打开终端运行：
```bash
pip install -r requirements.txt
```

### 第 2 步：跑国内 IP 官网直连采集（强烈建议先跑 8 所 WAF 高校！）
```bash
# 2.1 先打穿 8 所海外 WAF 拦截高校（几分钟即可让 Elite-141 零一手归零到 141/141！）
python3 scripts/01_local_edu_cn_harvester.py --batch 1 --only-waf

# 2.2 扫描第 1 批全部 118 所双一流官网 + 官网外链公众号（支持断点续跑）
python3 scripts/01_local_edu_cn_harvester.py --batch 1

# 2.3 （可选）按省份分小包扫第 2 批普通本科
python3 scripts/01_local_edu_cn_harvester.py --batch 2 --province 江苏省
```

### 第 3 步：收集“仅发公众号、不挂官网”的 2024–2025 报告（两种方式任选）

- **方式 A（贴链接自动抓取与长图切片）**：
  在微信/搜狗微信/或开源工具 [`wechat-article-exporter`](https://github.com/wechat-article/wechat-article-exporter) 中找到高校官方公众号发布的 2024/2025 就业质量推文，把链接复制到 `my_wechat_links.txt`（格式参考 `my_wechat_links_example.txt`，支持只贴纯链接，也支持 `高校名,年份,链接`），然后运行：
  ```bash
  python3 scripts/02_wechat_article_fetcher_and_normalizer.py --urls-file my_wechat_links.txt
  ```
  > 脚本会自动抓取官方 HTML 正文 + 下载全部 `mmbiz.qpic.cn` 信息图，并将超长“一图读懂”海报自动切成重叠 PDF，方便云端 MinerU VLM 精准读数！

- **方式 B（人工下载 PDF / 截图 / `wechat-article-exporter` 导出目录一键标准化）**：
  如果你手动下载了 PDF、长图截图，或用 `wechat-article-exporter` 导出了一个文件夹（文件名里最好带上高校名和年份，如 `哈尔滨工业大学_2025.pdf`），直接运行：
  ```bash
  python3 scripts/02_wechat_article_fetcher_and_normalizer.py --import-dir /你的下载目录路径
  ```

### 第 4 步：无损打包并上传 Google Drive
哪怕只采完一小批（比如先采完 8 所 WAF 高校或 20 所双一流），随时运行：
```bash
python3 scripts/03_pack_for_cloud_upload.py
```
会在 `ready_to_upload/` 下生成 `offline_dropoff_YYYYMMDD_HHMM_vol01_XXfiles.zip`。
将其拖入 Google Drive 文件夹 **`00_Offline_China_IP_Dropoff`**（https://drive.google.com/drive/folders/1nZzzWhvLDHrvkSB4v9UeZ8PzG3LNPwqq），然后回到云端对话告诉我 **“已上传第 X 批”**，云端将自动完成：
1. 拉取校验（SHA-256 去重、`%PDF`/`%%EOF` 校验）；
2. 扫描件与公众号信息图长图提交 **MinerU VLM** 精修；
3. **100% 逐字/原图核验**（拒绝单学院/模糊表述/口径混淆）；
4. 合并更新主面板 + 高职表 + P1 `高校 × 专业 × 年份` + 溯源台账 + Google Drive 7 大核心表 + GitHub Pages 线上看板！

---

## 三、合规声明
本工具包严格遵循公开信息合规原则：仅访问高校公开 `.edu.cn` 页面与公开微信公众号文章，**不绕过任何验证码、登录墙或加密 PDF**，微信文章抓取内置礼貌间隔并在触发频控时自动暂停。
