# 🤖 AstrBot 搬史自动化 v2 — `astrbot_sowing_discord`

<div align="center">

<img src="logo.png" width="180" alt="AstrBot Sowing Discord Logo" />

<br />

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)
![Version](https://img.shields.io/badge/Version-2.0.4-purple)
![AstrBot](https://img.shields.io/badge/AstrBot-%3E%3D4.28.2-orange)
![Python Version](https://img.shields.io/badge/Python-3.10%2B-blue)
![Adapters](https://img.shields.io/badge/Adapters-OneBot%20%7C%20QQ%E5%AE%98%E6%96%B9Bot%20%7C%20TG%20%7C%20Discord%20%7C%20%E5%BE%AE%E4%BF%A1-27a7d8)
[![Contributors](https://img.shields.io/github/contributors/anka-afk/astrbot_sowing_discord?color=green)](https://github.com/anka-afk/astrbot_sowing_discord/graphs/contributors)
[![Last Commit](https://img.shields.io/github/last-commit/anka-afk/astrbot_sowing_discord)](https://github.com/anka-afk/astrbot_sowing_discord/commits/main)

</div>

<div align="center">

[![Moe Counter](https://count.getloli.com/get/@GalChat?theme=moebooru)](https://github.com/anka-afk/astrbot_sowing_discord)

</div>

> 让 AI 学会读空气搬史！**零加源群、开箱即用、多源联邦、全平台适配（OneBot v11 + QQ 官方机器人 + TG / Discord / 微信 / 企微 / 飞书）**！

---

## 📢 公告与社区入口

> [!IMPORTANT]
> **公益免费声明**
>
> 本项目为 **纯公益项目**，不接受任何赞助，所有服务均为免费提供。**所有付费服务与广告都是骗人的**，请不要相信并向作者报告。
>
> 注意：不要相信任何你无法准确证明真实的消息，这可能是谣言。

### 🔗 官方在线入口

| 入口 | 地址 | 说明 |
| :--- | :--- | :--- |
| 🌐 精选史库广场 | [banshi.ankaanka.org](https://banshi.ankaanka.org) | 在线浏览社区已过审的高清史库（图文、GIF、聊天记录切片） |
| 📮 在线真人投稿 | [banshi.ankaanka.org/submit](https://banshi.ankaanka.org/submit) | 直接在网页投稿图文 / GIF / 结构化聊天记录（自动去重与脱敏提醒） |
| 🧭 发布页 & 加群入口 | [sowingdiscord.ankaanka.org](https://sowingdiscord.ankaanka.org) | 收藏发布页不迷路，获取最新交流群入口与社区公告 |
| 🏗️ 中心站开源仓库 | [anka-afk/sowing-discord-hub](https://github.com/anka-afk/sowing-discord-hub) | Hub 后端、Web 审核台与单号采集器源码，支持自建联邦史站 |
| 📦 v1 旧版归档 | [`v1-legacy` 分支](https://github.com/anka-afk/astrbot_sowing_discord/tree/v1-legacy) / [`v1.0-archive` 标签](https://github.com/anka-afk/astrbot_sowing_discord/tree/v1.0-archive) | 保留旧版源码归档（不再维护，强烈建议升级 v2） |

### 💬 加入搬史群聊 / 为项目做贡献

- 请前往发布页加群：[https://sowingdiscord.ankaanka.org](https://sowingdiscord.ankaanka.org)（收藏发布页不迷路~）
- **重要说明**：所有群（包括聊天群，请在聊天群聊天）请从 **入口群** 加入，入口群简介中有其他群链接和群号；加入其他群后可退出入口群（入口群永久禁言）。入群问题答案均可通过基础搜索获得。
- **v2 零风控优势**：你的 Bot 完全不需要加入任何公共 QQ 源群！安装插件后默认直连官方公益史库，大幅降低账号风控与连坐风险；群友贡献好史可直接在网页 [banshi.ankaanka.org/submit](https://banshi.ankaanka.org/submit) 或群内引用回复 `/投稿`。

---

## ✨ v2 核心特性

1. **零加群开箱即用**：告别 v1「所有 Bot 挤进 QQ 源群 + 暴力轮询贴表情」的高风控模式。v2 默认直连官方公益 Hub（`https://banshi-api.ankaanka.org`），后台自动完成轻量 16-bit PoW 匿名注册，装好即搬。
2. **全平台深度适配（含 QQ 官方机器人专项优化）**：
   - 支持 **QQ（OneBot v11 `aiocqhttp`）**、**QQ 官方机器人（`qq_official` WebSocket / `qq_official_webhook` Webhook）**、**Telegram**、**Discord**、**个人微信（`weixin_oc`）**、**企业微信**、**飞书**、**KOOK**、**Satori** 等全部主流平台适配器。
   - **OneBot v11 端**：默认开启 QQ 原生合并转发（`qq_native_forward: true`），支持最多 **3 层套娃嵌套聊天记录 / 50 条对话 / 20 张原图** 还原成原生转发卡片（自动脱敏为 `群友A/B`，失败无缝回退高清切片图），并精准捕获 `message_id` 支持引用举报与贴表情反馈。
   - **QQ 官方机器人端**：
     - **被动回复零配额消耗**：群聊/频道/私聊中 `@Bot /来坨史` 自动复用触发事件 `msg_id` 被动回复，不消耗腾讯官方主动消息配额；
     - **WebP 自动本地转码**：通过内置 LRU `MediaCache` 自动将史库 WebP 梗图与 `1080×≤1920` 聊天记录长图切片转码为本地高清 JPG/PNG，同时兼容 QQ 群富媒体接口与 QQ 频道子频道本地 `file_image` 上传；
     - **未备案外链自动脱敏重试**：状态提示与外链视频条目在未加白官方 Bot 上自动脱敏域名圆点，避免触发 `不允许发送未备案链接` 报错。
3. **五态「读空气」智能破冰**：纯内存滑动窗口（绝不落盘存储群聊原文）自动判断群活跃度：
   - 免打扰时段（默认 `01:00-08:00`）静默禁发；
   - 热聊中（近 5 分钟人类发言 ≥ 6 条）**绝不打断**；
   - 死群（超 24 小时无人类发言）**绝不空投刷屏**；
   - 刚冷场窗口（15~45 分钟）自动破冰投递；若上一条史无人接话，冷却时间自动指数翻倍退避。
4. **多源联邦 & AI 锐评捧哏**：
   - 支持同时订阅官方 Hub、多个社区自建联邦 Hub、通用 RSS / Atom / RSSHub 图文源，以及可选的 OneBot 本地事件驱动源群（被动监听 `group_msg_emoji_like`）。
   - 可选复用 AstrBot 当前会话已配置的 LLM 生成一句话暖场吐槽（仅喂纯文本标题/摘要/标签，内置防注入沙箱与 5s 硬超时静默降级）。
5. **社区共建与下架墓碑同步**：
   - `/投稿`：引用群内好活一键投稿（本地自动抹除昵称/QQ号/OpenID 为 `群友A/B` + 重复早停 + 拦截原始视频）。
   - `/feed` 增量同步自动接收下架 `tombstones` 并秒级清理本地数据库与磁盘媒体缓存。

---

## 📊 平台能力对照表

| 平台适配器 | 手动 `/来坨史` `/搬史` | 聊天记录呈现方式 | 引用 `/投稿` | 五态「读空气」自动投放 | 众包反馈（`/烂史` / 引用 / 贴表情） |
| :--- | :---: | :--- | :---: | :---: | :--- |
| **OneBot v11 (`aiocqhttp`)** | ✅ | 原生嵌套合并转发（失败回退高清切片图） | ✅（含合并转发自动展开） | ✅ | ✅ 完整支持（含贴表情事件） |
| **QQ 官方机器人 (`qq_official` / `qq_official_webhook`)** | ✅（群内 `@Bot /来坨史` 被动零配额） | 高清切片图（WebP 自动转码本地 JPG） | ✅（引用图文消息） | ⚠️ 需官方主动推送权限与群内首次互动缓存 | 部分（官方接口不回传群贴表情事件） |
| **微信 (`weixin_oc`) / 企微 (`wecom`)** | ✅ | 高清切片图（WebP 自动转码本地 JPG） | ✅ | ✅ | 引用回复 / `/烂史` |
| **Telegram / Discord / 飞书 / KOOK / Satori** | ✅ | 高清 WebP 原图与聊天记录切片图 | ✅ | ✅ | 引用回复 / `/烂史` |

> [!TIP]
> **QQ 官方机器人使用小贴士**
> 1. **群管权限配置**：腾讯官方群聊接口不下发发送者的“群主/管理员”角色字段；如需在 QQ 官方机器人群聊中使用 `/史库 开关`、`/史库 屏蔽` 等修改类指令，请将您的用户 `member_openid` 填入 AstrBot 全局配置的管理员列表（`admins_id`）。QQ 频道子频道则可自动识别频道主与管理员身份。
> 2. **目标群填写方式**：在 `target_groups` 中推荐填写完整会话标识 `qq_official:GroupMessage:<group_openid>`（可在群内发消息后从 AstrBot 日志或会话页查看），也可直接填写 32 位十六进制 `group_openid`。

---

## 🛠️ 安装与老用户升级指南

### 新用户安装（要求 AstrBot `>= 4.28.2`）

1. 在 AstrBot WebUI **插件市场** 搜索 **「搬史自动化」**（`astrbot_sowing_discord`）一键安装，或通过仓库地址安装：`https://github.com/anka-afk/astrbot_sowing_discord`
2. 先在任意群或私聊发送 `/来坨史`（QQ 官方机器人发送 `@Bot /来坨史`）即可立即体验；如需开启「读空气」自动破冰，在插件配置 `target_groups` 中填入目标群会话 UMO 或群号后保存即可。

### 老用户（v1 → v2）无损升级

直接更新插件并重载/重启 AstrBot，插件会在加载期自动识别旧版 `banshi_*` 配置：

1. 自动将旧配置完整备份至插件数据目录 `data/plugin_data/astrbot_sowing_discord/config.v1.bak.json`；
2. 自动将 `banshi_target_list` 迁入 `target_groups`、`banshi_group_list` 迁入事件驱动的 `local_onebot_groups`，并默认启用官方公益 Hub。

---

## 🎮 指令速查表

| 指令 | 别名 | 权限 | 说明 |
| :--- | :--- | :---: | :--- |
| `/来坨史 [标签]` | `/搬史` | 全员 | 手动拉取一条本群未发过的好史（可指定标签，如 `/来坨史 沙雕`） |
| `/投稿 [#标签...] [标题]` | — | 全员 | 引用群内好笑的消息或附带图文一键脱敏投稿至 Hub 审核池 |
| `/烂史 [原因]` | — | 全员 | 引用 Bot 发出的搬史消息匿名点踩/举报（支持 `重复`/`火星`/`漏标NSFW`/`隐私` 等） |
| `/史库 状态` | — | 全员 | 查看本地史库缓存余量、本群分级/屏蔽配置与当前「读空气」状态机读数 |
| `/史库 <开关\|订阅\|屏蔽\|分级\|读空气>` | — | 群管 / Bot 管理员 | 按群热修改开关、屏蔽标签、NSFW 上限（`0/1/2`）、冷却时间与免打扰时段 |

---

## ⚙️ WebUI 核心配置项

- `official_hub_enabled` / `official_hub_url`：启用官方公益 Hub（默认 `true` / `https://banshi-api.ankaanka.org`）
- `extra_hubs`：额外订阅的社区自建联邦 Hub 列表（支持 URL 或 JSON 对象配置）
- `rss_sources`：通用 RSS / Atom / RSSHub 图文订阅源列表
- `local_onebot_groups` / `local_emoji_threshold`：可选 OneBot 本地事件驱动源群及净贴表情采集阈值（默认 `3`）
- `target_groups`：开启「读空气」自动破冰的目标群列表（支持完整 `unified_msg_origin`、OneBot 群号或 QQ 官方 Bot `group_openid`）
- `default_max_nsfw`：默认群内容分级上限（`0` 全年龄安全 / `1` 轻度敏感 [默认] / `2` 高能预警）
- `default_blocked_tags`：全局默认屏蔽标签列表
- `ambient_enabled` / `quiet_hours` / `cooldown_sec`：五态「读空气」总开关、免打扰时段（默认 `01:00-08:00`）与基础冷却秒数（默认 `5400`）
- `qq_native_forward`：OneBot 端优先原生合并转发聊天记录（默认 `true`；QQ 官方 Bot 与其他平台自动发送本地高清切片图）
- `llm_comment_prob` / `llm_timeout_sec`：复用 AstrBot 会话 LLM 生成简短锐评的概率与硬超时（默认 `0.3` / `5.0s`）
- `user_token`：可选可信投稿人 `X-User-Token`（仅 Bot 管理员触发 `/投稿` 时携带）

---

## 👥 贡献与反馈

- 📮 在网页端 [banshi.ankaanka.org/submit](https://banshi.ankaanka.org/submit) 或群内 `/投稿` 分享优质好活
- 🐛 提交 [GitHub Issue](https://github.com/anka-afk/astrbot_sowing_discord/issues) 反馈兼容性问题或功能建议
