# Antigravity ACP Provider for Hermes Agent (`agy-acp-spike`)

[![License: MIT](https://img.shields.io/badge/License-MIT-green?style=flat-square)](./LICENSE)
[![LINUX DO](https://img.shields.io/badge/Community-LINUX%20DO-1e88e5?style=flat-square)](https://linux.do)

> **不改宿主源码（No-Source-Patch）** 将 Google Antigravity CLI (`agy acp`) 接入原生上游 [Hermes Agent](https://github.com/NousResearch/hermes-agent) 的完整全轮次（Whole-Turn）模型插件。

通过 Python `MetaPathFinder` 与运行时 Hook 在内存中动态挂接（不修改 `hermes-agent` 任何源码文件与工作树），即可在 **Hermes Desktop / CLI / Gateway** 中获得原生级 Antigravity 体验：多账号沙箱隔离、实时额度与 5 分钟 KV 缓存热窗状态栏、递归子代理费用/缓存节省统计、ACP/Hermes 双子代理引擎、原生 `/compress` 与回滚同步、实时流式渲染与可选思维链翻译。

---

## 核心亮点一览

| 维度 | 核心能力 |
| :--- | :--- |
| **不改宿主源码接入** | 通过 `host_shim.py` (`MetaPathFinder` + post-import loader) 在运行时动态挂接约 20 个 Hermes 内部模块钩子，不修改 `hermes-agent` 源码工作树（因此 `hermes plugins validate` 会报 `no core override` 与私有导入规则提示，且上游内部接口调整仍可能影响挂接兼容性） |
| **多账号 macOS 沙箱隔离** | 每个托管账号独占 `0700` 目录与默认拒绝的 `sandbox-exec`（Seatbelt）沙箱，`HOME`/`CFFIXED_USER_HOME`/`TMPDIR` 完全隔离，阻断宿主 `~/.gemini` / `~/.hermes` / Keychain 跨账号串号；支持 `managed-only` 强制隔离模式 |
| **零凭据窃取的原生登录** | 通过 `Terminal.app` + `env -i` 直接 TTY 交互运行 `agy acp --login`，插件永不截获 OAuth URL/Code；支持登录完成后自动核验、邮箱去重、以及弹窗关闭后重新打开自动结算 |
| **无缝切号接力 + CAS 切换** | 支持两种切换方式：**「切换并接力本会话」**（原子 `sqlite3.backup` 无损迁移当前会话的 `conversations/<uuid>.db` 与 `brain/<uuid>` 到新账号沙箱，保留原轨迹与 thought signatures，5 分钟热窗内可跨号续吃隐式 KV 缓存，并按步数分段记账杜绝重复计费）或**「仅切默认」**（只影响新会话）；全局默认切换采用 SQLite 修订号 CAS 乐观锁 |
| **实时额度、用量、成本与缓存热窗** | 桌面端底栏常驻 `AGY` 胶囊：显示当前会话账号短名、会员等级标签（`Ultra`/`Pro`/`Free`）、**5 分钟隐式 KV 缓存热窗圆点与倒计时**（绿/黄/灰）、5h/周余量；悬停深色卡片对齐展示单步/累计缓存命中率、账号本周期/今日/累计消耗（USD & CNY）及缓存节省金额 |
| **递归子代理用量核算与删除留档** | 单遍解析主会话及嵌套 ACP 子代理 `transcript.jsonl`（BFS 深度 ≤4、最多 64 棵子树），汇总 `PLANNER_RESPONSE` token/费用/缓存节省，并同步接入官方定价表与实时汇率；删除或回滚会话前先写入持久化账本（`agy-usage-ledger.json`），历史统计不丢失 |
| **Prompt Prefix 冻结与 KV 缓存保护** | 首轮送达系统指令与核心记忆后冻结第 1 页 `systemPrompt.append`（直至 `/compress` 刷新），动态上下文（Hindsight 记忆召回、规则、工具补充）后置到当轮消息末尾，避免中途变更击穿 150k+ 长上下文缓存 |
| **ACP / Hermes 双子代理模式** | 面板一键切换子代理后端：`ACP` 模式复用 Antigravity 原生子代理并实时镜像进度到 Hermes 侧栏与 `state.db`；`Hermes` 模式通过每轮独立 Loopback MCP 桥接（`delegation_bridge.py`）调用 Hermes 原生委派与隔离工作树 |
| **全链路流式体验与原生同步** | 实时前瞻清洗 `[label](file://...)` 链接与代码块栅栏、保留中间态解说气泡、原生 `/compress` 映射 AGY `/compact`、会话回滚/删除联动清理本地 AGY 会话 DB 与连接池、可选流式思维链翻译（默认关闭，按需开启） |

---

## 系统架构

```mermaid
flowchart LR
    UI["Hermes Desktop / CLI\n(desktop/plugin.js + Native Statusbar)"]
    API["Dashboard REST API\n(/api/plugins/agy-acp-spike/*)"]
    SHIM["host_shim.py\n(Zero-Host-Patch MetaPathFinder)"]
    ADP["adapter.py\n(Whole-Turn Orchestrator)"]
    CTX["host_context.py\n(Prefix Freeze + Delta Watermark)"]
    TOOLS["host_tools.py + delegation_bridge.py\n(Turn-Scoped Loopback HTTP MCP)"]
    ACP["acp_client.py\n(JSON-RPC 2.0 Stdio + Pool + Prewarm)"]
    SBX["account_runtime.py\n(macOS sandbox-exec Per-Account HOME)"]
    AGY["Antigravity CLI (agy acp)"]
    ACC["account_usage.py + quota_usage.py\n(Recursive Transcript Ledger & Cache Heat)"]

    UI <--> API
    UI <--> SHIM
    SHIM --> ADP
    ADP --> CTX
    ADP --> TOOLS
    ADP --> ACP
    ACP --> SBX --> AGY
    TOOLS -. "127.0.0.1:0 + Bearer" .-> AGY
    API --> ACC
    ACC -. "transcript.jsonl / /usage" .-> AGY
```

---

## 核心功能详解

### 1. 桌面端状态栏与多账号管理面板 (`desktop/plugin.js` & `dashboard/plugin_api.py`)
- **底栏状态胶囊**：
  - 自动按当前聚焦会话归属显示对应账号（而非盲目显示全局默认），包含账号短名、`Ultra`/`Pro`/`Free` 会员标识胶囊、5 分钟隐式缓存热窗圆点与剩余倒计时（`>90s` 绿色热窗、`≤90s` 琥珀色临期、冷却后灰色）及 Gemini / Claude·GPT 5h 与周额度百分比。
  - **深色主题悬浮卡片**：与 Hermes Desktop 弹窗统一采用 `var(--ui-bg-elevated)` 卡片与对齐小三角，分区展示账号归属与隔离模式、各模型池重置倒计时、本会话缓存热窗（上步命中率 / 累计命中率）、账号本周期消耗、今日消耗、累计消耗与累计缓存节省金额。
- **多账号管理弹窗（固定 `356px` 宽、列表可滚动）**：
  - 顶部支持按模型池（`Gemini` / `Claude/GPT`）和统计周期（`本周期` / `今日` / `7天` / `累计`）切换视图；`本周期` 按各账号/模型池真实周重置周期（`reset_at - 7d` 至 `reset_at`，1 分钟精度切片；无重置时间时回退近 7 天）统计；
  - 每张账号卡展示 5h/周彩色进度条（`≤15%` 红、`≤40%` 黄、其余绿）、次要池摘要、可点击切换的本地会员标识（存储在 `~/.hermes/cache/agy-prefs.json`，不向 Google 发送任何额外接口请求）、Hermes 用量/折合人民币与缓存节省、以及紧凑模型标签（如 `Neon / Hydrogen +2`）；
  - 当当前账号余量 `<20%` 时自动高亮推荐**余量最高**的备用账号；
  - 底部提供 `ACP` / `Hermes` 子代理引擎实时切换开关与定价基准日期展示。

### 2. 多账号沙箱隔离与零凭据登录 (`account_runtime.py`, `account_store.py`, `login.py`)
- **目录与进程级强隔离（macOS）**：
  - 每个托管账号分配独立 `homes/<32位hex>/`（权限 `0700`），通过 `/usr/bin/sandbox-exec` 默认拒绝策略启动 `agy`：仅允许读写自身受管目录、当前工作区与必要系统运行时，禁止读取宿主 `~/.gemini`、`~/.hermes`、`~/.ssh`、`~/.aws` 及访问系统 Keychain/LaunchServices Mach 服务，彻底杜绝多账号 OAuth 凭据串联。
  - 支持开启 `managed-only` 模式，禁止回退到系统本机登录态。
- **终端原生登录与自动结算**：
  - 点击 `+ 添加` 后由 `login.py` 唤起 `Terminal.app` 在最小化环境（`env -i`）下运行 `agy acp --login`，全程由用户与官方 CLI 直接交互；
  - 登录后自动核验身份邮箱并做重复账号去重，即使中途关闭弹窗或刷新界面，`GET /accounts` 也会自动调用 `settle_completed()` 补录已完成的登录结果。

### 3. ACP 全轮次运行时、连接池与上下文缓存保护 (`acp_client.py`, `adapter.py`, `host_context.py`)
- **连接池与预热**：LRU + 空闲 TTL（`300s`，4 槽）进程池，配合网关启动预热（`_PrewarmSlot`），省去每轮冷启动 CLI 开销；支持会话中断、进程组级清理与轮次内插话（`hermes.agent/turnBoundSteering`）。
- **审批等待时间补偿 (`approval_timer.py`)**：人类审批工具调用（`session/request_permission`）的等待耗时（最高 `900s`）从轮次超时预算（空闲 `120s` / 硬上限 `600s`）中自动扣除，思考审批多久都不会误触发超时。
- **Prompt Prefix 冻结与增量回放 (`host_context.py`, `session_instructions.py`)**：
  - 优先协商 `_meta.antigravity.systemPrompt.append` 注入全局规则（`GEMINI.md`）、核心记忆（`MEMORY.md`/`USER.md`）与技能索引；宿主 `SOUL.md` 默认**不注入**（opt-in，需显式配置 `include_soul: true` 或 `HERMES_AGY_INCLUDE_SOUL=true` 才追加）；
  - 首轮送达后冻结第 1 页前缀（`stable_delivered=True`），后续轮次不再反复修改系统提示词破坏 KV 缓存，直到 `/compress` 主动刷新；历史消息按 `agy_acp_context` 水位线仅增量回放新增部分。
- **流式体验优化 (`adapter.py`, `activity.py`, `media.py`)**：
  - 实时流式前瞻 `_split_stream_safe()` 将 `[label](file://...#Lx-Ly)` 规范为行内代码并保留上层父目录名，避免流式输出中途闪烁成整行附件卡片；
  - 将 ACP 工具调用、计划、终端退出码映射为原生 Hermes 活动卡片，自动脱敏凭据；支持 `image` / `audio` / `embeddedContext` / `resource_link` 附件协商（上限 `40 MiB`）。

### 4. 原生 `/compress`、回滚同步、用量与缓存热窗 (`native_compact.py`, `native_usage.py`, `account_usage.py`)
- **原生压缩与状态栏恢复**：`/compress` 直接转发至 AGY `/compact` 并通过事件或 `transcript.jsonl` 检查点确认完成；冷恢复旧会话时自动从持久化记录回填上下文占比、缓存命中率与生成速度（`t/s`），并镜像到 `session.resume` 顶层 `usage` 修复桌面分屏/标签页 tile 恢复显示 `—` 的问题。
- **删除/回滚账本留档**：挂接 SQLite 删除与回滚事务，在清理本地 `conversations/<uuid>.db` 和 `brain/<uuid>/`（含所有嵌套 ACP 子代理目录）前，先把完整主+子树用量快照进 `agy-usage-ledger.json`，确保统计只增不减、无残留孤儿文件。
- **5 分钟 KV 缓存热窗**：`session_cache_heat()` 直接读取当前会话 `transcript.jsonl` 最后一个有效 `PLANNER_RESPONSE`（自动跳过末尾 0-token/失败步骤），计算距 5 分钟窗口剩余秒数、上步缓存命中率与会话累计缓存命中率。

### 5. Host 工具桥接与双子代理引擎 (`host_tools.py`, `subagent_watch.py`, `delegation_bridge.py`)
- **两层按轮次隔离的 Loopback MCP 桥**：在 `127.0.0.1:0` 上启动受随机 Bearer Token + 严格 `Host`/`Origin` 校验保护的临时 Streamable HTTP MCP 服务，热层按 `host_tools` / `host_tools_allow` / `host_tools_mcp` 暴露常用宿主工具，冷层通过 `host_tool_search` / `host_tool_describe` / `host_tool_call` 与 `host_await_result` 零 Schema 膨胀按需调用 Hermes 独占工具并唤醒 parked MCP。
- **双模式子代理**：
  - `ACP` 模式：`subagent_watch.py` 追踪 AGY 原生子代理转录，同步写入 Hermes `state.db` 与活动树；
  - `Hermes` 模式：通过 `delegation_bridge.py` 以 85s 单次轮询切片 + 异步句柄委派至 Hermes 子代理。

### 6. 可选流式思维链翻译 (`thought_translator.py`)
- 默认**关闭**（保护隐私，不向外部翻译接口发送任何内容）。
- 按需开启后，支持并发保序流式翻译思维链（自动保护 Markdown、代码块与文件路径不被破坏），支持无密钥 `edge` / `google-gtx` 通道，也支持通过环境变量 `HERMES_AGY_GOOGLE_HTML_API_KEY` 启用 Google HTML 批量通道。
- 若本机同时启用了全局 `thought-translate` 插件，本插件内置翻译器会自动让位（由全局插件统一负责实时流式与落库翻译，避免重复翻译）。

---

## 环境要求

- **Hermes Agent**（适配 `Hermes v0.23.x` 上游版本，不修改宿主源码文件；依赖 `host_shim.py` 运行时内部模块挂接）
- **Antigravity CLI (`agy`)**：已安装且可执行（默认查找 `~/.gemini/bin/agy`）
- **操作系统**：
  - **macOS (推荐，全功能支持)**：多账号 `sandbox-exec` 沙箱隔离与 `Terminal.app` 原生登录依赖 macOS 原生能力。
  - **Linux**：基础系统账号（`system`）的 ACP 对话、Host 工具桥接与用量统计可用；多账号沙箱隔离与 `Terminal.app` 弹窗登录为 macOS 专属。
  - **Windows**：当前不支持（`acp_client.py` 依赖 POSIX 进程组与 `select` 管道）。

---

## 安装与升级

### 方式一：使用 Hermes 原生 CLI 一键安装（推荐）

本插件符合 Hermes **Unified Agent+Desktop Package** 结构，通过官方 CLI 安装会自动完成仓库克隆、安全扫描以及 `desktop/plugin.js` 到桌面端目录的同步，无需手动复制文件：

```bash
# 推荐：追踪 main 分支（桌面端「插件」页会自动检测新提交并提示一键升级）
hermes plugins install itg88880/hermes-agy-acp-plugin

# 可选：锁定到指定稳定提交（Hermes v0.23.5 起 --ref 必须传入 40 位完整 commit SHA，传标签如 v0.5.0 会校验报错退出 1）
hermes plugins install itg88880/hermes-agy-acp-plugin --ref <40位完整commit_SHA>

# 查看指定版本（如 0.5.0）或 main 分支对应的 40 位 commit SHA：
git ls-remote https://github.com/itg88880/hermes-agy-acp-plugin.git refs/tags/v0.5.0^{} refs/heads/main
```

### 升级与检查更新

```bash
# 只读检查是否有新版本
hermes plugins check-updates

# 一键升级本插件（若此前是手动 git clone 安装，先执行一次 hermes plugins adopt agy-acp-spike 纳管）
hermes plugins update agy-acp-spike
```

> 也可在 Hermes Desktop 的「插件」页面直接查看更新红点并一键更新。因为本插件包含运行时模块挂接与前端脚本，**每次安装或升级完成后请重启后端服务并重开 `Hermes.app`**，避免新旧版本混跑。

### 启用配置与重启生效

在 `~/.hermes/config.yaml` 中确认启用（裸安装后可在交互提示中选择启用，或显式写入 `plugins.enabled` 列表；`plugins.entries.agy-acp-spike` 用于放置插件专属选项）：

```yaml
plugins:
  enabled:
    - agy-acp-spike
  entries:
    agy-acp-spike:
      enabled: true
      # 可选：是否将宿主 ~/.hermes/SOUL.md 追加到 systemPrompt.append（默认 false，按需开启）
      include_soul: false
      # 可选：开启流式思维链翻译（默认 false，不外发任何思维内容）
      thought_translate: false
      thought_translate_engine: google      # google / edge / google/edge（跨供应商需显式配置）
      thought_translate_target: zh-CN       # zh-CN / zh-TW / en / ja / ko ...
      thought_translate_bilingual: false
      thought_translate_fallback: false
```

重启 Hermes 服务与桌面端：

```bash
# macOS (launchd)
launchctl kickstart -k gui/$(id -u)/ai.hermes.gateway
```
> 若本地同时以独立服务运行了 Hermes Dashboard，也请一并重启。

随后退出并重新打开 `Hermes.app`，在模型选择器中即可看到 **Antigravity** 分组，并在底栏右侧看到 `AGY` 额度与缓存热窗胶囊。

<details>
<summary>方式二：手动克隆安装（开发/离线场景备选）</summary>

```bash
# 1. 克隆到 Hermes 插件目录（目录名保持 agy-acp-spike）
git clone https://github.com/itg88880/hermes-agy-acp-plugin.git ~/.hermes/plugins/agy-acp-spike

# 2. 可选：纳管到 Hermes 原生更新管理
hermes plugins adopt agy-acp-spike
```

> 无需手动复制 `desktop/plugin.js`：安装或更新后重启 Hermes Gateway / Web Dashboard 并重开 `Hermes.app`，桌面端与 Web 端会自动同步最新的前端插件脚本。

</details>

---

## 环境变量说明

| 环境变量 | 说明 | 默认值 |
| :--- | :--- | :--- |
| `HERMES_AGY_SANDBOX` | 三档沙箱模式：`true`/`strict`（严格工作区沙箱，系统号传 `--sandbox`）、`identity`（托管账号纯内核 Keychain/跨 profile 账号/信号 Seatbelt 隔离，不含任何 `no-sandbox` 豁免；系统号无托管 Seatbelt 自动按 `strict` 处理）、`false`/`off`（**v0.5.0 起托管号无 `sandbox-exec`**，原 `false` 仅保留内核身份隔离请改写为 `identity`；通过 `AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true` + 凭据树无软链/硬链校验 + 启动器私有 `.verified-bins` 下 Google 签名 `0500` 验证副本绑定隔离账号，任一门禁不满足自动 fail-closed 回退 `identity`）。`strict` 模式下跳过后台预热 | `true` (`strict`) |
| `HERMES_AGY_INCLUDE_DEFAULT_CUSTOMIZATIONS` | 系统账号下是否继承 `~/.gemini/config/plugins/` 桌面端扩展（默认 `false` 隔离，避免重复加载插件与放大后台复审；托管沙箱账号始终强制隔离） | `false` |
| `HERMES_AGY_INCLUDE_SOUL` | 是否将宿主 `~/.hermes/SOUL.md` 追加到 `agy` 的 `systemPrompt.append`（默认 `false` 不注入，保持 `agy` 原生系统身份；也可在 `plugins.entries.agy-acp-spike.include_soul` 配置，环境变量优先） | `false` |
| `HERMES_AGY_PREWARM` | 控制网关启动后是否后台预热空闲 `agy acp` 进程（仅在 `sandbox` 为 `identity`/`off`/`false` 时生效） | 网关中非 `strict` 时开启 |
| `HERMES_AGY_SESSION_POOL` | 启用/禁用按会话复用的 ACP 进程池（`true`/`false`） | 随 `pool_idle_ttl_seconds > 0` 自动启用 |
| `HERMES_AGY_POOL_IDLE_TTL` | 进程池空闲进程回收 TTL（秒），设为 `0` 关闭进程池 | `300` |
| `HERMES_AGY_IDLE_TIMEOUT` | 单轮 ACP 无活跃工具时的流式空闲超时（秒，下限 `5`；传 `0`/`none` 关闭） | 无上限 |
| `HERMES_AGY_TOOL_IDLE_TIMEOUT` | `agy` 自身长耗时/后台工具执行期间的空闲超时（秒，仅在启用空闲超时时生效） | 无上限 |
| `HERMES_AGY_MAX_TURN_TIMEOUT` | 单轮 ACP 最长运行硬上限（秒；传 `0`/`none` 关闭） | 无上限 |
| `HERMES_AGY_CLOUD_CODE_URL` | 自定义 Cloud Code 端点（未设置时依次回退 `CLOUD_CODE_URL` 与 macOS `launchctl getenv CLOUD_CODE_URL`） | 空 |
| `HERMES_AGY_THOUGHT_TRANSLATE` | 覆盖配置开关思维链翻译（`true`/`false`） | `false` |
| `HERMES_AGY_THOUGHT_TRANSLATE_ENGINE` | 翻译引擎（默认单引擎 `google`，可选 `edge`、`google-gtx`、`google-html` 或显式组合 `google/edge`） | `google` |
| `HERMES_AGY_THOUGHT_TRANSLATE_TARGET` | 翻译目标语言 | `zh-CN` |
| `HERMES_AGY_THOUGHT_TRANSLATE_BILINGUAL` | 是否双语对照输出 | `false` |
| `HERMES_AGY_THOUGHT_TRANSLATE_FALLBACK` | 是否显式允许单引擎失败后跨供应商重试 | `false` |
| `HERMES_AGY_GOOGLE_HTML_API_KEY` | 可选，配置后启用 `google-html` 批量通道；未配置自动使用无密钥 `google-gtx`（或显式配置的 `edge`） | 空 |

---

## 目录结构

```text
hermes-agy-acp-plugin/
├── plugin.yaml                     # Hermes 插件元数据 (kind: model-provider)
├── __init__.py                     # 插件入口与 provider 注册
├── core/                           # 核心运行时、ACP 协议、零补丁挂载与上下文
│   ├── host_shim.py                # 零宿主补丁 MetaPathFinder 运行时挂接层
│   ├── acp_client.py               # ACP stdio JSON-RPC 2.0 客户端、进程池与预热
│   ├── adapter.py                  # 全轮次适配器、流式链接清洗与消息投影
│   ├── host_context.py             # 第 1 页前缀冻结、核心记忆/规则与增量水位线
│   ├── session_instructions.py     # systemPrompt.append 能力协商与降级
│   ├── host_tools.py               # 按轮次隔离的宿主工具 MCP 桥接与策略门禁
│   ├── host_tools_transport.py     # Loopback Streamable HTTP MCP 传输层
│   ├── approval_timer.py           # 审批等待耗时补偿计时器
│   ├── native_compact.py           # 原生 /compress ↔ AGY /compact 桥接
│   └── native_usage.py             # 上下文占用、/context 细分与速度持久化
├── accounts/                       # 多账号沙箱隔离、登录、切号接力、额度与账本核算
│   ├── account_runtime.py          # macOS sandbox-exec 账号级隔离沙箱
│   ├── account_store.py            # SQLite 多账号名册、CAS 切换与会话绑定
│   ├── session_handoff.py          # 跨沙箱无损切号接力（轨迹迁移 + 分段记账 + 保留缓存）
│   ├── account_usage.py            # 递归 ACP 子代理用量汇总、定价账本与缓存热窗
│   ├── login.py                    # Terminal.app 零凭据捕获原生登录与自动结算
│   ├── quota_usage.py              # agy -p /usage 零轮次额度探针
│   ├── quota_windows.py            # 5h / 周额度窗口解析与排序
│   └── catalog.py                  # 按账号隔离的模型目录与思考档位折叠
├── subagents/                      # ACP / Hermes 双子代理引擎
│   ├── subagent_watch.py           # ACP 子代理监听、双模式偏好与会员标签存储
│   ├── delegation_bridge.py        # Hermes 委派 MCP 桥接（85s 轮询切片 + 异步句柄）
│   └── delegation_transport.py     # 委派桥接 HTTP 传输层
├── features/                       # 活动卡片、多模态附件与可选思维链翻译
│   ├── activity.py                 # ACP 工具/计划事件 → Hermes 原生活动卡片
│   ├── media.py                    # 多模态附件安全校验与 40 MiB 预算封装
│   └── thought_translator.py       # 可选保序流式思维链翻译器（默认关闭）
├── dashboard/                      # Hermes Dashboard FastAPI 路由
│   ├── manifest.json               # Dashboard 路由清单
│   ├── plugin_api.py               # 额度/账号/用量/设置/缓存热窗 REST API
│   └── login_routes.py             # 原生登录启动/轮询/取消 REST 路由
├── desktop/
│   └── plugin.js                   # Hermes Desktop 底栏胶囊、深色气泡与多账号弹窗
└── docs/
    └── MEDIA-ACTIVITY.md           # 媒体附件与活动流协议细节说明
```

---

## 配额与后台复审最佳实践

Antigravity CLI（`agy`）内置了面向工具调用的安全预筛与重审机制（在非白名单终端命令或第三方包装工具上触发，重审时会随当前会话体量放大消耗）。本插件在不修改官方二进制的前提下，默认内置了三层合规减损设计：

1. **默认隔离桌面端扩展（`--include-default-customizations=false`）**：Hermes 已原生统一托管记忆、技能与规则，ACP Worker 默认不再继承 `~/.gemini/config/plugins/` 下的桌面插件（如命令包装器或第三方 MCP），既加快冷启动、缩减前缀体积，也避免触发第三方工具误报；如需显式继承，可设置 `HERMES_AGY_INCLUDE_DEFAULT_CUSTOMIZATIONS=true`（或在 `plugins.entries.agy-acp-spike` 中配置 `include_default_customizations: true`）。
2. **善用 Hermes 原生子代理分流运维任务**：在 AGY 多账号面板底部将子代理引擎切换为 **`Hermes`** 模式后，插件会在当轮尾注引导模型把 SSH、远程部署、接口探活与大日志扫盘等高敏 shell 子任务委派给 Hermes 配置的子代理后端执行，避免长主会话（150k+）反复触发整段上下文复审。
3. **关注底栏 `AGY` 悬浮卡的「后台复审」过热提示**：平时完全静默、零常驻开销；当长会话（≥120k tokens）真实上游重审达到 3 次及以上时，悬浮卡会自动提示累计触发次数与字数，建议及时执行 `/compress` 或新开会话止损。

---

## 安全与隐私设计

- **永不越权调用 Google 内部私密接口**：会员等级标识（`Ultra`/`Pro`/`Free`）纯本地标注与持久化，额度查询仅调用官方 `agy -p /usage`，不使用提取出的 OAuth Token 请求非公开内部端点。
- **Dashboard 路由鉴权**：所有 `/api/plugins/agy-acp-spike/*` 接口均强制校验 Hermes 原生本地 Principal 与 Profile 归属范围，拒绝跨 Profile 访问与非 Google HTTPS 登录链接。
- **默认零外发翻译**：`thought_translate` 默认为 `false`，仅在用户显式启用时调用翻译服务。
- **安全边界与非目标（Scope / Non-Goals）**：本插件面向单用户本地桌面与 CLI 场景；`sandbox-exec` 沙箱用于隔离多账号 OAuth 凭据并收窄子进程误操作爆炸半径，不提供操作系统级的多租户强隔离，也不保证在内核层防御同 UID 并发进程间的 TOCTOU 竞态。

---

## 社区与致谢

- 本项目在 [LINUX DO](https://linux.do) 开源分享，欢迎前往社区交流讨论，或直接在本仓库提交 Issue 与 PR 共建。

---

## 许可协议

[MIT License](./LICENSE)
