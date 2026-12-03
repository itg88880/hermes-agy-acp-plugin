# dsh-llm-antigravity-acp → agy-acp-spike 移植审查与方案

- 对方：lili-luo/dsh-plugin-bundle `dsh-llm-antigravity-acp` v0.4.0（commit 89e00f5，2026-12-03），TS 约 1.4 万行
- 我们：`agy-acp-spike` v0.4.6（HEAD f5cfe09），Python 约 3 万行
- 审查日期：2026-12-04；本机 agy 1.5.23
- 方法：4 个上下文隔离的子审查逐文件读源码（附录 A–D 为原始报告，带文件:行号），本节为合并结论
- 标注：**实测** = 读到代码 / 跑过只读命令 / 看过磁盘；**推断** = 依据代码或对方注释推理，未在本机协议级验证

## 一句话结论

对方值得抄的是 **agy 协议层的防护**（工具结果字节上限、180s 长调用保活、⚠ 通知分类、max_tokens 续写、resume 失败兜底）和 **数据精度**（conversations db 的 `gen_metadata` 用量、额度跟模型走）。
多账号方面最大差距是**没有自动换号**，但做法应复用我们自己的 `session_handoff`，不照抄对方的历史回放。
对方的 bridge 模式、autoPatch 改二进制、promptCloak 零宽混淆、`[reanswer:]` 缓存打散一律不移植（条款 §6(b) 直接禁止或属于规避检测）。

## 架构差异（决定什么能搬）

| | 对方 | 我们 |
|---|---|---|
| 执行模型 | 逐步 provider：agy 调工具时挂起 MCP，DSH 执行后回填（bridge）；或 native 保留 agy 内置工具 | 整轮：agy 原生执行，Hermes 只经 loopback MCP 暴露窄 host 工具 + 委派桥（≈对方 native） |
| 权威历史 | DSH 历史，必要时 `<dsh_history>` 回放 | agy 会话本身（resume 原生 trajectory），watermark 补 gap |
| 多账号 | 独立 `$HOME` + 空密码钥匙串，调度池自动换号 | sandbox-exec 隔离 + 0600 token 文件，手动切号 + 轨迹库迁移 |

所以对方 bridge 专属机制（park 归并、in-history 工具增量、`dsh_call_tool`）对我们基本 N/A。

## 移植清单（按优先级）

### P0：确定缺陷，改动小（建议本周做）

| # | 项 | 现状问题 | 改法 | 量 | 依据 |
|---|---|---|---|---|---|
| 1 | 工具结果按**字节**收敛到 9,600B | `_MAX_RESULT_CHARS=12000` 按字符、只截头；中文≈36KB，超 agy 10,240B 后被中段切除，`[trimmed]` 标记和 `session_digest` 游标可能被切掉 | 移植 `boundBridgeToolText`：UTF-8 字节、头尾 70/30、码点安全、省略标记给缩小查询提示；`session_digest` 二分改按字节 | ~100 行 + 3 测试 | 附录 A §4；上游切除行为为推断 |
| 2 | agy 通知文本分类 | `⚠ RESOURCE_EXHAUSTED`、high traffic、network issue、`API error (attempt n)`、output-limit 通知会当正文显示并推进 watermark | 移植 `classifyAgentNotice` hold/drop/error 状态机，无 `⚠` 的句子等 final 再判；纯通知回复按失败处理 | ~120 行，测试样例直接搬对方 | 附录 A §5f |
| 3 | 180s MCP 上限防线（立即部分） | `delegate_run` 默认等 180s 压线，`wait_seconds` 最大 300s | `_DEFAULT_RUN_WAIT≈85s`，`_MAX_WAIT≤165s` | 2 行 | 附录 A §3；180s 上限为推断 |
| 4 | 暂停的 5h 窗口显示 100% | quota_windows 丢掉 `disabled`，`reset=1970` 被转 None 但仍显示 100% | 保留 `disabled`；无 reset 的 5h 窗显示「暂停」 | ~15 行 | 附录 B #12 |
| 5 | 过时 docstring | `host_tools.py:57,75-83`、`approval_timer.py:5` 仍写 90s 上限，实际已无上限 | 改注释 | 几行 | 附录 A §4 附 |

### P1：高价值，中等改动

| # | 项 | 改法 | 量 | 依据 |
|---|---|---|---|---|
| 6 | 用量主源改为 conversations db `gen_metadata` | 新 `core/conv_db.py`（`sqlite3` URI `mode=ro`+短重试，protobuf varint walker，字段 f2/f3/f4/f5/f9/f10、f1.11 TTFT、f1.12 stream）；transcript 降为兜底；一次补齐 thought、cache_write、时长、全 0 行过滤 | ~300 行 | 附录 B #1–5；本机 40 个会话实测数值与 transcript 一致 |
| 7 | tok/s 双口径 | 显示 `wall_tps = out/Σ(ttft+stream)`；`stream_tps` 仅诊断。**不照搬对方 `out/Σstream`**（实测会虚高到几百上千） | ~45 行 | 附录 B #4 |
| 8 | 额度药丸跟当前模型走 + 「未开通」+ 丢弃迟到应答 | `accounts/quota_focus.py`（model→族→组，Argon 独立桶）；`/quota` 带 `model`；前端 query key 加 model；修 Argon 组撞名 | 后端 ~150 + 前端 ~60 | 附录 B #8/10/11 |
| 9 | max_tokens 同会话自动续写 | `stop=='max_tokens'` 时同 sid 发 Continue，默认 3 次（设置项）；watermark 只记一次交付；过滤 agy 自带 cut-off 通知 | ~80 行 | 附录 A §5a |
| 10 | host 通道长调用 relay | `Scope.call` 放线程，85s 返回 still-running + 新工具 `host_await_result`（dedup，防模型重发原调用）；审批等待同样受约束 | ~150 行 | 附录 A §3 |
| 11 | resume 失败兜底 | `_open` 的 resume 捕获 -32002 / not-found → `session/new` + watermark 有界回放（预算改按字节 ~160KB） | ~80 行 | 附录 A §1b |
| 12 | 协议级 fake agy 测试夹具 | `tests/fake_agy.py`：initialize/new/resume/prompt/cancel、session/update 流、request_permission、错误注入（配额/429/验证），argv/生命周期写 JSONL | ~500 行 + 10–15 用例 | 附录 D；后续每项都靠它回归 |
| 13 | native 工具效率指引 | append 加 3–4 行：优先 `read_file` 分段、只读命令拆单条并行、短命令 `WaitMsBeforeAsync: 10000`、提示 HOME 已隔离 | ~15 行（先探针确认参数名） | 附录 D |

### P2：多账号自动化（先过前置验证）

| # | 项 | 改法 | 量 | 依据 |
|---|---|---|---|---|
| 14 | 错误分类器 | 优先 ACP error code/data，正则兜底：QUOTA / RATE_LIMIT / AUTH(needs_verification) / TIMEOUT / TRANSPORT / SERVER；真实报错样本库 | ~80 行 | 附录 C、A §5f |
| 15 | VALIDATION_REQUIRED 处理 | 识别 → 账号标 `verification_at` → 调度跳过 → 面板徽标 +「重新检查」（零轮 `/usage`） | ~160 行 | 附录 C |
| 16 | 按模型族冷却池（落盘到 state.db） | 有 reset 用 reset，否则 10min；瞬时限流 retry-after 或 60s；Argon 独立桶 | ~120 行 | 附录 C |
| 17 | 自动换号闭环 | 首个 session/update / tool_call 之前失败才换；换号调用现有 `session_handoff`（保 KV 前缀），失败退回新会话+回放；池耗尽逐号原因 + 最短 retry-after | ~300–450 行 | 附录 C |
| 18 | 账号级代理 `proxy_url` | 按账号覆盖 env，强制 `NO_PROXY=127.0.0.1,localhost,::1`；进程池签名按账号算；顺手修大小写代理变量白名单不一致 | ~60 行 | 附录 C |
| 19 | priority/weight/enabled + `PRAGMA user_version` 迁移 | 照搬对方 `choose` 打分 | ~90 行 | 附录 C |
| 20 | useAiCredits / settings 白名单同步到托管 home | 只读宿主值按键合并，防托管号偷偷花 AI Credits | ~50 行 | 附录 D |

### P3：可选

- native 编辑路径边界 + 软链校验（`normalizeFsPath`，~70 行）；被拒后零输出续写（~40 行）
- 观测型降级指纹：只把 `context_truncated`（128K 截断）提示给用户 + 手动重答入口；阈值用本地数据重标；族正则收紧为 `^gemini-4-`（避免误判 orchestrator-neon/argon）（~450 行）
- 启动记录 agy 二进制 sha256 + 版本 + argv（~40 行，兼做“二进制被改过”自检）
- coldSwitch 80ms settle（5 行）；host 工具描述压到 1,350B 以下
- 面板内登录（PTY，URL 白名单 `https://accounts.google.com/`，code 直写 stdin），作为 Terminal.app 之外的第二模式

## 明确不移植

| 项 | 理由 |
|---|---|
| bridge 模式（`tools: []` + `excludeDefaultComponents` + 冒充 `<identity>`） | 条款 §6(b) “raw model proxy for an external agent loop” |
| autoPatch / agy-patch.py 上下文解锁 | §6(b) “modifying or bypassing the Antigravity runtime”；对方 README 自称“不修改二进制”与默认开启矛盾 |
| promptCloak 零宽字符 + 特征句改写 | 规避上游识别，且损害模型理解、多耗 token |
| 自动重答 legacy 档、`[reanswer:]` 缓存打散 | 放大配额（每请求最多 4 次 × 2.2MB 回放），像对抗路由 |
| 伪造 onboarding 完成 | 我们实测无阻塞，无收益 |
| Cloud Code 直连额度 | 需读并重放 OAuth + 伪装官方 UA |
| 空密码钥匙串隔离 | 保护强度≈0600 文件，且 `create-keychain` 可能污染用户搜索列表（推断）；我们的 sandbox-exec 隔离更强 |
| 对方历史回放式换号重建、取消后整会话重建 | 我们的轨迹迁移与回执语义更优 |
| 显示别名、每模型窗口、思考档位、会话持久化 | 已等价或我们更好 |

## 我们反过来要自查的风险

1. **clientInfo = `zed`**（`core/acp_client.py:1188`）：冒充别家客户端，和零宽混淆同一风险类。对方实测 agy 1.5.5 对任意名称都下发全部模型（推断适用于 1.5.23）。**先在 1.5.23 用真实名（如 `hermes-agy-acp`）复测 `session/new` 模型列表**，不丢模型就改。
2. **出站品牌清洗** `_strip_brand_keywords`（`core/host_context.py:78-124`）：若目的是隐藏 Hermes 身份，属同类风险，建议复审。
3. **自动换号 vs 条款 §6(c) 账号共享/池化**：自用多号轮换是否越界需单独判断，P2 动手前先定性。
4. **SOUL 人设 + 记忆注入 + 历史回放**：antigravity-cli#1542 指出外层框架包裹人设/历史在个人 OAuth 下越界；人设尽量缩成“规则”，回放只在会话真丢时触发。

## 动手前的前置验证（全部未实测）

| 验证 | 方法 | 决定什么 |
|---|---|---|
| agy 单次 MCP 调用 180s 上限 | host 工具 sleep 200s 跑一次 | P0#3、P1#10 的必要性 |
| 工具结果 10,240B 中段切除 | host 工具返回 20KB 文本 | P0#1 的紧迫度 |
| `⚠ RESOURCE_EXHAUSTED` 作为正文流出 | 撞一次 429 / 看 1.5.2x 日志 | P0#2 |
| **跨账号 handoff 后 `session/resume` 是否返回 -32002** | 手动切号接力一次 | `session_handoff` 是否还能用；P2#17 方案是否成立 |
| clientInfo 改真实名后模型列表 | `session/new` 对比 | 风险自查 1 |
| 托管 HOME 下 conversations db 路径 | `ls <managed_home>/.gemini/antigravity-cli/conversations` | P1#6 |

## 建议落地顺序

1. 前置验证（半天）→ 2. P0 全部 + fake agy 夹具（P1#12）→ 3. P1#6/7/8 用量额度一组 → 4. P1#9/10/11 协议防护一组 → 5. 定性条款后再做 P2。
总量估算：P0 ~250 行；P1 ~1,500 行；P2 ~900 行（均含测试）。

---

# 附录（子审查原始报告）


---

## 附录 1-session-tools

# 主题 1：会话生命周期与工具桥 —— DSH `dsh-llm-antigravity-acp` v0.4.0 vs Hermes `agy-acp-spike` v0.4.6

- 对方路径：`/tmp/rev/dsh-plugin-bundle/dsh-llm-antigravity-acp/src/*.ts`（下文简写 `D:文件:行`）
- 我方路径：`~/.hermes/plugins/agy-acp-spike/`（下文简写 `H:文件:行`）
- 本机 agy 版本：`~/.gemini/bin/agy --version` = **1.5.23**（实测）
- 标注：**[实测]** = 已读到对应代码；**[推断]** = 基于代码 + 对方 README/注释声明的上游行为推理，未在本机跑协议验证。

## 0. 架构前提（决定哪些能力可移植）

两边的执行模型不同，这决定了大部分移植价值：

- **对方**是一个“逐步（per-step）”模型 provider：一次 ACP `session/prompt` 被切成多个 DSH step。agy 调用 DSH 工具时，MCP 调用会被**挂起（park）**，step 以 `finish(tool-calls)` 结束；DSH 自己执行工具，然后在下一个 step 把结果回填进挂起的调用（`D:conversation.ts:1-11`、`D:runtime.ts:2408-2445`）。它有两种模式：`bridge`（DSH 执行全部工具）和 `native`（agy 内置工具 + DSH 非重叠工具经 MCP 挂载）。
- **我们**是“整轮（whole-turn）”runtime：agy 原生执行整轮（自己的 shell、文件、web 工具），Hermes 只经 loopback MCP 暴露一条窄的 *host 工具通道*（skills/todo/memory/vision/指定 MCP）和委派桥（`H:core/adapter.py:1-27`、`H:core/host_tools.py:1-56`）。这相当于对方的 `native` 模式，**没有 bridge 模式**。

结论：对方 bridge 模式专属的机制（逐步 park、parkSettleMs 归并、DSH 历史作为权威、in-history 工具增量）对我们大多是 **N/A**。真正值得移植的是 agy 协议层面的防护措施，这些在任何模式下都适用：MCP 结果字节上限、长时调用 relay/保活、max_tokens 续写、agy 通知文本分类、resume 降级兜底。

## 1. 能力对照表

| 能力 | 对方实现（文件:行） | 我们现状（文件:行） | 差距 | 移植价值 | 移植要点与估算改动量 |
|---|---|---|---|---|---|
| **1. 会话持久化** | `session-index.json`，上限 128 条，原子写 tmp+rename；字段包含 acpSessionId/accountId/engineMode/promptCloak/sessionCwd/systemHash/knownIds/advertisedTools/knownTools/issuedIds（`D:session-store.ts:17-130`）。空闲回收时先 persist 再 reset（`D:runtime.ts:2711-2717`）。**[实测]** | 会话句柄按 Hermes 会话存在 `state.db` 的 `sessions.model_config.agy_acp_session`，并带 `binding_epoch` CAS（`H:core/adapter.py:49-58,113-145,1172-1189`）；另有 watermark 存在 `agy_acp_context`（`H:core/host_context.py:44-47`）。**[实测]** | 我们更强：随 Hermes 会话落库，有 epoch 防并发回写；对方只是缓存文件。 | 不移植 | — |
| **1b. 会话恢复（load/resume）** | `tryResumePersistedSession`：先校验 account/engineMode/cloak/cwd/systemHash/knownIds 前缀，且 rest 非空；再检查 `.db` 是否存在或 `loadSession` 能力；然后 `session/load`（60s），并重新挂载 MCP + `_meta.antigravity.systemPrompt.append`。**失败时 catch → 释放 tenant、forget 索引、退回 `session/new`，并用 `<dsh_history>` 重建**（`D:runtime.ts:1650-1743`、`D:acp-process.ts:243-250`）。**[实测]** | 用 **`session/resume`**（不是 `session/load`），每次打开都带 append meta（`H:core/acp_client.py:1783-1787`、`H:core/session_instructions.py:8-31`）。**resume 失败没有兜底**：`_open` 抛出的异常直接进入 `chat_turn` 的 `except BaseException → close; raise`（`H:core/acp_client.py:2721-2777`），用户看到的是 “agy could not finish the turn”（`H:core/adapter.py:714-719`）。`compact_session` 注释明确写着 “Always resume. Never replace a missing session”（`H:core/acp_client.py:2905-2915`）。**[实测]** | 对同账号自建的会话，resume 理论上仍可用 **[推断]**。风险点有两个：(a) **跨账号 handoff 把 `conversations/<sid>.db` 复制到另一个账号的 home 后再 resume**（`H:accounts/session_handoff.py:1-22`），对目标 agy 来说这是“外来会话”。若 1.5.21+ 对外来会话返回 -32002（简报所述，针对 `session/load`；`session/resume` 是否同样受限**未验证 [推断]**），handoff 后的第一轮就会硬失败。(b) `.db` 丢失或损坏时同样硬失败，且无法自愈。 | **高** | ① 在 `_open` 的 resume 分支捕获 `RpcFailure`，识别 code ∈ {-32002, -32603 not found}（resume 失败时 prompt 尚未发出，可以安全重试）；② 降级到 `session/new`，清空 watermark，让 `host_context.prepare` 走已有的“anchor 丢失 → 有界全窗口回放”路径（`H:core/host_context.py:589-607`），并在回复中附一行说明；③ 用 agy 1.5.23 对 handoff 后的会话实测一次 resume。约 40-80 行 + 1 个测试。 |
| **2. 历史重建** | 只在压缩/历史改写/换号/resume 失败时，把 DSH 权威历史渲染为 `<dsh_history>` 转录（user/assistant/tool_call/tool_result/harness_notice/system_update），**从尾部往前装填**。预算：解锁 2,200,000B / 未解锁 160,000B（低于 agy 单条 USER_INPUT 192KB 截断），预留 128B 省略提示；首条放不下的 tool 结果做头部截断；历史图片最多回挂 8 张、合计 12MiB（`D:history.ts:20-42,478-513,585-684`、`D:runtime.ts:1526-1531`）。**[实测]** | agy 会话本身就是权威历史（resume 原生 trajectory，不回放）。只有在 Hermes 有、agy 没见过的行（切换 provider 后再切回、anchor 丢失）时，才用 watermark 回放 gap：`MAX_ROWS=64`、`MAX_CHARS=32000`、单行 4000 字符，压缩摘要做头行；只回放 User/Assistant 文本（`H:core/host_context.py:59-63,589-661`）。`/compress` 交给 agy 原生 `/compact`（`H:core/native_compact.py:1-13`、`H:core/acp_client.py:2905-2958`）。跨账号走复制 DB，而不是转录（`H:accounts/session_handoff.py:1-22`）。**[实测]** | 设计取向不同，我们的做法在 native 模式下更正确（保留 thoughtSignature 与 KV 前缀）。但 32K 字符的回放窗口偏小：一旦实现 1b 的“resume 失败 → new”兜底，32K 字符装不下长会话。 | 中（依赖 1b） | 兜底路径单独用更大的预算（例如按 160KB 字节计，与 agy 未解锁时的单条上限一致），并按 UTF-8 字节而不是字符计数，避免中文 3 倍膨胀超过 192KB。约 20-30 行。 |
| **3. 长时工具 relay / 保活** | `awaitCall` 用 `Promise.race(result, relay@relayAfterMs=85s, abort)`；超时返回 relayNotice，让模型调 `mcp_dsh_dsh_await_result{call_id}` 继续等**同一个**结果；DSH 侧只看到一次调用（`D:runtime.ts:2645-2651,2676-2701`、`D:conversation.ts:136-147,817-823`、`D:config.ts:194` 范围 5k-165k）。MCP 响应走 SSE，周期写 `: keepalive` 并带 `notifications/progress`；agy 断开时 abort（`D:mcp-bridge.ts:272-311`）。**[实测]** | **host 工具通道没有任何 relay**：`call_tool` 同步跑完才返回，`stateless=True, json_response=True`，无 SSE、无 keepalive、无 progress（`H:core/host_tools_transport.py:64-76`）。写类调用会在 MCP 调用内部等人工审批，审批窗口默认 **300s**、上限 900s（`H:core/approval_timer.py:10-14,32-35`）。docstring 自认 “Known gap — the outer bound”（`H:core/host_tools.py:75-83`）。委派桥有 launch/result 句柄模式（等价于 relay），但 `delegate_run` 默认等 **180s**、`wait_seconds` 最大 **300s**（`H:subagents/delegation_bridge.py:68-70,270-305,600-640`）。**[实测]** | 若 agy 单次 MCP 调用确有 180s 上限 **[推断，来自对方 README 与 `D:config.ts:194` 的注释，本机未实测]**，那么：①审批卡等待超过约 180s 会让 agy 侧判定工具超时，而 Hermes 侧可能在之后才真正执行（结果丢失或重复执行）；②`delegate_run` 默认 180s 正好压线，300s 必然超限。另外 Gemini 隐式缓存有空闲 TTL，长时间挂起也会让缓存冷掉。 | **高** | ① 把 `delegation_bridge` 的 `_DEFAULT_RUN_WAIT` 降到约 85s，`_MAX_WAIT` 上限钳到 ≤165s（2 行，立即见效）；② host 通道：`Scope.call` 放到 worker 线程，在 85s 处返回 “still running, call `host_await_result{call_id}`”，新增 `host_await_result` 工具（复用 dedup/audit 结构），审批等待同样受 relay 约束；③ 可选：transport 改 `json_response=False` 走 SSE 并发 progress。②约 120-180 行 + 测试；③需要改 mcp SDK 用法，约 50 行。 |
| **4. 工具结果字节收敛** | `MAX_BRIDGE_RESULT_BYTES=9,600`（低于 agy `outputTruncationTool` 的 10,240B 中段切除）。`read` 只保留完整行，并附 “lines a-b of N … offset=last+1 limit=160” 续读提示；其他工具按 70/30 头尾保留，中间放带字节数和行数的省略标记；按 UTF-8 码点安全切割；预留 suffix 字节；错误结果走头尾策略；`read` 描述里注入分页说明（`D:tool-bridge.ts:615-796`、`D:history.ts:423`、`D:runtime.ts:2463-2479`）。**[实测]** | `_MAX_RESULT_CHARS = 12_000`，**按字符而不是字节**，并且**只截头**、追加 `[trimmed …]`（`H:core/host_tools.py:125-127,156,1178-1219`）；只有 `session_digest` 做了 JSON 游标二分（`H:core/host_tools.py:1186-1218`）。transport 只限制请求体 32KB（`H:core/host_tools_transport.py:21`）。**[实测]** | **确定的缺陷**：12,000 个 ASCII 字符 ≈ 12KB > 10,240B；中文 12,000 字符 ≈ 36KB。超限后 agy 会再从中段切除，我们追加的 `[trimmed]` 标记和 `session_digest` 的 `next_offset` 游标都可能被切掉，分页因此失效 **[切除行为本身为推断]**。我们的 `skill_view` / `vision_analyze` / MCP 读类结果最容易触发。 | **高** | 移植 `boundBridgeToolText` 的 Python 版：按字节、9,600B 预算、头尾 70/30、码点安全、省略标记里给出缩小查询的提示；`session_digest` 的二分改按 `len(encoded.encode())` 字节计；`skill_view` 有分段参数时给出续读提示。约 80-120 行 + 3 个测试（ASCII、CJK、游标保留）。 |
| **5a. max_tokens 自动续写** | `stopReason === 'max_tokens'` 且 continuations < 3（可配置 0-16）时，在**同一会话**发送 `"Continue exactly where your previous output stopped. Do not repeat any earlier text."`，输出继续流入同一 step（`D:conversation.ts:705-713`、`D:runtime.ts:102,2288`、`D:config.ts:195`）。同时丢弃 agy 自己插入的 “your previous response was cut off … retries remaining” 通知（`D:conversation.ts:34-37,87-100`）。**[实测]** | 没有续写，只在回复末尾追加 “Incomplete: agy reached the output token limit (max_tokens)”（`H:core/adapter.py:722-729`、`H:subagents/child_sessions.py:14`）。没有过滤 output-limit 通知（grep 无匹配）。**[实测]** | 长回答（长代码、长文档）会被截断，用户只能手动说“继续”。agy 内部的 “cut off” 通知文本可能漏进聊天 **[推断]**。 | **高** | 在 `chat_turn` 拿到 `stop=='max_tokens'` 后，对同一 sid 再发一次 `events.prompt(CONTINUE, …)`，最多 N 次（新增设置项 `long_decode_continuations`，默认 3）；文本流自然拼接，watermark 只记最后一次；`_handle_message_chunk` 加 output-limit 通知的 hold/drop 分类。约 60-90 行 + 测试。 |
| **5b. parkSettleMs 并行工具归并** | 一个 step 内 250ms 窗口内到达的 park 合并为一批 tool-calls（`D:conversation.ts:669-695`、`D:config.ts:191`）。**[实测]** | N/A：agy 原生执行，host 通道刻意串行（“one host call at a time”，`H:core/host_tools.py:720`）。**[实测]** | 架构差异。 | 不移植 | — |
| **5c. coldSwitchSettleMs** | 新会话或 load 后的首次 `set_config_option` 切换完成后，等待 80ms 再发 prompt（`D:runtime.ts:1521-1525`、`D:config.ts:192`）；切换带读回确认并重试 1 次（`D:acp-session.ts:323-370`）。**[实测]** | `_select_turn_model` 也有读回确认（不一致就拒发，“消息尚未发送”），但**切换后没有 settle 延迟**（`H:core/acp_client.py:1810-1870`；grep `settle`/`sleep` 无此用途）。**[实测]** | 冷会话首条 prompt 可能沿用旧模型或旧档位的竞态 **[推断：对方加这个参数说明踩过坑]**。 | 低 | 在 `_select_turn_model` 返回 switched 且会话是新建或刚 resume 时 `time.sleep(0.08)`。约 5 行。 |
| **5d. 工具增量 / 系统提示增量（前缀稳定）** | 动态增删工具时不重建会话：渲染 `<harness_tool_update>`（新增的经 `dsh_call_tool{name,arguments}` 调用，以及 restored/disabled），插到增量输入前或工具结果后（`D:tool-bridge.ts:464-495`、`D:runtime.ts:1533-1535,2425-2441,2652-2666`、`D:conversation.ts:149-161`）。system 变化以 `<system_update>` 进入历史（`D:history.ts:503-506`）。eager 工具描述压到 1,350B 以下（低于 agy 约 1.5KB 的 lazy 阈值，`D:tool-bridge.ts:497-498`）。**[实测]** | host 工具 schema 按轮动态生成（`_schemas`，toolset 收缩下一调用即生效，`H:core/host_tools.py:8-13,1288-1291`）；每轮 resume 重新挂 MCP。稳定规则用 sidecar 冻结，避免 MEMORY/GEMINI.md 中途改动打爆 KV 缓存（`H:core/host_context.py:786-790`、`H:core/session_instructions.py`）。**[实测]** | 系统提示前缀稳定性我们已经处理（冻结 sidecar）。工具 schema 每轮变化对 agy 工具声明前缀的影响**未测 [推断]**；我们的 host 工具集合较小且稳定，影响有限。没有 lazy 阈值的描述压缩。 | 低 | 可选：host 工具 schema 描述压到 1,350B 以内（检查 `vision_analyze`、MCP 透传描述）。约 20 行。 |
| **5e. 取消语义** | `pumpStep` 收到 abort → `session/cancel`（notify）+ `turn.abandon()` 给所有挂起调用回 error result；finish=aborted 后 `turnSettled` 最多等 5s，然后 `dirty=true` 并 forget 索引，**下一轮必然重建会话**（`D:conversation.ts:631-639,486-494`、`D:runtime.ts:2394-2397,2482-2494`）。awaitCall 期间 abort 返回 “The tool call was cancelled.”（`D:runtime.ts:2681-2695`）。**[实测]** | `tick` 发 `session/cancel`，`CANCEL_GRACE=8s` 内等确认，否则抛 `PromptInterrupted(cancel_acked=False)`；`mark_sent` 区分“未发出”和“已发出”；watermark 只在有回执时推进；超时取消确认后可回池（`H:core/acp_client.py:36,454-480,1680-1745,2733-2773`、`H:core/adapter.py:22-26,82-89`）；host 调用返回 `TURN_INTERRUPTED`/`TOOL_CANCELLED`（`H:core/host_tools.py:732-754`）。**[实测]** | 我们更细：保留会话、有回执语义。对方取消后要整会话重建（成本高，且丢 thoughtSignature）。 | 不移植 | — |
| **5f. 错误分类映射** | `mapError`：JsonRpcClosed→TRANSPORT；VALIDATION_REQUIRED→AUTH；auth→AUTH；`quota\|resource.?exhausted\|limit reached`→QUOTA；`rate.?limit\|429\|overloaded\|capacity`→RATE_LIMIT；context→CONTEXT_WINDOW_EXCEEDED；timeout→TIMEOUT；RemoteError→SERVER；其余→TRANSPORT（`D:runtime.ts:3068-3089`）。另有 retryDelay 和 reset 时间解析（`D:runtime.ts:2936-2980`）。流内通知：`⚠ … RESOURCE_EXHAUSTED` 整行 → **RATE_LIMIT**（等行尾再判）；“network issue” → TRANSPORT；“high traffic” → RATE_LIMIT；`⚠ API error (attempt n)` 重试通知 drop；没有 `⚠` 的同文句子等到 final 再判，避免误伤模型正文（`D:conversation.ts:28-133,423-483,697-703`）。**[实测]** | `RpcFailure` 只提取固定 reason 关键词，不输出结构化 code（`H:core/acp_client.py:373-390`）；stderr 安全标签含 429/quota/503（`H:core/acp_client.py:411-451`）；官方失败通知只识别 4 种（UNAUTHENTICATED 401、agent executor error、API key、Gemini client、connection lost）（`H:core/acp_client.py:41-55,1625-1668`）；最终只给一句 `_explain` 文本（`H:core/adapter.py:714-719`）。**没有** RESOURCE_EXHAUSTED、network issue、high traffic、retry notice 的识别；没有自动换号或冷却（`H:accounts/account_runtime.py` 中无 cooldown）。**[实测]** | agy 1.5.22+ 在内部重试耗尽后，会把 `⚠ RESOURCE_EXHAUSTED …` 当作**正文**流出 **[来自对方注释 `D:conversation.ts:44`，推断适用于 1.5.23]**。我们会把它当成模型回答显示并记入 watermark（“已交付”），用户无法区分。重试通知也会混入正文。 | **高**（通知分类）/ 中（结构化 code） | ① 移植 `classifyAgentNotice` 的 hold/drop/error 状态机到 `_handle_message_chunk`/`finalize_reply`：RESOURCE_EXHAUSTED、high traffic → `rate_limited`；network issue → `transport`；retry notice 与 output-limit notice → drop。整条回复只有通知时按失败处理，不推进“已交付”。约 100-150 行，测试可直接从对方 `tests/runtime.test.mjs` 的样例文本搬。② `_explain` 输出分类前缀（QUOTA/RATE_LIMIT/AUTH/TIMEOUT/TRANSPORT/SERVER）供 UI 与将来自动换号使用，约 30 行。 |
| **5g. 图片输入** | 用户图片内联为 ACP image block，解析失败给 `[image id unavailable]`（`D:history.ts:542-556`）；重建时回挂历史图片 ≤8 张、≤12MiB（`D:history.ts:617-652`）。**[实测]** | `features/media.py`：协商 `promptCapabilities`，签名校验 MIME，单图 20MiB，整条 prompt 40MiB，最多 20 个附件，私密目录与密钥文件名拦截，被拒时附一行说明（`H:features/media.py:64-112,272-321`）。不回放，因为 resume 保留原生 trajectory 里的图片。**[实测]** | 我们的输入侧更完善、更安全。 | 不移植 | （若实现 1b 兜底：兜底时可选回挂最近 N 张图片。） |
| **5h. 工具返回图片** | MCP tool 结果可以带 `{type:'image',data,mimeType}`（读取 DSH 图片块），text 部分单独收敛（`D:runtime.ts:2463-2479`、`D:tool-bridge.ts:787-796`）。**[实测]** | host 通道只返回 text（`H:core/host_tools_transport.py:68-71`）；图片走 `vision_analyze` 由辅助视觉模型转成文字（`H:core/host_tools.py:188-213`、`H:core/adapter.py:1142-1148`）。**[实测]** | 刻意设计（不把图片字节带进上下文）。 | 低 | 如果以后开放截图类 MCP，再考虑 image content 透传。 |
| **6a. native 权限：按沙箱策略 allow_once** | 只信 agent 经 `session/update` 报过的 toolCall，并检查名称和 kind 冲突；`danger-full-access` 全部 allow_once；`read-only` 拒绝 edit/execute 类；`workspace-write` 下编辑类要求目标路径落在 writableRoots 内（cwd、workspaceRoot、额外根、tmpdir、/tmp）；`normalizeFsPath` 逐级 realpath，软链最多 16 跳，含 `\0` 和相对路径无 cwd 时拒绝；被拒后 agy 零输出 end_turn 时，同会话发 `[HARNESS_SANDBOX_NOTICE]` 续写（≤2 次），仍无输出就显示拒绝原因（`D:tool-bridge.ts:180-367,377-462`、`D:runtime.ts:2996-3023`、`D:conversation.ts:714-746`）。**[实测]** | 委托 Hermes 审批模式：host 桥 MCP 自动放行；执行类命令逐条 `check_all_command_guards`（manual 模式下弹卡）；smart 模式下 read/search/fetch 自动放行；其余走 `request_tool_approval`；支持 allow_always 记忆；批量命令格式畸形就拒绝（`H:core/adapter.py:557-708`）。**没有工作区路径边界和软链校验**；编辑类在非 manual 模式下由审批 gate 决定 **[实测]**。agy 进程层的工作区限制见 `H:accounts/account_runtime.py:41`（`restrict_workspace` 参数），未深入核实 **[推断]**。 | 我们的人审更强，但缺少“路径越界即拒”的硬规则；smart、off 和 yolo 模式下 agy 的编辑可能写到工作区外（含软链跳出）。也没有“被拒后零输出”的续写兜底。 | 中 | ① 移植 `normalizeFsPath` + `isPathWithinRoot`，在 `_permission` 对 kind ∈ {edit, delete, move} 或 EDIT 工具名先做路径边界检查（根 = `request.cwd` + 配置的额外根 + tmp），越界直接 `reject_once`，manual 模式下也作为警告写进卡片。约 60-80 行 + 软链测试。② 被拒后零输出续写：约 40 行，中低价值。 |
| **6b. 内置工具思考流摘要** | native 模式下非 MCP 的 tool_call 每个 id 只输出一次 `[agy] name: title (path/command)`，≤160 字符，作为 reasoning（`D:conversation.ts:406-420,497-523`）。**[实测]** | `features/activity.py` 把 ACP tool_call、update、plan 投影成 Hermes 原生工具卡（代码预览、终端、diff、搜索、todo），做脱敏、去重和单边沿事件（`H:features/activity.py:1-17`）；另有 `thought_translator.py`。**[实测]** | 我们明显更强。 | 不移植 | — |
| **附：辅助—`dsh_call_tool` 兜底调用** | lazy 或新增工具可通过单一 `dsh_call_tool{name,arguments}` 调用，描述约 340B，低于 lazy 阈值（`D:conversation.ts:149-161`、`D:runtime.ts:2652-2666`）。**[实测]** | 无。 | 我们的工具集合小，不需要。 | 不移植 | — |
| **附：空闲回收** | 主会话 TTL 30min、低内存时缩短；子代理单独 TTL；进程级空闲回收（`D:runtime.ts:2703-2736`）。**[实测]** | 进程池 + checkin/idle_deadline + prewarm（`H:core/acp_client.py:2696-2808`）。**[实测]** | 相当。 | 不移植 | — |

## 2. Top 移植建议（按 ROI 排序）

1. **工具结果按字节收敛到 9,600B**（第 4 项）—— 这是确定的缺陷，改动小且只影响 host_tools 的结果路径。现在的 12,000 *字符* 上限在中文下约等于 36KB，必然触发 agy 的 10,240B 中段切除，`session_digest` 的分页游标可能被切掉。约 100 行。
2. **agy 通知文本分类器**（第 5f 项）—— 移植 `classifyAgentNotice` 状态机：`⚠ RESOURCE_EXHAUSTED` 与 high traffic 归 rate-limit，network issue 归 transport，`API error (attempt n)` 和 output-limit 通知 drop。避免把上游失败当成“已交付回答”写进 watermark。约 120 行，测试文本可直接从对方 tests 搬。
3. **长时 MCP 调用的 180s 防线**（第 3 项）—— 先做 2 行的立即修复：`delegate_run` 默认等待从 180s 改为约 85s，`_MAX_WAIT` 钳到 ≤165s。然后为 host 通道做 relay（85s 返回 still-running，加 `host_await_result`），同时覆盖审批卡等待（现在最长 300s）。约 150 行。
4. **max_tokens 同会话自动续写**（第 5a 项）—— 默认 3 次，作为设置项。约 80 行。
5. **resume 失败兜底**（第 1b 项）—— 遇到 -32002 或 not-found 时降级为 `session/new`，并走 watermark 有界回放（同时把回放预算改为按字节、更大）。**先用 agy 1.5.23 实测跨账号 handoff 后 `session/resume` 是否被拒**：这决定 `session_handoff` 这一功能是否还能用。约 60-100 行。
6. 中低优先级：native 编辑路径边界 + 软链校验（6a，约 70 行）、coldSwitch 80ms settle（5c，5 行）、工具描述压到 1,350B 以下（5d）。

## 3. 风险

- **180s MCP 上限与 10,240B 截断都来自对方声明**（README、`D:config.ts:194` 与 `D:tool-bridge.ts:616` 的注释），本机 agy 1.5.23 未实测 **[推断]**。移植前建议用一个 sleep 200s 的 host 工具，以及一个返回 20KB 文本的工具，各跑一次验证。
- **-32002 是否同样作用于 `session/resume`**：简报只针对 `session/load`。我们用的是 `session/resume`，同账号自建会话应仍可用 **[推断]**；跨账号复制 DB 后的 resume 风险最高，必须实测。如果确认被拒，`session_handoff` 的“不展开、保 KV 前缀”卖点会失效，需要改成“复制 DB + 新会话 + 回放”，或者放弃该功能。
- 自动续写与 watermark 的交互：续写的多次 prompt 必须只算一次交付。取消发生在续写中途时，要沿用现有 `mark_sent` 和回执语义，不要重复推进 watermark。
- 通知分类有误伤正文的风险：必须照搬对方“没有 `⚠` 就等到 final 再判”的保守策略（`D:conversation.ts:59-81`），不要做单纯的前缀匹配。
- host relay 改成异步后，审批语义要保持“一次准入、一次执行”。relay 返回后，模型可能不调 await 而是重新发起原调用，需要 dedup（对方在提示文本中明确写了 “Do not repeat the original call”）。
- 不建议移植对方取消后“dirty → 整会话重建”的做法；我们保留会话加回执的语义更优。

## 4. 发现的我方文档、代码不一致（顺带）

- `H:core/host_tools.py:57,75-83` 与 `H:core/approval_timer.py:5` 仍写着 “ACP prompt bounded at 90 s”，但 `DEFAULT_IDLE_TIMEOUT`/`DEFAULT_TURN_TIMEOUT` 已经是 `None`，即不设上限（`H:core/acp_client.py:32-34`）。**[实测]** 这些 docstring 已过时。


---

## 附录 2-usage-quota

# 审查 2：用量、额度、UI 显示 —— DSH `dsh-llm-antigravity-acp` v0.4.0 vs Hermes `agy-acp-spike` v0.4.6

- 对方根目录：`/tmp/rev/dsh-plugin-bundle/dsh-llm-antigravity-acp`（下称 **D**）
- 我们根目录：`~/.hermes/plugins/agy-acp-spike`（下称 **H**）
- 标注：**实测** = 读到了对应代码（或在本机数据上跑过只读核对）；**推断** = 依据代码推理得出，没有运行验证。
- 本机只读核对（实测，2026-12-04）：我们的 agy 布局里同样有 `~/.gemini/antigravity-cli/conversations/<sid>.db`，表包括 `gen_metadata / steps / trajectory_meta …`。最近 40 个会话库共有 157 行 `gen_metadata`，其中 156 行有计费，`cachedWrite`(f4)>0 的行数为 0。抽样会话 `e01ccc0e…`：transcript 的 `input 5014 / cache_read 21073 / output 94` 和 gen_metadata 的 f2/f5/f3 完全一致，说明 **input 与 cache_read 互不包含**。同一行还给出 `thought 78 + text 16 = output 94`、`ttft 4.21s`、`stream 0.12s`，而 transcript **不带** thought 拆分、cache_write 和任何时长字段。有 2 个会话出现 `completed steps(15/3) ≠ billed gen` 的情况（17 vs 20、3 vs 4，都是 gen 行多于完成步）。核对用的临时脚本已删除，源码没有任何改动。

---

## 一、能力对照表

| # | 能力 | 对方实现(文件:行) | 我们现状(文件:行) | 差距 | 移植价值 | 移植要点与估算改动量 |
|---|---|---|---|---|---|---|
| 1 | **用量数据源** | 用 `node:sqlite` 只读打开 `$home/agy/conversations/<sid>.db`（usage-db.ts:188 `sessionDbPath`，:467 `withReadOnlyDb` readOnly+timeout 100ms）。每个会话只判一次来源：有 `gen_metadata` 就走 gen，否则走 steps（runtime.ts:2203 `usageSource`），避免一次生成被两条路径重复计费。**实测** | 读 `~/.gemini/antigravity-cli/brain/<sid>/.system_generated/logs/transcript.jsonl` 里的 `PLANNER_RESPONSE` 行（core/native_usage.py:215 `transcript_path`、:480 `collect_turn_usage`、accounts/account_usage.py:749 `_read_transcript_data`）。transcript 不存在时用流式字符数 ÷3 估算（native_usage.py:566-585，`usage_source: stream_estimate`）。**实测** | 数据源不同。transcript 能拿到 in/cache_read/out，但拿不到 thought、cache_write、ttft/stream 时长；同一台机器上的会话库其实都有这些字段（实测）。 | **高** | 新增 `core/conv_db.py`：用 Python `sqlite3` 以 `file:…?immutable=1` 或 `mode=ro` URI 打开（本机实测 `-readonly` 普通路径会报 `unable to open (14)`，必须用 URI），再写一个约 60 行的 protobuf varint walker。`collect_turn_usage` 改成 gen 优先、transcript 兜底、估算最后兜底。约 +250 行，改 native_usage 约 40 行。 |
| 2 | **逐步不相交 + 缓存读写拆分** | `ModelUsageStats` 字段：f2 input、f3 output、f4 cachedWrite、f5 cachedRead、f9 thought、f10 textOut（usage-db.ts:270-285）。`totalTokens = in + cacheRead + cacheWrite + out`，thought 已包含在 out 里，不重复计（:537-556）。上报给 DSH 时 `inputTokens` 是未命中的输入，第一步没有命中也显式带上 `cacheReadTokens: 0`（conversation.ts:572-590）。**实测** | 按行累加 in/cache_read/out 是不相交的（native_usage.py:526-538），口径一致。但 `cache_write_tokens` 被**写死为 0**（native_usage.py:553、:575）；account_usage 读 `cache_write_tokens` 字段（account_usage.py:~790），可 transcript 里根本没有这个字段，所以永远是 0。**实测** | 缺 cache_write（目前 Gemini 实测都是 0；Claude 走 3P 时有没有不确定，**推断**可能非零，会影响费用核算）。 | **中** | 跟第 1 项一起做：gen 路径直接取 f4。account_usage 的 `estimate_cost_detail` 已经支持 `cache_write_tokens`（account_usage.py:298），不用改。约 +10 行。 |
| 3 | **思考 token** | f9 是精确值（usage-db.ts:281），`reasoningTokens = min(out, thought)`（conversation.ts:579-581）。**实测** | 先从 `thinking` 文本按字符估算，再用 out 截断（native_usage.py:542-548）。实测 transcript 行**没有** `thinking` 字段，所以 reasoning 基本是 0。**实测** + **推断** | 思考 token 实际上缺失。 | **高**（零成本，顺带做） | 取 f9，替换估算逻辑。约 +5 行。 |
| 4 | **decodeMs / tok/s 口径** | 每次生成的 f1.11 = TTFT、f1.12 = 输出流时长（usage-db.ts:334-386）。`decodeMs = Σ streamSeconds`，不含 TTFT，也不含工具执行时间（runtime.ts:3091-3092；README:92）。降智指纹另外用 `textOut / stream` 和 wall 速度（usage-db.ts:675-678）。**实测** | 用客户端时钟 `_gen_accum_s`：收到第一个 chunk 才开始计时，工具运行时暂停（acp_client.py:1345-1367、:1544-1546），权限等待时暂停（:1085-1089）。工具结束就立刻 `_resume_gen_clock`（:1544），所以**下一次模型调用的 TTFT（预填充）会被算进去**；后台工具运行期间，间隔 ≤4s 的 chunk 也会被累加（:1360-1367）。`avg_tps = output_tokens / gen_s`（adapter.py:1825-1833）；实时值是 `chars/3 / gen_s`（adapter.py:1390-1404）。**实测** | 我们的分母混入了第 2 次及以后调用的 TTFT，tok/s **偏低**，多工具轮次尤其明显（推断）。不过对方口径也有坑：实测 8 条样本里，thought 有时落在 TTFT 段（例：out 117 / thought 105 / stream 0.08s），有时落在 stream 段（例：out 1304 / thought 1213 / stream 6.06s）。直接拿 `output / stream` 会出现几百到上千 tok/s 的虚高（**实测**数据 + **推断**结论）。 | **中** | 推荐双指标：`stream_tps = textOut / Σstream`（与对方指纹一致），`wall_tps = out / Σ(ttft + stream)`。状态栏显示 wall，避免虚高。gen 不可用时保留现有时钟兜底。约 +30 行，adapter 改约 15 行。 |
| 5 | **尾步补报 usage-gap** | 轮末比较完成步数（steps 15/3）和已计费 gen 行数，差值从 steps 尾部回填，并记 `usage-gap` 日志（runtime.ts:2255-2269）。全 0 的 gen 行（失败/被拒）游标照样前进，但不计 call（usage-db.ts:599-609；runtime.ts:2236-2238）。测试见 tests/usage-merge.test.mjs:190/236/278/325。**实测** | 没有这个概念。transcript 只等 0.30s 让它落盘（native_usage.py:506），过了截止时间就按已读的算，晚写入的行会漏掉（**推断**）。 | **中** | 本机实测 40 个会话里没有出现 steps > gen 的方向，只出现 gen > steps，所以补报的实际收益不大。但"全 0 行不计 call"和"游标"两条值得照搬。约 +40 行。 |
| 6 | **老版 agy 兜底** | 没有 `gen_metadata` 表时读 `steps.metadata` 的 f9 ModelUsageStats，再用 f1/f6/f7 时间戳算 ttft/stream/wall（usage-db.ts:393-433、:618）。**实测** | 我们兜底的是 transcript。**实测** | 不需要第三条路径 | **低** | 保留 transcript 作为第二级兜底即可，不移植 steps 解码。 |
| 7 | **额度来源与默认安全姿态** | 默认 `quotaSource: 'cli'`（config.ts:207；runtime.ts:265、:443），只跑 `agy -p /usage --output-format json`（quota.ts:380），**不读 OAuth**。手动切到 `cloudcode` 才读本机 OAuth，直连 `daily-cloudcode-pa` 的 `loadCodeAssist / retrieveUserQuotaSummary / fetchAvailableModels`（cloudcode.ts:32、:926-1045），失败再回落到 CLI（quota.ts:362-371）。**实测** | 同样只走 `agy -p /usage`：系统路由在 plugin_api.py:353（带 `--log-file /dev/fd/N`，从 `server_oauth.go applyAuthResult` 日志里解析邮箱，:308-330），托管账号走 `account_runtime.read_quota`（account_runtime.py:219），agent 侧走 quota_usage.py:61/95。回执严格校验 `status=SUCCESS && num_turns==0`（quota_windows.py:25-27）。代码里没有 cloudcode 相关实现（grep 无命中）。**实测** | 默认姿态一致，都不碰 OAuth token。我们缺可选的 Cloud Code 直连（套餐档位、模型权限、403 验证）。 | **低**（cloudcode 直连） | 不建议移植 cloudcode：要读并重放 OAuth、伪装官方 UA（cloudcode.ts:38 `OFFICIAL_HUB_USER_AGENT`），合规和风控风险高；而且我们的 tier 已经由用户手动设置（plugin_api.py:1798-1809）。 |
| 8 | **额度跟模型走（模型→族→组）** | `quotaFamilyFor`：argon / claude(gpt/oss) / gemini（quota.ts:183）。`resolveModelQuota` 各族不互借，只有 Ultra/Enterprise 或 `argonSharedWithGemini` 时 Argon 才能用 Gemini 池（:223-253）；`groupKindOf` 会从组名里推出 argon（:186-188）。测试见 quota-focus.test.mjs:19-90。**实测** | 药丸显示哪个组由**用户手选**（plugin.js:557 `ctx.storage 'quotaGroup'`，默认 `'Gemini Models'`；:94 `quotaLine`）。picker 副标题固定输出 Gemini + Claude/GPT（quota_usage.py:313-389）。`_group_short_name` 只要名字含 gemini 就归为 `Gemini`（quota_usage.py:103-109）。如果上游单独给出 "Gemini 4 Argon / 3.8" 这类组（对方 client.js:973-975 列出了这些名字），会和主 Gemini 组**撞成同一个标签**，picker 只取第一个匹配（**推断**）。**实测** | 我们没有"当前模型→额度组"的映射，也没有 Argon 独立桶的语义。 | **高** | 新增 `accounts/quota_focus.py`（约 80 行，`family_for(model)` + `resolve(groups, model, tier)`）。`/quota` 和 `/accounts/session` 加 `model` 参数并回传 `focus`；plugin.js 默认按当前模型选组，用户手选作为覆盖。`_group_short_name` 增加 argon 分支。合计约 +150 行。 |
| 9 | **按服务账号读额度** | `quotaForModel` 调 `accountForModel`：会话粘性 → 不否认该模型且能服务的账号 → 调度器的选择 → 已停放账号 → 任一启用账号（runtime.ts:835-851、:884-908）。用 `withSlotEntitlements` 把 ACP 前端上报的权限合并进来（:859-870）。**实测** | 已绑定会话读绑定账号，否则读默认路由（plugin.js:580-690，`/accounts/session` 在 plugin_api.py:1473）。我们没有自动调度池，只能手动确认切号（plugin_api.py 模块 docstring:28-30）。**实测** | 账号归属规则已经等价（绑定或默认）；差的是"这个账号是否开通该模型"的判定。 | **中** | 不移植调度器。只需把 `scoped_listing` 已经拿到的账号模型列表（catalog.py:431-473 `raw_models`）作为权限证据，传给第 8 项的 resolve。约 +30 行。 |
| 10 | **未开通显示"未开通"** | `entitled:false` 且组列表非空时，药丸显示 `未开通`，tooltip 提示"未包含在当前账号的订阅中"；组列表为空表示"未读到"，显示 `…`，不会误判（client.js:1904-1932）。**实测** | 只有"额度未知 / 读取失败 / 读取中…"（plugin.js:669-680），没有"未开通"状态。**实测** | 缺 | **高**（依赖第 8 项） | plugin.js 增加 `unavailable` 分支，约 +20 行。 |
| 11 | **切模型时丢弃迟到应答** | `seqRef` 递增 + `modelRef`，回包时校验 `q.model === model`；切换后先 `setQuota(null)` 清空旧读（client.js:1819-1863）；`quotaViewFor` 也会拒绝 model 不匹配的 payload（:230）。**实测** | react-query 的 key 是 `['plan-quota', connection, profile]`，不含模型（plugin.js:565）。现在组不跟模型走，所以暂时不存在迟到覆盖的问题。**实测** | 做了第 8 项之后就必须补 | **中** | 把 key 改为 `[..., model]`，后端回传 `model`，前端比对。约 +15 行。 |
| 12 | **暂停的 5h 窗口 / disabled 桶** | 上游 `disabled:true`，或 5h 窗口没有 reset 时间，视为暂停，变暗显示，不当作 100%（quota.ts:34、:146；client.js:265-270）。**实测** | quota_windows 会丢掉 `disabled` 字段（quota_windows.py:29-40）。`1970-01-01` 的 reset 被转成 None，但 remaining=1 仍然显示 100%（plugin.js:43-48），只有 `nextResetDelayMs` 用到了 reset（**推断**：周额度用完后会显示"5h 100%"误导用户）。**实测** | 缺 | **高**（改动小） | quota_windows 保留 `disabled`；前端把 `window=='5h' && !reset_at` 或 `disabled` 显示为"暂停"。约 +15 行。 |
| 13 | **周优先展示** | 药丸主值优先取周窗口，5h 作为附加信息（client.js:1925-1927、:276-299）。**实测** | 排序把 weekly 放到**最后**（plugin.js:50 `sortWindows`；quota_usage.py:127 也是 weekly 放后），picker 先显示 5h。**实测** | 取向不同，属于产品选择 | **低** | 可选。 |
| 14 | **403 VALIDATION_REQUIRED** | 只能经 cloudcode 发现，或对话里出现 `Verify your account` 时发现，给账号打标记并换号，设置页提供验证链接（quota.ts:349-360；cloudcode.ts:854-918；README:114/118）。**实测** | quota 路径不覆盖（grep 无命中）。**实测**；对话侧有没有处理属于账号主题，见审查 3。 | — | **低** | 如需支持，只从对话错误文本里识别，不引入 cloudcode。 |
| 15 | **模型目录来源** | 来自 `session/new` 的 `configOptions`（model + thought_level）和 `models.availableModels`（catalog.ts:262-292 `observe`）；cloudcode 模式下再把多个账号的 `fetchAvailableModels` 合并成并集（:210-257），并持久化到磁盘缓存。**实测** | 每个账号作用域执行一次 `agy models`，`id<TAB>label`（catalog.py:79-91、:431-473），TTL 600s，结果不持久化。`session/new` 的 availableModels 也能解析（catalog.py:4、:50-52）。**实测** | 来源相当；我们缺磁盘缓存和多账号并集（我们没有自动调度，所以不需要并集）。 | **低** | 不移植。 |
| 16 | **按账号 visibleModels / disabledModels** | provider 级 allowlist 与账号级取交集（catalog.ts:39-55；runtime.ts:451-479）；`disabledModels` 来自 cloudcode，或运行中遇到 PLAN_REQUIRED 时追加（runtime.ts:1284）。设置页由 model-selection.js 实现。测试：model-visibility.test.mjs。**实测** | 没有（grep 无命中）。**实测** | 缺 | **低~中** | 运行中遇到"套餐不含该模型"时记入账号的 `disabled_models` 有价值（可配合第 10 项）。allowlist UI 不急。约 +40 行。 |
| 17 | **显示别名 modelDisplayNames** | 只改菜单文案，不改路由 id；持久化；会拒绝原型链形式的 key（runtime.ts:379-390；display-aliases.test.mjs:36-101）。**实测** | 没有，显示名直接来自 `agy models` 的 label（catalog.py:466）。**实测** | 缺 | **低** | Hermes picker 是宿主组件，加别名需要宿主配合。不建议。 |
| 18 | **每模型上下文窗口** | `maxTokensByModel` 只来自 cloudcode 的 `fetchAvailableModels`（cloudcode.ts:486、:550-561），CLI 模式下没有（**推断**）。**实测** | 上游每个会话的 `usage_update.size` 直接给出窗口大小（native_usage.py:1-19、:58）。**实测** | 我们的来源更直接 | **不移植** | — |
| 19 | **思考档位映射与同会话切换** | Low/Medium/High/XHigh/Max（catalog.ts:75-81）。`nearestEffort` 选最接近的可用档（:92-101）。`session/set_config_option` 设置 thought_level，回读确认最多 2 次，不一致报 `INVALID_MODEL_CONFIG`，不重建会话（acp-session.ts:344-369、:383-411）。**实测** | 档位集合为 none…ultra，从 `-<tier>` 后缀 + `Label (Tier)` 折叠出来（catalog.py:396-428）。同一会话用 `set_config_option` 设 thought_level 并回读确认，不支持的档位明确报错，消息不会发出（acp_client.py:1810-1895）；池化连接按 `applied_thought` 复用（:2627-2661）。**实测** | 基本对齐。对方会回退到"最近档"，我们直接报错（取向不同）。 | **不移植** | — |
| 20 | **失败码中文标签** | `labeled()` 给错误加前缀，如 `[额度用尽]`、`[套餐不含该模型]`（labels.ts:7-36）。**实测** | 不在本主题范围，未核对。 | — | **低** | 见其他审查。 |
| 21 | **降智指纹（基于用量）** | 5 维信号：128K 截断、缓存断崖、解码过快、2048 块缓存、零思考（usage-db.ts:671 起；README:99）。**实测** | 不在本主题范围（我们有 `session_audit_health`，account_usage.py:2737）。 | 见审查 4 | — | 依赖第 1 项的 gen 解码，做完第 1 项后可复用。 |

---

## 二、我们有、对方没有的（列入"不需移植"，不需要动）

| 能力 | 我们的位置 | 说明 |
|---|---|---|
| 缓存热窗倒计时（5 分钟 KV 热窗 / 已冷） | accounts/account_usage.py:2618 `session_cache_heat`；desktop/plugin.js:354、:375、:688-690 | 对方没有。**实测** |
| 等价 API 费用 USD/CNY、缓存节省金额、官方价表与汇率抓取（含 TTL 和冷却） | account_usage.py:37-44、:298-343 `estimate_cost_detail`、:539/:613/:668 `load_fx_rate`；plugin.js:400、:796-810、:1720-1729 | 对方没有费用核算。**实测** |
| 递归子代理用量核算（GENERIC / SYSTEM_MESSAGE 里的 conversationId，深度 ≤4，最多 64 个） | account_usage.py:48-56、:749-822、:825 `_collect_descendant_transcripts` | **实测** |
| 删除留档账本（会话删除前快照、损坏备份、恢复账本、fsync 原子写） | account_usage.py:954-1003、:1441-1668、:1774 `snapshot_sessions_before_delete`、:1912 | **实测** |
| 当前周期 / 今日 / 7 天 / 累计四档统计，以及额度周期窗口推导 | account_usage.py:1004 `resolve_cycle_window`、:2070 `collect_accounts_usage`；plugin.js `usageScope` | **实测** |
| 额度磁盘缓存，冷启动直接显示上次值，只在某个窗口越过 reset 后才失效 | plugin_api.py:769 `_snapshot_crossed_reset`、:790-860；quota_usage.py:171 | 对方只有内存 TTL。**实测** |
| 系统登录邮箱从 `/usage` 子进程日志严格解析（按 authMethod=consumer 白名单） | plugin_api.py:308-330 | **实测** |
| 上下文明细（context breakdown） | native_usage.py:588 `build_agy_context_breakdown`；plugin_api.py:1436 `/context` | **实测** |

---

## 三、Top 建议（按投入产出排序）

1. **【高】改为 conversations db 的 `gen_metadata` 作为主用量源，transcript 降为兜底。** 一次改动同时补上 thought（第 3 项）、cache_write（第 2 项）、ttft/stream 时长（第 4 项）、全 0 行过滤与游标（第 5 项）。账本、费用、热窗、子代理核算都建在逐步 in/cr/cw/out 上，换源后不用改（同一会话实测数值一致）。估计 +300 行 Python，含测试。
2. **【高】额度药丸改为"按当前模型选族"，并加"未开通"状态和迟到应答丢弃**（第 8、10、11 项）。后端加 `quota_focus.py`，`/quota` 和 `/accounts/session` 接受 `model` 参数并回传 `model`/`focus`；前端 query key 加 model，切换模型时清空旧值。顺手修 Argon 组标签撞名。估计后端 +150、前端 +60 行。
3. **【高·小】修暂停 5h 窗口显示 100% 的问题**（第 12 项）：保留 `disabled`，没有 reset 的 5h 窗口显示为"暂停"。约 15 行。
4. **【中】tok/s 改用双口径**（第 4 项）：wall_tps = out / (ttft + stream)，用于显示；stream_tps 仅供诊断。**不要照搬对方 `out / Σstream`**（见风险 2）。
5. **【中】把运行时遇到的"模型未开通"记进账号的 disabled_models**（第 16 项），作为第 2 条"未开通"判定的证据。
6. **不移植**：Cloud Code 直连（第 7、14 项）、调度器式 accountForModel（第 9 项）、显示别名（第 17 项）、每模型窗口（第 18 项）、思考档位（第 19 项，已对齐）。

## 四、风险

1. **SQLite 并发读**（实测）：直接 `-readonly` 打开本机库会报 `unable to open database file (14)`，必须用 URI（`immutable=1` 或 `mode=ro`）。`immutable=1` 读不到 WAL 中未 checkpoint 的数据，可能读到旧数据；对方是 `readOnly + timeout 100ms`，再加 3 次 15–25ms 的轮询（runtime.ts:2230-2234、:2339-2343）。建议用 `mode=ro` 加短重试，`immutable` 只在离线统计时用。
2. **decodeMs 口径陷阱**（实测数据 + 推断结论）：thought token 有时计在 TTFT 段，有时计在 stream 段。对方 `decodeMs = Σstream`，DSH 用 out/decodeMs 会出现几百甚至近千 tok/s（样本：out 117、stream 0.08s）。对方的降智指纹为此改用 wall 速度（README:99 写着"不看正文 stream 速度"），也说明他们知道这个问题。移植时以 wall 为准。
3. **protobuf 字段号来自逆向**（实测：对方注释 usage-db.ts:39-47、:438-441），agy 升级后字段号可能变化。解码必须严格（对方 `walkProtoFields` 遇到非法 tag/长度就拒收整块）；解码失败回退 transcript，不要输出 0。
4. **gen 行数 ≠ 完成步数是常态**（实测 40 个会话中 2 个是 gen 多于 steps）：不能用 gen 行数当 `api_calls` 来判断"本轮是否完整"；全 0 行要过滤。对方是按"计数差"补报，没有按 idx 对齐（两表 idx 互不相关，runtime.ts:2245-2250），我们照做。
5. **按模型选额度组会改变用户习惯**：现在是用户手选组并持久化（plugin.js:557）。建议默认跟模型走，用户手选只作为临时覆盖，并在 UI 上标明"跟随当前模型"。
6. **Argon / 独立桶的组名是上游文案**（对方 client.js:968-976 和 quota.ts:186 都靠正则匹配名字），上游改名就会失配。我们实现时要以 `kind` 推断为主，无法识别时回退"显示全部组"，不要误报"未开通"（对方的做法：组列表为空算"未知"，不算"未开通"，client.js:1904-1908）。
7. **托管账号路径**：transcript 在 `<managed_home>/.gemini/antigravity-cli/brain/…`（native_usage.py:221），conversations 库应该在同级的 `conversations/` 下（**推断**，系统登录路径已实测）。托管 HOME 下的位置需要在实现时再确认一次。


---

## 附录 3-accounts

# 3. 多账号 / 调度 / 故障切换 / 登录验证 —— DSH(dsh-llm-antigravity-acp v0.4.0) vs Hermes(agy-acp-spike v0.4.6)

审查日期：2026-12-04　方法：经 MCP 只读源码；未改任何源码。
- 对方根：`/tmp/rev/dsh-plugin-bundle/dsh-llm-antigravity-acp`（下称 D）
- 我们根：`~/.hermes/plugins/agy-acp-spike`（下称 H）
- 标注：**实测** = 读到代码/跑过测试/看过磁盘状态；**推断** = 由代码推理、未运行验证。

实测补充：
- D 测试：`node --test tests/{accounts,multi-account,failover-classification,pool-exhausted,verification,config-boot,config-migration,remote-configure}.test.mjs` → 59 项中 53 过（accounts 26 项 + config-migration 27 项全过）；其余 6 个文件因缺宿主依赖 `@deepseek-ai/dsh-llm` / `@deepseek-ai/cordis` 无法加载（ERR_MODULE_NOT_FOUND），不是断言失败。runtime 级的换号/验证/池耗尽只读了测试名和源码，未跑通。
- H 磁盘：`~/.hermes/agy-accounts/homes/<id>/` 有 2 个托管账号，目录权限 0700，凭据在 `.gemini/antigravity-cli/antigravity-oauth-token`（0600 明文 JSON 文件），**没有** `Library/Keychains`。也就是说，我们的沙箱拒绝 SecurityServer 之后，agy 回落到文件存储。
- 本机 `security list-keychains` 只有用户自己的 login.keychain；本机没跑过 D 的多账号，所以 D 钥匙串方案的副作用没能在本机实测。

## 对照表

| 能力 | 对方实现(文件:行) | 我们现状(文件:行) | 差距 | 移植价值 | 移植要点与估算改动量 |
|---|---|---|---|---|---|
| **自动换号 vs 手动切号** | `runtime.ts:1215-1356` `stream()` 循环：`pool.choose` 选号 → `attempt` → 按错误类型 `failover` 到下一个号，同一步内完成。README「多账号·切换」。**实测（读码）** | 没有自动换号。全局只有一个“当前账号”（`account_store.py:725-766` `select()`，用 revision 做 CAS）；切号靠面板手动操作，可选带 `handoff_session_id` 迁移当前会话（`plugin_api.py:1600-1660`、`:1745-1760` → `session_handoff.handoff_session`）。全仓 grep `failover/cooldown/RESOURCE_EXHAUSTED/retry-after` 无业务命中。**实测** | 最大的差距：额度打满时我们直接报错，要用户手动切号 | **高** | 在 adapter 的轮次入口（`core/adapter.py:1132` 调 `route_for_turn` 处）外包一层“选号→跑→分类失败→换号”循环。依赖下面的冷却池、错误分类、会话重建三项。约 300-450 行 Python + 测试 |
| 会话粘性 | `AccountPool.choose` 先认 `stickyId`（`accounts.ts:807-820`）；`conv.accountId` 绑定会话（`runtime.ts:1252-1258`）。**实测** | 已有会话按 `state['account_id']` 固定（`account_runtime.py:163-171` `session_route`）；新会话走 `store.active()`。**实测** | 等价 | 不移植 | — |
| 新会话分配：LRU / priority / weight | `accounts.ts:640-847`（`AccountPool`，`choose` 在 807-847）：先过滤 enabled、族未冷却、accept；再取最小 priority 档；档内依次比较 `活跃会话数/weight`、`picks/weight`、`lastUsed`（LRU）。priority 1..999、weight 1..100（`accounts.ts:444-460`，`config.ts:179-180`）。测试“priority tiers and proportional weights”通过。**实测** | 新会话一律用“当前账号”，没有优先级、权重、LRU。`prefs.py:70-91` 只存手工标注的 tier（free/pro/ultra），不参与调度。**实测** | 缺负载均衡 | 中 | 账号表加 `priority/weight/enabled` 三列，`select` 保留为“手动置顶/固定”。选择函数约 60 行，可以照搬 D 的打分。schema 迁移约 30 行 |
| 按模型族独立冷却 | `CooldownKey = gemini/claude/gpt-oss/argon`（`accounts.ts:44-50`）。额度耗尽：`exhaustFor`，有 reset 用 reset，否则 `DEFAULT_COOLDOWN_MS = 10min`（`accounts.ts:29,754-758`）。瞬时限流：`retryAfterMs ?? TRANSIENT_COOLDOWN_MS(60s)`（`accounts.ts:35`，`runtime.ts:1314-1331`）。reset/retry 解析：`runtime.ts:2957-2985`（`"retryDelay"`、`retry in 41s`、ISO 时间戳）。非 Ultra 账号的 Argon 单独一个桶（`runtime.ts:1325,1337`）。**实测**。冷却只存在内存 `Map` 里，进程重启后丢失 —— **推断**（`accounts.ts:623-641` 只有内存 Map，没有持久化代码） | 无。**实测** | 全缺 | **高** | 新建 `accounts/cooldown.py`：`{(account_id, family): (until, reason)}`，建议落到 state.db，Hermes 重启后不丢（比 D 更稳）。族映射可复用 `accounts/catalog.py`。约 120 行 |
| 只在“未吐出内容”时换号 | 第一个 chunk 一出就 `emitted = true`；`catch` 里 `if (emitted \|\| attempted.has(id)) throw`（`runtime.ts:1274-1282`）。**实测** | 已有同类语义：`PromptOutcomeUnknown` / `PromptTimedOut` 表示“可能已执行工具，绝不重放”（`acp_client.py:454-476`）。但没用在换号上。**实测** | 判据现成，缺换号分支 | 高（随自动换号一起） | 以“首个 on_text/on_thought/工具事件之前”为界；界后的错误照常上抛。约 20 行 |
| 换号后按权威历史重建 | `failover` → `dropTurn` + `resetSession` + `conv.accountId = undefined`（`runtime.ts:1367-1383`）；`attempt` 在新号上 `planPrompt` 判 rebuild，用 `replayPrompt` 回放 DSH 历史（`runtime.ts:1398-1405,1512-1531`；解锁预算 2.2MB / 未解锁 160KB）。会丢掉 Gemini 隐式缓存。**实测** | `session_handoff.py:1-21,854+` 走另一条路：把 `conversations/<sid>.db`（`sqlite3.backup`）和 `brain/<sid>/` 原子迁到目标号的 HOME，CAS 改绑 state.db，再做用量账本拆分。目标号续用同一条 protobuf 轨迹，前缀逐字节相同，可保住 KV 缓存。只有手动触发。**实测（读码）** | 我们的迁移在缓存和保真上**更好**，差的是自动触发 | 高（复用我们的 handoff，不抄 D 的 replay） | 自动换号直接调 `handoff_session(profile, sid, target, store=...)`。注意：①它要求源会话没有活跃 turn（`_has_active_turn`，`session_handoff.py:668`），自动路径要在本轮 prompt 失败、进程已驱逐之后调用；②源号额度耗尽时迁移本身不访问上游，可行；③迁移失败时退回“新会话 + Hermes 历史转录”。约 80 行编排 + 测试 |
| 池耗尽报错 | `poolExhausted`（`runtime.ts:1746-1784`）：逐账号列出原因（disabled / not entitled / needs verification / parked Nm + last error 截 160 字 / failed this step），带最短剩余冷却作 `providerRetryAfterMs`，错误码 RATE_LIMIT；全部待验证时改报 AUTH。测试 `pool-exhausted` 3 项（未跑通，缺依赖）。**实测（读码）** | 无。上游错误只提取固定标签（`acp_client.py:410-450` `_safe_stderr_hints`，故意不带 URL/原文）。**实测** | 缺 | 中 | 有了冷却池后生成一行汇总，交给 Hermes 的重试/展示层。注意我们“不外泄原文”的约束：reason 只存分类标签和 reset 时间。约 50 行 |
| 失败分类 | `mapError`（`runtime.ts:3073-3090`）和 `isQuotaFailure`（`:2873-2878`）全靠正则：quota/resource exhausted→QUOTA，429/overloaded→RATE_LIMIT，VALIDATION_REQUIRED→AUTH。**实测**。`⚠ RESOURCE_EXHAUSTED (code 429)` 同时命中 quota 和 429，在 mapError 里先判成 QUOTA（10 分钟或到 reset），README 却说按 RATE_LIMIT 处理 —— 两者可能不一致，**推断** | 只有日志标签（`acp_client.py:410-424`）。**实测** | 缺 | 高（前置） | 自己写分类器，并优先用 ACP error `code`/`data` 结构字段，正则兜底；用 agy 1.5.x 的真实报错做回归样本。约 80 行 + 样本测试 |
| 403 VALIDATION_REQUIRED / Verify your account | 识别：`isVerificationFailure`（`runtime.ts:3041-3049`）匹配 code 或正文。待验证标记：`slot.verification = {message,url,at}`（`:1296-1310`，启动失败时在 `:1934-1937`）；标记后 `slotCanServeModel` 返回 false，账号被跳过（`:1203-1206`）。验证链接：只有 Cloud Code 403 带 `validation_url`，并白名单只收 Google 域（`cloudcode.ts:851-916`）；prompt 侧报错不带链接。恢复：池空时对“只被验证挡住”的号强制 `quotaFor(id, true)` 复查一次（`runtime.ts:1259-1270`），设置页「已验证，重新检查」，或重新登录成功后清标记（`:2796`）。全部账号待验证时报 AUTH 并提示去设置页（`:1756-1761`，`:3077-3078`）。**实测（读码）**，测试名见 `verification.test.mjs`（未跑通） | 完全没有（grep `VALIDATION_REQUIRED/verify your account` 为 0）。这类报错现在会以普通失败暴露，我们的标签表里也没有对应 tag。**实测** | 全缺；用户看不出是要去验证 | **高** | ①标签表加 `VALIDATION_REQUIRED`/`verify your account` → `needs_verification`；②账号表加 `verification_at` 列，有值就不调度；③面板显示徽标和「重新检查」按钮，用零轮 `/usage`（`account_runtime.py:212-216`）复查，成功即清除；④链接：我们默认不走 Cloud Code，拿不到 `validation_url`，先给固定说明页，或在复查时从 `/usage` JSON 里找。约 120 行 + 前端 40 行 |
| 内存：只有在服务的账号持有进程、空闲回收 | 每个账号一个 `agy acp` 前置进程，多会话复用；`sweep()` 每 `SWEEP_INTERVAL_MS` 跑一次：没有会话或 turn 的账号进程超过 `idleProcessTtlMs`（默认 180s）就 stop；空闲内存低于 1.5GB 时 TTL 再压低（`runtime.ts:69-71,2703-2741`；`config.ts:188-190`）。**实测（读码）** | 按会话池化：每个池化会话一个 `Connection`（独立 agy 进程），LRU 上限 `_MAX_POOL_ENTRIES = 8`，空闲 TTL 300s，后台 reaper 回收（`acp_client.py:35-37,1991-2135`）；另有 1 个预热进程，只给当前账号的 home（`:2207-2404`）；切号时 `_evict_account_pool` 回收旧号会话和预热（`account_store.py:476-511`）。**实测** | 我们的常驻进程按“会话数”增长（最多 8+1），不按账号数，所以多账号本身不增加内存。缺低内存自适应 | 低 | 可选：加 `os.sysconf` / `vm_stat` 低内存时缩短 TTL，约 20 行。自动换号之后，预热只给“下一个最可能被选中的号”，要和调度器同一套打分，约 15 行 |
| 凭据隔离：方案 | 每个账号独立 `$HOME`；`security create-keychain -p '' <home>/Library/Keychains/login.keychain-db` 加 `set-keychain-settings`（不带 `-t`，永不自动锁）；**不调** `default-keychain -s`（`accounts.ts:567-604`，测试 `ensureLoginKeychain … never touches the default one` 通过，**实测**）。读凭据前先 `unlock-keychain -p ''`，失败回落 token 文件（`credential.ts:58-98`）。Linux 把 `DBUS_SESSION_BUS_ADDRESS` 指向不存在的 socket，迫使 go-keyring 回落文件（`accounts.ts:503`，**实测**测试通过）；Windows 改 `USERPROFILE/APPDATA`。系统账号复用真实钥匙串 | `sandbox-exec` 加 `HOME = CFFIXED_USER_HOME = <managed home>`，`TMPDIR` 私有，`env` 白名单（`account_runtime.py:41-160`）。默认 deny-default 只放行 home 和 workspace；identity-only 模式 `allow default`，但 deny SecurityServer / securityd / secd 的 mach-lookup，以及真实 `~/Library/Keychains`、`~/.gemini`、`agy-accounts`（`:95-113`）。效果：go-keyring 连不上钥匙串，回落到 home 内 0600 文件（磁盘实测见上）。系统路由不进沙箱，有“系统登录漂移”检测（`:180-191`）。**实测** | 路线不同，见下一行 | 不移植主方案 | — |
| 凭据隔离：优劣 | 优：token 仍在钥匙串格式里；Win/Linux 都覆盖；不依赖 sandbox-exec（已标记 deprecated）。劣：①空密码、永不锁，同用户任何进程都能 `unlock-keychain -p ''` 后读出，实际保护强度≈0600 文件 —— **推断**；②`security create-keychain` 默认会把新钥匙串加进**用户搜索列表**，搜索列表存在用户偏好里，而 cfprefs 按真实用户解析而不是 `$HOME`，可能污染本机 `list-keychains`，账号多了以后其他应用查钥匙串时也会遍历到 —— **推断，需实测**（本机未跑过 D 多账号，没能验证）；③“security 按 `$HOME/Library/Keychains` 解析默认钥匙串”依赖未文档化行为，macOS 升级可能失效，届时可能回到弹窗或写进主钥匙串 —— **推断**；④agy 进程本身不在 OS 沙箱里，能读写真实 `~/Library/Keychains` 和其他账号目录（只是不去读）—— **实测（读码，无沙箱）** | 优：内核级隔离，Keychain 的 mach 服务直接拒绝，不可能弹窗，也不可能误写主钥匙串；同时阻止跨账号、读 `~/.gemini`、给外部进程发信号（`account_runtime.py:95-113`）；完全不碰用户钥匙串设置。**实测（读码 + 磁盘）**。劣：①token 是明文文件（0600，目录 0700）；②仅 macOS（`supported()`，`:23-24`）；③`sandbox-exec` 已 deprecated，未来可能被移除；④deny-default 模式下 agy 的工具受限（所以有 identity-only 开关） | 我们隔离更强、无弹窗、零副作用；D 跨平台更好 | 低（只取 Linux D-Bus 这招） | 如果将来支持 Linux：账号进程设 `DBUS_SESSION_BUS_ADDRESS=unix:path=<root>/.no-dbus-session`，再加 bwrap/landlock 等价物。约 10 行加一个平台分支。**不要**引入空密码钥匙串 |
| 登录 UX | 面板内：`beginLogin` 先 `ensureLayout`，在账号 env 下 spawn `agy acp --login`，`readLoginUrl`（45s）把 URL 返给面板；用户粘回 code，`completeLogin` 写进子进程 stdin，等最多 120s，再读邮箱确认（`runtime.ts:2743-2800`）。面板同时给可复制的终端命令 `HOME=… agy acp --login` 作兜底（`accounts.ts:550-553`）。**实测（读码）** | 用 Terminal.app：生成可信 `.command`（`env -i` 加绝对路径），`open -a Terminal`，worker 在 tty 上 exec 沙箱内的 `agy acp --login`；Hermes 拿不到 URL 或 code，只读退出回执，再用独立零轮 `/usage` 和 `google_accounts.json` / 日志核验身份后注册（`login.py:1-21,455-566,639-653,669+`；路由 `login_routes.py:151-193`）。**实测（读码）** | D 不用离开浏览器，远程或无 GUI 也能用；我们必须本机有 GUI Terminal（`status_support`，`login.py:303-313`），但 code 不经过 Hermes 进程，安全面更小 | 中 | 可加“面板内登录”作**可选模式**：在沙箱里用 PTY 跑 `agy acp --login`，只解析 `https://accounts.google.com/` 开头的 URL 返给前端，code 由前端提交、直写 PTY stdin，不落盘不入日志；Terminal 模式保留为默认或兜底。复用现有 attempt / receipt / verify 状态机。约 150-200 行 + 前端 60 行。代价：code 会经过 Hermes HTTP 层，需要在威胁模型里写明 |
| 登录后身份核验 | 读钥匙串或 token 文件里的 email（`id_token_email` / JWT claims，`accounts.ts:83-106`）。**实测** | 读 `google_accounts.json` 或日志行，再加零轮 `/usage` 收据；身份唯一索引 `accounts_identity`，防止同号重复登记（`account_store.py:64-85,647+`）。**实测** | 我们更严格 | 不移植 | — |
| 配置迁移 / 启动写回 | `migrateConfig` 是纯函数且幂等：旧的 `useSystemAccount/systemProfile` 转成 `system: true` 行，`families` 转成 `visibleModels`，并写上 `configVersion = 2`，不降级高版本（`migrate.ts:1-20,235-258`）。启动时只在有变化且设置可写时写回 `accounts + configVersion`，写失败只告警不阻断（`index.ts:80-100`）；面板 `configure` 写回规范化后的账号行（`remote.ts:448-478`）。27 项迁移测试全过。**实测** | 账号元数据在 SQLite（`account_store.py:64-85` 用 `CREATE … IF NOT EXISTS`），没有 schema 版本号；偏好在 `agy-prefs.json`（`prefs.py`），也没有版本号。**实测** | 我们没有版本化迁移；一旦加 priority/weight/env/verification 列就需要 | 中 | 在 state.db 加 `PRAGMA user_version` 和逐版本 `ALTER TABLE`；prefs 加 `version` 字段。约 60 行 + 测试 |
| 账号级 env / 独立代理 | `AccountProfile.env`；`envWithProxy` 一次写齐 8 个代理变量，`NO_PROXY` 强制放行 loopback 保证本地 MCP 桥直连，只接受 http/https/socks5/socks5h（`accounts.ts:266-317`）；隔离变量覆盖用户 env（`HOME` 不能被 env 改写）（`accounts.ts:490-506`）。面板显示 `proxyUrl`。**实测** | 只透传父进程的 `HTTPS_PROXY/HTTP_PROXY/ALL_PROXY/NO_PROXY`（`account_runtime.py:147-151`）；`_proxy_signature` 读全局 env（`acp_client.py:393-396`）。没有按账号设置。另外白名单漏了小写 `https_proxy` 等，签名却包含小写 —— 不一致，**实测** | 缺按账号出口 | 中（多号防关联时是高） | 账号表加 `proxy_url`；`command()` 合成 env 时按账号覆盖，并强制 `NO_PROXY=127.0.0.1,localhost,::1`；`_proxy_signature` 改按账号算，避免池化进程跨代理复用。沙箱里网络规则已经放行 `*:*`，socks 不用改 profile。约 60 行 |
| 账号启停 / 每号模型可见性 | `enabled`、`visibleModels`（只能收窄）；每号从上游目录判断有没有开通（`disabledModels`，`UNKNOWN_MODEL` 时自动记下并换号，`runtime.ts:1283-1291`）。**实测** | 无 enabled；未开通的模型直接报错。**实测** | 缺 | 中 | 随调度器一起：`enabled` 列，加 “UNKNOWN_MODEL → 记入该号 denied 集合 → 换号”。约 40 行 |

## Top 建议（按性价比排序）

1. **自动换号闭环（高）**：错误分类器 → 冷却池（族加 Argon 桶，落盘）→ 首字前换号 → **复用我们的 `session_handoff` 迁移轨迹库**（比 D 的历史回放更省缓存，保真也更好），迁移失败再退回转录重建。这一项消掉多账号最大的体验差距。合计约 600-800 行（含测试）。
2. **VALIDATION_REQUIRED 处理（高，量小）**：识别、账号标记、调度时跳过、面板徽标、「重新检查」（零轮 `/usage`）。约 160 行。不做的话，被风控的号会一直被选中、一直失败。
3. **池耗尽可读报错 + retry-after（中）**：逐号原因加最短冷却，交给 Hermes 的重试层；文案只用分类标签，守住“不外泄原文”。
4. **账号级代理（中）**：`proxy_url` 列，按账号覆盖 env，强制 loopback 走 `NO_PROXY`，进程池签名按账号算。顺手修掉大小写代理变量白名单不一致的问题。
5. **priority/weight/enabled 和版本化 schema 迁移（中）**：调度打分可以照搬 D 的 `choose`；先上 `PRAGMA user_version`，再加列。
6. **面板内登录（中，可选）**：PTY 加 URL 白名单，code 直写 stdin，作为 Terminal.app 之外的第二种模式，解决无 GUI 或远程时登不了的问题。
7. **不移植**：空密码钥匙串方案；D 的历史回放式重建（我们已有更好的轨迹迁移）。

## 风险

- **自动换号与工具副作用**：native 模式下 agy 可能已经执行了工具但还没吐字。D 用“是否已产出 chunk”判断，严格说不够（工具执行可能早于首个 chunk 上报）—— **推断**。我们应以“没收到任何 `tool_call` 或 `session/update`”为界，并沿用 `PromptOutcomeUnknown` 的“绝不重放”语义。
- **自动 handoff 的并发**：`handoff_session` 依赖 turn lease 和跨进程锁（`session_handoff.py:88-170`）。从 turn 内部触发时要先释放本轮 lease，否则会自锁 —— **推断，需要设计时确认**。
- **正则分类会误判**：同一条 `RESOURCE_EXHAUSTED (code 429)` 在 D 里先命中 quota（冷却 10 分钟），和 README 写的“按限流处理”不一致 —— **推断**。我们需要真实报错样本库。
- **冷却只在内存（D）**：重启后会立刻再撞一次满额账号。我们落盘可以避免，但要处理时钟回拨和过期清理。
- **D 钥匙串方案的全局副作用**：`create-keychain` 可能把沙箱钥匙串加进本机用户的搜索列表 —— **推断，未实测**。如果团队要评估这条路，务必在一次性 macOS 用户上验证 `security list-keychains` 的前后变化。
- **我们的 `sandbox-exec` 已 deprecated**：长期需要备选方案（例如 D 那种独立 HOME 加文件回落，再配一个 `deny mach-lookup` 的最小 profile）。现在 token 是 0600 明文文件，备份或同步工具可能把它带出去 —— 建议把 `agy-accounts` 排除出 Time Machine / iCloud。
- **验证链接来源**：我们默认不调 Cloud Code，所以拿不到 `validation_url`。只给通用指引时用户要多一步，不能宣称“一键验证”。



---

## 附录 4-degrade-preflight

# 专题 4：降级线路判定/自动重答、启动预置、引擎模式、提示词处理、测试体系

- 对方：`/tmp/rev/dsh-plugin-bundle/dsh-llm-antigravity-acp`（DSH 插件 v0.4.0，TS）
- 我们：`~/.hermes/plugins/agy-acp-spike`（Hermes 插件 v0.4.6，`plugin.yaml:3`，Python）
- 审查时间：2026-12-04；本机 `agy --version` = 1.5.23（实测）
- 标注：**实测** = 读了源码行或在本机跑命令验证过；**推断** = 由代码/文档推理，未运行验证
- 全程只读，未改任何源码

## 0. 对任务说明的几处更正（实测）

1. "≥2 类才判降级"不完全准确：`context_truncated`（128K 截断）**单独命中就判降级**；只有其他 4 类信号需要同一步至少命中 2 类（`src/usage-db.ts:792-798`，README:99）。
2. `run-fingerprint.ts` 跟降级判定无关。它只算插件构建摘要和 `agy` 二进制 SHA-256，用于诊断日志（`src/run-fingerprint.ts:1-113`，`src/runtime.ts:1916-1920`）。五类信号的实现在 `src/usage-db.ts:96-136, 640-809`。
3. 我们的 `tests/` 下是 **9 个** `test_*.py`（另有 `__init__.py`），共 168 个 `def test_`，不是 11 个。
4. 对方 README:33 写的是"不修改官方二进制"，但 `autoPatch` 默认为 `true`（`src/config.ts:185`，README:164），会对 `agy` 做 `--in-place` 补丁（`src/preflight.ts:400`）。文档和默认行为互相矛盾。

## 1. 对比表

| 能力 | 对方实现(文件:行) | 我们现状(文件:行) | 差距 | 移植价值 | 移植要点与估算改动量 |
|---|---|---|---|---|---|
| 降级指纹：五类信号 | `usage-db.ts:661-809` `evaluateDegradeFingerprint`：F1 128K 截断（127,950–128,000 且 cwm≥140K/上步≥140K/块对齐，+5，单独即降级）；F2 同会话缓存断崖（上步 cache≥16K→0、掉≥2K、排除压缩，+4）；F3 wall 解码过快（输出≥350，族上限 `DEFAULT_FAST_DECODE_WALL_TPS` H330/N175/C130/A120，`:131-136`，+2）；F4 2048 块缓存（≥4096 且整除 2048，+2，连续 +3）；F5 High/XHigh/Max 零思考（+2/+3）。只评估 Gemini 4 旗舰（`:647-659` 正则 `/argon\|carbon\|hydrogen\|neon/i`）。滚动状态在 `route-health.ts:56-266`。数据来自会话库 `gen_metadata` protobuf（`usage-db.ts:4, 188-190, 443, 514-632`）【实测】 | 完全没有：grep `degrad\|fingerprint\|gen_metadata\|context_truncated` 在非测试代码中只命中无关内容（host_shim 降级钩子等）。只有 ACP `usage_update` 的上下文占用（`core/native_usage.py:1-19`，`core/adapter.py:1192`，`core/acp_client.py:1480`）【实测】。数据源可用：托管账号会话库 `~/.hermes/agy-accounts/homes/<id>/.gemini/antigravity-cli/conversations/<sid>.db` 含 `steps`、`gen_metadata` 表（样本 13 行）【实测】 | 缺整套 gen_metadata 解码与指纹 | 中（只做观测） | ① 移植 protobuf 解码（`decodeGenMetadata` / `decodeStepMetadata`，约 250 行 TS → 约 200 行 Py），用 `sqlite3` 以 `?immutable=1`/`mode=ro` 读，不碰 agy 写入。② `evaluate` 是纯函数，约 150 行，直接翻译。③ 族匹配要收紧为 `^gemini-4-`：我们 catalog 里有 `gemini-pro-orchestrator-neon/-argon`（`accounts/catalog.py:393`），原正则会把它误判为旗舰【推断】。④ 族上限是对方用自己 App 60 天 p99 定的，应先用我们本地库重新标定【推断】。合计约 400–500 行 + 测试 |
| 自动重答（拒收→重试→回放） | `runtime.ts:2296-2330` 回答结束时判定，`2565-2582` 工具调用前判定。命中即以 `DEGRADED_ROUTE` 失败（`conversation.ts:203-216`，`adapter.ts:16` 列为可重试），由 DSH 重试层重跑。同会话最多 2 次（`runtime.ts:87`），发 `REROLL_CONTINUATION_PROMPT`（`:103`，对模型说"上游把上次回答分到了降级节点"）；之后换新会话，系统提示前加 `[reanswer:tag:n]`，用来打散上游 2048 块前缀缓存，并全量回放历史（`:1603-1635`）。预算：同请求 4 次、同用户轮 4 次（`:73-81, 2622-2631`）。`degradeAction`：observe/truncation(默认)/legacy（`config.ts:48-62`，`runtime.ts:2599-2614`）【实测】 | 无。我们的 `run_turn` 出错时返回 `{"error": _explain(exc)}`（`core/adapter.py:1166, 1684, 1997`），没看到"可重试降级"错误码【实测】；Hermes 宿主是否有请求级重试层【推断：未核实】 | 缺判定、缺拒收、缺重试编排 | 低～中；`legacy` 档与缓存打散标记 **不移植** | 只建议做 truncation 档：命中 128K 截断时，在状态栏/回答尾部标注"上游截断，模型未看到完整上下文"，并给一个手动"重答"入口（复用我们的 watermark 回放 `core/host_context.py:22, 57-63`）。不做自动 reroll，也不加 `[reanswer:]` 标记：这是为躲开上游路由/缓存而刻意改请求，属于干扰服务的灰区，还会放大配额消耗。若做手动版约 150 行；完整自动版约 600 行，而且要改宿主重试层 |
| 构建 / 二进制指纹日志 | `run-fingerprint.ts:38-112` 插件 .js 摘要 + agy SHA-256（按 mtime/size 缓存）；启动日志打印 `plugin=… agy=… sha256:… engineMode degradeAction promptCloak argv`（`runtime.ts:1916-1920`）【实测】 | 有 `agy acp metrics` 日志（`core/acp_client.py:2893`），未见二进制摘要【实测 grep；可能有遗漏】 | 缺可复现的运行身份 | 中 | 启动时记一次 `~/.gemini/bin/agy` 的 sha256 + 版本 + argv（约 40 行）。还能顺带做合规自检：二进制摘要和官方发布不一致时告警（防止被别的工具静默打过补丁）【推断】 |
| 预置 settings.json | `preflight.ts:345-371`：两处 settings.json 写入 `model`（默认 `Gemini 4 Hydrogen (High)`，并把 Argon 改掉）、`contextWindow` 默认 `512K`、`useG1Credits`、`toolPermission: request-review`、`agentMode: ''`（`:23-26`）【实测】 | 不预置。托管 home 由 `agy` 登录生成，实测两个 home 的 `.gemini/antigravity-cli/` 下都**没有** settings.json【实测】 | 托管账号的默认模型/窗口不跟随宿主设置 | 低～中 | 不要照搬对方的硬编码默认值。改为把宿主 `~/.gemini/antigravity-cli/settings.json` 里白名单内的键（model、contextWindow、useG1Credits）同步到托管 home，并保留 agy 已写入的其他键。约 30–50 行。`512K` 在未解锁的二进制上是否生效存疑：对方注释说未解锁时强制 256K（`preflight.ts:27-28`）【推断】 |
| default-cli-project.json | `preflight.ts:284-298`，缺失时写 `{id:'default-cli-project',name:'CLI Project',projectResources:{}}`，已有的有效记录保留【实测】 | 不预置，但实测两个托管 home 都已有 `.gemini/config/projects/default-cli-project.json`（agy 自己生成），宿主 `~/.gemini/config/projects/` 也有；日志与 cli.log 中 `project_store_get_file_missing` 命中 0 次【实测】 | 我们当前没有这个问题 | 低 | 可选的防御性补齐：仅在缺失时写入，约 10 行。对方用 `--app-data-dir agy` 自建目录才需要这一步，我们的布局不需要【推断】 |
| onboarding.json | `preflight.ts:300-313`，写入 `consumerOnboardingComplete/onboardingComplete: true`【实测】 | 不预置。实测两个托管 home 的 onboarding.json 三项全为 `false`，但 ACP 会话正常产出 `gen_metadata`，说明 `agy acp` 不受阻塞【实测】 | 无功能差距 | 低（不建议） | 不移植：没有收益，而且伪造"已完成 onboarding"可能绕过官方首次使用时的条款/说明流程，合规上不划算【推断】 |
| useAiCredits 同步 | `preflight.ts:315-343` 读宿主 `~/.gemini/config/config.json` 的 `userSettings.useAiCredits`，写进隔离 home 的 config.json；settings.json 的 `useG1Credits` 按 本地→宿主 CLI→宿主 config 回退（`:355-364`）【实测】 | 无（grep `useAiCredits\|useG1Credits` 0 命中）。宿主当前为 `"useAiCredits": false`【实测】 | 托管账号可能不继承用户"不用 AI Credits"的选择 | 中 | 这关系到用户的钱，建议移植：只读宿主值，按键合并写入托管 home，不覆盖其他字段；约 30 行 + 1 个测试。托管 home 没有该键时 agy 的默认值是什么，未核实【推断】 |
| autoPatch（agy-patch.py 上下文解锁，Gate 4A/4B） | `preflight.ts:373-408`：dry-run → `--in-place` 改写官方二进制 → 再验证；默认开启（`config.ts:185`），脚本默认在 `~/.gemini/antigravity/tools/agy-patch.py`（`:426-432`）。解锁后回放预算从 160KB 提到 2.2MB（`history.ts:26-33`），窗口从 256K 提到 1,048,576（`preflight.ts:28-30`，README:89）【实测】 | 无；本机也没有该脚本（`~/.gemini/antigravity/tools/` 不存在）【实测】 | — | **不移植** | 现行 §6(b) 明确禁止 "modifying or bypassing the Antigravity runtime"（https://antigravity.google/terms ，已读原文）。原地补丁属于直接违规，后果是 Antigravity 访问被暂停（可申诉）。另外补丁后二进制摘要改变，也更容易被识别【推断】 |
| engineMode native / bridge | native：agy 原样启动、保留内置工具，DSH 只经 MCP 挂不重叠工具（README:39-54）。bridge：生成 `dsh-bridge` agent，`tools: []` + `excludeDefaultComponents: true`，并写入冒充 Antigravity 的 `<identity>` 段（`preflight.ts:220-253`），argv 加 `--agent dsh-bridge`（`runtime.ts:1895`）【实测】 | 架构上等同对方 native：保留 agy 内置工具，宿主工具经 HTTP MCP 挂载（`core/acp_client.py:562-563` `--process-per-session`；`:556-561` `--include-default-customizations=false`）【实测】 | 无 bridge | native 已具备；bridge **不移植** | bridge 关掉官方工具、去掉官方系统提示，把 agy 变成外部 agent 循环的推理后端，正好落在 §6(b) "repurposing the Antigravity harness to act as a raw model proxy for an external agent loop" 的禁止范围；冒充官方 identity 还会加重风险 |
| clientInfo / User-Agent | native：`clientInfo={name:'deepseek-harness', version:插件版本}`，不传 `--override_user_agent_name`；bridge：`name:'antigravity'`、版本取 agy 版本（回退 1.5.5），并加 `--override_user_agent_name antigravity`（`runtime.ts:94-99, 1898, 1906-1907`；`acp-process.ts:196`；README:25,33）【实测】 | `clientInfo={'name':'zed','version':'0.2.0'}`（`core/acp_client.py:1188`），即**冒充 Zed 编辑器**；不传 UA 覆盖（argv 见 `:553-565`）【实测】 | 对方 native 用真实名称，我们用的是冒名 | **高（反向移植：学 native 的做法）** | 改为真实标识，例如 `{'name':'hermes-agy-acp','version':<plugin.yaml 版本>}`，约 3 行 + 1 个测试。对方 README:33 实测 agy 1.5.5 对任意名称都下发全部模型，所以改名不影响功能【推断：我们的 1.5.23 需复测一次 `session/new` 模型列表】。这里和我们的品牌清洗有冲突，见风险 R3 |
| promptCloak（零宽字符混淆 + 特征句改写） | `history.ts:110-157`：保护代码/路径/标签，在 5 字母及以上的英文散文词第 3 个字母后插 U+200B；`sanitizeSystemPrompt` 改写 5 句已知的上游特征句（注释原话："The English sentence is an upstream fingerprint"，`:140-157`）。只在 bridge 生效、默认开（`runtime.ts:424-426`，`config.ts:206`）【实测】 | 没有零宽混淆。但有**同类机制**：`_strip_brand_keywords` 把 hermes/agy-acp/conduit/hindsight 等宿主品牌词换成 host/client（`core/host_context.py:78-124`），作用在 systemPrompt.append 全文和 extra（`:774-777`），并有专门的守卫测试 `tests/test_outbound_brand_hygiene.py:1-6`【实测】 | — | **不移植** | 零宽字符的唯一目的是让上游的精确字符串匹配失效，属于规避检测；一旦被识别为规避，处境比如实申报更糟。它还会损害模型的理解和分词（插零宽字符的英文更难懂、更费 token）【推断】。我们自己的品牌清洗也要按同一标准复审（R3） |
| native 工具执行指引 | `history.ts:445-470`（第 456 行）：优先 `read_file`（大文件用 `StartLine/EndLine`）；只读 `run_command` 拆成单条并行，不用 `; && \|\|`/heredoc 串联；短命令设 `WaitMsBeforeAsync: 10000`，减少 `manage_task` 轮询；网络/远程挂载路径用单次精准检索。另有隔离 `$HOME` 提示（`:449-452`）、MCP 补充工具说明（`:457-458`）【实测】 | 无（grep `WaitMsBeforeAsync` 0 命中）。我们 append 的内容是 SOUL 人设、GEMINI.md、核心记忆、技能索引（`core/host_context.py:65-75, 740-779`），传输由 `core/session_instructions.py:78-102` 负责。我们的托管账号同样把 `HOME` 重定向到隔离目录（`accounts/account_runtime.py:41-120`），但没告诉模型【实测】 | 缺效率指引和隔离 HOME 提示 | **中～高** | 在 `host_context` 的 append 里加 3–4 行固定指引（约 15 行代码）。这是针对官方工具的使用建议，属于条款允许的 "supported prompt extensions"，风险很低。先在 1.5.23 上用一次探针确认参数名（`WaitMsBeforeAsync`、`StartLine`）存在，以 `tool_call` 的 rawInput 为准【推断】。`manage_task` 轮询本来就是我们活动流里可见的工具（`features/activity.py:94, 468`），可以作为前后对比指标 |
| 系统提示投递方式 | 首轮用 `_meta.antigravity.systemPrompt.append`，首轮 AGENTS.md 提升为 `<user_rules>`，之后的变化以 `<system_update>` 走历史（README:31；`history.ts:176-198, 478-505`）【实测】 | 每次 new/resume 都按能力协商带上 append（实测证明 1.5.19 resume 不带 append 会清空，重发是幂等的）；无该能力时退回一次性文本块（`core/session_instructions.py:1-102`）；首次交付后内容冻结到 sidecar，保 KV 缓存（`core/host_context.py:786-790`）【实测】 | 我们更严谨 | — | 无需移植。可借鉴的一点：`<system_update>` 增量机制，用于会话中途规则变化（我们目前是冻结）【推断】 |
| 测试夹具 fake-agy | `tests/fake-agy.mjs`（668 行）：通过 stdio 讲 ACP v1，连接会话的 HTTP MCP；支持 `session/load`；指令有 CALL/PCALL/GATEDCALL（写真实 gen_metadata）/QUOTA/RATELIMIT/VERIFY/MAXTOK 等 20 余种；`FAKE_AGY_PLAN` 按进程内第 n 次 prompt 回放脚本；`FAKE_AGY_LIFECYCLE/ARGV/INIT/MCP` 记录到 JSONL（`:1-91`）。配套用例：degrade-fingerprint 10 个、degrade-policy P1–P10、auto-regenerate C1–C9、prompt-cloak 8 个【实测】 | 没有协议级假 agy。`subprocess.Popen` 用 `_DummyProc`/`fake_popen` 打桩（`tests/test_runtime_and_bridge.py:142-205`），连接层用 `_FakeConn`（`:1696-1712`）；9 个文件共 168 个用例【实测】 | 缺端到端的协议/进程级回归 | **高** | 写 `tests/fake_agy.py`（约 400–600 行）：实现 initialize（可开关 `systemPrompt.append` 能力）、session/new·resume·load·prompt·cancel、session/update 流（message/thought/tool_call/usage_update）、request_permission、JSON-RPC 错误注入（配额/429/验证），并按环境变量把 argv/initialize/会话生命周期写到 JSONL；可选写入 gen_metadata 测试库。用它补 10–15 个端到端用例：append 在 resume 时重发、品牌/clientInfo 出站内容、权限卡、取消、压缩后回放、多账号 argv |

## 2. Top 建议（按性价比排序）

1. **把 clientInfo 从 `zed` 改成真实标识**（高；约 3 行 + 测试）。冒充别家客户端没有功能收益，却是最容易被认定为"规避识别"的点。改完复测一次 1.5.23 的模型下发【实测现状 / 推断影响】。
2. **写协议级 fake agy 夹具**（高；约 500 行 + 10–15 用例）。后续每一项改动（包括第 1、3、4 条）都要靠它做回归。
3. **加 native 工具效率指引和隔离 HOME 提示**（中高；约 15 行）。纯提示层改动，合规风险低，预期能减少 `manage_task` 轮询和串联命令带来的审批/失败【推断，需上线前后对比】。
4. **useAiCredits / settings 白名单从宿主同步到托管 home**（中；约 50 行）。防止托管账号在用户不知情时花 AI Credits【推断】。
5. **只做观测型降级指纹**（中；约 450 行）。先只记录、只展示，并且只把 `context_truncated` 作为"上游截断"提示给用户，配一个手动重答入口。阈值用本地数据重新标定后再考虑更多信号。
6. **启动时记录 agy 二进制摘要**（中；约 40 行）。既用于诊断，也做合规自检（检测二进制是否被改过）。
7. 明确**不移植**：autoPatch/agy-patch.py、bridge 模式（tools:[] + 冒充 identity）、promptCloak 零宽混淆与特征句改写、`[reanswer:]` 缓存打散标记、自动 reroll 的 legacy 档、伪造 onboarding 完成状态。

## 3. 风险（含 ToS / 封号）

- **R1 修改官方二进制（最高）**：现行 §6(b) 原文："modifying or bypassing the Antigravity runtime, or repurposing the Antigravity harness to act as a raw model proxy for an external agent loop or inference backend" 为禁止行为；违规后果是 "suspension of your Antigravity access with an appeal path"，不影响 Google 主账号（https://antigravity.google/terms ，2026-12-04 读取）。对方 autoPatch 默认开启，直接触犯这一条【实测条款原文 + 实测代码】。
- **R2 raw model proxy**：bridge 模式关掉官方工具和官方系统提示、由外部框架执行全部工具，符合"raw model proxy for an external agent loop"的描述。我们是 native 式架构，保留 agy 内置工具和官方提示，同一条款明确允许"wrapping it with a third-party user interface (e.g., via agent client protocol)… MCP servers, skills, rules… supported prompt extensions"【实测条款；对我们的定性为推断】。
- **R3 规避检测（我们自己也有）**：零宽字符混淆和特征句改写的目的就是躲开上游的精确匹配，不建议移植。同一逻辑下，我们的 `clientInfo: zed`（`core/acp_client.py:1188`）和出站品牌清洗 `_strip_brand_keywords`（`core/host_context.py:78-124, 774-777`，有守卫测试 `tests/test_outbound_brand_hygiene.py`）都在弱化或隐藏宿主身份，属于同一风险类别。建议复审：如果清洗只是为了减少无关品牌噪声，可以保留，但应停止冒充 Zed；如果目的是让上游认不出 Hermes，应当移除【实测代码；动机为推断】。
- **R4 框架人设/历史包裹（灰区）**：antigravity-cli#1542 官方协作者在 2026-11-17 答复：Hermes 这类外层框架用自己的人设/系统提示、序列化工具定义和框架管理的历史去包裹用户消息，在 consumer oauth-personal 下越界，可能被自动风控限速或停用；建议改用 `gemini-api-key`，或做"只发原始用户输入、工具走 ACP mcpServers"的薄客户端（https://github.com/google-antigravity/antigravity-cli/issues/1542 ）。条款在 2026-12-01 改写后，已明确允许 ACP 第三方 UI 和 "supported prompt extensions"。我们用的是经能力协商的 `systemPrompt.append` 扩展，工具走 MCP，较为贴近允许范围；但 SOUL.md 人设、记忆注入和 watermark 历史回放（`core/host_context.py:65-75, 740-779`）仍是最容易被认定为"框架包裹"的部分。建议：人设尽量缩到"规则"性质，历史回放只在 agy 会话确实丢失时触发（现状基本如此）【条款与 issue 为实测；对我们的定性为推断】。
- **R5 自动重答放大配额**：对方每个请求最多 4 次 + 每用户轮最多 4 次重答，每次全量回放可达 2.2MB，会成倍消耗配额。加上缓存打散标记，看起来像在对抗上游路由，容易触发风控【推断】。
- **R6 指纹误判**：族上限和各项阈值来自对方自己 App 的 60 天数据（`usage-db.ts:126-136`）；模型族正则会误判我们 catalog 中的 orchestrator-neon/argon。直接搬用会产生误报【推断】。
- **R7 伪造 onboarding**：把 onboarding 写成"已完成"可能跳过官方首次使用时的条款展示；我们实测不需要这样做，没有必要承担这个风险【推断】。
- 相关但不属于本专题：官方 FAQ 和 §6(c) 都涉及账号共享/池化与"自动换号"。我们的多账号轮换应在账号专题里单独评估【推断】。
