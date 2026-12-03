# 手机业务协议与 App Server v4 的字段转换

本文是获准接入一台电脑后，手机会话读写的**拟议转换规格**。手机列给出现有调用方要读写的字段，v4 列给出 App Server 已有的线协议。下文约定的复合标识、排序和组页方式属于转换方案。Android 和 iOS 可以用同一组报文验收。[手机 Schema](mobile-protocol/mobile.schema.json) · [v4 Schema](mobile-protocol/appserver.schema.json) · [成对报文和时序](mobile-protocol/traces.json) · [生命周期需求](mobile-remote-lifecycle.md)

## 1. 规格的读法

基础和扩展 JSON Schema 按 Draft 2020-12 编写。它们描述本次可转换的会话协议子集，每个 `$defs` 命名一种请求、回复、通知或数据结构。例如，手机 `LoadReply` 的 `result.messages[]` 引用 `Message`，其 `parts[]` 引用 `Part`。v4 的 `DisplayReply` 接受正式产品事件和显示摘要。选择回复 Schema 时要用同一连接上先前的请求方法和 ID。单凭 `{result:{}}` 无法辨别是哪种操作。

`required` 列出必填字段；其余已列字段可以省略。只有类型明确列出 `null` 才可发送空值，空数组是已知的空集合。Schema 是本次转换的输入/输出范围；真实端点新增的事件或可选扩展可能落在范围之外。遇到覆盖范围外的可见内容或必填语义，应报告该操作不完整。不得把它转换成一次成功的空读取。所有样例的目录、标识、时间和正文均为虚构值。[App Server 协议](../../../crates/dim-app-server/src/protocol.rs) · [产品事件及显示通知](../../../crates/dim-app-server/src/tree_protocol.rs) · [JSON Schema](https://json-schema.org/draft/2020-12)

### 共用约定

- `S` 指目标电脑选定的 Session，`B` 指该 Session 当前显示的分支。手机业务帧只带 Session 身份时，转换方须通过此次附加保存 B。新开、切换、重连要重新确认。手机的缓存和所有待处理操作同时区分账号、已认证设备、S 和 B。
- 下文的 `K(...)` 是字符串数组的紧凑 JSON 编码，按给定顺序，无空白，保留字符串大小写。它用于构造手机可往返的标识，例如 `K(S,B,"assistant",request_id)`。协议接收方把整个结果当作字符串。转换方解码后还须核对当前授权、目标和已知记录。JSON-RPC 的 `id` 只在各自连接内关联请求和回复。
- `time(ms)` 将服务端 Unix 毫秒转为 UTC ISO 8601，保留三位小数。`order(sequence)` 是十进制序号左补零至 16 位，保持手机按字符串排序和 v4 按安全整数排序一致。手机原有读者可比较其他格式的排序键。本规格的手机 Schema 校验由 v4 转出的消息，其 `orderKey` 限定为 16 个 ASCII 十进制数字。同一页按 `(orderKey,messageId)` 升序。数据库行号、手机时钟和到达顺序都不能重建这种顺序。
- RCP 承担已认证设备间的连接，`terminalTransport` 打开原生业务流。普通 v4 帧使用 NDJSON，字节块可跨帧或包含多帧。每条新业务连接先 `hello`，以返回的 `protocolVersion/features` 判定内置能力。插件动作还要查询所附加 Session 的 `session.methods.result.methods[].name`。收到授权、拿到业务连接和一次输入成功各有独立的回执。[原生共享](../remote-sharing.md) · [原生业务流](native-terminal-targets.md)

## 2. 列表、首次打开和翻页

| 手机目标或请求字段 | v4 来源或去向 | 转换条件及缺口 |
| --- | --- | --- |
| `session.list.params.limit/cursor` | `session.catalog.params.limit/cursor` | 相同目标与筛选下沿用返回的游标。已选择工作区时，将已解析的目标目录填入 `cwd`。工作区散列不能当路径传入。 |
| `session.list.params.excludeAcp` | `withAcpSessions` | 取反，省略 excludeAcp 时仍允许 ACP。withPreview=true 会过滤没有预览的会话，包括尚无第一条消息的新会话；普通目录省略它。关闭、内部、自动化会话的范围各自确定，翻页固定全部筛选。 |
| `result.sessions[].source` | `sessions[].origin` | `acp → acp`，`automation → scheduled`。对 `client`、`internal`、`unknown` 或缺失的来源，省略 source。目录范围需要包含计划任务时，查询显式传 `withAutomationSessions:true`。 |
| `result.sessions[].id/title/createdAt/updatedAt` | `sessions[].sessionId/title/createdAt/updatedAt` | ID 原样，时间用 `time`。列表活动时间亦可用于 `activityAt`。手机 title 必填，未生成标题时采用手机约定的 New session 显示值；目录路径不作标题。 |
| `lifecycle/executionStatus/pendingInteraction` | `closed/running/pendingApprovalCount/pendingQuestionCount` 及当前分支状态 | 手机 archived 表示会话已经结束，进入只读。v4 closed 仅表示本次服务进程关闭过此会话，重启后可清除。可确定仍开放的会话给 active；仅有进程关闭标记时，完整手机目录行缺少必填的生命周期事实，应报告此范围无法完整转换。已知待审批→waiting_permission，其次待答→waiting_user，其次已知 stopping、running，再是已确认 idle。waiting_permission 或 waiting_user 时给 pendingInteraction:true。待办计数属于其报告的范围，不能据此给其他分支标状态。清单未知不可判 idle。paused 需要独立状态。 |
| `preview/selectedProviderId/selectedModelId` | `preview`、选中分支 `session.model.get.result.configuration` | 预览有值才传。当前选择使用已采用的模型，展示 provider 优先用 `catalogProviderId`，否则用 `model.providerId`；模型为 `model.modelId`。目录中的创建模型不一定是当前配置。 |
| `result.hasMore/nextCursor` | `session.catalog.result.nextCursor` | 有任一手机筛选或分页参数时返回分页形态：有游标给 true 和 nextCursor，末页给 false 并省略游标。手机省略 params 或传 {} 请求完整列表。视图一致或调用方只按 ID 合并时，固定筛选逐页读至末页，按会话 ID 合并再回 {sessions}。对于会整表替换的旧端，若视图可变且读到续页，返回可重读错误。游标重复或读取预算耗尽也返回读取错误。过期游标从相同筛选的首页重新开始。 |
| `session.load.params.sessionId` | `session.attach.params.sessionId`，再以 S、B 调用 `session.history.display` 或 `session.history` | 同时支持 display/detail 才在 attach 传 `display:true`。attach 成功后取 `defaultBranch.branchId`。首次向后读**省略 through**，由这次历史读取取得安装订阅以后的固定上界 H。 |
| `load.result.messages` 与 `load_older.result.messages` | 显示页 `result.items[]` 或原始页 `result.events[]` | 按第 3 节生成完整消息。首屏回复先于该页以后的手机实时通知；翻旧页不切换订阅。仅经确认的空会话返回空页。 |
| `result.hasMore/beforeMessageId` → 下一次 `params.beforeMessageId` | 页模式、H、排他 `nextBefore` | 手机旧页协议要求有下一页时当前页非空，且 `beforeMessageId == messages[0].messageId`。转换方按当前读取和首条消息标识保存真实 v4 边界。再次收到该消息标识时取回 H 和 `nextBefore`，原样传回 v4。重连后失去对应关系则刷新首屏，不解析消息标识来猜序号。 |
| `load.result.session/access/historySource` | 当前目录行、独立的读写准入和事实来源 | session 按列表规则。协商 session_load_summary_v1 后，session 必填，id 必须等于所请求的 S。协商 session_read_access_v1 后的 readAccess:true 要求同时返回 access 和 historySource；即使未要求，这两字段也成对出现。只读原因取实际准入，来源按实际读取路径选 live_owner 或 persisted。翻旧页可携带同一 readAccess，但 OlderReply 只承诺历史和分页字段。写权限另行判定。没有持有者或持久化来源证明时不造 `heldBy/historySource`。 |

目录字段、筛选和来源分别见 [v4 会话目录](../appserver/session-catalog.md) 和 [会话创建来源](../appserver/session-classification.md#31-the-origin)。

**初读交接。** 先装好本地通知处理器。假设 attach 捕获 B 的位置 40，事件 41 在服务端安装监听前提交，因此没有 41 的通知。attach 成功后的历史读返回 H=42。42 的通知与历史重复，43 的通知在读取期间到达。先按历史渲染 41、42，再释放 43。对同一分支同一事件 ID 只应用一次。分支控制状态、可替换预览和待办清单各自有交接点，不能按 H 一起过滤。[订阅安装顺序](../../../crates/dim-app-server/src/connection/subscription.rs) · [读取上界](../../../crates/dim-app-server/src/connection/tree.rs)

**旧页边界。** transcript 显示读协商 `tail:true,transcript:true`，向前翻页固定 H，transcript 页的 nextAfter 始终等于 H；nextBefore 才是下一次向前读的排他边界。普通 `latestTurn` 的 `done` 只结束当前轮窗口，仍可能有更早的分支历史。同一助手消息横跨两页时，按请求身份合并，保持已经返回的完整消息和排序键稳定。保留手机线协议时，出页前需要向前补到消息边界，持有未出页片段；过滤后没有可见消息时也要继续有界读取。达到读取预算而无法确认完整一行或有效续页时，返回可重试的读取失败。原生手机数据模型可直接保留部分消息和分支游标。[显示分页](../appserver/session-display-read.md) · [有界历史](../appserver/session-history-window.md)

## 3. 每个消息字段从哪里来

下表的 `e` 是已提交事件，`d=e.data`。先选定 S、B 和显示范围。带 `parent_call_id` 的子执行事实归到对应调用；根聊天的行和控制按钮只使用根执行事实。普通手机消息没有可表示独立子执行流的字段。

| 手机 `messages[]` 目标字段 | 来源、归组及转换 |
| --- | --- |
| 用户行 `messageId/role/clientMessageId` | 对含用户内容的 `input/message`，用 `K(S,B,"user",e.id)`、常量 `user`、可选 `d.submission_id`。手机生成的 UUID 可直接回显；若本地保存了标识对应表须还原手机原值，缺省时不补造 clientMessageId。`input/consumed.data.input_id` 指向原输入，只改变消费状态。仅含内部 `blocks` 的输入不产生用户行。 |
| 用户行 `parts[]` | 按 `d.user.content[]` 的原始下标识别作者。首块即使以运行时标签开头也保留。后续文本中由 owner 的 runtime_context(index,text) 识别的注入上下文跳过，其余保留原序。`{type:"text",text}` 原样进入同类型 part。图像仅在手机拥有同一可读取内容时转换 `source`，服务端路径或原生 fileId 不能直接成为可下载的手机文件引用。 |
| 助手行 `messageId/role` | 同一 `d.request_id` 的正文、思考和工具使用归入 `K(S,B,"assistant",d.request_id)`，role=assistant。不同模型请求独立成行。一次 turn 可包含多个请求。 |
| 助手行 `parts[].text/thinking` | `step/text.data.delta` 追加到相邻 text 块；`step/thinking.data.delta` 追加到相邻 thinking 块的 `thinking`。流中切换类型或插入工具后新开对应块；不按字符串内容去重。 |
| 工具调用 `parts[].{type,id,name,input}` | `step/tool-use.data.call` 或正式 `step/tool-call.data.calls[]` → tool_use。`id=K(S,B,"call",d.request_id,call.id)`，name、input 取完整调用。两种事实描述同一调用时只产生一个 part，按首次完整调用定位。只有 `step/tool-use-start` 时参数仍未完成。 |
| 工具结果行及 `parts[].tool_use_id/content/structuredContent/is_error` | 每个 `step/tool-result` 得到 `K(S,B,"result",e.id)`，role=tool_result。保持 `d.results[]` 顺序，以同一请求及 `call_id` 派生 tool_use_id。复制 `result.content/structuredContent/isError` 到对应字段，保留可传输的内容块。通过 `call_event_id` 关联已分派的批次；无该字段时工具可能从未启动。 |
| 每行 `orderKey/createdAt/updatedAt` | 用户行和结果行取 e。助手行取首个贡献可见 part 的事件生成 orderKey 和 createdAt，用最后一次实际修改 part 的事件生成 updatedAt。仅重复分派相同调用不更新时间。 |
| `metadata/transcript/workStartedAt` 与独立快照 | 只在有相同语义的来源时填。计时、工作流、压缩检查点和预览不共享聊天行的排序键。`display/compaction` 是摘要，保留在单独显示位置，没有手机锚点时省略对应可选扩展。 |

输入被受理、入队和被模型采用分别可见。input/applied 记录对输入应用的模式，input/consumed 才表示消费。input/withdraw 发起撤回，input/deleted 确认移除；均以 input_id 连接原输入。删除不抹去原受理回执。若手机已显示该输入而缺少撤回通知，用权威队列或重新载入的投影核对其状态；只看到不完整窗口时，不推断它已经执行。ProductEvent 中只描述外层的其他已知事件由各自 owner 解释，不将任意 data 当作消息内容。[运行时文本识别](../../../crates/dim-agent-types/src/markup.rs)

**实时输出。** `event/message:user.params.message` 与同一用户历史行完全相同。event/text:delta 取正式 d.delta 和对应助手行的 messageId。Android 与 iOS 都按会话暂存 event/thinking:delta，解码时没有使用可选的 messageId。只有当前会话能唯一归属到一个助手请求时才发送实时思考；多个请求交错或归属未知时，暂缓这部分实时输出，从按 request_id 重建的历史显示。手机直接使用 v4 时还可显示 `session.model.progress`。它没有事件序号，每次替换上一次预览。按请求累计的 `textOffset/thinkingOffset` 单位是 Unicode 标量。已有前缀长度 P、预览起点 O 时，若 O≤P，仅显示从 P−O 起剩余的预览尾部；若 O>P，等正式内容补足缺口。断线即丢弃预览。绝不能把可替换预览当作永久追加的手机 delta。[通知结构](../../../crates/dim-app-server/src/tree_protocol.rs)

**运行和工具通知。** `turn/start|end.data.turn_id` 分别生成同一 `K(S,B,"run",turn_id)` 的 `event/run:started|ended`。工具真正开始执行的 `step/tool-start` 用批次找到调用名和完整参数，手机 `event/tool:started` 取上表的 callId、toolName，toolInput 为紧凑 JSON。step/tool-completed 是单次调用的完成事实，后续 step/tool-result 批次也可含同一结果。用同一请求和调用 ID 只发一次终态通知；持久结果行取批次。结果按 `result.isError` 选择 completed 或 failed，文本原样填 result 或 error，结构化内容按 JSON 字符串传给只收字符串的通知。调用信息未知时须补读原批次；不能把模型开始生成参数的通知当作工具已经执行。`ask_user` 在控制卡模式下只交付第 5 节的专用通知，避免重复弹窗。

## 4. 输入、回执和不能转换的成功回复

| 手机入口或结果字段 | v4 数据及条件 |
| --- | --- |
| `submit.params.{sessionId,message,clientMessageId}` | `session.submit.params.{sessionId,text,submissionId}`。补 B，普通排队示例显式传 `mode:"queue"`。手机自带 UUID 时原样使用。若原标识不可用作 UUID，在首发前生成并持久保存原标识与新 UUID 的对应关系；没有原标识时也须保存这次草稿和新 UUID。每次重试用同一个值。多块输入使用 `user.content`，与 text 互斥。 |
| `submit.result.runId/commandKey` | v4 的 `result.event.id` 是输入事件 ID，`result.event.data.submission_id` 是提交标识。两者都不能生成 runId。只有能证实该输入被具体一轮消费时才可能关联到运行；同一批多条输入、排队和中断均使“下一次 turn/start 即本次运行”不成立。兼容端不能承诺即时成功回复。直连手机在输入被受理后即可结算发送项，运行状态另行更新。 |
| `session.steer.params/result` | 同一提交映射但 mode=steer。拿到相同提交的已提交输入后才能答 `{accepted:true}`。`warnings[]` 是伴随受理的提示。仅有受理不能计算手机 `steerCount`。 |
| `command.status`、发送恢复 | `session.input_lookup(S,B,submissionId)` 的 accepted 带原 event，unknown 没有 event。可恢复“是否已受理”；无法生成命令日志所需的 `commandKey/reserved/terminal/deleted`。查到 submission_ambiguous 表示同一标识命中多条输入，保留原草稿并显示关联冲突，停止该笔自动结算和重发；unknown 则仍可稍后查询。明确重试时沿用原意图和 ID，始终在原 B 上查。 |
| `session.create_and_submit.params/result` | 已解析的 workspaceRoot → `session.create.cwd`，交互会话传 interactive=true。选择模型时 provider 和 modelId 成对填入请求 `model.provider/modelId`。endpointId/projectId 用于解析请求范围，executionTargetId 要对应已准入的目标。附带 goalObjective、toolApprovalMode、reasoningEffort 或 serviceTier 时，须在首发前确认目标支持并采用这些设置；缺少等价能力时拒绝该选项，不能按默认设置启动。创建成功保存 S，附加后按上面规则投首条消息。目录行另读，不能由创建回执填全。若创建回复丢失，保留待确认和草稿。没有 S 就不能 lookup，也不能按标题猜测并自动重建。 |
| `session.cancel.params.sessionId/result.ok` | 发送 `session.stop(S,B)`。成功的 `result.sequence` 是停止屏障，可转换为命令已应答 `ok:true`。运行的真实终态等 turn/end。关闭页面、手动断开及程序切后台均不构成 stop。 |
| `session.fork.params.messageId/result.session` | 手机可省略 messageId 来复制当前会话。宿主用当前订阅的根分支和可选消息身份调用 `session.fork.resolve`。原生所有者固定根分支头，核实实际批次和可继承状态。只有取得已校验的 `at` 才发 `session.fork{sessionId,at}`。复制后按返回的 ID 精确读取新目录行，手机明确打开副本时走普通 `session.load` 和订阅交接。子分支无法复制。创建没有幂等保证，回复丢失时由目录核对。[复制截点](../appserver/session-deletion-and-fork.md) |
| `activity.cancel.params.{activityId,kind}` | 手机要求取消一个具体活动。没有等价活动标识与取消入口时留空。不能用 session.stop 扩大取消范围。 |

**普通发送的准入条件。** 手机 `submit` 的 message 必须是字符串。正文含有非空白字符，或至少有一份有效附件，才可发送。纯文字可省略 clientMessageId；转换入口收到显式空值或纯空白标识时保留草稿并报参数错误。有附件时必须提供有效 clientMessageId，且每份引用都必须绑定到原目标和提交。仅发图片时，取得对应原生图片引用后写入 `user.content[]`；无法确认附件时保留草稿，不发 `session.submit`。

**一次发送怎样显示。** 以下时序对应报文样例中的 `run-lifetime`。假设同一分支可能有多笔排队输入。

| 观察到的 v4 数据 | 直连 v4 的手机 | 现有手机业务协议可表达的结果 |
| --- | --- | --- |
| 带原 `submissionId` 的 `session.submit.result.event` | 用提交标识找到本地发送项，保存输入事件 ID，显示已受理。 | 可以发布一条 `event/message:user`。受理回执缺少 `submit.result.runId`。 |
| 随后收到 `turn/start`，带 `turn_id` | 更新该分支的运行状态。 | 可以发布 `event/run:started`。仅凭到达顺序，仍无法给这次 submit 返回 runId。 |
| 同一轮收到 `turn/end` | 结束这轮的运行状态。 | 可以发布同一 runId 的 `event/run:ended`。原输入归属哪轮仍取决于能关联它的消费记录。 |

直连接入可据此分别实现发送状态和运行状态。若保留现有手机线协议且无法给出必填的 runId，应在发出有副作用的请求前停用或拒绝该入口。时序中的无成功回复用于标记缺失的映射，不能作为让调用方持续等待的产品流程。

在 RPC 层，转换方为每个请求分配本连接 ID，并保留原手机请求 ID 直至完成。请求超时、服务端报告 `submission_unknown` 或其他未保证未提交的错误，只能进入待确认。明确的提交前拒绝可回手机错误并保留草稿，例如 `input_blocked`。错误的公开 message 只保留适宜显示的业务说明，原连接的内部诊断不跨端复制。[提交与查询契约](../../../crates/dim-app-server/README.md#session-submission-errors)

**宿主重连恢复。** 增强发送在本机共享目录保存版本化的操作记录。记录按账号、电脑、已授权安装、授权 ID 和代次限定作用域。受限 iOS 记录还绑定签票中的策略名称、issuer 与 subject。记录包含原目标、内容摘要、对应的原生 UUID 和操作阶段。原生 UUID 区分不同授权范围内可能重复的手机 UUID。历史和实时用户消息只在原作用域和原分支内还原手机的 UUID。正文由手机草稿保留。

```text
已有会话  → 持久保留原 S/B 与提交身份 → 派发输入 → 由输入事件确认
新建首发  → 持久保留创建意图        → 派发创建 → 保存 S
                                            → 确认 B 并保存提交身份 → 派发输入
断线查询  → 读取原记录 → 已知 S/B 时回查输入，之前的创建结果未知时保留待确认
```

首次保留在本机进程间互斥。同 UUID 更换目标或正文返回冲突。竞争连接和重连查询只读取已有记录和原生输入事实。只有明确没有写入的同一意图可以重试。发出创建后未能保存 S 时保持未知，取得 S 后、派发输入前停止时回已创建和首发未提交。保存 S/B 并开始提交后缺少回执时，在已知 S/B 中继续查询。受理结果只来自匹配 UUID 的输入事件；运行状态继续来自分支的运行事件。宿主通过私有 v4 线协议调用会话所有者的创建、附加、输入及回查接口，权限由 [现有账号共享授权](../remote-sharing.md#账号票据准入) 约束。

### 受限 iOS 写入前件

Nano 和 Store 的写入需要 App Server 支持按输入限制执行目标，由输入、上下文和模型执行的所有者实现，跟踪见 [#2446](https://github.com/arcships/dim/issues/2446)。连接时返回的模型目录用于展示。`session.model.get` 读取当时的选模，普通排队输入采用下一次请求准备时的配置。同会话的原生 TUI 仍可独立切换模型。授权来源是共享宿主验证过的票据和 [OAuth 所有者的私有资格查询](../../../crates/dim-oauth/docs/runtime-contract.md#private-ios-eligibility)。

- 输入所有者在受理时把限制与原输入绑定，排队、重开及复制时保持约束。持久约束只记录授权所需的身份，凭据留在 OAuth 所有者。采用新的持久表示前明确格式和旧读取方的准入，无法执行约束的版本应拒绝恢复受限工作。
- 宿主使用本机产品连接的 v4 `session.submit.ios` 提交受限纯文本。参数含明确的 `sessionId`、`branchId`、`submissionId`、`text` 和宿主验证的 `policy`，按普通排队入口受理。会话及消息内容校验沿用 [Session 访问契约](../contracts/session-access.md)。只有支持该入口的本机连接在 `hello` 声明 `session.submit.ios`。
- 应用输入前，队列所有者针对释放时已发布的模型配置核对资格。授权通过后，该输入所属运行使用同一配置。其他端选模仍影响接下来的普通运行。拒绝的输入保留可回查的结果与原提交身份，且不会进入模型上下文。已经返回的受理结果仍表示输入曾经保存。
- 宿主在原分支用 `session.input_lookup` 查询原提交。受限输入保存后仍可能等待执行授权。查询在队列授权后附带 `executionAuthorized: true`，拒绝时附带 `executionRejection`。手机以该决定结算待确认草稿，以分支运行事件更新运行状态。
- 手机的实时消息和历史都在获准的应用记录处投影受限输入，沿用原输入事件和提交 UUID。待授权和被拒的正文留在原生输入记录中。
- [上下文准备](../../architecture/rust-agent/plugins/ContextPreparation.md) 与 [模型执行](../../architecture/rust-agent/plugins/ModelProvider.md) 按实际 Provider、模型和凭据身份校验。每次可能发送正文的辅助调用、重试和恢复都须遵守这次输入的授权。宿主仅在 App Server 能兑现这条约束时向对应票据协商增强发送。

## 5. 审批与提问

| 手机目标或输入 | v4 来源、回写与终态 |
| --- | --- |
| `event/permission:requested.params.requestId/toolName/toolInput/reason/options` | `approval.request` 的 S、B、requestId 构成 `K(S,B,"approval",requestId)`；name 取 call.name，toolInput 为 call.input 的紧凑 JSON，reason 原样。提供 allow_once 和 reject_once，固定选择 ID 分别为 allow、deny。 |
| `permission_response.params.{sessionId,requestId,decision}` | 查回原 B 和真实 requestId，向 `approval.respond` 回写 allow 或 deny。`remember:true` 或冲突的 selectedId 无等价语义，应拒绝。成功空回复可应答 `{ok:true}`，它不保证这个客户端赢得竞态。 |
| `event/permission:resolved.params.{requestId,decision}` | 同一待审批项的首个 `approval.resolved` 可转为对应决定。若首个终态是 `approval.cancelled` 则撤卡，没有决定可填；手机 wire 的 resolved 必须含决定，不能虚填 deny。兼容端须有刷新活动审批卡的能力，否则该取消通知存在缺口。 |
| `event/ask:requested.params.askId/questions[]` | `step/tool-call` 或 pending 批次的 `ask_user` 使用 `K(S,B,"ask",request_id,call.id)`。逐题映射 input.questions[].id/header/question/options[].label/description。id 缺失用 owner 的从 1 开始的位置字符串；multiSelect 默认 false，allowCustom 默认 true → allowCustomAnswer。header 缺失时手机要求字符串，本规格采用空标题。 |
| `ask_response.params.answers` | 按原题顺序将以题目 ID 为键的字符串数组转换为 `answers[{questionId,selected,custom?}]`。与该题 option.label 相等的放 selected。至多一个其余值在题目允许自填时放 custom；没有原题、重复值、超出选择数或歧义输入均拒绝。发送 `session.question.respond{sessionId,branchId,requestId,callId,answers}`。 |
| `ask_cancel.params.askId` | 显式谢绝发同一目标，`declined:true`，省略 answers。仅关闭输入窗不发命令。应答成功的空对象可转 `{ok:true}`。`question_not_pending` 不证明本机答成功。 |
| `event/ask:cancelled.params.askId` | 一批次的 `step/tool-result` 由 `call_event_id` 指回原批次，撤下该批次对应的待答项。手机此通知也用于别处已处理的收起动作。恢复时在附加以后单独读 `session.question.pending`，固定其 through 并沿 next 继续到 null，先合并其后的已缓存终态再发布卡片。读失败保持未知。 |

审批已取消后迟到的 resolved 不得改写原决定。问题请求 ID 与模型调用 ID 都需保留，后续请求可重用同名调用。审批、提问和工具是否已经执行是三个状态。[提问清单与终态](../plugins/Questions.md#32-clients-attach-and-several-clients) · [现有问答参数构造](../../../crates/dim-client/src/question.rs)

子工具提问沿用相同的复合标识和待答上界。附加期间已收到的子批次终态先结算待答页中的匹配项。子级实时通知只更新提问卡片，聊天仍显示根级 CodeMode 调用和结果。[移动订阅契约](../appserver/session-display-read.md)

## 6. 附件、设置和能力范围

| 手机字段或动作 | 可用来源和边界 |
| --- | --- |
| 附件 `name/size/mediaType/uploadId` | 独立原生连接 hello 后发 `native.uploadSessionFile{sessionId,name,byteLength,image}`。size→byteLength，依据内容种类确定 image。收到 ready 才开始写声明的字节数，同时监听相同 RPC ID 的终态。服务端提前报错时停止发送。写满后仍须等最终成功回复。结果为 path、可选 image。可据此构造 v4 支持的输入内容；没有手机文件服务器的读取约定，不能把 path 当作 uploadId。创建会话前暂存及同一文件断点续传均没有由该入口提供。丢回执后可能已保存，不能声称上传失败或引用未确认文件。[上传实现](../../../crates/dim-client/src/upload.rs) |
| `session.context_usage.result.snapshot` | 取当前订阅 S/B 的 `session.context.usage`，以返回的 `through` 读同一 B 的 `session.model.get`。用量和模型共同依据该截点的 `context/configured`，逻辑提供方优先取 `catalogProviderId`。`estimatedInputTokens/contextWindow` 可无损转为手机安全整数时映射为 `usedTokens/contextWindowTokens`，用量允许为零，窗口须为正，`estimated:true`。没有可配对的配置或没有等价计数时省略 `snapshot`。这些字段不产生累计用量、实际请求用量或缓存命中量。[用量字段](../../../crates/dim-agent-capabilities/src/context_preparation.rs) |
| `session.set_model.params.{sessionId,branchId,providerId,modelId}` | 在 App Server 连接上核对手机打开选模页时持有的 S/B 和当前订阅是否一致，重新核对授权后向 `session.model.update` 提交明确的提供方与模型。原生返回 `adopted` 或 `unchanged` 后回读该分支的当前配置，逻辑提供方与模型均匹配才答 `{ok:true}`。被并发更新覆盖或结果未知时提示刷新会话。现有 GitLab 宿主沿用旧请求。 |
| `session.set_reasoning_effort.effort`、`session.set_service_tier.serviceTier` | 旧版只传 `modelId`，两项单独写入均返回不可用。第 7 节提出有条件的增强写入。显式选模继续使用 `session.set_model`。 |
| `model.list.result.{providers,selection?}` | 从本机 `provider.models.query` 读取 `selectableOnly:true` 的模型，按 provider 归组。Provider 可用状态来自已确认可选的模型，收到 `refresh:true` 时重读本机目录。工作区选择限定到本业务连接已知的标识。协商 `session_set_model_v1` 后，手机可传当前订阅的 `sessionId`，宿主从 `session.model.get` 提供该分支的 `selection.{providerId,modelId}`。该接口提供选模初始状态，发送和新建仍由各自写入入口独立判定。 |
| `session.settings.currentModeId/toolApprovalMode`、provider 启用和刷新 | 手机必填的 agent/goal 模式和审批预设是产品语义。仅拿到模型配置不能生成完整 settings 回复。provider 全局启用与每会话选模各有作用范围，未证明等价的操作不挂入口。 |
| `workspace.directory.list.root/entries[]/hasMore/nextCursor` | `workspace.files.directories.params.path` 取选定路径，`result.path/directories[].{name,path}` 映射到 root/entries。小目录一次读完可答 hasMore=false。v4 没有该手机接口的游标；大目录需对同一份结果分页，不能把手机 cursor 传到 v4。Windows 盘符列表的 path 可为 null，手机 root 必须为字符串，未定义根选择时留空。 |
| 首页聚合、侧栏、文件版本、代码审阅、PTY | 工作区基本列表可读 `session.workspace.summaries`，目录可读 `workspace.files.directories`。完整首页、置顶、文件 rewind/reapply、PR/MR 评论/合并、PTY 屏幕/控制权/恢复不在本转换范围。新端缺少对应能力时手机留空。 |

**手机附件。** 无策略连接在配对及业务 ping 确认 `input_accepted_v1` 与 `attachment_slot_resume_v1` 后使用 `attachment.upload`。已有会话传 `sessionId` 和发送的 `clientMessageId`，当前订阅固定分支。新建首发通过 `createSession` 提供同一 `clientMessageId` 和已知工作区标识 `workspaceRootHash`，也可用对应的 `projectId`。新连接尚未解析该工作区时，宿主从当前原生工作区目录按标识查回原目录。查不到时拒绝上传或首发。宿主限制单文件 16 MiB，按授权代次、原操作和 `attachmentIndex` 识别槽位。分块核对偏移及已写字节，末块验证完整 SHA-256。

已有会话的 `complete:true` 包含原生导入确认。新建首发的 `complete:true` 确认暂存，宿主创建并确认原生会话后才导入。 `session.send_input` 的附件数组顺序与槽位一一对应，正文与原生附件按顺序组成 `user.content`。图片使用所有者返回的文件引用，普通文件使用原生路径的附件链接。原生导入结果未知时，上传重放报 `error.data.kind:"attachment_import_unknown"`。已创建的会话可继续按原意图查询，首发保持 `notSubmitted`。受限 iOS 的 `session.submit.ios` 继续按该入口的文本契约协商。

手机暂存字节从最后一次分块写入或原生回执更新起保留至少 15 分钟，回收跳过正在上传或提交的操作。宿主保留槽位身份、已确认的原生回执及未确认导入标记。回收后，上传收到 `error.data.{kind:"attachment_staging_expired",nextOffset}` 时，按指定偏移重放原槽位内容。待导入的槽位从零开始，已确认的槽位只需重放原末块。导入结果未知继续返回 `attachment_import_unknown`。创建会话前发现暂存已回收时，首发返回 `notWritten`，其 `reason` 为 `attachment_staging_expired`，手机保留原发送意图及文件并恢复暂存。会话已经创建时继续回报原会话及 `notSubmitted`。

静态统计按两平台生产请求名及通知解码分支去重，不含账号管理、配对或底层分片。下表数字是范围盘点，不是本规格宣告支持的方法数。

| 手机功能族 | 请求 | 通知 |
| --- | ---: | ---: |
| 连接及心跳 | 1 | 2 |
| 工作区、首页、侧栏 | 7 | 5 |
| 模型和设置 | 12 | 3 |
| 附件和文件历史 | 6 | 2 |
| Git、worktree 和代码审阅 | 14 | 0 |
| 交互终端 | 24 | 5 |
| 会话、聊天、审批和提问 | 13 | 23 |
| 每个平台合计 | 77 | 40 |

## 7. 增强端协商与恢复

手机和插件在每次连接上重新协商。下表中的新方法沿用 JSON-RPC 2.0，回复沿用本连接的请求 ID。已有方法的新增字段按请求选择。所有字段组、请求及回复定义见[扩展 Schema](mobile-protocol/mobile-extensions.schema.json)。

新版宿主在手机加密业务链路的 `rcp.ping.result.capabilities` 中公布现有标识 `dim.app-server.v4`。它只用于手机选择本连接的业务契约，配对和准入仍由 [账号共享](../remote-sharing.md) 的授权、票据及各自协议的持钥验证决定。手机通过账号票据发起 `rcp.pair` 时可提出 `input_accepted_v1`。只有手机提出、成功的加密配对回复确认、成功的业务 ping 同时公布宿主标识和该能力时，手机才调用增强发送。识别为 App Server 后，缺少任一确认时走基础读取；同连接重新探测时能力撤回也回到基础读取。重新建连从新握手开始。既有宿主继续按旧发送契约工作。

| 能力或条件 | 字段与行为 |
| --- | --- |
| `input_accepted_v1` | `session.send_input` 携带持久化的 `clientMessageId`（UUID）和原目标。已有会话用 S/B，新建用 workspaceId 及可选模型。`accepted` 回显 UUID、实际 S/B 和已提交的 `inputEventId`。只有真实 `turn/start` 才发布运行通知。`notWritten` 表示确认写前拒绝；`created` 区分首发 `notSubmitted` 与 `unknown`，后者须给出原 B；`unknown` 保留草稿；`conflict` 要求显式解决意图冲突。换连接用原 UUID 调 `session.send_status`，只查原目标。旧版普通提交及新建首发若无法给出有因果依据的 runId，须在任何写入之前拒绝。 |
| `ios_execution_policy_v1` | Nano／Store 在配对和业务 ping 同时协商本能力及 `input_accepted_v1`。宿主使用本机 v4 的受限入口，并在新建前将模型限定为票据允许且当前可选的官方模型。缺少显式选择时采用目录中首个符合条件的模型。受限 `accepted` 还要求队列已有授权记录。`executionRejected` 回显原 UUID、S/B、输入事件 ID 和原因。原尝试已持久结算，手机保留正文与目标，任何新的发送意图使用新 UUID。 |
| `input_accepted_v1` / `history_resume_v1` | `session.load` 可分别请求 `includeTarget:true` / `includeCheckpoint:true`。任一项被请求都回实际 `branchId`。只有请求了断点且能证明最近窗口完整覆盖其位置时才回 `checkpoint`。旧端继续取最近窗口和向前翻页。 |
| `session_cancel_v1` | 在兼容 App Server 的连接上，配对和业务 ping 均须确认本能力及 `input_accepted_v1`。本机 `hello` 须声明 `session.stop`。`session.cancel` 携带会话和 `includeTarget:true` 得到的 `branchId`。宿主核对本连接当前订阅的 S/B 并复核授权，再提交停止。`ok:true` 对应原生停止屏障，运行状态仍由原生 `turn/end` 更新。受限 iOS 还需协商 `ios_execution_policy_v1`。 |
| `session_steer_v1` | 在兼容 App Server 的连接上，配对和业务 ping 均须确认本能力及 `input_accepted_v1`。`session.steer` 携带原 `sessionId/branchId`、`message` 和 `clientMessageId`。标识无首尾空白，最多 128 个 UTF-16 单元。宿主对当前订阅的原 S/B 持久记录本次插话，查询原生输入受理后回 `{accepted:true}`。超时后保留正文和原 S/B，用相同标识和内容重试。插话和普通发送共用 UUID 的意图校验。附件暂不可用。只向无策略票据协商插话，受限 iOS 入口当前只支持排队输入。 |
| `history_resume_v1` | `session.history.sync(S,B,checkpoint,page?)` 的 `delta` 回显原 `baseCheckpoint`，按序给出完整行的 `upsert` 或按 `messageId` 的 `remove`。客户端同事务保存变更与新断点。非末页的 `nextPage` 绑定本轮上界 H，即使 `changes` 为空，断点也须前进。`reset` 仅携原因，需重读最近窗口；失权直接报授权错误。 |
| `approval_withdraw_v1` | 在无策略票据的 App Server 连接上，配对和业务 ping 均须确认本能力及 `input_accepted_v1`，本机 `hello` 须声明 `session.attach.mobile.approvals`。`session.load` 后接收待办回放和实时审批通知。发卡、答复和终态均使用 `K(S,B,"approval",requestId)`，支持同一会话中不同分支的同名请求。宿主只接受本次订阅已发出且仍待处理的卡片，每次答复复核授权。`approval.cancelled` 转为 `event/permission:withdrawn {sessionId,requestId}`，用首个终态结算。换订阅或重连后依新订阅回放恢复可操作的卡片。受限 iOS 的执行时授权目前覆盖输入，审批答复暂不协商。[本机附加契约](../appserver/session-display-read.md) |
| `question_replay_v1` | 在无策略票据的 App Server 连接上，配对和业务 ping 均须确认本能力及 `input_accepted_v1`，本机 `hello` 须声明 `session.attach.mobile.questions`。`session.load` 附加后核对 `session.methods`，为提供提问接口的目标分支固定上界并读完 `session.question.pending`。读取期间收到的原批次终态先撤下对应问题，再发仍待答卡片。读失败可重新打开会话。仅本次订阅发出的卡允许 `ask_response` 或显式 `ask_cancel`。收到原批次真实结果后发 `event/ask:cancelled`，答复成功或 `question_not_pending` 均等原批次终态收卡。受限 iOS 暂不协商提问答复。[提问所有者契约](../plugins/Questions.md#32-clients-attach-and-several-clients) |
| `session_fork_v1` / `session_fork_anchor_v1` | 无策略 App Server 连接在配对和业务 ping 共同确认复制及 `input_accepted_v1`，其中指定消息还需同时确认锚点能力。本机 `hello` 须声明 `session.fork` 和 `session.fork.resolve`。用户锚点排除所选输入。助手或工具结果锚点须完整包含所选行，且截点不可加入后续行。创建回执未知时返回 `error.data.kind:"fork_unknown"`，禁止自动重试。已确认创建但目录暂不可读时返回 `error.data.{kind:"fork_created",sessionId}`，用该 ID 查目录。[复制所有者契约](../appserver/session-deletion-and-fork.md#62-the-cut) |
| `attachment_slot_resume_v1` | `attachment.upload` 的新增字段 `attachmentIndex` 和 `contentDigest` 绑定原操作与附件位置；重放核对内容、大小和元数据，完整接收后验证 SHA-256。 |
| `session_set_model_v1` | 无策略票据在配对和业务 ping 同时协商本能力及 `input_accepted_v1`。本机 `hello` 声明 `provider.models.query`、`session.model.get` 和 `session.model.update`。手机用 `session.load {includeTarget:true}` 获得本次订阅的分支。Nano／Store 的原生渠道检查覆盖输入执行，暂不协商会话选模。 |
| `context_usage_v1` | 手机和适配器在配对和业务 ping 协商。本机 `hello` 声明 `session.methods` 和 `session.model.get`。用量由分支按已装载能力回答，可独立于增强发送协商。Nano／Store 仅展示当前票据允许的官方模型快照。 |
| `model_preference_target_v1`（提案） | 手机与插件协商成功，且 App Server 明确支持下述原子条件时，才启用单独写推理档位或服务档位。两种请求都须在现有 `modelId` 旁携带原页面的 `providerId`。缺少协商、原子条件支持或原目标身份时，在发出 App Server 更新前返回不可用。 |
| `worktree_group_read_v1` / `catalog_merge_v1` | 前者按经核实的父项目归组，`session.catalog.cwd` 可带多个实际目录。手机 Session 可带 `workspaceRootHash/rootLabel/projectLabel`，worktree 带 `parentWorkspaceRootHash/branch/workspaceId`。打开路由保留原工作区。后者允许按 ID 合并局部页；局部缺行不能移除缓存。整表替换的旧端在视图可变且有续页时收到读取错误。根 fork 成功后用 `sessionIds` 精确查询新会话，再交接订阅。 |

**目录归组。** 宿主根据本机 `worktree.list` 的 [来源工作区和会话归属](../worktree-management.md#41-来源工作区sourcecwd) 建立只读目录。会话自己的来源与索引一致时可归组，来源缺失时使用索引中的会话关联。嵌套托管 worktree 沿已核实的来源链归到顶层项目。父项目没有直接会话时仍可展示，父项目的可见性包含已核实工作区的会话。项目与工作区使用规范路径的摘要区分同名目录。分页令牌绑定已建立的归组视图。打开会话按 ID 查当前目录行，并用实际工作区作为 `session.attach.expectedCwd`。

**目录合并。** `catalog_merge_v1` 与归组分别协商。带续页的首批和使用游标取得的后续批次都是局部结果，最后一批仍按 ID 合并。只有无入参游标且没有续页的完整结果才能用于判定缺行。旧端通过 `limit` 或 `cursor` 显式分页，目录过滤参数仅限定范围。整表读取超出一页且未协商合并时，宿主会返回读取错误。

**模型偏好目标（供本 PR 评审的提案）。** 手机在编辑偏好时保留实际展示的 `selectedProviderId/selectedModelId`，提交时发送原配对。适配器须能从原视图的路由绑定确定 S/B。显示、适配器预检和所有者的原子比较使用同一逻辑身份，即 `catalogProviderId` 存在时用它，否则使用 `model.providerId`，模型 ID 取 `model.modelId`。预检发现 A/M 已变成 B/M 时，适配器报目标变更，发出零次更新。预检通过时，适配器把手机提交的原配对原样传给拟议的 `session.model.update.params.expectedTarget`，只在 `modelPreferences` 中设置本次修改的一项。档位请求未传 `serviceTier` 表示清除覆盖，发 `{"action":"clear"}`。原生 `providerId/modelId` 选模参数留空。

App Server 目前没有 `expectedTarget` 支持。提案要求模型所有者在采用配置的同一个原子步骤比较目标，并在匹配时合并所请求的一项偏好，保留另一项。若切换发生在预检后，已经发出的一次更新返回拟议的 `model_target_changed`，该请求产生零次偏好提交。两种目标冲突都由手机重读当前选择。[所有者提案](https://github.com/arcships/dim/issues/2438#issuecomment-7336375260) · [交付范围](https://github.com/arcships/dim/issues/2446)

宿主在配对与业务 ping 协商 `history_resume_v1`，App Server 的前提是本机 v4 `hello` 宣告 `session.history.mobile.forward`。宿主对原 S/B 调 `session.history.mobile`，带 `after` 时按原始事务批次前进，并复用最近窗口和实时通知的投影。`nextAfter` 取已扫描的批次末尾。助手行可能跨批次，宿主在当前页的 `nextAfter` 固定切点读取完整行，无法取齐行时回复 `window_required`。现有投影中的可读事实生成完整行更新。

断点由宿主签名，覆盖 S/B 和原始位置，签名绑定电脑、安装身份、当前授权代次及渠道策略。续页令牌还绑定连接及固定上界。历史同步可独立调用，实时订阅通过 `session.load` 建立。

**空页后的重启。** 旧连接读取上界 148，原始批次已读至 124，手机收到 `changes:[]` 后保存 `C124`。同一连接续页携带 `P148`，v4 固定 `through:148`。手机退出后，期间提交了消息 149。新连接仅携 `C124`，v4 从 124 后取得新上界 149。旧末页与新请求具有相同 RPC ID 和 `baseCheckpoint:C124`；即使它在新末页前到达也须按连接代次丢弃。新页落盘后只有一条 149，最终断点为 `C149`。适配器的双向输出和手机重开后读到的持久状态可分别核对。[断点评审](https://github.com/arcships/dim/issues/2442#issuecomment-7336906680)

## 8. 验证

在仓库根目录运行以下命令。校验器逐条读取虚构时序，对两端 JSON 帧做 Schema 校验，并按连接上的请求 ID 检查回复类型。测试环境需 Python 3.10+ 与 `jsonschema[format]` 4.x。

```sh
uv run --isolated --with 'jsonschema[format]>=4.18,<5' python docs/design/research/mobile-protocol/verify.py
```

每步的 `given` 为输入，`expect` 为该步按顺序产生的输出，两者都标出 wire、Schema 定义和原始 frame。连接代次从 0 起。步骤的 reset 让指定一侧进入下一代并废弃旧 RPC ID。输入可附 generation 指明由哪一代连接读到；旧代帧只能丢弃，不能完成新代复用相同 ID 的请求。空输出表示该时刻不能向对端作出承诺。后续实现可按用例名输出每步的输出数组，元素形如 `{"wire":"mobile","frame":{...}}`，wire 取接收端 mobile 或 appserver，再把文件作为 `--actual` 参数传入，比较接收端、完整字段、值、数组顺序和应当没有输出的步骤。比较前测试驱动固定示例时钟和 RPC ID。`--actual adapter.json` 默认核对适配器的全部用例，包括基线与补充时序。对于 `actor:"phone"` 的手机用例，`wire:"mobile"` 表示手机业务连接，`expect` 是手机发出的请求。用 `--actor phone --actual phone.json` 单独比对手机观察结果。在声明 `stored` 的步骤，驱动读取本机实际持久库并返回 `{"frames":[...],"stored":{"checkpoint":"…","messages":[...]}}`。`messages` 是用例中当前账号、电脑、S/B 对应的有序完整行。重开步骤保留上次已提交的数据，延迟的旧连接回复保留原 `generation`。`*Fields` 定义单独校验扩展字段组，原方法的基础载荷仍需通过原有校验。[补充时序](mobile-protocol/mobile-extensions.traces.json) · [扩展载荷正反例](mobile-protocol/mobile-extensions.cases.json)

模型偏好提案的合成时序通过 `expect` 检查适配器发出的更新调用，通过 `modelState` 检查所有者的观察结果。在声明 `modelState` 的步骤，候选返回 `{"frames":[...],"modelState":{...}}`。`modelState` 包含当前逻辑 `providerId/modelId`、已采用的 `modelPreferences` 和 `committedPreferenceWrites`。提交计数只统计本次偏好请求，独立客户端的切模不计入。实际驱动从所有者读取状态和提交事实。其余步骤仍返回帧数组。合成时序覆盖看到 B/M 后零次更新调用、预检后发生切模时一次更新调用但零次提交，以及同一目标只清除服务档位并保留推理档位。`ProposedModelPreference*` 定义只用于这组提案时序。

发送待确认时没有 runId 回复是已记录的兼容缺口。另外提供必填字段缺失、非法 null、错误联合分支和互斥参数等单帧反例，以及每帧单独合法但违反请求协商或游标约束的请求/回复反例。输入标识被误填进 runId 时两者仍是合法字符串，这种错配由预期输出比对捕获。[报文样例](mobile-protocol/traces.json) · [非法报文](mobile-protocol/invalid-frames.json) · [校验器](mobile-protocol/verify.py)
