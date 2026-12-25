---
description: "面向运行时集成者的有界受管命令记账、许可与因果恢复。"
kind: "package-library"
---

# @deepseek-ai/dsh-managed-command

[English](README.md) | 中文

<a id="summary"></a>
## 概述

为显式组合中的根 Agent 记录有界命令、许可与完成证据。通过 `ManagedCommandRoot` 使用日志，或在常规恢复后附加确切 Agent 与所属写入器。未解决的历史拒绝新命令；此库不启用运行时配置，也不证明未纳管后代已经结束。

<a id="table-of-contents"></a>
## 目录

- [Use this package](#use-this-package)
- [Recover exact records](#recover-exact-records)
- [Owning persistence](#owning-persistence)
- [Create the root journal](#create-the-root-journal)
- [Attach a foreground Agent](#attach-a-foreground-agent)
- [Model Experience](#model-experience)
- [Known Limitations and Deferred Work](#known-limitations-and-deferred-work)
- [Dev Note](#dev-note)

<a id="use-this-package"></a>
## 使用本包

`ManagedCommandRoot` 接纳一个具有确切截止时间的命令根。操作和已归属轮次会使其保持未完成；后继必须在父操作结算前被接纳。副作用需要外部授权方提供的一次性许可。成功切点要求所有操作已结算、轮次已结束且持久化刷新成功。证据失败或缺失时保持未解决；放弃记录仅用于诊断，不授予新的执行权。

每个命令的固定上限为 2,048 个已接纳操作、256 个归属轮次、64 个未完成许可、8,192 条账本记录和 4 MiB 编码证据。许可等待最多五秒，且不超过剩余命令期限。超限会关闭接纳并中止受管工作，不确认完成。

<a id="recover-exact-records"></a>
## 恢复确切记录

`createPriorCommandRecovery()` 增量接收可信的已解码记录。`createEncodedPriorCommandRecovery()` 则接收完整的原始 UTF-8 条目，在解析前统计字节，并验证必需的闭合 `managed-command/record` 与 `managed-command/participant` 信封。两者与批量辅助函数使用同一个归约器。仅在输入末尾通过验证后调用 `finish()`；条目之间未结束的命令不代表文件结束结果。接收结果为 `done: true` 时应立即停止拉取。已验证切点允许重置下一个命令的计数器；未解决命令永远不会允许重置。

编码读取器要求精确的 `{type, seq, time, data}` 加 LF、严格递增的根序号，以及紧邻切点条目之前的 `cut.throughSeq`。普通根事件可以占用序号间隙。持久化迭代器必须在转交受管行之前执行自己的物理及全行扫描限制。当前 V4 目录已注册此必需判别标签。旧构建会将其作为未知必需事件拒绝；它不可忽略，也无需新的物理格式版本。生产者许可钩子仍是独立的集成义务。

<a id="owning-persistence"></a>
## 所属持久化

[Session 持久化](../../session/session-persistence/README.zh.md) 提供可选的精确写入器确认及有界原始行。只有耗尽迭代器后才能将重放视为完整；若未解决证据使恢复停止，应返回迭代器。单个已产出的行不确认尚未读取的后缀。保守的 JSONL 扫描会拒绝来源变化，包括并发追加；写入稳定后应取得新的所属确认并开始新扫描。

<a id="create-the-root-journal"></a>
## 创建根日志适配器

完成常规持久化数据恢复与 SessionStore 准备后，刷新普通的分离后缀，进入并公布确切的 Session。在没有运行中 Agent 接纳工作的情况下，调用 `await createSessionCommandJournal(session, persistence, { signal })`。`ready` 结果包含恢复的先前状态及其 `journal`；将两者传给 `ManagedCommandRoot`。`unresolved` 结果不含日志适配器，包括存在放弃记录的情况。缺少恢复支持、历史格式错误、取消或所有权变化都会拒绝。此适配器既不实体化也不修复存储。常规完整历史恢复仍须先于有界受管扫描，其内存消耗不受该扫描上限约束。

适配器使用所属写入器的原始字节与同一个增量归约器。只有耗尽且未变化的扫描才能返回 ready；未解决前缀会返回并等待迭代器关闭，不扫描其尾部。`encodedBytes` 准备一个不可变事件，随后 `append` 仅消耗该确切候选一次。重复测量、传入另一记录，或序号及挂接关系变化都会拒绝，不追加受管记录。只有同一个写入器确认确切的已捕获末尾且 Session 未变化时，`flush` 才成功。待定或失败证据不能确认切点。取消适用于恢复及后续日志操作。

未显式提供 `participants` 时，仅根 Session 参与：外部引用与子激活均被拒绝。提供准确且已正常恢复的子代理解析器后，ready 结果暴露 `createChildAdmission(command, rootAgent, subagents, authorizeRequest)`。传入确切的 Subagents 服务，以及返回所保留根工具原因的同步当前所有者检查，再通过该服务附着返回的准入对象。分叉祖先关系或相同 ID 不会纳入写入器。

直接本地子代理首次激活使用必需的封闭 `managed-command/participant` version 1 事件，阶段依次为 `reserved`、`bound`、`child-ended` 和 `returned`。预留与根激活先取得所属持久确认，再申请子代理许可。绑定在初始输入前保留实际 H1 请求、Agent、Session 和写入器。子完成记录准确确认的最终条目；返回记录不可变 H1 凭据及实际父收件箱提交。适配器在绑定时取得 `completionOf(binding)`，仅当该真实管理器 promise 返回准确保留回执后才结算激活。returned 行、复制回执或调用者提供的已完成 promise 均不能单独确认完成。未知参与者使命令保持未解决；全部阶段共享既有命令限制。

同一开放根命令中的一次后续驻留使用必需的 version 2 参与者行。它们保留已结算的 version 1 操作、运行、初始消息、最终范围与摘要、父返回确认，以及完整已确认子前缀的摘要。新运行、输入和操作身份互不复用。预留在等待许可前消耗保留的实时完成凭证；未知确认或准入不能重试。旧 version 1 读取器拒绝 version 2，不会忽略它；当前读取器保留 version 1 语义。

恢复必须先完整正常恢复每个显式解析的子代理，再耗尽相同的稳定所属读取器并核对最终子、父字节。已确认子前缀之后必须恰有一个位于 `throughSeq + 1` 的空普通 `session/end-seed`，总序号为 `throughSeq + 2`。相等的 `firstLiveSeq` 与 `firstLifecycleSeq` 游标可以指向刚追加的标记，也可以指向已持久化标记之后的位置。字节等价的预存标记属于相同的无执行效果状态；存储不证明其来源。继承标记、非空标记及额外尾部均拒绝；仍须匹配确切初始消息与最终条目摘要。根与子扫描（包括最终子重读）共同采用保守的 4 MiB、8,192 行工作上限，解码前计量。对于继续驻留的子代理，恢复仅解析最新驻留一次，验证两条初始消息、已确认范围、中间唯一空标记及首次前缀摘要。恢复不刷新、确认、修复或追加。缺少解析器、工件变化和不完整阶段都会拒绝；returned 证明后、真实完成结算前崩溃仍保持未解决。

这些是有限的协作写入器检查，不是跨文件原子快照。切点确认被跟踪的操作，而非未跟踪生产者、分离后代、整个运行时静止，或释放仍有未跟踪工作的写入器之权限。公共控制器仍须在副作用前完成所属集成。

## Attach a foreground Agent

`await attachManagedAgentRoot(ctx, agent, { clock, authority, assertCurrent, signal })` 在正常完整恢复并公布 writer 后，绑定准确注册的根 Agent 和 Session。绑定通过 `runMaintenance` 独占真正的空闲阶段；Agent 忙碌、收件箱非空、writer 缺失或历史未解决都会拒绝。可信宿主提供同步 `assertCurrent` 检查和许可授权方，两者都没有默认值。恢复期间取消会等待 reader 退出。绑定后，取消信号关闭准入并停止已拥有的效果；独立的 journal 信号仍可用于记账，直到 disposal 完成所有等待。

用准确的起始消息 ID 和截止时间调用 `handle.open(request, message)`。句柄在投递前复制并冻结消息；重复或冲突请求绝不重新投递。它只暴露命令引用和已等待完成的结果，不暴露原始 ledger 准入或结算能力。`answerPermit` 接受准确的一次性答复；`stop` 必须指定完整命令引用。`observe` 要求当前所有权。释放 Agent 或宿主前必须等待 `dispose()`：它关闭准入，等待重叠的 open、真实 Agent driver、取消和 guard disposer，再移除监听器。永不结束的协作回调会阻止等待完成；超时不会丢弃其所有权。

每次托管模型或工具准入，都要求当前 Agent、Session、发起 Agent、确切归因的 turn，以及申请许可前的准确 owning durability acknowledgement。工具还要求存在开放的根 `tool/call` 身份；嵌套调度继承该根调用。最后的同步 starter 重新检查这些身份和权限，消耗许可，并原样返回效果结果。非托管 Agent 保持普通行为。在此专用宿主中，无 Agent 的调用因缺乏根归因而拒绝。

发布监听器只复制不可变事实，从不在 Session 发布期间追加 ledger。FIFO 最多容纳 8,192 个排队事实和 4 MiB 的排队编码事实；每条命令的根与已准入子代理合计最多接受 2,048 次工具调用发布。超限或无法解释的输入会使绑定永久不可继续并取消效果，而不是把会被容纳的监听器异常当作否决机制。结算前排空事实并核对 driver、disposer 和 inbox；两次 cut acknowledgement 都重新检查当前权限。中间准入确认已捕获的不可变账本前缀，可与后续普通追加并存；最终 cut 确认仍要求稳定且准确的末尾。两条路径都不重试准入。

### Direct child Agents

传入 `children: { runtime, participants }`，绑定确切当前 Subagents 服务及已正常恢复的参与者解析器。普通 `subagent` 工具随后可在同一命令中创建直接本地子代理。绑定在初始输入前注册各子代理的模型与工具观察者；根与子代理共享既有操作、轮次、许可和记录预算。首次真实完成并汇合后，根可通过现有 `{agent, message}` 参数调用 `send_message`，为同一具名本地直接子代理增加一次驻留。这要求当前开放根工具原因、未变的创建边与保留组合、正常恢复前缀验证及新的激活许可。第三次驻留、另一命令、任意已存子代理、分叉、外部或嵌套激活仍被拒绝；原生子身份不授予规范聊天的对等发送权限。子代理拥有的作业和目标在变更前拒绝；根作业与目标保留正常托管路径。

每个子模型或工具 starter 都要求准确 Agent、Session、writer、归属轮次及当前所有者。每条最终准备的步骤消息都通过循环的确切消息准入后才追加；source 标签不授予权限。已认领输入必须保留记录的身份、字节和轮次；其他准备消息须获得受限的上下文准入。未匹配的直接追加仍被拒绝。等待监听器结束后，权限检查在实际追加点同步执行；返回 thenable 的检查会拒绝，不产生未处理拒绝。上下文消息共享 4 MiB 输入上限，并受每命令 2,048 条上下文上限约束；它们不认领另一个收件箱输入，也不创建第二个轮次。

普通委派工具可以先于子代理返回。保留原始创建工具原因，等待真实子生产者和 guard disposer，再确认子结束并在发布前预留准确的父返回。父消费或已确认取消及其所属确认先于交付结算。根空闲、子结束回调或提前的工具结果都不能证明最终 cut。停止关闭子准入并等待管理器完成；返回缺失或完成不确定仍保持未解决。中间前缀确认不削弱稳定最终 cut 或恢复参与者检查。

### Root jobs and completion inputs

存在 `ctx.jobs` 时，绑定要求其提供确切 Agent 准入能力；已安装但不支持该能力的旧实现会拒绝绑定。未安装 jobs 的宿主保持前台模式。托管服务拥有此注册，并拒绝后续替换提供者。作业生产者必须使用确切所有者和创建工具调用，通过 `startAdmitted` 启动。每个作业拥有独立 ledger 操作、owning acknowledgement 和一次性 job 许可。同步 `start` 无法绕过注册。取消、许可拒绝和启动错误不会丢弃排队或执行中工作的所有权。

工具批次在调度前预留根结果消息 ID。仅捕获通知不授予权限：托管服务验证确切调用，在 owning acknowledgement 和作业许可前登记每个作业的后继交付。最终 `tool/result`（包括实时恢复错误）必须以该身份提交。命令等待真实原始生产者、输出泵最终排空和该 Session 的 owning acknowledgement，再结算交付并选择 cut。这记录工具完成，不声称任意工具输出准确描述作业。

停止立即关闭准入。只有确切结果提交且原始工作汇合后，才能结算预先登记的结果交付；不会虚构消息 ID 或重新打开准入。发布缺失或冲突、acknowledgement 失败、取消不确定、输出或记录丢失、可能产生效果后的启动异常，都会使命令保持未解决。没有已验证 managed cut 的崩溃恢复不能重建丢失的实时预留。永不汇合的回调继续阻止 disposal。

作业在申请 job 许可前登记结果和通知后继。已汇合控制器只能通过本地一次性当前权限检查发布预先分配的不可变输入；这不是新增的外部许可效果。后续每次模型或工具调度仍需原有托管许可。起始输入、确切预分配的通知、已准入的目标轮次和目标收尾输入可以锚定 turn。即使多个输入共享 turn，服务也会分别保留到真实 user-message 提交及 turn 结束。

通知回执确认所属 writer 的确切事件；后续无关事件正在写入时，可覆盖已确认前缀，但最终 cut 仍要求稳定的完整记账。收集票据不能阻塞其所依赖结果的工具。收集失败或插入不确定时保持未解决，不分配新消息 ID 或重发。停止仅在发布器从未进入且确切输入缺席时，才能结算未使用通知；已插入输入需要取消或已认领 turn 的证据。准入关闭后才开始 turn 的唤醒，若无法归因则保持未解决。原始作业、通知票据、driver 转换和 guard 释放必须全部汇合才能 cut；空闲状态本身不足以证明完成。

根目标集成保留确切的修订操作、注册的调度器及不可变的轮次与收尾输入。后继修订在前驱结算前获得准入。Session 发布观察者只捕获事实；持久账本写入与确认在发布结束后进行。已激活目标通过真实调度任务保持完成等待，后续每次模型或工具影响仍需当前许可。停止在汇合原始检查点、排队发布和已归属轮次前解除激活并关闭准入。追加失败、发布返回丢失、输入未知或确认拒绝均保持未解决。恢复的目标保持解除激活，直到新的已归属恢复操作；目标不会扩大命令限制。

## Model Experience

通过常规循环和 `tool-jobs` 间接影响模型：它们呈现输入与结果，本库仅对确切身份和完成状态记账。

#### KV Cache effect

受管日志行不进入模型可见内容，也不重写已有提示前缀。正常输入与结果的选择及顺序由循环和通知控制器负责。

## Known Limitations and Deferred Work

- 此绑定组合前台模型和工具调度、已准入根作业及其完成输入。shell/terminal 生产者、根目标及显式配置的直接本地子模型与工具已接入；子代理拥有的作业、目标及其他后代生产者不受支持。生产宿主在宣布通用托管命令可用前，必须接入这些 producer；删除工具不能代替接入。[Session 控制器](../../api/session-controller/README.zh.md#managed-commands)中经过身份验证的所有者 `Remote` `commandOpen` 路径，会为显式选择托管命令的组合安装此绑定。运行时配置不会自动启用托管命令。已安装运行时与提供者的资格验证仍是独立事项；此绑定不保证后代进程隔离。

- cut 证明已跟踪工作结束，包括失败或停止的工作；它不是回答成功或无效果凭证。提示已投递或效果 starter 已进入之后的失败，仍可能已产生效果。若停止的 turn 尚未完成持久归因，会保守地保持未解决。不可继续的绑定不能打开后继命令。再次绑定需要正常关闭并恢复，不能扫描已写入实时事件的前缀。现有 writer 依赖协作所有权；最终同步检查仍有有限竞争窗口，无法约束恶意进程内插件或未跟踪的分离工作。

<a id="dev-note"></a>
### 开发备注

<details>
<summary>维护者上下文</summary>

无。

</details>
