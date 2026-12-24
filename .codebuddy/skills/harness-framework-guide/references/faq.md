# 常见问题（FAQ）

## Q1：某个项目不需要某个画像域怎么办？

画像域是「按需填」的，不是必须 6 个都填。不需要的域在文件顶部标一句「本项目不适用（原因）」，agent 读画像时跳过。例：纯后端项目不填 `frontend.md`。
通用上：`workspace.md`（代码定位）和 `pipeline.md`（通用节点实现覆盖，常见 S5/S7）几乎必填。

## Q2：改了 protocol 节点表（增删节点/改责任/改产出）要同步什么？

同步 `requirement-pipeline/SKILL.md` 的 `### Sx/Gx/Bx` 标题 + `check-pipeline-artifacts.ps1` 的 switch case，改完跑 `-CheckDrift`。自检确认每个节点 ID 都有对应 case；case 里面的内容断言要对照节点表手改。节点编号是被广泛引用的键，改它必同步。详见 `update-harness-framework` SKILL。

## Q3：项目自定义了一个产物格式 SKILL（如 change-manifest），agent 授权怎么做？

在**项目实例化后的** `.codebuddy/agents/<role>.md` 改两处：frontmatter `allowedSkills` 加 skill 名（机器白名单）+ 正文「权限」段「可调」加 skill 名（人读说明）。这是项目定制，不改通用框架。

## Q4：扩展节点怎么声明？SKILL 要声明吗？

只在画像 `pipeline.md` 声明：§一 注册表（挂载点/优先级/节点/责任角色/产物/门禁）+ §三 流程（`### 节点名` + 步骤 + 完成条件 + 约束）。**SKILL 不声明扩展节点**，只有 `@post-*` 占位引导，pm 读画像查定义。

## Q5：产物白名单在哪？要手动加吗？

没有静态清单，脚本运行时从「protocol 节点表产出列 + 画像注册表产物列」派生。新增扩展节点产物，在画像 §一 登记「产物」列即自动纳入，不手动加。

## Q6：门禁列（画像注册表）是干嘛的？

标记扩展节点是否人工门禁：写门禁名（如 G3）= 需人工拍板、结论落台账用此名；写 `—` = 普通执行节点。

阶段出口脚本会检查扩展门禁台账；PASS 记录必须紧跟人工答复(原文)及用户/指定审批人的原话。通用门禁标记来自 protocol 节点表；单阶段只校验该阶段自己的门禁。

## Q7：为什么 agent 里没有「负责节点」了？

「责任角色」的唯一真相源在 protocol 节点表（节点维度），agent 反查节点表「责任角色」列确认自己负责的节点，避免双向冗余。

## Q8：完成条件为什么在 SKILL 不在节点表？

完成条件的语义（给人/agent 看）在 SKILL；机器可验子集（文件存在 + 台账标记）在节点表「台账标记」列 + 脚本。两层互补，各不越界。

## Q9：项目画像各域格式不统一，正常吗？

正常。backend/frontend 用「键 | 取值 | 说明」（键自由、纯取值事实），scale/deployment 用「来源/依据」（数据可信度可审计），pipeline 三段式（机器校验），workspace 工程清单（可改/只读边界）。各域承载的项目差异不同，格式随之不同。

## Q10：改了框架怎么确认没引入漂移？

跑 `powershell -File .codebuddy/spec-engineering/pipeline/scripts/check-pipeline-artifacts.ps1 -CheckDrift`，输出 `=> OK (no drift)` 即通过。覆盖 SKILL 节点标题、阶段 switch 的 case 是否覆盖节点 ID、责任角色、allowedSkills、画像字段，以及同一挂载点内优先级唯一。case 内部的内容断言、以及某个 change 的成员状态，不在 `-CheckDrift` 里。
