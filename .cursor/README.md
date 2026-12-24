# Cursor 规则与技能

本目录给日常编码使用。协作协议、角色权限和项目画像在 `.codebuddy/`。

## 怎么分

| | 规则 `rules/*.mdc` | 技能 `skills/*/SKILL.md` |
| --- | --- | --- |
| 内容 | 必须、禁止、触发条件 | 步骤、示例、验证 |
| 篇幅 | 短 | 只写规则里没有的做法 |
| 重复 | 编号规约已覆盖的口径改为引用 | 规则已写的红线改为一句引用 |

拿不准时看后果：漏读会直接写出缺陷，放规则；是在解释怎么做，放技能。

## 规则

| 文件 | 何时使用 | 只负责 |
| --- | --- | --- |
| `profile-bootstrap.mdc` | 每次对话 | 任务范围、精简红线入口 |
| `profile-on-demand.mdc` | 改代码、写需求、规格、页面文案或 UI 设计时选用专题和技术栈规约 | 任务到专题、栈入口的路由 |
| `shared-code.mdc` | 每次对话 | 强制：能用工具类不手写，重资源只在组合根创建。推荐：实现干净整洁，一个类型职责分明，私有方法不膨胀，动手前判断是否适合设计模式 |
| `database-access.mdc` | 写查询、模糊匹配、`IN`、子查询或迁移 | 转义 `%` 和 `_`；`IN` 有上限；避免嵌套子查询 |
| `backend.mdc` | 改公开接口或跨服务调用 | 接入层职责；只依赖已发布契约 |
| `request-validation.mdc` | 改输入约束 | 校验必须在执行路径上生效 |
| `exception-handling.mdc` | 改失败、降级或重试 | 失败、超时和空结果不能混同 |
| `code-change-review.mdc` | 审查，或改动跨模块、契约、状态、迁移 | 按风险审查，清单在技能里 |
| `intent-team-dispatch.mdc` | 交付类任务按意图组队时 | 当前对话提出拟派角色，等用户确认后再派工 |
| `requirement-pipeline.mdc` | 用户明确要启动或继续多角色流水线时 | 当前对话当 pm，指向协议和技能 |
| `multi-role-verification.mdc` | 用户要求多个岗位或角色审查、验收、核验时 | 当前对话提出核验角色，等用户确认后再派，必要时加派处理或修复角色 |

编号规约在 `.codebuddy/rules/`（`core` 总则、`gates` 门禁映射、`profile-bootstrap`、`profile-on-demand`，以及 `stacks/` 下按技术栈划分的条文）。与上表重复的条目只保留引用，不写第二份口径。

## 技能

| 技能 | 何时使用 |
| --- | --- |
| `coding-standards` | 要改实现、查已有入口或准备加跨模块依赖时。问答、只读审查、不改行为的文案不读 |
| `database-access` | 转义、分批 `IN`、改写子查询，并验证结果 |
| `request-validation` | 沿真实入口对照合法值和非法值 |
| `exception-handling` | 用失败、超时和空结果验证调用方看到的结果 |
| `code-change-review` | 按本次差异选择审查点并写出证据 |
| `domain-driven-design` | 已经决定采用领域建模之后 |

协作类技能不在本目录复制。流水线何时启动、按意图组队和多角色核验何时派工，以 [profile-bootstrap](rules/profile-bootstrap.mdc) 为准。

Cursor 只调用当前宿主实际提供的工具。CodeBuddy 角色文件里的 tools、model、allowedSkills 是 CodeBuddy 元数据，不是 Cursor 的可用工具清单；占位符显示（未配置）时不调用、不模拟，也不编造查询或执行结果。必需证据缺失时暂停并说明缺口。

## 维护

- 不把某个业务、模块或仓库的取值写进规则和技能。项目取值放 `.codebuddy/project-profile/`。
- 新增红线时同步检查同名技能和 `.codebuddy/rules/`，确认没有两段互相矛盾的正文。
- 文件用无 BOM 的 UTF-8 保存。
