# 节点、门禁、扩展点、画像

## 一、16 个通用节点

固定序列（`protocol.md` §1 节点表，行序即执行顺序）：

```
S0 → S1 → S10 → S2 → G1 → S3 → G2 → B0 → S4 → S5 → S6 → B1 → S7 → S11 → S8 → S9
```

| 节点 | 类型 | 责任角色 | 产出（摘要） |
|------|------|---------|------------|
| S0 启动建团 | S | pm | requirement-*.md、requirement-assets/、pipeline-log.md |
| S1 需求分析 | S | requirement-analyst | clarification.md |
| S10 UI 页面设计 | S | ui-designer | ui-design.md（已提供 UI 则跳过设计） |
| S2 需求设计 | S | requirement-designer | proposal.md、specs/、ui-baseline.md |
| G1 需求基线冻结 | G | 人工 | requirement-baseline-freeze.md |
| S3 技术方案设计 | S | solution-architect | design/、tasks.md、api-contract/、schema/ |
| G2 契约冻结 | G | 人工 | contract-tech-freeze.md |
| B0 mocks 生成 | B | solution-architect | mocks/ |
| S4 并行开发 | S | 双 developer | be-implementation.md、frontend-contract-check.md、ui-mapping.md |
| S5 测试 | S | qa-tester | verification.md |
| S6 审查 | S | 双 reviewer | reviews/ |
| B1 DML 回填 | B | solution-architect | design/（DML 回填） |
| S7 联调 | S | integration-tester | verification-integration.md |
| S11 产品与 UI 验收 | S | product-acceptor、ui-designer | acceptance-product.md、acceptance-ui.md |
| S8 归档文档 | S | doc-iterator | api-documentation/、change-log.md、图谱、PRD |
| S9 归档解散 | S | pm | retrospective.md |

类型：`S`=阶段、`G`=人工门禁、`B`=回场。

## 二、门禁机制

- 门禁结论**只能来自人工**（经 pm 中转），落 `pipeline-log.md`；未落台账即未通过。
- 通用门禁 G1/G2；扩展门禁由画像注册表声明（见 §三）。

## 三、扩展点机制

通用节点序列上的**画像挂载插槽**，声明在画像 `pipeline.md`：

| 扩展点 | 位置 |
|--------|------|
| `@post-dev` | S4 后、S5 前 |
| `@post-review` | B1 后、S7 前 |
| `@post-integration` | S7 后、S11 前 |

规则：**同一挂载点可以多行**。优先级是正整数，在该挂载点内唯一，数字越小越先、串行。扩展节点定义在画像 §一 注册表，流程在 §三，**SKILL 不声明扩展节点**（只有 `@post-*` 占位引导）。

## 四、6 个画像域

| 域 | 承载 | 取值说明列 |
|----|------|---------|
| `backend` | 后端技术栈/架构/中间件等（键自由） | 说明（可选） |
| `frontend` | 前端框架/组件库/微前端/UI 规范（键自由） | 说明（可选） |
| `scale` | 并发/性能/数据量级/容量（键自由） | 来源/依据（压测/监控/估算） |
| `deployment` | 环境/部署形态/CI-CD/发版 | 来源/依据 |
| `pipeline` | 扩展节点注册表 + 通用阶段实现覆盖 + 扩展流程 | 门禁（机器校验最严） |
| `workspace` | 代码目录 + 工程清单（可改/只读边界） | 可改/只读 |

## 五、产物白名单

**没有静态清单**，脚本 `Get-DerivedWhitelist` 运行时从两处派生：

```
protocol.md 节点表「产出」列  ┐
                              ├─→ 白名单 allowedFiles + allowedDirs
画像 §一 注册表「产物」列     ┘
```

`Test-Whitelist` 对 `change/` 目录负向扫描，清单外文件即 BLOCKED。新增扩展节点产物，只需在画像 §一 登记「产物」列，自动纳入。
