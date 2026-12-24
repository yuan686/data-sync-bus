---
name: sync-update-graphify
description: 按需更新本地 Graphify 图谱，要求实际工具和来源证据。历史快照默认只预览，用户明确要求后才清理。
---

# sync-update-graphify：图谱同步（graphify 分层图谱）

下文中的工程名、接口、节点、数量和业务名称均为虚构样例，只说明格式。实际操作必须从当前 workspace 画像、磁盘文件和命令输出取值，不得照抄样例。

本 skill 是 doc-iterator 在 S8 归档阶段同步代码图谱的**唯一过程入口**。核心原则：**graphify 管结构（确定性 AST，纯本地零 LLM），agent 管语义（社区命名 + 跨仓边 + 摘要，用自己的模型），两者分离、不互相污染。**

## 1. 职责与定位

| 项 | 内容 |
|----|------|
| 调用者 | doc-iterator（S8 归档文档阶段，protocol.md §S8 第 4 步） |
| 产物 | 更新后的图谱：各子工程 `graphify-out/` + 工作区根 `graphify-out/merged-graph.json` + `graphify-out/semantics.json` |
| 触发时机 | S8 有对应代码变更，或用户明确要求初始化/刷新 |

## 2. 前置依赖

- graphify CLI 已安装（`graphify --version` 可执行，Windows 下位于 `C:\Users\<用户>\.local\bin\graphify.exe`）。
- **无需配置任何 LLM API key**：语义抽取由 agent 承担，graphify 仅做本地 AST 提取与合并。
- 语义回写脚本需 Python 3.10+ 运行，由 `run-semantics.ps1` 自动探测（系统解释器 → graphify 环境 `.graphify_python` → 环境变量 `GRAPHIFY_PYTHON`），无需人工配置。

## 3. 分层图谱架构（结构层 / 语义层分离）

| 层 | 文件 | 谁产出 | 是否可被 graphify 重刷 |
|----|------|--------|----------------------|
| 子图谱结构 | `<子工程>/graphify-out/graph.json` | graphify（`--code-only --no-label`） | ✅ 随时 update |
| 总图谱结构 | 工作区根 `graphify-out/merged-graph.json` | graphify（`merge-graphs`） | ✅ 每次 merge 重建 |
| 语义真相源 | 工作区根 `graphify-out/semantics.json` | agent 维护 | ❌ graphify 不碰 |
| 语义应用结果 | `merged-graph.json` 的 `communities[].label` / `edges[]` / `nodes[].summary` | 脚本从 semantics.json 写回 | ✅ 随 merge 重建（由脚本重放） |

`merged-graph.json` 是查询侧（`query-graphify`）的**单一真相源**；`semantics.json` 是 agent 的持久化记忆，跨 S8 复用社区名映射、跨仓边清单，不被 graphify 覆盖。

## 4. 完整工作流（七步，顺序固定）

### 第 0 步 前置检查

`graphify --version` 校验已安装；未安装则上报 main，不伪造"同步成功"。

### 第 1 步 读画像拿子图谱清单

读 `.codebuddy/project-profile/workspace.md`（**不复用其他来源、不新增画像域**），取两处：

- 「存放位置」：前端代码目录名、后端代码目录名；
- 「工程清单」：每行 `工程名 | 端 | 可改/只读 | 说明`。

据此拼出子图谱清单。画像实例化样张与推导结果：

```markdown
## workspace.md 取值（样例）
| 键 | 取值 |
| 前端代码目录 | yc-front-end |
| 后端代码目录 | yc-backend |

| 工程名 | 端 | 可改/只读 |
| common-basic-platform | 前端 | 只读 |
| crm-system | 前端 | 可改 |
| saas-crm-backend | 后端 | 可改 |
| saas-iam-backend | 后端 | 可改 |

## 推导出的子图谱清单
| 子工程路径 | 端 | 只读 |
| yc-front-end/common-basic-platform | 前端 | 是 |
| yc-front-end/crm-system | 前端 | 否 |
| yc-backend/saas-crm-backend | 后端 | 否 |
| yc-backend/saas-iam-backend | 后端 | 否 |
```

### 第 2 步 确定本次涉及子工程 + 逐子图谱同步

先确定「本次 change 涉及哪些子工程」：以 `change-log.md`、实际修改路径和可读代码为准。契约只能辅助核对接口归属，不能单独证明代码中存在调用关系。

| 子图谱状态 | 动作（在该子工程目录内或对其路径执行） |
|-----------|----------------------------------------|
| 画像标「只读」且本次未升级 | 跳过 |
| 本次 change 未触及 | 跳过 |
| 无 `graphify-out/`（首次） | 初始化：`graphify <子工程绝对路径> --code-only --no-label` |
| 已有 `graphify-out/` 且本次触及 | 增量：`graphify update <子工程绝对路径>`（零 LLM，纯本地） |

命令说明：
- `--code-only`：只索引代码（本地 AST，零 key），跳过 doc/paper/image 等需 LLM 语义抽取的文件。
- `--no-label`：社区名保留 "Community N" 占位符（跳过 LLM 社区命名），命名留给 agent 在第 4 步补。

### 第 3 步 合并总图谱（工作区根执行）

以下是格式示例，工程路径必须按本次读取的画像动态生成；仅纳入存在且本次确需合并的子图谱。不得直接复制示例工程名或目录清单执行。

```bash
graphify merge-graphs \
  yc-backend/saas-crm-backend/graphify-out/graph.json \
  yc-backend/saas-iam-backend/graphify-out/graph.json \
  yc-front-end/crm-system/graphify-out/graph.json \
  yc-front-end/common-basic-platform/graphify-out/graph.json \
  --out graphify-out/merged-graph.json \
  --previous graphify-out/merged-graph.json
```

- `--previous` 指向**上一次的** `merged-graph.json`，用于恢复上次合并的社区 id（保 id 稳定，agent 只需重命名、不必重划社区）。**首次合并无此文件，省略 `--previous`。**
- 输入是各子工程的 `graphify-out/graph.json`，输出落到工作区根 `graphify-out/merged-graph.json`。

### 第 4 步 语义回写

agent 读 `merged-graph.json` + 本次代码 + `api-contract/`，产出/更新 `graphify-out/semantics.json`，再经脚本回写 `merged-graph.json`。详见 §5。

### 第 5 步 校验

- 本次 change 涉及的接口/节点在 `merged-graph.json` 中可检索（用 `query-graphify` 的检索手段或 `graphify explain`）。
- 仅核对本次处理过的标注和边是否回写成功；证据不足的社区名或关系保持未标注并在台账说明，不为追求“全部补齐”而猜测。

### 第 6 步 预览历史快照（可选）

普通同步不删除历史快照。需要清理时只预览候选；用户明确要求后才执行删除。详见 §6。

### 第 7 步 落台账汇报

向 main 汇报：同步了哪些子图谱、合并结果、语义层更新点、清理结果。台账样张：

```markdown
## 图谱同步 · crm-订阅记录
- 子图谱：saas-crm-backend（update，3 文件变更）；crm-system（update，2 文件变更）；基座与 iam 未触及，跳过
- 合并：merge-graphs × 4 → graphify-out/merged-graph.json（nodes 512 / edges 1830）
- 语义：新增社区「订阅与订单」；新增跨仓边 2 条（crm-system/subscriptionApi → saas-crm-backend/SubscriptionController，依据 api-contract/subscription.md v1.0）
- 清理：预览到 4 个旧快照候选；未执行删除（需用户明确要求）
- 校验：SubscriptionController、subscription/list 均在 merged-graph.json 命中
```

## 5. 语义回写规范

### 5.1 语义真相源 `semantics.json`（agent 维护）

```json
{
  "version": 2,
  "community_labels": { "0": "订阅与订单", "1": "客户管理" },
  "community_label_sources": { "0": "src/subscription/SubscriptionController.java", "1": "src/customer/CustomerController.java" },
  "edges": [
    {
      "source": "node-id-of-subscriptionApi",
      "target": "node-id-of-SubscriptionController",
      "label": "calls",
      "relation": "OBSERVED",
      "source_ref": "src/api/subscription.ts#list → src/SubscriptionController.java#list; api-contract/subscription.md#subscription/list"
    }
  ],
  "node_summaries": { "node-id-of-X": "订阅列表查询，依赖客户详情" },
  "node_summary_sources": { "node-id-of-X": "src/subscription/SubscriptionService.java#list" }
}
```

- `community_labels`：键为社区 id，值为中文业务名（替换 "Community N" 占位符）。
- 每个社区名和节点摘要都要在对应 `*_sources` 中给出可复核的源码/文档位置；无依据时保留原标注或不写摘要。
- `edges`：只记录有源码调用点或其他直接证据支持的跨仓边；`source`/`target` 必须填**节点 id**。契约可核对接口映射，但单独不能证明实际调用。
- `source_ref`：写出实际调用方与实现方的源码位置；有对应契约时再附契约锚点。证据不足或关系不确定时不创建边，在台账中列为待核实；不要用 `AMBIGUOUS` 边冒充已确认关系。
- 不填写主观概率 `confidence`。只允许 `OBSERVED`；推断或不确定的关系留在台账待核实，不写进图谱。

### 5.2 跨仓边补法（源码确认，契约核对）

- 只对本次受影响且在双方源码中都能定位到的接口补边；契约用于确认两侧接口语义对应，不作为调用存在的唯一证据。
- 内部/Feign 接口同样要求定位调用点和被调用端；未查到时不推断、不补边。
- 社区命名复用：`merge-graphs --previous` 可能保持社区 id 稳定；仍须核实本次合并后的 id 和来源，再复用已有标签。只处理有依据的社区，不要求全部命名。

### 5.3 回写脚本（禁止手工改大 JSON）

`merged-graph.json` 可能是几十 MB 级，回写必须走脚本：

```powershell
powershell -NoProfile -File {skill路径}/scripts/run-semantics.ps1 -Graph graphify-out/merged-graph.json -Semantics graphify-out/semantics.json
```

`run-semantics.ps1` 自动探测可用 Python 后调 `write-semantics.py` 回写：社区命名写进 `communities[].label`、跨仓边追加或补上来源锚点、摘要写进 `nodes[].summary`；证据锚点也一并写入。脚本先校验输入，再以原子替换更新图文件；旧格式或无来源的内容会拒绝写入，补齐来源后再重试。

## 6. 历史快照清理（按需）

历史快照可用于回滚；普通图谱同步只汇报旧快照数量，不自动删除。

clean-history.ps1 默认只列出候选项。它要求目标目录名为 graphify-out，拒绝符号链接，并只允许删除其直接子目录中命名为 YYYY-MM-DD 的目录。Keep 至少为 1。

用户明确要求清理且确认候选后，才运行脚本并带 -Apply；可先带 -WhatIf 查看将执行的操作。不得清理 graphify-out/cache/、根 graph.json 或 merged-graph.json。

## 7. 红线

1. **禁止在工作区根直接跑 `graphify .`**：会吸进 `harness规约工程/`、`.codebuddy/`（含 memory）、流水线产物等非代码目录。子图谱只在各子工程目录内构建，工作区根只放 merge 产物。
2. **禁止动 cache 与根图谱文件**：cache、根 graph.json 和 merged-graph.json 不得清理；历史快照仅按 §6 的显式请求流程处理。
3. **语义回写只能经 `write-semantics.py` 脚本**，禁止对几十 MB 的 JSON 手工 `replace_in_file`。
4. **跨仓边必须有源码调用点证据**；契约只用于核对两端语义，不能单独证明调用。证据不足时不创建边、不标记 `AMBIGUOUS` 为事实。
5. **失败如实上报**：命令失败、语义缺失（社区未命名 / 跨仓边未补）不得谎称"同步成功"，不得伪造校验通过。
6. **只读工程（画像标只读）默认不参与增量同步**，仅在画像标注该工程升级时手动刷新。
