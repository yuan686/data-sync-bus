# query-graphify 查询命令速查 + 影响分析输出样张

本文件的命令输出和业务名称都是虚构示例，只说明格式。必须实际运行当前宿主可用的命令并引用真实输出，不得照抄样例结论。

## 一、graphify 查询命令速查

所有命令均需带 `--graph` 指向总图谱（默认读的是 `graphify-out/graph.json`，不是合并图）。

| 命令 | 用途 | 示例 |
|------|------|------|
| `graphify query "..."` | 语义搜索节点 | `graphify query "订阅列表在哪处理" --graph graphify-out/merged-graph.json` |
| `graphify path "A" "B"` | 两点最短路径 / 耦合链 | `graphify path "SubscriptionController" "CustomerController" --graph graphify-out/merged-graph.json` |
| `graphify explain "X"` | 节点解释 + 邻居 | `graphify explain "SubscriptionController" --graph graphify-out/merged-graph.json` |
| `graphify section "X"` | 打印 Markdown 章节 | `graphify section "docs/api.md#订阅" --graph graphify-out/merged-graph.json` |

补充参数：`query` 支持 `--dfs`（深度优先追踪执行路径）、`--depth N`（遍历深度，默认 2）；`path` 支持 `--undirected`（忽略边方向）。

辅助读取（`read_file`）：
- `graphify-out/GRAPH_REPORT.md`：god nodes（高耦合节点）、社区（功能域）、suggested questions。
- `graphify-out/semantics.json`：有来源锚点的社区命名与跨仓调用边（`source_ref` 要指向实际源码位置；契约只作映射核对）。

## 二、影响分析输出样张（按调用方）

### S1 需求分析 → clarification.md「现状理解」章节

```markdown
## 现状理解 · 订阅模块
- 功能域：社区「订阅与订单」（semantics.json community_labels id=3；样例值）
- 现有节点：SubscriptionController / SubscriptionService / subscription 表（graphify explain 定位）
- 关键依赖：subscription.customer_id 外键关联 customer 表，改动需核对客户字段来源
- 待澄清：需求未说明订阅列表是否含「已取消」状态，需人工确认
- 依据：graphify explain "SubscriptionController" + GRAPH_REPORT.md 社区 #3
```

### S3 技术方案 → design/architecture「影响面」章节

```markdown
## 影响分析 · 订阅列表接口
- 改动节点：SubscriptionController#list
- 下游影响：CustomerController（只读依赖）、order 表（外键关联）——graphify path 3 跳
- 跨仓调用：crm-system/subscriptionApi → saas-crm-backend/SubscriptionController（semantics.json 跨仓边，依据 api-contract/subscription.md）
- 风险点：god node SubscriptionService（度 12），牵连面大，列入重点方法标记
- 依据：graphify path "SubscriptionController" "CustomerController" + semantics.json edges
```

### S6 审查 → reviews/「影响面审查」章节

```markdown
## 影响面审查
- 改动模块：SubscriptionController（新增 advance 接口）
- 跨模块牵连：order 表 + CustomerController 只读依赖，未见破坏性变更
- 跨仓边核对：前端 subscriptionApi 调用与契约一致
- 结论：影响面收敛，无越界改动
- 依据：graphify path "SubscriptionController" "order" + api-contract/subscription.md
```

### S8 归档 → change-log.md「变更影响面」章节

```markdown
## 变更影响面
- 后端：subscription 表（新增）+ 2 接口（list / advance）
- 前端：订阅列表 / 详情 / 跟进 三处页面
- 图谱同步：见 sync-update-graphify 台账（本次新增节点 3、跨仓边 2）
```

## 三、查询不到时的退路

图谱缺失节点、滞后或语义噪声大时，按以下顺序退回：`graphify explain`（精确节点）→ `search_content`/`search_file`（代码定位）→ `lsp`（符号定义/引用）。禁止在图谱查不到时凭空补影响面。
