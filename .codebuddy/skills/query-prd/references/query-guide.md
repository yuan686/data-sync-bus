# query-prd 查询指引 + 现状理解输出样张

本文件中的页面、接口、字段和业务结论都是虚构样例，只展示格式。查询必须引用当前可读取的 PRD 文件和章节，不得照抄样例。

## 一、prd/ 结构速查

```text
prd/
├── README.md                       # 系统总览 + 模块总览 + 页面清单 + 全局约定
├── pages/
│   ├── 01-crm-subscription-list.md
│   └── 02-crm-subscription-detail.md
└── appendix/
    ├── api-inventory.md            # 表头：接口标识 | Method | Path | 所属服务 | 业务说明
    ├── enum-dictionary.md          # 表头：枚举名 | 值 | 业务含义 | 定义来源
    └── page-relationships.md       # 表头：源页面 | 目标页面 | 携带参数 | 说明
```

## 二、落点速查（§5 映射表展开）

| 查询意图 | 读法 |
|---------|------|
| 某功能/页面现状 | 先 `read_file prd/README.md` 页面清单定位文件名 → `read_file prd/pages/<文件>.md` |
| 某接口存量定义 | `read_file prd/appendix/api-inventory.md`，按「接口标识」列定位锚点 |
| 某枚举业务含义 | `read_file prd/appendix/enum-dictionary.md`，按「枚举名」列定位 |
| 页面间跳转 | `read_file prd/appendix/page-relationships.md` |
| 系统模块划分 | `read_file prd/README.md`「模块总览」 |

锚点约定：页面「依赖接口」引用 `api-inventory.md#接口标识`，「字段」引用 `enum-dictionary#枚举名`。

## 三、现状理解输出样张（分调用方）

### S1 → clarification.md「现状理解」章节

```markdown
## 现状理解 · 订阅模块
- 页面：订阅列表 / 订阅详情（prd/pages/01-crm-subscription-list.md）
- 现有交互：列表按客户/状态筛选；行操作「跟进」仅状态=生效中可见
- 业务规则：已取消订阅默认不显示，勾「含已取消」后显示
- 枚举：订阅状态 0~3（待生效/生效中/已取消/已过期），见 enum-dictionary#订阅状态
- 存量接口：subscription-list、subscription-detail、subscription-advance
- 待澄清：需求新增「批量跟进」，PRD 未见此交互，需确认是否复用 subscription-advance
- 依据：prd/pages/01-crm-subscription-list.md + prd/appendix/api-inventory.md
```

### S2 → specs「复用存量规则」章节

```markdown
## 复用存量规则
- 列表筛选/分页交互沿用「订阅列表」现有模式（prd/pages/01-crm-subscription-list.md）
- 状态枚举复用 订阅状态 0~3，新增「批量跟进」不引入新状态
```

### S3 → design/architecture「存量接口复用」章节

```markdown
## 存量接口复用
- subscription-advance 已承载「跟进」语义（api-inventory.md），批量跟进需评估扩展 vs 新增接口
- 字段 customer_id 业务含义见 enum-dictionary#订阅状态 关联的客户维度
```

### S6 → reviews/「业务一致性审查」章节

```markdown
## 业务一致性审查
- 新页面「批量跟进」未遵守存量「已取消默认不显示」规则，建议对齐 prd/pages/01-crm-subscription-list.md
- 订阅状态标签色与 enum-dictionary#订阅状态 一致 ✓
```

### S8 → change-log.md「PRD 增量范围」章节

```markdown
## PRD 增量范围（同步前读现状）
- 页面：订阅列表（修改，新增「批量跟进」交互）；订阅详情（不变）
- 接口：subscription-advance（扩展支持批量）；subscription-list/detail（不变）
- 枚举：订阅状态（不变，复用）
- 页面关系：订阅列表 → 批量跟进页（新增一条导航）
```

## 四、查不到时的退路

PRD 缺失页面、滞后或与代码不符时，按序退回：

1. `api-contract/`（本次 change 接口真相源）
2. 图谱 `query-graphify`（技术影响面）
3. `search_content` / `search_file` / `lsp`（代码定位）

禁止在 PRD 查不到时凭空补现状。
