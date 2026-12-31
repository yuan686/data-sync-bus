# 构建、测试与贡献

本页说明如何构建和测试 `data-sync-bus`、本地运行示例、构建与发布文档站点，以及贡献代码和文档时的约定。项目采用 Apache License 2.0，欢迎通过 Issue 和 Pull Request 反馈问题或贡献代码。

## 1. 仓库结构

```text
data-sync-bus/
├── pom.xml                                  # 父 POM（Spring Boot 3.5.x parent，Java 21）
├── data-sync-common/                        # 公共契约：信封、枚举、编解码、常量、领域模型
├── data-sync-producer-spring-boot-starter/  # 生产端 Starter：outbox、relay、回填、死信、清理
├── data-sync-consumer-spring-boot-starter/  # 消费端 Starter：镜像写入、ChangeHandler、监控
├── data-sync-notification-spring-boot-starter/ # 可选可靠通知 Starter：收件箱、通知意图、执行器
├── data-sync-example/
│   ├── common/                              # 示例共享模型与响应封装
│   ├── producer/                            # 示例生产端（端口 9992）
│   └── consumer/                            # 示例消费端（端口 9991）
├── docs/                                    # VitePress 文档站点源码（本网站）
│   ├── .vitepress/                          # 站点配置与主题
│   ├── guide/                               # 指南、各 Starter 文档、扩展与运维
│   ├── api/                                 # 示例接口文档
│   └── public/                              # 静态资源（logo 等）
├── producer.http / consumer.http            # 示例接口请求脚本
├── README.md                                # 仓库入口说明
└── LICENSE
```

模块职责、包结构与依赖关系详见[项目总览](/guide/overview)与[架构与设计原理](/guide/architecture)。

## 2. 环境要求

| 工具 | 版本 | 说明 |
|---|---|---|
| JDK | 21 | 父 POM 使用 Spring Boot 3.5.16 与 Java 21 |
| Maven | 3.9+ | 构建与测试 |
| Node.js | 20+（npm 10+） | 仅构建文档站点时需要 |
| MySQL | 8.0+ | 运行示例与部分集成测试 |
| Redis | 6+ | 生产端示例的 relay 锁与唤醒 |
| Kafka | 3.x | 示例投递与消费、Kafka 集成测试 |

示例额外使用环境变量注入凭据（`DB_PASSWORD`、`DB_USERNAME`、`EXAMPLE_AUTH_TOKEN`、`EXAMPLE_AUTH_TENANT_ID`），不要把真实凭据提交到仓库。

## 3. 构建与测试

### 3.1 编译安装

```bash
# 全量编译打包安装（显式跳过测试）
mvn clean install "-Dmaven.test.skip=true"
```

根项目及 starter 坐标 `groupId=io.github.yuan686`，版本 `1.0.8`；示例模块不在发布范围内。

### 3.2 运行测试

单元测试使用 JUnit 5 + Mockito + AssertJ。测试与编译分开执行；带外部依赖的测试需要本机中间件：

```bash
# 生产端 Starter 测试示例
mvn -pl data-sync-producer-spring-boot-starter -am test "-Dmaven.test.skip=false" \
  "-Dtest=OutboxWriterTest,RelayWorkerTest" "-Dsurefire.failIfNoSpecifiedTests=false"

# 消费端 Starter 测试示例
mvn -pl data-sync-consumer-spring-boot-starter -am test "-Dmaven.test.skip=false" \
  "-Dtest=ConsumerWorkerTest,CatchUpTrackerTest" "-Dsurefire.failIfNoSpecifiedTests=false"
```

外部依赖测试说明：

- `JdbcChangeWriterTest`、`ProducerSchemaInitializerMysqlTest`、`NotificationFlowExampleTest` 等依赖本机 MySQL，通过环境变量 `DSB_TEST_JDBC_USER` / `DSB_TEST_JDBC_PASSWORD` 提供账号（数据库地址与库名以测试代码为准）。
- `ConsumerRetryResumeKafkaExampleTest` 需要本机 Kafka，默认 `127.0.0.1:9092`，可通过环境变量或系统属性 `DSB_TEST_KAFKA_BOOTSTRAP_SERVERS` 覆盖。
- 真实 Kafka 测试每次创建带随机后缀的独立 topic 与消费组，不会删除共享测试集群上的 topic；运行前确认中间件可用。

### 3.3 本地运行示例

```bash
mvn clean install "-Dmaven.test.skip=true"
mvn -pl data-sync-example/consumer -am spring-boot:run   # 9991
mvn -pl data-sync-example/producer -am spring-boot:run   # 9992
```

完整步骤（DDL 导入、环境变量、接口调用与验证）见[快速上手](/guide/quick-start)；示例接口见[示例 API 文档](/api/data-sync-example-producer/)。

## 4. 文档站点

文档站点基于 [VitePress](https://vitepress.dev/)，源码在 `docs/`，部署到 GitHub Pages：`https://yuan686.github.io/data-sync-bus/`。

```bash
cd docs
npm install          # 安装依赖（VitePress、gh-pages、vue）
npm run docs:dev     # 本地开发预览（默认 http://localhost:5173/data-sync-bus/）
npm run docs:build   # 构建静态站点到 docs/.vitepress/dist
npm run docs:preview # 预览构建产物
npm run docs:deploy  # 构建并发布到当前仓库的 gh-pages 分支
```

发布说明：

- **推送即自动发布**：`.github/workflows/deploy-docs.yml` 在每次推送到 `master`（以及手动触发）时自动执行 `npm ci` → `npm run docs:build` → 将构建产物强制推送到 `gh-pages` 分支，GitHub Pages 随后自动更新。因此只需正常提交并推送 `docs/` 源码，无需手工发布；推送后可在仓库 Actions 页面查看 `Deploy Docs to GitHub Pages` 运行状态。
- 自动发布失败时（如 Actions 不可用），可在本地备用执行 `npm run docs:deploy` 手动推送到 `gh-pages` 分支（需要本机配置好 GitHub 推送权限）；两者发布内容一致。
- GitHub 仓库设置中 Pages 的发布源应为 `gh-pages` 分支根目录（`/`）。若通过脚本初始化，可在仓库 Settings → Pages 选择 `Deploy from a branch` → `gh-pages` → `/`。
- 不要手工编辑 `gh-pages` 分支；该分支是构建产物，每次发布会被工作流覆盖。
- `docs/.vitepress/config.mts` 中 `base` 固定为 `/data-sync-bus/`，与 GitHub Pages 项目站点路径一致；如更换仓库名或改为自定义域名需同步调整 `base` 与 `head` 中的图标路径。
- `ignoreDeadLinks: false`：构建时会校验站内链接与锚点，出现死链会构建失败，提交前请先本地 `npm run docs:build`；工作流同样会执行该检查，构建失败时 Pages 不会更新。
- 新增文档页时，在 `docs/guide/` 下创建 Markdown 并在 `docs/.vitepress/config.mts` 的 `nav` / `sidebar` 中登记（或作为既有章节的二级页面）；使用绝对路径链接（如 `/guide/consumer`）避免相对路径歧义。
- 依赖与构建产物已在 `.gitignore` 中忽略（`docs/node_modules/`、`docs/.vitepress/cache/`、`docs/.vitepress/dist/`）；`docs/public/` 下的文件（如 `.nojekyll`、`logo.svg`）会原样发布到站点根目录。

## 5. 代码约定

- 包名与坐标统一为 `com.datasync.*` / `io.github.yuan686`；新增类遵循现有模块分包（`api`、`config`、`domain`、`outbox`、`delivery`、`republish`、`consumer`、`notification` 等）。
- 面向接入方的入口保持小接口与不可变值对象（record）；框架内部实现类不对外暴露为扩展点，除非有明确的替换需求与文档说明。
- 公共常量与校验复用 `BusConstants`、`BusinessValidations` 等既有工具，不重复造轮子。
- 注释和 Javadoc 使用中文，说明"为什么"和约束边界（例如并发、事务、失败语义），不要只复述代码。
- 对外可见行为变更需同步更新：
  - 对应 Starter 的文档页（`docs/guide/producer.md`、`consumer.md`、`notification.md`、`protocol.md`）；
  - 配置项变化需更新配置表与启动校验说明；
  - 如影响仓库入口说明，更新 `README.md`。
- 保持向后兼容：线协议版本、字段含义、状态枚举、表结构默认由版本化脚本演进；`schema-update` 只做补表/补列/补索引，不做破坏性修改。
- 不提交构建产物、IDE 配置、真实凭据或本机路径；`.gitignore` 已覆盖常见项。

## 6. 测试约定

- 对事务、并发、租约、状态机等关键机制，优先补充可重复的单元测试（Mockito/内存实现）；需要数据库的写入语义与 DDL 校验用真实 MySQL 测试覆盖（通过 `DSB_TEST_JDBC_*` 控制）。
- Kafka 消费与重试恢复等集成测试要求可独立运行、使用随机后缀的 topic 与消费组、不依赖执行顺序、不污染共享集群。
- 涉及状态机的测试应覆盖关键迁移与边界：重试耗尽、租约回收、人工 `resolve` / `cancel`、重复投递。
- 修改 SQL 或表结构时，同步更新 `META-INF/` 下的脚本并验证 `schema-update=true/false` 两种路径。

## 7. 提交与 PR

1. 从 `master` 切出特性分支，保持变更聚焦。
2. 提交前执行 `mvn clean install "-Dmaven.test.skip=true"` 确认编译通过，并运行受影响的测试。
3. 文档变更在 `docs/` 下执行 `npm run docs:build` 确认无死链与构建错误。
4. 提交信息推荐采用 Conventional Commits 风格（如 `feat(notification): ...`、`fix(producer): ...`、`docs: ...`），说明变更动机与影响范围。
5. 在 PR 描述中写明：变更内容、兼容性影响、验证方式（命令与结果）、关联 Issue。
6. 涉及配置默认值、启动校验、表结构或线协议的变化，务必在 PR 描述中显式列出迁移步骤。

## 8. 发布流程（维护者）

- 统一升级各模块 `pom.xml` 中的版本号（父 POM 的 `revision` 或子模块版本）并更新文档中的版本引用。
- 执行完整构建与测试（含 MySQL / Kafka 集成测试）。
- 在 GitHub 创建 Release 并发布文档站点（`cd docs && npm run docs:deploy`）。
- 发布后检查 `https://yuan686.github.io/data-sync-bus/` 与 Maven 坐标可用性。
