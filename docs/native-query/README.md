# Pixels 原生 SQL 开发索引

目标是保留 Trino 查询能力，同时让用户能从同一个服务入口选择 Pixels 原生执行。
本目录按功能记录跨模块改动。每次记录包含改动范围、调用顺序、配置、验证和未覆盖项。

## 本轮记录

| 时间 | 主题 | 涉及模块 |
| --- | --- | --- |
| 2026-12-17 | [服务入口与双引擎路由](2026-12-17-server-routing.md) | common、server、native、daemon |
| 2026-12-17 | [Native 查询协调与 Worker 宿主迁移](2026-12-17-query-coordinator.md) | common、server、native、planner、turbo、独立的 pixels-trino 仓库 |
| 2026-12-28 | [原生 Batch 任务领取与阶段管理](2026-12-28-queued-batch.md) | server、native、planner、turbo |

## 代码职责

| 到哪里找 | 负责什么 | 不在这里做什么 |
| --- | --- | --- |
| [pixels-common](../../pixels-common/src/main/java/io/pixelsdb/pixels/common/server) | 客户端和服务端共享的 REST 类型 | 连接具体引擎 |
| [pixels-server/controller](../../pixels-server/src/main/java/io/pixelsdb/pixels/server/controller) | 接请求、排队、查询状态和缓存结果 | 解析 SQL、创建 Worker |
| [pixels-server/query](../../pixels-server/src/main/java/io/pixelsdb/pixels/server/query) | 确定引擎，适配 JDBC 或 Native API | 编排物理阶段 |
| [pixels-server/coordinator](../../pixels-server/src/main/java/io/pixelsdb/pixels/server/coordinator) | 跟踪 Native 查询和事务，托管 Worker 协调服务 | 自行执行扫描与聚合 |
| [pixels-native](../../pixels-native/README.md) | CLI、Java 入口、逻辑转换、物理计划、事务和结果读取 | HTTP 路由 |
| [pixels-parser](../../pixels-parser) / [pixels-planner](../../pixels-planner) | SQL 解析、生成计划、执行物理算子 | 管理 REST 请求 |
| [pixels-turbo](../../pixels-turbo) | Invoker、平台 Worker 与公共算子 | 选择 SQL 引擎 |
| [pixels-daemon](../../pixels-daemon) | 元数据、事务等服务，本轮修复追踪 ID 绑定 | 决定用户选用何种引擎 |

## Review 习惯

- 从对应日期的记录进入。按入口、分支、执行、结果、测试的顺序阅读。
- 在 VS Code 远程工作区打开整个 pixels 仓库。Ctrl+P 搜类名，F12 进入定义，Alt+左箭头返回。
- 改动已有模块时，记录触发原因和兼容性影响。独立问题单列，避免把它当作路由必需的设计。
- 环境备份、日志、PID、机器专属配置和带凭据的文件保留在仓库外。
