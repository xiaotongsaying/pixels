# 2026-12-17 · Native 查询协调与 Worker 服务宿主迁移

[开发索引](README.md) · [上一步的双引擎路由](2026-12-17-server-routing.md)

## 先区分三个生命周期

| 对象 | 数量 | 作用和结束时机 |
| --- | --- | --- |
| [WorkerCoordinateHost](../../pixels-server/src/main/java/io/pixelsdb/pixels/server/coordinator/WorkerCoordinateHost.java) | 每个启用宿主的 Spring 上下文一个 | 启动时同步绑定 Worker gRPC 端口，关闭时释放。与普通业务 gRPC 端口相互独立 |
| [NativeQueryCoordinator](../../pixels-server/src/main/java/io/pixelsdb/pixels/server/coordinator/NativeQueryCoordinator.java) | Spring 单例 | 接收已出队的 Native 查询，关联 REST token 和本次查询，停止接收后等待清理 |
| [NativeQueryControl](../../pixels-native/src/main/java/io/pixelsdb/pixels/nativequery/execution/NativeQueryControl.java) | 每次 Native 执行一个 | 跟踪事务 ID、执行阶段和取消意图，查询退出即从活跃表移除 |

## 一条查询怎么走

1. QueryManager 保留原有排队、状态查询、结果缓存。QueryRouter 选定 Native 后经 NativeQueryRunner 把 traceToken 传入 NativeQueryCoordinator.execute。
2. admit 校验宿主状态、拒绝重复 token 和关停期间的新请求。每次调用创建独立的 NativeQueryEntry，planPixels 完成解析、验证和逻辑转换。
3. NativeQueryExecutor.execute 使用同一套 CLI / REST 事务代码。开启只读事务后记录 transId，生成物理计划，交给 NativeBatchExecution 执行根算子并读取结果。
4. 执行器在开始事务前、开始事务后、执行前、提交前检查取消。取消与进入提交使用同一把锁。提前取消会阻止提交，已开的事务沿现有异常路径回滚。进入提交后拒绝取消。
5. finally 完成缓存与活跃表清理。NativeQueryRunner 映射列和结果。Trino 继续走 JDBC。
6. 关停时 QueryManager 停止入队线程并关闭执行池的接收端，协调器请求取消，最多等待 30 秒。随后中断剩余执行线程。Spring 最后关闭 Worker 服务，最多等待 5 秒再强制关闭 RPC。

这是协作式取消。已经发往 Worker 的任务仍须等批次完成，超时关停时无法保证远端任务已停止。cancel(token) 是服务内部方法，本轮没有开放 HTTP 取消接口。

## 哪个进程监听 18894

Pixels 和 Connector 使用同一份 pixels.properties。重启对应进程后生效。

| worker.coordinate.server.owner | 宿主 |
| --- | --- |
| pixels-server | 新配置默认。由 pixels-server 启动 WorkerCoordinateServer，Trino 不监听 |
| trino | 保留旧 Trino 流式查询。在 Trino Coordinator 内按 Connector 引用计数，最后一个使用者退出时关闭 |
| 旧文件未设置 | batch 由 pixels-server 托管，stream 延续旧 Trino 行为 |

- worker.coordinate.server.host 和 .port 仍是 Worker 的目标地址。本地使用 localhost 和 18894。远端需提供 Worker 可达的内网地址。
- pixels.query.worker-bind-address 可单独覆盖服务端绑定地址。留空使用上面的 host。未加密的 Worker RPC 只应开放在可信网络。
- pixels.query.worker-coordinate-enabled=false 用于同机非宿主实例。它不会让 Trino 自动接管。冲突时宿主启动直接失败。
- Spring 的 grpc.server.port=-1 仅禁用业务 gRPC。Worker RPC 由 WorkerCoordinateHost 独立管理。

## 范围边界

当前 Native SQL 只支持 batch。物理根算子仍通过 Invoker 下发任务，Worker 不会向 gRPC 重复领取同一批扫描任务。
PlanCoordinatorFactory 的计划表是 JVM 本地对象。旧 Trino stream 查询若将计划注册在 Trino 内存中，另一个 JVM 无法读取，故为该路径保留 trino 宿主并校验。
后续接入 Native stream 时，需要在同一个 pixels-server JVM 注册和回收真实阶段计划、管理 Worker 租约、取消及超时。现有 initPlanCoordinator 会改写 ScanInput 的 split 列表，不能直接套到 batch 计划上。

## 本轮改动分类

| 模块 | 文件 | 改动 |
| --- | --- | --- |
| common | pixels.properties | 新配置模板指定宿主 |
| server / coordinator | NativeQueryCoordinator、WorkerCoordinateHost | 单查询生命周期和常驻 gRPC 服务分开 |
| server / query、controller | QueryRouter、NativeQueryRunner、QueryManager | 注入协调器、传递 token、关停顺序 |
| server / resources | application.properties | 实例开关和绑定地址 |
| native / execution | NativeQueryControl、NativeQueryExecutor | 事务关联、取消检查和提交互斥 |
| planner / coordinate | WorkerCoordinateServer、WorkerCoordinateServiceImpl | 同步绑定、优雅关闭、注册前校验计划和阶段 |
| turbo / worker-common | BasePartitionStreamWorker、BasePartitionedJoinStreamWorker | 删除硬编码测试机地址，和 ScanStreamWorker 共用 WorkerCommon 的地址配置 |
| 独立 pixels-trino / connector | PixelsConnectorFactory、PixelsConnector、PixelsWorkerCoordinator、PixelsSplitManager | 仅宿主负责启停，多 catalog 共享，流式计划校验 |
| 测试 | QueryRouterTest、WorkerCoordinateHostTest、NativeQueryCoordinatorTest、NativeExecutionIntegrationTest | 注入、端口与 RPC、token 隔离、关停、取消和事务 |
| 文档 | pixels-server/README.md、docs/native-query/README.md、本页 | 入口和变更说明 |

## 复验

从 Ubuntu 的 pixels 仓库根目录运行。先按[服务路由记录](2026-12-17-server-routing.md)加载开发环境。运行中的 Spring Boot jar 不要直接覆盖。

```bash
ss -ltnp | grep -E ':18894 |:18901 |:8080 '
python3 pixels-server/src/test/scripts/check_query_routing.py
mvn -pl pixels-server -DskipTests=false \
  -Dtest=WorkerCoordinateHostTest,NativeQueryCoordinatorTest,QueryRouterTest test
```

- 18894 和 18901 应显示相同的 pixels-server PID。8080 应显示独立的 Trino PID。
- 服务器测试通过 9 项。使用真实回环 gRPC 连接和测试阶段，验证注册、续租、领任务、完成、终止、错误阶段、占用端口及 Spring 关闭后重新绑定。
- Native 普通测试通过 44 项，集成测试另行开启后通过 12 项，包括事务开启后取消和进入提交后拒绝取消。
- Trino 关闭时 Native 三种提示都查得预期的 4 组。Trino 恢复后两个引擎都通过原有 REST 脚本，四条并发 COUNT(*) 均返回 80。
- 本轮只在开发机替换了 Connector 主 jar，使用本地 worker。未部署 AWS，未验证完整 Stream SQL 或远端云函数。Trino 费用追踪仍按上一轮本地启动参数关闭。
