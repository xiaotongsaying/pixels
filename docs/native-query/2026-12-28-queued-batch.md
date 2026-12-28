# 2026-12-28 · 第一阶段，原生 Batch 任务领取与阶段管理

[开发索引](README.md) · [上一步的宿主迁移](2026-12-17-query-coordinator.md)

## 验收范围

本轮接通 pixels-server 内 Native 本地查询与 WorkerCoordinateServer。直接执行的 Batch 仍可用来对照。
本地 Worker 与计划表在同一 JVM，调度经过真实 gRPC。两个执行线程不代表两台机器。未更改 CLI 或接入 Calcite Server。

## 从一条查询追踪至 Worker

1. NativeQueryCoordinator.admit 取得 WorkerCoordinateHost 的本机监听地址，把地址、并发上限和超时时间交给 NativeQueryControl。
2. NativeQueryExecutor 使用已有只读事务。NativeBatchExecution.prepare 先绑定中间文件和输出路径，再创建 QueuedBatch，退出时先释放协调资源，再清理本次查询的文件。
3. QueuedBatch 将计划发布到 PlanCoordinatorFactory。事务 ID 不能覆盖已注册计划。纯扫描只有阶段 0。聚合的最终阶段为 0，上游扫描和局部聚合为 1。无注册文件时保留原有空输入语义，只建最终阶段。
4. 一个完整 ScanInput 对应一个任务，包含原有的所有 split。BatchQueue 以任务序号索引输入和输出，gRPC 只传任务 ID 和阶段标识，避免传递含存储配置的请求。保留原有 Stream 初始化逻辑。
5. 物理根算子 execute / executePrev 顺序不变。InvokerFactory 选取 LocalInvoker，launch 在本地池运行 BatchWorker。每个 Worker 注册、续租、循环领一项、调用公共 Worker、回报结果并退出。公共扫描和聚合算子没有另写一份。
6. 同一任务只允许领取一次。完成回报需来自领取该任务的有效 Worker。最终聚合要求全部上游任务成功，按原计划顺序读取输出。任务失败不自动重试写文件，避免重复写入。
7. 异常和取消会阻止后续领取或进入下一阶段。等待已启动的 Worker 收尾后释放心跳线程、RPC 通道、计划和 Worker 注册，沿用事务回滚和文件清理。过期 Worker 的后续请求得到 NOT_FOUND。

## 配置与限制

| pixels-server 的 Spring 配置 | 默认值 | 用途 |
| --- | --- | --- |
| pixels.query.batch-pull | true | 本机宿主启用且平台为 local 时走队列。设 false 切回直接下发 |
| pixels.query.batch-workers | 2 | 每阶段 Worker 上限，范围 1 到 64，实际并发还受本机线程池限制 |
| pixels.query.batch-timeout-ms | 30000 | 整个排队执行的协作式时间预算，检查点在阶段和任务边界 |

租约沿用 pixels.properties 的 executor.worker.lease.period.ms，当前 10000 ms。每约三分之一租期续租。
每次 Worker RPC 有独立截止时间，取 5 秒、三分之一租期和配置执行预算三者中的最小值。
已经进入公共 Worker 的调用需要等它退出。若底层 I/O 永久阻塞，任务超时无法强制终止该线程。没有实现跨机器容错重试。

## 复验

从 Ubuntu 的 pixels 仓库根目录执行。沿用[服务启动说明](2026-12-17-server-routing.md)的 Java 环境和本机开发参数。
运行中的服务使用 18901，协调服务使用 18894。不要直接覆盖正在运行的 jar。

```bash
python3 pixels-server/src/test/scripts/check_query_routing.py
grep 'Queued batch trans=' ~/setup-logs/native-queued-batch/rest.log | tail -12
```

取消仅作用于仍在排队或执行且允许取消的 Native 查询。使用提交返回的 traceToken，accepted 为 true 表示已接受取消请求。
进入提交后、重复取消、未知 token 或 Trino 请求返回 false。队列移交中的极短窗口也可能返回 false。
继续查状态和结果，确认 FINISHED 及错误信息。该接口沿用现有服务的访问控制，测试服务仅监听回环地址。

```bash
curl -fsS -H 'Content-Type: application/json' -d "{\"traceToken\":\"$token\"}" \
  http://127.0.0.1:18901/api/query/cancel-query
```

## 变更分类

| 模块 | 文件 |
| --- | --- |
| planner / coordinate | PlanCoordinatorFactory、PlanCoordinator、StageCoordinator、CFWorkerManager、WorkerCoordinateService、WorkerCoordinateServiceImpl |
| planner / plan / physical | QueuedBatch、BatchQueue、BatchWorker、BatchWorkerInvoker、BatchStage、ScanBatchOperator、AggregationBatchOperator |
| turbo / invoker-local | LocalInvoker |
| native / execution | NativeQueryControl、NativeQueryExecutor、NativeBatchExecution |
| server | WorkerCoordinateHost、NativeQueryCoordinator、QueryRouter、QueryController、QueryManager、RestUrlPath、application.properties |
| 测试 | QueuedBatchTest、NativeQueuedIntegrationTest、NativeQueryCoordinatorTest、WorkerCoordinateHostTest |

## 验证和后续计划

- Native 常规测试 50 项，另启用真实文件集成测试 16 项，Server 测试 10 项，全部通过。
- 两个 Worker 乱序执行 7 个任务，核对任务唯一性、顺序和退出后注册表。验证长任务续租、停滞 RPC 截止时间、取消、重复注册和部分启动失败。
- 真实文件扫描逐 ID 检查 80 行，核对 NULL 组和重复键，验证缺文件、最终聚合溢出、空输入与回滚。
- 两个引擎的三种提示和混合并发通过。临时独立进程禁用 Trino 和 MPP 连接、仅用一个 Worker 时仍能领取两个任务。线上回环取消测试已核对工作目录及后续查询。
- AWS 验收后移。Lambda 保留已有按输入调用的 Batch 路径，不参与本地任务引用传递。当前没有 AWS 账号，未测试云端。
- 远端拉取需要可跨进程传递的输入或对象引用、结果回传、可达的协调端点、S3 和租约故障验证。现阶段可继续过滤、表达式、Join 后聚合等开发。
