# Pixels 原生查询入口

支持单表扫描、直接列选择、别名、列重排和重复列，以及无分组/普通 GROUP BY 的
COUNT(*)、COUNT(列)、整数 SUM、MIN/MAX。当前执行模式仅支持
`batch`，默认采用本地 Invoker 和 `file` 存储。表、layout 和文件须已登记。

```bash
source "$HOME/.config/pixels-dev/env.sh"
cd /home/pixels/workspace/pixels
mvn -B -ntp -pl pixels-native -am install -DskipTests
mvn -B -ntp -pl pixels-native package
export JAVA_TOOL_OPTIONS='--add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED'
java -jar pixels-native/target/pixels-native-0.2.0-SNAPSHOT-full.jar \
  --execute --schema YOUR_SCHEMA --sql 'SELECT amount AS total, city FROM orders'
```

上述 JVM 参数用于当前 Ubuntu 的 Java 23 环境。
原有 `--explain`、`--explain --pixels`、`--explain --physical` 继续可用。

Java API：`new NativeQueryEntry(metadata).execute(schema, sql, transactions)`。
返回 `NativeQueryResult`：`columns` 保存输出列名，`types` 保存 SQL 类型，
`rows` 保存结果行。单元格为文本，SQL NULL 对应 Java/JSON null。
行使用列表表示，以保留重复输出列。未指定排序的查询不保证行顺序。

## 执行平台

用 `--execute --platform local` 或省略平台运行本地查询。Java API 的第四个参数可传
`FunctionService.local` 或 `FunctionService.lambda`。平台选择只绑定到当前物理根算子，
不会修改现有 Trino 连接器使用的全局配置。EXPLAIN 不初始化平台。

两种平台都由 `NativeBatchExecution` 调用 `plan.getRootOperator().execute()`。
扫描根算子直接派发 SCAN。聚合根算子通过 `executePrev()` 派发 SCAN，
确认全部成功且局部文件路径与计划一致后，再派发 AGGREGATION。
`BatchStage` 经 `InvokerFactory` 和 `InvokerProvider` 选取对应的调用器。
原生批处理等待本阶段所有任务完成，保留原有云端调用方的阶段重叠策略。

* local 要求输入和中间存储为 `file`。本地调用器通过线程池并行分发独立任务副本，
  LocalWorker 为每次请求单独创建上下文。结果只从本次查询临时目录读取。
* lambda 需显式指定 `--platform lambda`，会产生真实云调用及费用。需启用 s3 存储，
  输入表和输入、中间存储均为 s3，`executor.intermediate.folder` 为 `s3://bucket/prefix/`。
  中间与最终输出共用该前缀下的独立查询目录。原有 Lambda Provider 初始化时会读取
  已配置的函数规格，需准备相应函数、区域、凭据与 S3 访问权限，以及匹配当前代码的 Worker 包。
  清理仅按本次分配的对象键执行。若远端请求状态不明，迟到写入可能残留，应配置临时对象过期策略。

结果读取完成、临时文件清理完成后提交事务；失败时尝试回滚。
回滚失败保留为 suppressed exception；RPC 超时不能确认服务端最终状态。
复用 `native.physical.plan.timeout.ms` 和 `native.physical.rollback.timeout.ms`
限制 RPC 等待；该设置不强制中断 Worker，也不覆盖 SQL 解析。

当前结果会完整物化到内存，适用于开发验证的小结果集。
尚未接入 WHERE、HAVING、JOIN、排序、AVG、DISTINCT 聚合、聚合 FILTER、分组集和流式结果接口。
聚合参数限直接列引用；SUM 当前限整数类型，溢出报错。

两阶段聚合：PixelsPlanner 生成 AggregationBatchOperator，扫描 Worker
输出局部状态，最终 Worker 读取已校验的局部文件并合并。
COUNT(*) 使用内部 COUNT_ALL，不受业务列 NULL 影响；最终阶段合并 COUNT 的局部和。
公共 Worker 显式检查每个并行任务的 Future，确保子任务失败会向查询入口传播。
SUM/MIN/MAX 忽略 NULL，全 NULL 时返回 NULL。空输入无分组返回一行，COUNT 为 0；
空输入分组查询返回零行。没有登记文件时也支持上述空输入语义。

```bash
java -jar pixels-native/target/pixels-native-0.2.0-SNAPSHOT-full.jar \
  --execute --platform local --schema native_cli_demo \
  --sql 'SELECT city, COUNT(*), SUM(amount), MIN(amount), MAX(amount) FROM orders GROUP BY city'
```

真实集成验证（先 package，服务须运行）：

```bash
PIXELS_NATIVE_INTEGRATION=true mvn -B -ntp -pl pixels-native \
  -Dtest=NativeAggregateIntegrationTest,NativeExecutionIntegrationTest,NativePhysicalIntegrationTest test
```

集成测试创建并清理隔离的元数据和真实 Pixels 文件，检查 80 行已知数据、
NULL、中文/转义字符、输出映射、打包 CLI，以及扫描失败后的回滚和临时目录清理。
聚合测试要求至少两个局部任务，核对跨任务分组、NULL 分组、多分组键、重复输出、
空输入及全 NULL，并验证局部失败和仅最终合并溢出时的回滚和清理。
