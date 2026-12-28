# 2026-12-17 · 服务入口与双引擎路由

[返回索引](README.md) · [Server 使用说明](../../pixels-server/README.md) · [Native 的 SQL 范围](../../pixels-native/README.md)

## 按一次查询的顺序看代码

1. [QueryController.submitQuery](../../pixels-server/src/main/java/io/pixelsdb/pixels/server/controller/QueryController.java) 接收原有的 POST 请求。Spring 注入唯一的 QueryManager。
2. [QueryManager.submitQuery](../../pixels-server/src/main/java/io/pixelsdb/pixels/server/controller/QueryManager.java) 先调用 [QueryRouter.resolve](../../pixels-server/src/main/java/io/pixelsdb/pixels/server/query/QueryRouter.java)。非法请求直接返回错误。通过后生成 traceToken，将引擎随 ReceivedQuery 保存，排队期间保持不变。
3. QueryManager.submit 将任务转入线程池。QueryRouter.execute 按已确定的引擎走下面两条分支之一。
   - [TrinoQueryRunner.execute](../../pixels-server/src/main/java/io/pixelsdb/pixels/server/query/TrinoQueryRunner.java) 读取原有 presto.* 配置，设置 JDBC 会话属性，执行 SQL。Trino 通过原 Connector 访问 Pixels。
   - [NativeQueryRunner.execute](../../pixels-server/src/main/java/io/pixelsdb/pixels/server/query/NativeQueryRunner.java) 直接调用 [NativeQueryEntry.execute](../../pixels-native/src/main/java/io/pixelsdb/pixels/nativequery/api/NativeQueryEntry.java)。原生入口完成解析和转换。NativeQueryExecutor 管理事务并调用 PixelsPlanner。NativeBatchExecution 执行物理根算子，沿用阶段编排、InvokerFactory 和公共 Worker。
4. QueryManager.finish 缓存引擎和结果。异常走 fail，再汇入 finish。FINISHED 仅表示执行结束，必须检查结果的 errorCode。失败不会换引擎重新执行。
5. QueryController.getQueryStatus 和 getQueryResult 继续用同一个 traceToken。获取成功的 Trino 结果时，按配置尝试获取费用。Native 直接返回结果。

## 本轮文件清单

| 分类 | 模块与文件 | 改动和理由 |
| --- | --- | --- |
| 接口 | pixels-common / server / QueryEngine、rest/request/SubmitQueryRequest | 新增枚举，增加可选 engine、schema，保留旧构造方法 |
| 接口 | pixels-common / server / rest/response/SubmitQueryResponse、GetQueryResultResponse | 返回实际选择的 TRINO 或 NATIVE |
| 装配 | pixels-server / pom.xml、src/main/resources/application.properties | 引入 Native 普通 jar，排除冲突的日志绑定，增加配置，支持单独开启测试 |
| 生命周期 | pixels-server / controller / QueryController、QueryManager | 注入路由，共享队列、异步状态、结果和异常处理，关闭时释放资源 |
| 分支 | pixels-server / query / QueryRouter、TrinoQueryRunner、NativeQueryRunner、TrinoQueryCosts | 分离引擎选择、两种执行、费用读取 |
| 输出限制 | pixels-native / api/NativeQueryEntry、execution/NativeQueryExecutor、NativeBatchExecution、NativeResultReader | 传入 limitRows，跨多个文件累计行数，保留原 CLI 的行为 |
| 配套修复 | pixels-daemon / transaction / TransContextManager | 仅修改 bindExternalTraceId 获取写锁的一行，详见下文 |
| 测试 | pixels-server / QueryRouterTest、src/test/scripts/check_query_routing.py，pixels-daemon / TransContextManagerTest | 路由规则、HTTP 实测和锁回归 |
| 文档 | pixels-server/README.md、docs/native-query/README.md、本记录 | 快速入口、模块索引、复现和边界 |

本轮沿用已有 parser、planner、Turbo 和 Invoker。没有改动 pixels-trino 仓库、Trino CLI、Web UI、Amphi gRPC 或云端部署。

## 三个独立的选择

| 选择 | 由谁指定 | 行为 |
| --- | --- | --- |
| SQL 引擎 | 请求 engine，缺省用 pixels.query.default-engine | 默认 trino，可改 native。忽略大小写，拒绝空串和未知值 |
| 执行时机 | 请求 executionHint | IMMEDIATE 立即提交。RELAXED 和 BEST_OF_EFFORT 进入相应队列 |
| Native 计算平台 | 服务端 pixels.query.native-platform | 默认 local。lambda 需已有 AWS、存储和函数配置，客户端不能逐条切换 |

Trino 的 RELAXED 检查 MPP 空位，BEST_OF_EFFORT 检查 MPP 并发。原有 cloud_function_enabled 会话提示仍由 IMMEDIATE 决定。
Native 的 RELAXED 出队后直接提交，BEST_OF_EFFORT 等本进程没有运行中的 Native 查询。此处没有实现跨实例资源调度。
Native 的平台选择与 Trino Connector 的云函数开关相互独立。

## 兼容性及配套修复

- 使用旧请求格式且保持默认配置时仍走 Trino。Native 必须提供非空 schema。Trino 可通过 schema 设置默认库。
- limitRows 限制返回行数。省略或传 0 返回空行集，负数拒绝。Native 仍执行全部物理阶段，聚合输入不截断。两端都只返回实际行，旧 Trino 结果末尾用于补足上限的空行已移除。单元格 SQL NULL 仍为 JSON null。
- 服务端默认 pixels.query.trino-cost-enabled=true，向 Trino 传递外部追踪 ID。TrinoQueryCosts 每次取结果最多尝试一次费用 RPC，截止时间 500 ms。费用未就绪时可再次获取。费用未知使用 -1。
- Ubuntu 原事务服务在 bindExternalTraceId 的 finally 中抛出 IllegalMonitorStateException。writeLock() 只取得锁对象，本轮补上 .lock()。修复需部署到事务服务才生效。当前没有替换或重启现有服务。
- 本机联调用 false 关闭 Trino 外部追踪和费用查询，REST 的 traceToken 仍有效。未验证新 daemon 与 EventListener 联合计费，也未调用 AWS。

## 在 Ubuntu 的 VS Code 终端复现

仓库根目录运行。提前加载本机开发环境，保持元数据、事务和 Trino 服务运行。测试表为 native_agg_demo.orders。
默认端口 18891 已被其他程序占用，本机只在回环地址 18901 联调，关闭 gRPC。若已启动，直接运行下一段。

```bash
source ~/.config/pixels-dev/env.sh
cd ~/workspace/pixels
mvn -B -ntp -pl pixels-server -am package -DskipTests
java --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  -jar pixels-server/target/pixels-server-0.2.0-SNAPSHOT.jar \
  --server.address=127.0.0.1 --server.port=18901 --grpc.server.port=-1 \
  --pixels.query.trino-cost-enabled=false
```

另开终端运行下面的请求。把 native 改成 trino 可以比较同一条 SQL。

```bash
url=http://127.0.0.1:18901/api/query
post() { curl -fsS --max-time 10 -H 'Content-Type: application/json' -d "$2" "$url/$1"; }
reply=$(post submit-query '{"engine":"native","schema":"native_agg_demo","query":"SELECT city, SUM(amount) AS total FROM orders GROUP BY city","executionHint":"IMMEDIATE","limitRows":10}')
echo "$reply"
token=$(echo "$reply" | python3 -c 'import sys,json; print(json.load(sys.stdin)["traceToken"])')
for i in {1..60}; do
  state=$(post get-query-status "{\"traceTokens\":[\"$token\"]}")
  echo "$state"
  [[ "$state" == *FINISHED* ]] && break
  sleep 1
done
post get-query-result "{\"traceToken\":\"$token\"}"
```

## 验证记录

- Server 依赖链打包通过。已安装本地依赖时可运行 `mvn -pl pixels-server -DskipTests=false -Dtest=QueryRouterTest test`，5 项通过。
- 在仓库根目录运行 `python3 pixels-server/src/test/scripts/check_query_routing.py`。两种引擎、三种调度提示均得到 A=-4、B=0、C=4、NULL=0，行序无保证。4 条混合并发 COUNT(*) 均为 80。另测旧请求、非法请求、别名、重复列、0/1 行限制和不支持的 WHERE。
- 独立进程使用临时 PIXELS_CONFIG，将 Trino 和 MPP 调度端口设为不可达的 1，启动参数增加 `--pixels.query.default-engine=native`。上述脚本追加 `--native-only` 后通过。显式 Trino 失败，前后 Native 均成功。
- Native 普通测试通过 44 项，默认跳过的集成测试另行开启后通过 10 项。命令见 Native README。
- daemon 默认跳过测试。用 JUnit Platform 单独执行 TransContextManagerTest 通过 1 项，可在 VS Code 的 Java Test Runner 重跑。
