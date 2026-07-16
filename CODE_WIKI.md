# Apache EventMesh — Code Wiki

> 版本: `1.12.0-release` · 构建基线: JDK 21 / Gradle 8.5 · License: Apache License 2.0
>
> 本文档基于仓库源码静态分析生成，覆盖项目整体架构、模块职责、关键类与函数、依赖关系及运行方式。

---

## 目录

1. [项目概览](#1-项目概览)
2. [整体架构](#2-整体架构)
3. [模块全景与依赖关系](#3-模块全景与依赖关系)
4. [核心模块详解](#4-核心模块详解)
   - 4.1 [eventmesh-runtime（统一运行时）](#41-eventmesh-runtime统一运行时)
   - 4.2 [eventmesh-common（公共基础库）](#42-eventmesh-common公共基础库)
   - 4.3 [eventmesh-spi（扩展加载框架）](#43-eventmesh-spi扩展加载框架)
   - 4.4 [eventmesh-storage-plugin（存储层 SPI）](#44-eventmesh-storage-plugin存储层-spi)
   - 4.5 [eventmesh-connector-runtime（连接器运行时）](#45-eventmesh-connector-runtime连接器运行时)
   - 4.6 [eventmesh-connector-plugin（连接器插件）](#46-eventmesh-connector-plugin连接器插件)
   - 4.7 [eventmesh-protocol-plugin（协议适配插件）](#47-eventmesh-protocol-plugin协议适配插件)
   - 4.8 [eventmesh-sdks（多语言 SDK）](#48-eventmesh-sdks多语言-sdk)
   - 4.9 [eventmesh-examples（示例）](#49-eventmesh-examples示例)
5. [A2A 协议（Agent-to-Agent）](#5-a2a-协议agent-to-agent)
6. [关键数据流与端到端流程](#6-关键数据流与端到端流程)
7. [构建与运行方式](#7-构建与运行方式)
8. [配置参考](#8-配置参考)

---

## 1. 项目概览

**Apache EventMesh** 是一款新一代云原生、事件驱动的无服务器事件中间件，用于构建分布式事件驱动应用。它采用 **CloudEvents-over-MQ** 的统一架构：

- 消息队列（MQ）被降级为纯粹的预写日志（WAL）——**没有 consumer group、没有 tag、没有 broker 端订阅语义**，只负责持久化存储。
- **EventMesh Runtime** 自身无状态，拥有全部投递逻辑：`SubscriptionManager` 维护订阅注册表与 offset 跟踪，按负载均衡 / 广播 / 组播语义分发事件。
- 应用通过轻量级 **HTTP + CloudEvents 1.0** SDK（`publish` / `subscribe` / `unsubscribe`）交互；与外部系统集成则由独立的 **Connector Runtime** 经连接器 SPI 完成。

### 核心特性

| 维度 | 特性 |
|---|---|
| 协议 | CloudEvents 1.0 原生、端到端 |
| SDK | 轻量、语言无关，仅 HTTP 三操作；Java/Go/Rust/C 多语言 SDK |
| 投递 | Runtime 拥有订阅与分发语义（load-balance / broadcast / multicast） |
| 存储 | MQ 作为纯 WAL；至少一次投递（自管理 offset + 显式 ACK） |
| 传输 | HTTP 长轮询、SSE、WebSocket 推送，支持 request-reply |
| 扩展 | 可插拔存储（RocketMQ/Kafka/Pulsar/RabbitMQ/Redis 等）、连接器、元服务（Nacos/ETCD/ZK/Consul） |
| 协作 | 内置 A2A 协议，将 EventMesh 变为 Agent 协作总线，桥接 MCP/JSON-RPC 2.0 同步调用与异步 pub/sub |
| 编排 | 支持 Serverless Workflow 引擎、事件过滤与转换 |

### 仓库基本信息

- 仓库根: `/workspace`
- 构建工具: Gradle（wrapper 8.7；Docker 镜像内使用系统 Gradle 8.5）
- 源码兼容性: Java 21（`eventmesh-runtime`），项目默认 `jdk=1.8`（gradle.properties 中保留，实际编译基线为 21）
- CI: GitHub Actions（`ci.yml`、`code-scanning.yml`、`docker.yml` 等）
- 代码规范: Checkstyle + Spotless + SpotBugs + PMD

---

## 2. 整体架构

EventMesh 采用"统一架构（uni-architecture）"，将原先分散的 runtime/registry/security/trace/meta/metrics/starter 等子模块重写为一个精简的、无状态的统一运行时。

```
┌─────────────────────────────────────────────────────────────────────┐
│                       应用层 (Applications)                          │
│   ┌──────────────┐   ┌──────────────┐   ┌──────────────────────┐    │
│   │ CloudEvents  │   │  TCP/gRPC    │   │  A2A Agent (LLM)     │    │
│   │ SDK (HTTP)   │   │  Legacy SDK  │   │  via Gateway         │    │
│   └──────┬───────┘   └──────┬───────┘   └──────────┬───────────┘    │
└──────────┼──────────────────┼──────────────────────┼────────────────┘
           │ HTTP/CloudEvents │ TCP/gRPC             │ HTTP/JSON-RPC
           ▼                  ▼                      ▼
┌─────────────────────────────────────────────────────────────────────┐
│                  EventMesh Runtime (统一进程)                        │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │ UniHttpServer (8080)   /events/* CloudEvents API             │   │
│  │ UniAdminServer (8081)  /admin/* 管理                          │   │
│  │ UniWsServer (8082)     WebSocket 推送 (可选)                  │   │
│  │ UniTcpServer           遗留 TCP 协议桥接                      │   │
│  │ A2AGatewayServer(10105) Agent 协作网关                        │   │
│  └──────────────────────────────────────────────────────────────┘   │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │ UniIngressService (编排门面)                                  │   │
│  │   ├─ SubscriptionManager  (订阅注册 + 路由)                   │   │
│  │   ├─ ReliableDispatcher   (ACK 跟踪 + 重试 + DLQ)            │   │
│  │   ├─ PushService          (长轮询缓冲 + 慢消费者状态机)       │   │
│  │   ├─ OffsetStore          (RocksDB / MetaBacked 自管理)      │   │
│  │   ├─ ClusterCoordinator   (多实例路由 + 分区所有权)           │   │
│  │   ├─ ConnectorScheduler   (连接器 worker 调度)                │   │
│  │   ├─ FilterChain          (ACL/Token/签名 安全过滤链)        │   │
│  │   └─ TokenBucketRateLimiter (每主题令牌桶)                    │   │
│  └──────────────────────────────────────────────────────────────┘   │
└─────────────────────┬───────────────────────────┬───────────────────┘
                      │ MeshStoragePlugin SPI      │ HTTP + CloudEvents
                      ▼                            ▼
┌──────────────────────────────┐   ┌──────────────────────────────────┐
│   存储层 (纯 WAL)             │   │  Connector Runtime (独立进程)     │
│  ┌─────────┐ ┌─────────────┐ │   │  ┌────────────┐ ┌────────────┐  │
│  │ RocketMQ│ │  Kafka      │ │   │  │ Source     │ │ Sink       │  │
│  │ 4.x/5.x │ │  (no group) │ │   │  │ Connector  │ │ Connector  │  │
│  └─────────┘ └─────────────┘ │   │  └─────┬──────┘ └──────┬─────┘  │
│  EventMesh 自管理 offset      │   │        │              │        │
│  MQ offset 从不提交           │   │  ┌─────▼──────────────▼─────┐  │
└──────────────────────────────┘   │  │ 外部系统: DB/SaaS/MQ/... │  │
                                   │  └──────────────────────────┘  │
                                   └──────────────────────────────────┘
```

**关键架构决策：**
1. **MQ 语义剥离**：MQ 只做持久化 FIFO 日志，EventMesh 自管理订阅、分发 offset 与可靠性。
2. **无状态 Runtime**：可水平扩展，无 rebalance 成本；多实例通过 MetaStore（Nacos）协调分区所有权与订阅视图。
3. **HTTP 唯一契约**：Connector Runtime 与 EventMesh Runtime 之间仅通过 HTTP+CloudEvents 通信，完全解耦。
4. **Java 21 虚拟线程**：阻塞式 SSE / 长轮询 / WebSocket 连接使用 `Executors.newVirtualThreadPerTaskExecutor`，零额外线程池成本。

---

## 3. 模块全景与依赖关系

`settings.gradle` 定义的所有 Gradle 子模块：

```
eventmesh/                        （根项目）
├── eventmesh-common              公共基础库（被所有模块依赖）
├── eventmesh-spi                 SPI 扩展加载框架（依赖 common）
├── eventmesh-runtime             ★ 统一运行时主进程（依赖 common/spi/storage-api/protocol-*）
├── eventmesh-examples            可运行示例（依赖 sdk-java/protocol-a2a/common）
│
├── eventmesh-sdks/
│   └── eventmesh-sdk-java        Java SDK（CloudEventsClient + TCP/gRPC 遗留客户端）
│   （eventmesh-sdk-go / rust / c 为独立源码树，不进 Gradle 构建）
│
├── eventmesh-storage-plugin/
│   ├── eventmesh-storage-api     存储 SPI 契约（依赖 spi/common）
│   ├── eventmesh-storage-kafka   Kafka 实现
│   ├── eventmesh-storage-rocketmq   RocketMQ 4.x 实现
│   └── eventmesh-storage-rocketmq5  RocketMQ 5.x 实现（含 Lite Topic）
│
├── eventmesh-protocol-plugin/
│   ├── eventmesh-protocol-api    ProtocolAdaptor SPI 契约
│   ├── eventmesh-protocol-meshmessage  原生 MeshMessage 协议
│   ├── eventmesh-protocol-a2a    A2A (Agent-to-Agent) 协议
│   └── eventmesh-protocol-grpc   （声明但未实现的 gRPC 协议）
│
├── eventmesh-connector-runtime   ★ 连接器独立进程（依赖 cloudevents/jackson/rocksdb，不依赖 runtime）
│
└── eventmesh-connector-plugin/   22 个连接器插件
    ├── eventmesh-connector-rocketmq / kafka / redis / rabbitmq / pulsar / mongodb ...
    ├── eventmesh-connector-jdbc / file / s3 / pravega / knative / spring / prometheus
    ├── eventmesh-connector-http / canal / openfunction
    └── eventmesh-connector-dingtalk / lark / wecom / slack / wechat / chatgpt / mcp
```

### 依赖关系图（核心）

```
                    ┌──────────────┐
                    │ eventmesh-   │
                    │ common       │
                    └──────┬───────┘
                           │
              ┌────────────┴────────────┐
              ▼                         ▼
      ┌──────────────┐          ┌──────────────┐
      │ eventmesh-   │          │ eventmesh-   │
      │ spi          │          │ storage-api  │
      └──────┬───────┘          └──────┬───────┘
             │                         │
             │   ┌─────────────────────┘
             ▼   ▼
      ┌─────────────────┐    ┌─────────────────────┐
      │ eventmesh-      │    │ eventmesh-protocol- │
      │ runtime         │◄──►│ api/meshmessage/a2a │
      └────────┬────────┘    └─────────────────────┘
               │
               │ (HTTP + CloudEvents, 进程间)
               ▼
      ┌─────────────────────┐    ┌──────────────────────┐
      │ eventmesh-connector-│◄──►│ eventmesh-connector- │
      │ runtime             │    │ plugin/*              │
      └─────────────────────┘    └──────────────────────┘
               ▲
               │ (HTTP + CloudEvents)
               │
      ┌────────┴────────┐
      │ eventmesh-sdk-  │
      │ java            │
      └─────────────────┘
```

**依赖原则：**
- `eventmesh-common` 是最底层依赖，所有模块都（传递）依赖它。
- `eventmesh-spi` 仅依赖 `common`，提供扩展加载机制。
- `eventmesh-runtime` 依赖 `common/spi/storage-api/protocol-*`，**不依赖** connector-runtime。
- `eventmesh-connector-runtime` **不依赖** `eventmesh-runtime`，仅依赖 `cloudevents/jackson/rocksdb`，两者通过 HTTP 通信。
- 连接器插件依赖 `eventmesh-connector-runtime`（实现 `SourceConnector`/`SinkConnector` 接口）。

---

## 4. 核心模块详解

### 4.1 eventmesh-runtime（统一运行时）

**位置**: `file:///workspace/eventmesh-runtime/`
**构建**: `file:///workspace/eventmesh-runtime/build.gradle`（Java 21，依赖 cloudevents/netty/rocksdb/nacos/jackson/opentelemetry）
**入口**: `file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/boot/EventMeshApplication.java`

#### 包结构（`org.apache.eventmesh.runtime`）

| 包 | 职责 |
|---|---|
| `boot` | 进程入口与生命周期（`EventMeshApplication`、`UniRuntime`） |
| `ingress` | 编排门面（`UniIngressService`） |
| `subscription` | 订阅模型与路由（`SubscriptionManager`、`Subscription`、`DistributionMode`、`CloudEventFilter`） |
| `delivery` | 可靠投递层（`ReliableDispatcher`、`Delivery`、`PushChannel`、`WebHookChannel`、`DeadLetterSink`、`AckCallback`） |
| `push` | 长轮询/SSE/WS 推送传输（`PushService`、`SseConnection`、`WsConnection`、`ConnectionPushPump`、`LongPollingChannel`、`BufferedEvent`） |
| `http` | JDK HttpServer 流量端点 + Netty WS 服务器（`UniHttpServer`、`UniWsServer`、`TlsContextFactory`） |
| `admin` | 独立端口管理服务器（`UniAdminServer`、`UniAdminService`） |
| `offset` | 自管理 offset 存储（`OffsetStore`、`RocksDBOffsetStore`、`InMemoryOffsetStore`） |
| `cluster` | 多实例协调（`ClusterCoordinator`、`PartitionOwnership`、`MetaBackedOffsetStore`、`NacosMetaStore` 等） |
| `connector` | 连接器动态调度（`ConnectorScheduler`、`ConnectorDef`） |
| `security` | 入站过滤链（`FilterChain`、`AclFilter`、`TokenAuthFilter`、`SignatureVerifierFilter`） |
| `ratelimit` | 每主题令牌桶（`TokenBucketRateLimiter`、`RateLimitedException`） |
| `metrics` | OTel 计数器/仪表 + 追踪（`UniMetrics`、`UniTrace`） |
| `a2a` | Agent-to-Agent 协议网关（`A2AGatewayServer`、`A2AGatewayService`、`TaskRegistry` 等） |
| `transport` | 遗留 TCP/HTTP 协议桥接（`UniTcpServer`、`LegacyHttpBridge`、`MeshMessagePackageRouter` 等） |

#### 关键类说明

**① `EventMeshApplication`** — 进程 `main` 入口
- 在单一 JVM 内启动三（或四）个服务器：`UniRuntime`（数据面）、`UniHttpServer`（流量 HTTP）、`UniAdminServer`（管理 HTTP，独立端口）、可选 `UniWsServer`（WebSocket 推送）。
- 通过 SPI 加载存储插件：`EventMeshExtensionFactory.getExtension(MeshStoragePlugin.class, storageType)`，由 `-Deventmesh.storage.type` 选择（kafka/rocketmq/rocketmq5）。
- 读取 `eventmesh.properties`，`-D` 系统属性覆盖。
- offset 存储：单实例用 `RocksDBOffsetStore`；集群模式包装为 `MetaBackedOffsetStore`（本地+远程两层）。
- 可选能力链式装配：`withTls(SSLContext)`、`withWs(port)`、`withConnectorScheduler(scheduler)`、`enableCluster(metaStore, selfInstanceId)`。
- 优雅关闭钩子：admin → traffic → ws → 分区所有权租约释放 → 集群成员离开 → 连接器调度停止 → runtime（刷盘 offset、释放存储）。

**② `UniRuntime`** — 数据面生命周期所有者
- 启动 `MeshStoragePlugin`（init/start）与 `OffsetStore`，在 3 线程 `ScheduledExecutorService` 上运行三个周期任务：
  1. `pullLoop`（每 `pollIntervalMs=200ms`，synchronized）——对每个活跃主题调用 `ingress.pullAndDispatch(topic, maxBatch, timeoutMs)`。
  2. `dispatcherTick`（每 `tickIntervalMs=500ms`）——驱动 ACK 超时重投 / DLQ。
  3. `cleanupStaleClients`（每 60s）——驱逐停止轮询的僵尸订阅者。
- `shutdown(gracefulMs)`（默认 10s）：停止拉取循环 → 最终重试/DLQ 扫描 → 等待在途 ACK → 刷盘并关闭 offset 存储 → 关闭存储。

**③ `UniIngressService`** — 编排门面
- 持有 `MeshStoragePlugin`、`OffsetStore`、`SubscriptionManager`、`ReliableDispatcher`、`PushService`、`UniMetrics`。
- 关键方法：
  - `publish(topic, event)` → `storage.send(...)` + `SendCallback`，前置 `TokenBucketRateLimiter`（超限抛 `RateLimitedException` → 429），`UniTrace` 追踪。
  - `publishBatch(topic, events)` —— 扇出后 `CompletableFuture.allOf` 汇聚。
  - `subscribe(topic, clientId, mode, filter)` —— 注册到 `SubscriptionManager` + `PushService`，集群模式广播。
  - `pullAndDispatch(topic, maxEvents, timeoutMs)` —— 拉取存储（集群时只拉 `PartitionOwnership.ownedPartitions`），丢弃 TTL 过期事件，经 `ClusterCoordinator` 路由或直接 `SubscriptionManager.targetsFor` → `ReliableDispatcher.deliver`。
  - `poll(clientId, max, timeoutMs)` / `ack(deliveryId)` —— 委托 `PushService`。
  - `request(topic, event, timeoutMs)` / `reply(corrId, replyEvent)` —— 同步 request-reply（§17），以 `emcorrelationid` CloudEvents 扩展键关联；独立于至少一次路径（无重试/DLQ）。
  - `registerRuntimeGauges()` —— 注册 OTel 仪表：`eventmesh_pending_queue_size`、`eventmesh_slow_consumer_count`、`eventmesh_active_topics`、`eventmesh_active_subscribers`、`eventmesh_poll_idle_ratio`、`eventmesh_partition_owner`、`eventmesh_offset_lag`。

**④ `SubscriptionManager`** — 自管理分发器（统一架构核心）
- 两个映射：`topicSubscriptions`（topic → 订阅集合）、`subscriptionsById`。
- `subscribe(topic, clientId, mode, filter, handler)` —— UUID 订阅 id。
- `targetsFor(topic, event)` —— 路由决策：惰性剪裁过期订阅，按 `DistributionMode` 选择：
  - `BROADCAST` —— 全部订阅者
  - `MULTICAST` —— 过滤匹配的订阅者
  - `LOAD_BALANCE` —— 轮询一个
  - `LOAD_BALANCE_STICKY` —— 按 `partitionkey` 哈希选一个（§13.3.3）
- `pollAndDispatch(topic, storage, maxEvents, timeoutMs)` —— 独立拉取+分发（不依赖 ingress 拉取循环时使用）。
- `heartbeat(subscriptionId)` / `activeSubscriptions` / `activeTopics` / `unsubscribeByClient`。

**⑤ `ReliableDispatcher` & `Delivery`** — 可靠性层（至少一次 §5.5）
- offset **仅在 ACK 时前进**。常量：`DEFAULT_ACK_TIMEOUT_MS=30_000`、`DEFAULT_MAX_ATTEMPTS=6`（初始+5 重试：1/2/4/8/16s）、`DEFAULT_JITTER_RATIO=0.2`（±20% 抖动 §13.3.2）。
- `deliver(topic, partition, offset, event, clientId, channel)` —— 创建 `Delivery`（deliveryId=`d-<seq>`），存入 `pending`，调用 `channel.deliver(...)` 并传入 `AckCallback`。
- `ack(deliveryId)` —— 移出 pending，写 offset 到 `OffsetStore`，累加 metrics。
- `nack(deliveryId, reason)` —— 调度重试 `now + backoffWithJitter(attempt)`。
- `tick()` —— 扫描器：发现 `nextAttemptAtMs` 已到的投递；重投（尝试+1，新 ACK 窗口）或 `maxAttempts` 后转 `DeadLetterSink`。
- `backoffMs(attempt)` —— `BACKOFF_BASE_MS(1s) << (attempt-1)`，封顶 `BACKOFF_CAP_MS(16s)`。

**⑥ `PushService`** — 长轮询缓冲
- 每客户端 `LinkedBlockingQueue<BufferedEvent>`（容量 `DEFAULT_MAX_PENDING_PER_CLIENT=10_000`）+ ACK 回调映射。
- 慢消费者状态机（§13.6.2）：`HEALTHY → SLOW (≥80% 满) → STALLED (连续 3 次慢) → EVICTED (连续 10 次 stalled，自动退订)`。
- 溢出策略：`BLOCK`、`DROP_OLDEST`、`DROP_NEWEST`、`TO_DLQ`。
- `offer`、`poll(clientId, max, timeoutMs)`（阻塞至超时或首个事件，然后排干）、`ack`/`nack`、`getStaleClientIds(thresholdMs)`。

**⑦ 推送连接抽象**
- [Connection.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/push/Connection.java) —— 接口（`isOpen`、`send(deliveryId, event)`）。
- [SseConnection.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/push/SseConnection.java) —— 写 `data: {"deliveryId":"...","event":{...}}\n\n` SSE 帧（`GET /events/stream`）。
- [WsConnection.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/push/WsConnection.java) —— 基于 netty `Channel`，每事件一个 `TextWebSocketFrame`（`UniWsServer`）。
- [LongPollingChannel.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/push/LongPollingChannel.java) —— 长轮询客户端的 `PushChannel` 适配器。
- [ConnectionPushPump.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/push/ConnectionPushPump.java) —— 主动将订阅者 `PushService` 缓冲排干到活跃 `Connection`（SSE/WS 的主动推送对应物）。

**⑧ `UniHttpServer`** — HTTP 流量服务器（基于 JDK `com.sun.net.httpserver.HttpServer` + 虚拟线程）
- `MAX_MESSAGE_SIZE=1MB`（超限 413）。端点表：

| 端点 | 方法 | 行为 |
|---|---|---|
| `/events/publish?topic=` | POST | 结构化 CloudEvent → 202；运行 FilterChain；超限 429 |
| `/events/publish-batch?topic=` | POST | CloudEvent JSON 数组 → 202 |
| `/events/subscribe` | POST | `{clientId, topic, mode}` → `{subscriptionId}` |
| `/events/unsubscribe` | POST | `{clientId, topic?}` → `{removed}` |
| `/events/ack` | POST | `{deliveryId}` → 200 / 404 |
| `/events/poll?clientId=&max=&timeoutMs=` | GET | `[{deliveryId, event}]` |
| `/events/request?topic=&timeoutMs=` | POST | 阻塞 request-reply（§17） |
| `/events/reply` | POST | `{correlationId, event}`；经 `emreplyinstance` 跨实例转发 |
| `/events/stream?clientId=` | GET | SSE —— 保持响应打开，`ConnectionPushPump` 泵送 |
| `/events/lite/create`、`/events/lite/publish`、`/events/lite/poll` | POST/GET | RIP-83 lite topic（仅 5.x） |
| `/internal/forward` | POST | 跨实例消息转发（§13.2.5） |
| `/internal/reply-forward` | POST | 跨实例回复转发（§17.6） |
| `/eventmesh/publish`、`/eventmesh/subscribe`、`/eventmesh/unsubscribe` | POST | 遗留 `EventMeshHttpClient` 兼容（经 `LegacyHttpBridge`） |

**⑨ `UniWsServer`** — WebSocket 推送（默认主传输 §15.6）
- 独立 netty 服务器（JDK httpserver 不支持 WS 升级）。`ws://host:port/events/stream?clientId=...`。
- Pipeline：可选 `SslHandler` → `HttpServerCodec` → `HttpObjectAggregator` → `WebSocketServerProtocolHandler` → `WsFrameHandler`。
- 入站 `TextWebSocketFrame` 为控制消息：`{"type":"ack","deliveryId":"..."}` 或 `{"type":"unsubscribe"}`。

**⑩ `UniAdminServer`** — 管理服务器（独立端口，默认 8081）
- 端点：`GET /admin/metrics`、`GET /admin/subscriptions?topic=`、`GET /admin/offsets?topic=`、`GET /admin/clients?topic=`、`POST /admin/client/reject?clientId=`、`POST /admin/dlq/replay?topic=&max=`、`GET /admin/dlq/browse?topic=`、`PUT /admin/ratelimit`、`GET /admin/health`、`GET|POST /connector/offset`、`GET|POST|DELETE /admin/connectors`、`GET|POST /admin/connector-workers`。

**⑪ Offset 管理**
- [OffsetStore.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/offset/OffsetStore.java) —— 接口。EventMesh 完全拥有 offset（§12.6），从不提交底层 MQ 的 consumer-group offset。键 = `topic#clientId#partition` → 已服务到的 offset；`-1` 表示"从未服务"。方法：`readOffset`、`writeOffset`、`readAllOffsets(topic)`、`flush`、`close`。
- [RocksDBOffsetStore.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/offset/RocksDBOffsetStore.java) —— 生产实现（§12.6.3）。键=topic#clientId#partition UTF-8，值=offset ASCII 十进制。`readAllOffsets` 用前缀扫描；`flush` 等待刷盘。崩溃后磁盘保留最后一次刷盘的 offset。
- [InMemoryOffsetStore.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/offset/InMemoryOffsetStore.java) —— 测试/降级模式。
- [MetaBackedOffsetStore.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/cluster/MetaBackedOffsetStore.java) —— 两层（§13.2.4）。包装本地 `RocksDBOffsetStore` + MetaStore 异步远程副本。写：本地立即写 + 标脏；后台单线程每 `flushIntervalMs=1000ms` 批量刷脏键到 Meta。读（接管时）：`max(local, remote)`。Meta 不可用时降级为仅本地。Meta 键前缀 `/em/offsets/`。

**⑫ 集群协调**
- [ClusterCoordinator.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/cluster/ClusterCoordinator.java) —— 按集群订阅视图路由 CloudEvent（§13.2.5/§13.2.6）。`dispatch(topic, event)`：向 `ClusterSubscriptionStore` 查集群内匹配订阅者，应用分发模式，每个选中订阅者要么本地投递（`LocalDeliverer`），要么转发到其归属实例（`Forwarder`）。
- [PartitionOwnership.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/cluster/PartitionOwnership.java) —— 多实例分区所有权（§13.2.3/§13.2.8）。周期 `refresh()`：Meta 续租心跳（TTL 15s，Meta 不可达 → `leaseValid=false` → `ownedPartitions` 返回空，避免脑裂重复）；读活跃实例集；确定性 `PartitionAssigner.assign(count, live)`（partition % n）；含**代际隔离**（§13.2.8④）。
- 其他：[MetaStore](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/cluster/MetaStore.java)（接口 get/put/delete/getWithPrefix）、[NacosMetaStore](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/cluster/NacosMetaStore.java)、[InMemoryMetaStore](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/cluster/InMemoryMetaStore.java)、[ClusterMembership](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/cluster/ClusterMembership.java)、[HttpForwarder](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/cluster/HttpForwarder.java)、[PartitionAssigner](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/cluster/PartitionAssigner.java)、[DynamicConfigWatcher](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/cluster/DynamicConfigWatcher.java)（热重载限流规则 §13.6.3）。

**⑬ `ConnectorScheduler`** — 动态连接器调度（§8 控制面）
- 连接器定义存 `/em/connectors/`，worker 心跳存 `/em/connector-workers/`。
- `reconcile()`（每 `intervalMs=5s`，TTL 15s）：确定性分配每个连接器到一个活跃 worker（`workers[floorMod(id.hashCode(), n)]`）；幂等推送 `start`/`stop` HTTP（`POST /control/start`、`POST /control/stop`）。无需 Leader 选举（确定性分配；重复推送无害）。

**⑭ 安全过滤链**
- [FilterChain.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/security/FilterChain.java) —— 顺序运行过滤器。
- [AclFilter](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/security/AclFilter.java) + `AclRule`、[TokenAuthFilter](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/security/TokenAuthFilter.java)、[SignatureVerifierFilter](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/security/SignatureVerifierFilter.java)。在 publish/subscribe/poll/lite 操作前运行。

**⑮ 限流**
- [TokenBucketRateLimiter.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/ratelimit/TokenBucketRateLimiter.java) —— 每主题令牌桶（`capacity`、`permitsPerSecond`）；`tryAcquire()`。超限 → HTTP 429。经 `PUT /admin/ratelimit` 或 `DynamicConfigWatcher` 热重载。

---

### 4.2 eventmesh-common（公共基础库）

**位置**: `file:///workspace/eventmesh-common/`
**构建**: `file:///workspace/eventmesh-common/build.gradle`

被所有其他模块（传递）依赖的纯 Java 基础库。以 `api` 作用域暴露关键库：Guava、slf4j、AssertJ、commons-*、json-path、**CloudEvents core + Jackson JSON**、fastjson2、Jackson 全家桶、Netty、gRPC 1.68.0、ipaddress、disruptor、httpclient。Lombok 为 `compileOnly`，Log4j2 为 `runtimeOnly`。

#### 包结构与关键类（`org.apache.eventmesh.common`）

| 包/类 | 说明 |
|---|---|
| [ComponentLifeCycle.java](file:///workspace/eventmesh-common/src/main/java/org/apache/eventmesh/common/ComponentLifeCycle.java) | 生命周期接口 `{ start(); stop(); }` |
| [AbstractComponent.java](file:///workspace/eventmesh-common/src/main/java/org/apache/eventmesh/common/AbstractComponent.java) | 抽象基类，两个 `AtomicBoolean` 幂等 start/stop；子类实现 `run()`/`shutdown()` |
| [EventMeshMessage.java](file:///workspace/eventmesh-common/src/main/java/org/apache/eventmesh/common/EventMeshMessage.java) | `@Builder @Data` POJO：`bizSeqNo, uniqueId, topic, content, prop, createTime`，连接器/协议层使用的内存消息 |
| [Constants.java](file:///workspace/eventmesh-common/src/main/java/org/apache/eventmesh/common/Constants.java) | 全局字符串/整型常量 |
| `config/` | 配置框架 |
| [ConfigService.java](file:///workspace/eventmesh-common/src/main/java/org/apache/eventmesh/common/config/ConfigService.java) | 单例配置服务。`buildConfigInstance(Class)` 反射 `@Config` 注解构建类型化配置；`populateConfigForObject(Object)` 注入 `@ConfigField` 字段（SPI 工厂用于自动配置扩展）。配合 `ConfigMonitorService` 热重载 |
| [Config.java](file:///workspace/eventmesh-common/src/main/java/org/apache/eventmesh/common/config/Config.java) | `@Repeatable` 类型/方法级注解：`field, path, prefix, hump(默认"."), removePrefix, monitor, reloadMethodName(默认"reload")` |
| [ConfigField.java](file:///workspace/eventmesh-common/src/main/java/org/apache/eventmesh/common/config/ConfigField.java) | 字段级注解 `field, beNumber, notEmpty, reload` |
| [CommonConfiguration.java](file:///workspace/eventmesh-common/src/main/java/org/apache/eventmesh/common/config/CommonConfiguration.java) | `@Config(prefix="eventMesh")` 配置 bean 示例 |
| `config/connector/` | 连接器管道配置 bean（SourceConfig/SinkConfig/PollConfig/PubSubConfig） |
| `config/convert/` | 可插拔值转换器 |
| `enums/` | `ComponentType, ConnectionType, ConnectorStage, EventMeshDataContentType, EventMeshProtocolType, HttpMethod, ProtocolType` |
| [EventMeshException.java](file:///workspace/eventmesh-common/src/main/java/org/apache/eventmesh/common/exception/EventMeshException.java) | 项目基础 `RuntimeException` |
| `protocol/` | 线上协议传输对象 |
| [ProtocolTransportObject.java](file:///workspace/eventmesh-common/src/main/java/org/apache/eventmesh/common/protocol/ProtocolTransportObject.java) | 标记 `Serializable` 接口（`Package` for TCP、`HttpCommand` for HTTP） |
| [HttpCommand.java](file:///workspace/eventmesh-common/src/main/java/org/apache/eventmesh/common/protocol/http/HttpCommand.java) | `@Deprecated` HTTP 传输对象（Netty） |
| [Package.java](file:///workspace/eventmesh-common/src/main/java/org/apache/eventmesh/common/protocol/tcp/Package.java) | TCP 传输对象：`Header header` + `Object body` |
| `protocol/` 根 | `HeartbeatItem, SubscriptionItem, SubscriptionMode(+Converter), SubscriptionType(+Converter)` |
| `utils/` | `JsonUtils, IPUtils, NetUtils, PropertiesUtils, RandomStringUtils, ReflectUtils, SystemUtils, ThreadUtils, HttpConvertsUtils, JsonPathUtils, PagedList, AssertUtils, ConfigurationContextUtil, LogUtil, TypeUtils` |

> 注: `eventmesh-common/src/main/resources/META-INF/services/org.apache.eventmesh.common.remote.payload.IPayload` 是遗留的孤儿服务描述符，引用的 `org.apache.eventmesh.common.remote.*` 类已不存在，与下文 SPI 机制（用 `META-INF/eventmesh/`）无关。

---

### 4.3 eventmesh-spi（扩展加载框架）

**位置**: `file:///workspace/eventmesh-spi/`
**构建**: `file:///workspace/eventmesh-spi/build.gradle`（仅依赖 common + commons-collections4 + Lombok）

EventMesh 所有可插拔子系统（storage/connector/meta/registry/security/protocol/metrics/trace/jdbc/offset/retry）使用的扩展/插件加载器。

#### 核心文件

- [EventMeshSPI.java](file:///workspace/eventmesh-spi/src/main/java/org/apache/eventmesh/spi/EventMeshSPI.java) —— SPI 扩展接口标记注解 `@Documented @Retention(RUNTIME) @Target(TYPE)`：
  - `boolean isSingleton() default true;` —— 实例是否单例缓存。
  - `EventMeshExtensionType eventMeshExtensionType();` —— 扩展类别（Jar 加载器据此定位插件子目录）。
- [EventMeshExtensionType.java](file:///workspace/eventmesh-spi/src/main/java/org/apache/eventmesh/spi/EventMeshExtensionType.java) —— 枚举：`UNKNOWN, CONNECTOR, STORAGE, META, REGISTRY, SECURITY, PROTOCOL, METRICS, TRACE, JDBC_CDC_ENGINE, JDBC_SNAPSHOT_ENGINE, JDBC_DATABASE_DIALECT, OFFSETMGMT, RETRY`。每个带 `extensionTypeName`（如 `STORAGE → "storage"`、`META → "metaStorage"`）。
- [EventMeshExtensionFactory.java](file:///workspace/eventmesh-spi/src/main/java/org/apache/eventmesh/spi/EventMeshExtensionFactory.java) —— 中心入口。静态方法 `getExtension(Class<T>, String)`：
  1. 校验类是接口且标注 `@EventMeshSPI`。
  2. 按 `isSingleton()` 分支：
     - **单例** `getSingletonExtension`：以 `Extension` 值对象为键缓存于 `ConcurrentHashMap`，`computeIfAbsent` 懒实例化（无参构造），再调 `ConfigService.populateConfigForObject` 注入 `@ConfigField` 配置。
     - **原型** `getPrototypeExtension`：每次新建实例 + 注入配置，不缓存。
  3. 实例类由两个 `ExtensionClassLoader` 顺序解析（`MetaInfExtensionClassLoader` 先，`JarExtensionClassLoader` 后），首个非空胜出。
- [ExtensionException.java](file:///workspace/eventmesh-spi/src/main/java/org/apache/eventmesh/spi/ExtensionException.java) —— `RuntimeException`。

#### 加载器子包（`spi/loader/`）

- [ExtensionClassLoader.java](file:///workspace/eventmesh-spi/src/main/java/org/apache/eventmesh/spi/loader/ExtensionClassLoader.java) —— 接口。
- [EventMeshExtensionConstant.java](file:///workspace/eventmesh-spi/src/main/java/org/apache/eventmesh/spi/loader/EventMeshExtensionConstant.java) —— 常量 `EVENTMESH_EXTENSION_META_DIR = "META-INF/eventmesh/"`。
- [MetaInfExtensionClassLoader.java](file:///workspace/eventmesh-spi/src/main/java/org/apache/eventmesh/spi/loader/MetaInfExtensionClassLoader.java) —— 单例。从 classpath 读取 `META-INF/eventmesh/<扩展接口全限定名>` 属性文件（`name=implClass`）。用 `Thread.currentThread().getContextClassLoader().getResources(...)`。
- [JarExtensionClassLoader.java](file:///workspace/eventmesh-spi/src/main/java/org/apache/eventmesh/spi/loader/JarExtensionClassLoader.java) —— 单例。从 `${eventMeshPluginDir}`（默认 `./plugin`）+ `/<extensionTypeName>` 下递归扫描 `.jar`，交给 `EventMeshUrlClassLoader`，再读同样的 `META-INF/eventmesh/<fqcn>` 属性文件。
- [EventMeshUrlClassLoader.java](file:///workspace/eventmesh-spi/src/main/java/org/apache/eventmesh/spi/loader/EventMeshUrlClassLoader.java) —— 单例 `URLClassLoader`，`addUrls(List<URL>)` 动态加 jar。

#### SPI 扩展机制总结

1. 扩展契约声明为接口，标注 `@EventMeshSPI(eventMeshExtensionType=..., isSingleton=...)`。
2. 具体实现位于插件模块，通过 `META-INF/eventmesh/<接口全限定名>` 属性文件注册 `name=implClass`。
3. 调用方通过 `EventMeshExtensionFactory.getExtension(契约接口.class, "name")` 获取实例。
4. 工厂按 **classpath（`META-INF/eventmesh/`）优先，外部 jar（`./plugin/<type>/`）其次** 顺序加载，首个匹配胜出。
5. 单例作用域按 (SPI 注解, name) 缓存复用；原型作用域每次新建。两者均经 `ConfigService.populateConfigForObject` 注入配置。

---

### 4.4 eventmesh-storage-plugin（存储层 SPI）

**位置**: `file:///workspace/eventmesh-storage-plugin/`
**根构建**: `build.gradle`（空聚合器）

#### 4.4.1 eventmesh-storage-api（SPI 契约）

**构建**: `file:///workspace/eventmesh-storage-plugin/eventmesh-storage-api/build.gradle`（依赖 spi/common/cloudevents/dropwizard-metrics）

包根 `org.apache.eventmesh.api`：
- [LifeCycle.java](file:///workspace/eventmesh-storage-plugin/eventmesh-storage-api/src/main/java/org/apache/eventmesh/api/LifeCycle.java) —— `{ isStarted(); isClosed(); start(); shutdown(); }`，由 Producer/Consumer/Admin/MeshStoragePlugin 实现。
- `SendCallback`、`SendResult`、`RequestReplyCallback`、`EventListener`、`EventMeshAction`、`AsyncConsumeContext`、`EventMeshAsyncConsumeContext`、`AbstractContext`、`TopicNameHelper`。

**`producer/`** — [Producer.java](file:///workspace/eventmesh-storage-plugin/eventmesh-storage-api/src/main/java/org/apache/eventmesh/api/producer/Producer.java)：`@EventMeshSPI(isSingleton=false, STORAGE)`（原型）。方法 `init/publish/sendOneway/request/reply/checkTopicExist/setExtFields`。

**`consumer/`** — [Consumer.java](file:///workspace/eventmesh-storage-plugin/eventmesh-storage-api/src/main/java/org/apache/eventmesh/api/consumer/Consumer.java)：`@EventMeshSPI(isSingleton=false, STORAGE)`（原型）。方法 `init/updateOffset/subscribe/unsubscribe/registerEventListener`。

**`admin/`** — [Admin.java](file:///workspace/eventmesh-storage-plugin/eventmesh-storage-api/src/main/java/org/apache/eventmesh/api/admin/Admin.java)：`@EventMeshSPI(isSingleton=false, STORAGE)`。主题管理 + 事件查看。

**`factory/`** — [StoragePluginFactory.java](file:///workspace/eventmesh-storage-plugin/eventmesh-storage-api/src/main/java/org/apache/eventmesh/api/factory/StoragePluginFactory.java)：便捷门面 `getMeshMQAdmin/Producer/PushConsumer(pluginName)`，委托 `EventMeshExtensionFactory`。

**`storage/`** — 新统一拉模式 SPI：
- [MeshStoragePlugin.java](file:///workspace/eventmesh-storage-plugin/eventmesh-storage-api/src/main/java/org/apache/eventmesh/api/storage/MeshStoragePlugin.java) —— `@EventMeshSPI(STORAGE)`（默认单例）。**设计契约：MQ 无语义**（不暴露 producerGroup/consumerGroup/tag）；**EventMesh 拥有订阅**（`poll` 拉取，自行分发）；**EventMesh 拥有 offset**（`commitOffset` 推进自身 offset，从不提交底层 MQ offset）。方法：
  - `init(Properties)` —— 配置引导。
  - `send(topic, event, callback)` —— 异步发布。
  - `poll(topic, partition, startOffset, maxEvents, timeoutMs)` —— 拉取批量（`partition=-1` 任意；`startOffset=-1` 续接）。
  - `assignPartitions(topic, partitions)` —— 分区分配（Phase 2.5 多实例 §13.2.3）。
  - `commitOffset(topic, partition, offset)` —— 推进分发 offset。
  - `default int partitionCount(topic)` —— 默认 `-1`。
  - `default long endOffset(topic, partition)` —— 默认 `-1L`（用于 `eventmesh_offset_lag` 仪表）。
- [LiteTopicCapable.java](file:///workspace/eventmesh-storage-plugin/eventmesh-storage-api/src/main/java/org/apache/eventmesh/api/storage/LiteTopicCapable.java) —— **可选能力标记（非 SPI，无 `@EventMeshSPI`）**。RocketMQ 5.x Lite Topic（RIP-83）：`createLiteTopic(parent, lite)`、`sendLite(parent, lite, event, callback)`、`pullLite(parent, lite, maxEvents, timeoutMs)`。调用方 `if (storage instanceof LiteTopicCapable)` 判断。
- [StorageResourceService.java](file:///workspace/eventmesh-storage-plugin/eventmesh-storage-api/src/main/java/org/apache/eventmesh/api/storage/StorageResourceService.java) —— `@EventMeshSPI(STORAGE)`，`{ init(); release(); }` 共享连接器资源。

#### 4.4.2 eventmesh-storage-kafka（Kafka 实现）

**构建**: `file:///workspace/eventmesh-storage-plugin/eventmesh-storage-kafka/build.gradle`（`kafka-clients:3.9.0`）
**SPI 注册**: `META-INF/eventmesh/org.apache.eventmesh.api.storage.MeshStoragePlugin` → `kafka=org.apache.eventmesh.storage.kafka.storage.KafkaMeshStoragePlugin`

[KafkaMeshStoragePlugin.java](file:///workspace/eventmesh-storage-plugin/eventmesh-storage-kafka/src/main/java/org/apache/eventmesh/storage/kafka/storage/KafkaMeshStoragePlugin.java)：
- 单 `KafkaProducer<byte[],byte[]>` + 单 `KafkaConsumer<byte[],byte[]>`，**无 `group.id`**（手动 `assign`+`seek`+`poll`，`enable.auto.commit=false`）。
- EventMesh 自管理 offset（持久化 `./data/offset/kafka-pull-offsets.properties`）。
- `send` —— CloudEvents 结构化 JSON body，异步回调桥接 `SendCallback`。
- `poll` —— 惰性分配全分区，seek 到持久化 offset 或 beginning，排干批量。
- `commitOffset` —— **故意 no-op**（EventMesh 经 `OffsetStore` 自管理）。
- `partitionCount` = `consumer.partitionsFor(topic).size()`；`endOffset` = `consumer.endOffsets(...)`。
- `createTopic` —— `AdminClient.createTopics` 幂等（副本因子 1）。
- `applySecurityProps` —— 透传 SASL/SSL 键。

#### 4.4.3 eventmesh-storage-rocketmq（RocketMQ 4.x 实现）

**构建**: `file:///workspace/eventmesh-storage-plugin/eventmesh-storage-rocketmq/build.gradle`（`rocketmq_version=4.9.5`）
**SPI 注册**: `rocketmq=org.apache.eventmesh.storage.rocketmq.storage.RocketMQRemotingStoragePlugin`

[RocketMQRemotingStoragePlugin.java](file:///workspace/eventmesh-storage-plugin/eventmesh-storage-rocketmq/src/main/java/org/apache/eventmesh/storage/rocketmq/storage/RocketMQRemotingStoragePlugin.java)：
- 使用 **rocketmq-remoting 直接 RPC**（`NettyRemotingClient`），非高层 `rocketmq-client`。常量 `CONSUMER_GROUP="eventmesh-remoting-internal"`、`PRODUCER_GROUP="eventmesh-remoting-producer"`。
- 路由发现 `GET_ROUTEINFO_BY_TOPIC`，broker 缓存，**TCP 可达性探测一次**，不可达 broker 排除。
- **扁平化队列空间**：RocketMQ queueId 是每 broker 的，非全局；插件构建 `globalQ → (brokerAddr, localQueueId)` 缓存（`QueueLoc`）。
- `send` —— `AtomicInteger queueRouter` 轮询队列，`SEND_MESSAGE` RPC。
- `poll` —— 遍历所属队列，`PULL_MESSAGE` RPC；**始终从 broker `nextBeginOffset` 推进游标**（含 `OFFSET_MOVED`，修复游标卡死 bug）。
- offset 自管理于 `./data/offset/rocketmq-pull-offsets.properties`。

#### 4.4.4 eventmesh-storage-rocketmq5（RocketMQ 5.x 实现）

**构建**: `file:///workspace/eventmesh-storage-plugin/eventmesh-storage-rocketmq5/build.gradle`（`rocketmq_version=5.5.0`，排除 `rocketmq-client`）
**SPI 注册**: `rocketmq5=org.apache.eventmesh.storage.rocketmq5.storage.RocketMQ5RemotingStoragePlugin`

[RocketMQ5RemotingStoragePlugin.java](file:///workspace/eventmesh-storage-plugin/eventmesh-storage-rocketmq5/src/main/java/org/apache/eventmesh/storage/rocketmq5/storage/RocketMQ5RemotingStoragePlugin.java)：
- 实现 **`MeshStoragePlugin` 与 `LiteTopicCapable`**（唯一同时实现的插件）。
- 普通主题用 5.x **POP 模式**（`POP_MESSAGE` + `ACK_MESSAGE`）：broker 端分配，故 `partitionCount` 返回 `-1`。常量 `CONSUMER_GROUP="eventmesh-rocketmq5-pop"`、`POP_INVISIBLE_TIME_MS=30000`。
- `liteConsumerGroup` 每实例唯一（`"eventmesh-rocketmq5-lite-" + System.nanoTime()`），因 broker 端 lite 订阅绑定持久化。
- **LiteTopicCapable 实现**：
  - `createLiteTopic(parent, lite)` —— 探测 `GET_LITE_TOPIC_INFO`。
  - `sendLite(parent, lite, event, callback)` —— 设 `PROPERTY_LITE_TOPIC` 路由进 LMQ。
  - `pullLite(parent, lite, maxEvents, timeoutMs)` —— 经 `PULL_MESSAGE` + `liteTopic` 头拉取 LMQ，offset 按 `(parent@lite)` 自管理（注意用 `@` 分隔符）。

#### SPI 端到端流程

1. `MeshStoragePlugin` 标注 `@EventMeshSPI(STORAGE)`（单例）；`Producer`/`Consumer`/`Admin` 标注 `@EventMeshSPI(isSingleton=false, STORAGE)`（原型）。
2. 每个插件模块发布 `META-INF/eventmesh/org.apache.eventmesh.api.storage.MeshStoragePlugin` 属性文件。
3. `EventMeshExtensionFactory.getExtension(MeshStoragePlugin.class, "kafka")` → 经 `MetaInfExtensionClassLoader` 解析 → 反射实例化 → 注入配置 → 单例缓存。
4. 旧推送式 SPI 用 `StoragePluginFactory.getMeshMQProducer(name)` 等；新拉模式 `MeshStoragePlugin` 直接 `EventMeshExtensionFactory.getExtension(...)`。
5. Lite 能力：`if (plugin instanceof LiteTopicCapable) { ((LiteTopicCapable) plugin).sendLite(...); }`。
6. 三实现均遵守"MQ 无语义"契约：无 group.id、从不提交 MQ offset、`commitOffset` 为 no-op。

---

### 4.5 eventmesh-connector-runtime（连接器运行时）

**位置**: `file:///workspace/eventmesh-connector-runtime/`
**构建**: `file:///workspace/eventmesh-connector-runtime/build.gradle`（依赖 cloudevents/jackson/rocksdb，**不依赖 runtime**）
**入口**: [ConnectorApplication.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/ConnectorApplication.java)

独立进程，仅以 **HTTP + CloudEvents** 桥接外部系统与 EventMesh Runtime。核心 at-least-once 流程：**poll → publish/put → 仅成功后 commit offset**。每个方向暴露为可单测的 `runOnce()`，由后台虚拟线程循环驱动。

#### 关键类

- [ConnectorApplication.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/ConnectorApplication.java) —— 进程 `main`。两种模式：
  - **静态（`-D` 驱动，向后兼容）**：`-Dconnector.class` 或 `-Dconnector.N.class`（多连接器）→ `ConnectorDef` → `ConnectorManager.startConnector`。
  - **动态（runtime 调度）**：设 `connector.worker.id` + `connector.worker.address` → 经 `WorkerRegistration` 注册到 runtime（每 5s 心跳 `/admin/connector-workers/heartbeat`）；runtime 推送 `/control/start|stop`。
  - 按 `connector.offset.mode`（`remote`/`rocksdb`/`inmemory`）选 offset 存储；`Class.forName` 从镜像 classpath 加载连接器类。
- [ConnectorManager.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/ConnectorManager.java) —— 按 id 管理 `ConnectorRuntime` 实例（`ConcurrentHashMap`）。`startConnector(id, ConnectorDef)` 幂等；`stopConnector(id)`；`status()`。静态路径 `add(runtime)` + `start()`/`stop()`。
- [ConnectorRuntime.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/ConnectorRuntime.java) —— 运行循环逻辑（§8）。三种构造：仅 source / 仅 sink / source+sink。
  - `runSourceOnce()`：`source.poll()` → `endpoint.publish(topic, event)` 逐个 → 成功后 `source.commit(last)` + `offsetStore.put`。首个发布失败即停，下次重拉同 offset。
  - `runSinkOnce()`：`endpoint.pollForSink(...)` → `sink.put(events)`（抛异常→不 ack→重投）→ `sink.commit` → `endpoint.ack(deliveryId)` 逐条 → `offsetStore.put`。
  - `start()`：从 runtime 管理的 offset 恢复 source；`Thread.ofVirtual()` 虚拟线程执行器启动 source/sink 循环。幂等。
  - `runSourceOnceWithRetry()`：指数退避（最多 3 次，最长 10s）。
  - 跟踪 `sourcePublishedCount`/`sinkProcessedCount` AtomicLong。
- [ConnectorAdminServer.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/ConnectorAdminServer.java) —— `com.sun.net.httpserver.HttpServer` + 虚拟线程。端点 `/health`、`/offsets`、`/metrics`、`/control/start`、`/control/stop`、`/control/status`。

#### 连接器接口

- [SourceConnector.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/SourceConnector.java) —— `interface`：`init(Properties)`、`default resume(String lastOffset)`、`List<CloudEvent> poll()`、`commit(CloudEvent lastPublished)`。
- [SinkConnector.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/SinkConnector.java) —— `interface`：`init(Properties)`、`put(List<CloudEvent>)`（抛异常→不 ack→重投）、`commit(List<CloudEvent> written)`。

#### EventMesh 通信层

- [EventMeshEndpoint.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/EventMeshEndpoint.java) —— 接口：`publish(topic, CloudEvent)`、`pollForSink(sinkClientId, maxEvents, timeoutMs)`、`ack(deliveryId)`。
- [EventMeshHttpEndpoint.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/EventMeshHttpEndpoint.java) —— 生产实现，`HttpURLConnection`。`publish` 用 `JsonFormat` 序列化 → `POST /events/publish?topic=` 期望 202；`pollForSink` 用 `GET /events/poll?clientId=&max=&timeoutMs=`；`ack` 用 `POST /events/ack`。连接超时 5s，读超时 70s。
- [PollEntry.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/PollEntry.java) —— 不可变 `(deliveryId, CloudEvent)` 对。
- [HttpCaller.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/HttpCaller.java) —— `@FunctionalInterface` `int post(String url, byte[] body, Map<String,String> headers)`，供 webhook channel 使用。
- [ConnectorDef.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/ConnectorDef.java) —— `@Data`，与 runtime 共享的 JSON 契约：`id, className, mode(source|sink|both), topic, clientId, sinkClass, config Map`。

#### Offset 存储实现

- [ConnectorOffsetStore.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/ConnectorOffsetStore.java) —— 接口：`put, get, all, flush, close`。
- [InMemoryOffsetStore.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/InMemoryOffsetStore.java) —— `ConcurrentHashMap`，测试/非持久化。
- [RocksDBConnectorOffsetStore.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/RocksDBConnectorOffsetStore.java) —— 跨进程重启持久（§8.9 断点续做）。
- [RemoteOffsetStore.java](file:///workspace/eventmesh-connector-runtime/src/main/java/org/apache/eventmesh/connector/RemoteOffsetStore.java) —— 经 HTTP（`GET/POST /connector/offset`）持久到 runtime 侧。支持机器故障恢复与 failover。

---

### 4.6 eventmesh-connector-plugin（连接器插件）

**位置**: `file:///workspace/eventmesh-connector-plugin/`

#### 完整插件列表（22 个）

`canal, chatgpt, dingtalk, file, http, jdbc, kafka, knative, lark, mcp, mongodb, openfunction, pravega, prometheus, pulsar, rabbitmq, redis, rocketmq, s3, slack, spring, wechat, wecom`

#### 插件标识模式

每个插件 `gradle.properties` 声明 SPI 身份：
- `pluginType=connector`
- `pluginName=<name>`（如 `rocketmq`、`kafka`、`lark`）
- 额外版本属性（如 `rocketmq_version=4.9.5`、`lark_version=2.0.28`）

#### 代表性插件

**RocketMQ**（`eventmesh-connector-rocketmq`）：
- [RocketmqSourceConnector.java](file:///workspace/eventmesh-connector-plugin/eventmesh-connector-rocketmq/src/main/java/org/apache/eventmesh/connector/rocketmq/source/RocketmqSourceConnector.java) —— 用 `DefaultLitePullConsumer`，`CONSUME_FROM_LAST_OFFSET`，`poll()` 拉 `MessageExt` 转 CloudEvent（`type=rocketmq.message`），`commit` 用 `consumer.commitSync()`。
- [RocketmqSinkConnector.java](file:///workspace/eventmesh-connector-plugin/eventmesh-connector-rocketmq/src/main/java/org/apache/eventmesh/connector/rocketmq/sink/RocketmqSinkConnector.java) —— 用 `DefaultMQProducer`，`put` 同步发送 `Message(topic, data)`。

**Kafka**（`eventmesh-connector-kafka`）：
- [KafkaSourceConnector.java](file:///workspace/eventmesh-connector-plugin/eventmesh-connector-kafka/src/main/java/org/apache/eventmesh/connector/kafka/source/KafkaSourceConnector.java) —— `KafkaConsumer<String, byte[]>` + `ENABLE_AUTO_COMMIT_CONFIG=false`，`commit` 用 `consumer.commitSync()`。

**Lark**（`eventmesh-connector-lark`）：
- [LarkSinkConnector.java](file:///workspace/eventmesh-connector-plugin/eventmesh-connector-lark/src/main/java/org/apache/eventmesh/connector/lark/sink/LarkSinkConnector.java) —— webhook sink，`put` 用 `HttpURLConnection` POST 事件 data 到 `connector.webhookUrl`。

所有插件遵循统一布局：`{plugin}/src/main/java/org/apache/eventmesh/connector/{name}/{source,sink}/{Name}{Source,Sink}Connector.java`，实现 runtime 的 `SourceConnector`/`SinkConnector` 接口。

---

### 4.7 eventmesh-protocol-plugin（协议适配插件）

**位置**: `file:///workspace/eventmesh-protocol-plugin/`

#### 4.7.1 eventmesh-protocol-api（SPI 契约）

- [ProtocolAdaptor.java](file:///workspace/eventmesh-protocol-plugin/eventmesh-protocol-api/src/main/java/org/apache/eventmesh/protocol/api/ProtocolAdaptor.java) —— `interface ProtocolAdaptor<T extends ProtocolTransportObject>`，标注 `@EventMeshSPI(eventMeshExtensionType = PROTOCOL)`。核心方法：`toCloudEvent(T)`、`toBatchCloudEvent(T)`、`fromCloudEvent(CloudEvent)`、`getProtocolType()`。生命周期 `default initialize()`/`destroy()`。默认元数据：`getPriority()`（0-100，默认 50）、`supportsBatchProcessing()`（默认 true）、`getVersion()`（默认 "1.0"）、`getCapabilities()`（默认空）、`isValid(T)`（默认非空检查）。
- [ProtocolPluginFactory.java](file:///workspace/eventmesh-protocol-plugin/eventmesh-protocol-api/src/main/java/org/apache/eventmesh/protocol/api/ProtocolPluginFactory.java) —— `@UtilityClass`，`getProtocolAdaptor(String protocolType)` 缓存委托 `EventMeshExtensionFactory`。
- 同包：`EnhancedProtocolPluginFactory`、`ProtocolMetrics`、`ProtocolRouter`。

#### 4.7.2 eventmesh-protocol-meshmessage（原生协议）

[MeshMessageProtocolAdaptor.java](file:///workspace/eventmesh-protocol-plugin/eventmesh-protocol-meshmessage/src/main/java/org/apache/eventmesh/protocol/meshmessage/MeshMessageProtocolAdaptor.java)：
- 处理 EventMesh 原生协议，跨 TCP/HTTP/gRPC 传输。`getProtocolType()` 返回 `EVENT_MESH_MESSAGE`。
- `toCloudEvent` 按输入类型分派：`Package`（TCP，`TcpMessageProtocolResolver`）、`HttpCommand`（HTTP，按 `RequestCode` 分支）、`EventMeshCloudEventWrapper`（gRPC，`GrpcEventMeshCloudEventProtocolResolver`）。
- `fromCloudEvent` 按 `Constants.PROTOCOL_DESC` 扩展切换 HTTP/TCP/gRPC。
- SPI 注册文件 `src/main/resources/META-INF/eventmesh/org.apache.eventmesh.protocol.api.ProtocolAdaptor`。

#### 4.7.3 eventmesh-protocol-a2a（A2A 协议适配器）

**构建**: `file:///workspace/eventmesh-protocol-plugin/eventmesh-protocol-a2a/build.gradle`（依赖 common/protocol-api/cloudevents/json-schema-validator:1.5.6/httpclient）

- [EnhancedA2AProtocolAdaptor.java](file:///workspace/eventmesh-protocol-plugin/eventmesh-protocol-a2a/src/main/java/org/apache/eventmesh/protocol/a2a/EnhancedA2AProtocolAdaptor.java) —— A2A 协议中枢（v2.0）。`PROTOCOL_TYPE="A2A"`、`PROTOCOL_VERSION="2.0"`、`getPriority()=90`。
  - 构造加载委托适配器 `ProtocolPluginFactory.getProtocolAdaptor("cloudevents")`、`("http")`。`initialize()` 构建 `AgentCardValidator(true)`。
  - `toCloudEvent`：检测 JSON-RPC 2.0（`jsonrpc:"2.0"`）→ `convertA2AToCloudEvent`；否则委托 HTTP/CloudEvents 适配器。
  - `convertA2AToCloudEvent`：映射 request（有 `method`）/ response（有 `result`/`error`）。设扩展 `protocol=A2A`、`protocolversion=2.0`、`a2amethod`、`mcptype`、`collaborationid`。CloudEvent type 前缀 `org.apache.eventmesh.a2a.` + method。
  - `fromCloudEvent`：A2A CloudEvent → `convertCloudEventToA2A`（包 `SimpleA2AProtocolTransportObject`）；否则按 `getTargetProtocol` 委托。
  - `getCapabilities()`：`mcp-jsonrpc, agent-communication, workflow-orchestration, collaboration, agent-discovery, agent-card-registry, agent-status`。
- [A2AProtocolConstants.java](file:///workspace/eventmesh-protocol-plugin/eventmesh-protocol-a2a/src/main/java/org/apache/eventmesh/protocol/a2a/A2AProtocolConstants.java) —— 规范操作（协议版本 `0.3`）：`message/send`、`message/sendStream`；`task/get|list|cancel|subscribe`；`notification/config/{set,get,list,delete}`；`agent/card/{get,register,delete,list,update}`。CloudEvent 扩展键、主题常量、ID 模式 `^[A-Za-z0-9._-]+$`、CE type 前缀。
- [A2ATopicFactory.java](file:///workspace/eventmesh-protocol-plugin/eventmesh-protocol-a2a/src/main/java/org/apache/eventmesh/protocol/a2a/A2ATopicFactory.java) —— 生成/解析标准 A2A 主题路径：`{namespace}/a2a/v1/discovery/agentcards|gatewaycards`、`{ns}/a2a/v1/agent/{request|status|response}/{agentName}[/{taskId}]`。`parse(topic)` 返回 `ParsedTopic`（含 `EntityType` 枚举）。
- [AgentIdentity.java](file:///workspace/eventmesh-protocol-plugin/eventmesh-protocol-a2a/src/main/java/org/apache/eventmesh/protocol/a2a/AgentIdentity.java) —— 层级身份 `org_id / unit_id / agent_id` + `namespace`。`discoveryTopic()`、`fromDiscoveryTopic(topic)`、`clientId()`（匹配 EMQX `agent_card_clientid`）、`matchesFilter(...)`（支持 `+` MQTT 通配符）。
- [AgentCardValidator.java](file:///workspace/eventmesh-protocol-plugin/eventmesh-protocol-a2a/src/main/java/org/apache/eventmesh/protocol/a2a/AgentCardValidator.java) —— 用 `json-schema-validator`（V6）校验 Agent Card JSON。
- [agent_card_schema.json](file:///workspace/eventmesh-protocol-plugin/eventmesh-protocol-a2a/src/main/resources/a2a/agent_card_schema.json) —— JSON Schema（draft-06）。必填 `name, description, supportedInterfaces, version, capabilities, defaultInputModes, defaultOutputModes, skills`。支持 camelCase 与 snake_case。定义 `AgentInterface`、`AgentProvider`、`AgentCapabilities`、`AgentSkill`、`AgentCardSignature`（JWS RFC 7515）、`SecurityScheme` 联合类型。
- [A2AClient.java](file:///workspace/eventmesh-protocol-plugin/eventmesh-protocol-a2a/src/main/java/org/apache/eventmesh/protocol/a2a/A2AClient.java) —— Agent 开发者 Java SDK（Apache HttpClient + 虚拟线程）。`start()` 注册 AgentCard + 心跳；任务操作 `sendTask/sendTaskSync/sendTaskAsync/getTaskStatus/cancelTask/streamTaskStatus/listAgents`。REST 端点 `POST /a2a/tasks?mode=sync|async`、`GET /a2a/tasks/{id}`、`DELETE`、`/wait`、`/stream`（SSE）、`/a2a/agents`、`/a2a/heartbeat`、`/a2a/cards/*`。
- [A2AMessageTransport.java](file:///workspace/eventmesh-protocol-plugin/eventmesh-protocol-a2a/src/main/java/org/apache/eventmesh/protocol/a2a/A2AMessageTransport.java) —— 传输无关 pub/sub 抽象：`publish(topic, CloudEvent)`、`subscribe(topicPattern, MessageCallback) → subscriptionId`、`unsubscribe(subscriptionId)`。`@FunctionalInterface MessageCallback`。实现可内存（开发）或 EventMesh broker（生产）。

---

### 4.8 eventmesh-sdks（多语言 SDK）

#### 4.8.1 eventmesh-sdk-java（Java SDK）

**构建**: `file:///workspace/eventmesh-sdks/eventmesh-sdk-java/build.gradle`（依赖 common/Netty/httpclient/gRPC 1.68.0/cloudevents/OpenMessaging/Jackson）

##### `CloudEventsClient`（README 中"HTTP + CloudEvents 1.0 SDK"的规范实现）

[CloudEventsClient.java](file:///workspace/eventmesh-sdks/eventmesh-sdk-java/src/main/java/org/apache/eventmesh/client/cloudevents/CloudEventsClient.java) | [CloudEventsClientBuilder.java](file:///workspace/eventmesh-sdks/eventmesh-sdk-java/src/main/java/org/apache/eventmesh/client/cloudevents/CloudEventsClientBuilder.java)

自包含 HTTP 客户端，封装简化运行时的 `/events/*` REST 端点。无 TCP/gRPC 依赖，纯 `HttpURLConnection` + CloudEvents JSON 序列化，**Java 21 虚拟线程**驱动长轮询/SSE/WebSocket 循环。

| 方法 | 说明 |
|---|---|
| `static builder()` | 返回 `CloudEventsClientBuilder`（fluent：`runtimeUrl/clientId/pollIntervalMs/wsUrl`，默认 `http://localhost:8080`、`client-1`、1000ms） |
| `publish(topic, CloudEvent)` | `POST /events/publish?topic=` 期望 202 |
| `publish(topic, List<CloudEvent>)` | 批量 `POST /events/publish-batch` |
| `request(topic, CloudEvent, timeoutMs)` | 阻塞 request-reply `POST /events/request` |
| `reply(correlationId, CloudEvent)` | `POST /events/reply` |
| `createLiteTopic(parent, lite)` | Lite topic（RIP-83，仅 5.x）`POST /events/lite/create` |
| `publishLite(parent, lite, event)` | 发布到 lite topic 的 LMQ |
| `subscribeLite(parent, lite, handler)` | 后台拉 `/events/lite/poll`，自管理 offset（无 ACK） |
| `subscribe(topic, mode, Consumer<CloudEvent>)` | 注册 `/events/subscribe` 后驱动长轮询 `/events/poll`，handler 返回后自动 ACK |
| `subscribeWithAck(topic, mode, Predicate<CloudEvent>)` | 手动 ACK 变体，handler 返回 true 才 ACK（offset 推进），false 留待重投 |
| `subscribeSse(topic, mode, handler)` | SSE 推送，长连接 `GET /events/stream?clientId=` + `Accept: text/event-stream`，自动 ACK |
| `subscribeWs(topic, mode, handler)` | WebSocket 推送（JDK `java.net.http.WebSocket`），自动 ACK |
| `unsubscribe(topic)` | 按主题退订 `/events/unsubscribe` |
| `unsubscribe()` | 退订该 `clientId` 全部 |
| `shutdown()` | 停止 poll 循环、关闭 WS、关闭 pollExecutor |
| `static event(id, source, type, data)` | 便捷 CloudEvent 构造器 |

内部：`startPollLoop()`（CAS 守护共享长轮询循环）、`ack(deliveryId)`（`POST /events/ack`）、`serialize/deserialize`（`EventFormatProvider` + `JsonFormat`）。重连退避：错误后 sleep 1s 重试。

##### 其他 Java SDK 客户端（TCP / gRPC，遗留）

- TCP：`file:///workspace/eventmesh-sdks/eventmesh-sdk-java/src/main/java/org/apache/eventmesh/client/tcp/` —— `EventMeshTCPClient<ProtocolMessage>` 接口、`EventMeshTCPClientFactory`（按消息类分派）、`EventMeshTCPPubClient`/`EventMeshTCPSubClient`。
- gRPC：`file:///workspace/eventmesh-sdks/eventmesh-sdk-java/src/main/java/org/apache/eventmesh/client/grpc/` —— `EventMeshGrpcProducer`（分派 `CloudEventProducer`/`EventMeshMessageProducer`）、`EventMeshGrpcConsumer`（Webhook + streaming 订阅 + 心跳自动重订）、`EventMeshGrpcClientConfig`、`SubStreamHandler`、`EventMeshCloudEventBuilder`。

#### 4.8.2 eventmesh-sdk-go

**README**: `file:///workspace/eventmesh-sdks/eventmesh-sdk-go/README.md` | **go.mod**: 模块 `github.com/apache/eventmesh/eventmesh-sdk-go`，`go 1.16`，依赖 cloudevents-sdk-go/v2、grpc 1.45.0、panjf2000/ants、sonyflake、uuid、zap。

提供三客户端家族：**gRPC**、**HTTP**、**TCP**。
- `common/` —— 共享协议原语（id/protocol/seq/utils）。
- `grpc/` —— gRPC 客户端（client/consumer/producer/dispatcher/heartbeat），含 `loadbalancer/`（random/roundrobin/iphash）与 `proto/`（`eventmesh-client.proto` + 生成代码）。
- `http/` —— HTTP 客户端（abstract_http_client、consumer/producer/selector）。
- `tcp/` —— TCP 客户端。
- `examples/` —— 可运行示例（grpc/http/tcp 的 consumer/producer）。

#### 4.8.3 eventmesh-sdk-rust

**README**: `file:///workspace/eventmesh-sdks/eventmesh-sdk-rust/README.md` | **Cargo.toml**: crate `eventmesh` v1.9.0，edition 2021，MSRV 1.75.0。Feature：`default=["grpc","eventmesh_message"]`、`full=["grpc","eventmesh_message","cloud_events"]`、`tls`。依赖 tonic 0.10 + prost 0.12、tokio、serde、cloudevents-sdk 0.7.0。

聚焦 **gRPC** 传输，支持 `EventMeshMessage` 与 CloudEvents 模型。快速入门展示 `GrpcEventMeshMessageProducer`（`publish/publish_batch/request_reply`）与 `EventMeshGrpcConsumer`（`ReceiveMessageListener` trait）。构建需 `protoc 3.15.0+`。结构：`src/{lib,common,config,grpc,model,net}.rs` + `examples/grpc/`。

#### 4.8.4 eventmesh-sdk-c

**README**: `file:///workspace/eventmesh-sdks/eventmesh-sdk-c/README.md` | **makefile**: 构建 `librmb.a`/`librmb.so`（gcc，静态归档 curl + json-c，链接 uuid/openssl）。

C/C++ SDK，暴露遗留 **`rmb_*`** 与 **`wemq_*`** API 家族。README 注明"Support api: 1. TCP"。
- `include/` —— `rmb_pub.h`/`rmb_sub.h`（pub/sub API）、`rmb_msg.h`/`rmb_mq.h`/`rmb_context.h`/`rmb_cfg.h` 等、`wemq_proto.h`/`wemq_tcp.h`/`wemq_thread.h` 等（Wemq 传输层）。
- `src/` —— 与 include 一一对应的 `.c` 实现。
- `configs/rmb.conf` —— 运行时配置；`examples/demo.c` —— 单一示例程序。

---

### 4.9 eventmesh-examples（示例）

**构建**: `file:///workspace/eventmesh-examples/build.gradle`（依赖 protocol-a2a/sdk-java/common/cloudevents）

仅保留能基于新架构编译的 demo。遗留 HTTP 客户端 demo 已删除（旧 HTTP 客户端类在统一架构重写后不存在，现由 `CloudEventsClient` 取代）。

- [ExampleConstants.java](file:///workspace/eventmesh-examples/src/main/java/org/apache/eventmesh/common/ExampleConstants.java) —— 配置键与默认值（`eventmesh.ip`、`eventmesh.http.port`、`CLOUDEVENT_CONTENT_TYPE="application/cloudevents+json"`）、测试主题（`TEST-TOPIC-GRPC-ASYNC`、`TEST-TOPIC-HTTP-ASYNC` 等）、默认 group。
- [Utils.java](file:///workspace/eventmesh-examples/src/main/java/org/apache/eventmesh/util/Utils.java) —— `getLocalIP()`、`isWindowsOS()`、`readPropertiesFile(fileName)`、`getURL(port, path)`。
- 可运行 demo：
  - `a2a/demo/gateway/A2AGatewayDemo.java` —— A2A 网关 HTTP demo（`Client -> Gateway -> Weather Agent -> Gateway -> Client`）。
  - `tcp/demo/pub/{cloudevents,eventmeshmessage}/` —— TCP 发布 demo（AsyncPublish、SyncRequest、AsyncPublishBroadcast）。
  - `tcp/demo/sub/{cloudevents,eventmeshmessage}/` —— TCP 订阅 demo（AsyncSubscribe、SyncResponse、AsyncSubscribeBroadcast）。

---

## 5. A2A 协议（Agent-to-Agent）

**文档**: `file:///workspace/docs/a2a-protocol/README.md`、`file:///workspace/docs/a2a-protocol/ARCHITECTURE.md`

A2A 是用于 **Agent 间**异步通信、协作与任务协调的高性能协议插件。采用 **MCP（Model Context Protocol）架构** over CloudEvents，将 EventMesh 变为 **Agent 协作总线**。

### 核心理念
- **JSON-RPC 2.0 作为通用语**；通过 CloudEvents 实现传输无关；通过 correlation ID 实现默认异步。
- **原生 pub/sub** 解决 webhook P2P 扩展问题（O(N) 扇出、时序耦合、背压传播）——EventMesh 提供 O(1) 广播、迟连接、背压隔离。
- **混合架构**：Modern Mode（JSON-RPC 2.0 for LLM）+ Legacy Mode（FIPA 风格），由 `jsonrpc` 字段自动检测。

### 异步 RPC 映射
- Request `tools/call` → CloudEvent type `org.apache.eventmesh.a2a.tools.call.req`，`mcptype=request`。
- Response → `common.response`，`collaborationid` 关联；`targetagent` 用于 P2P 路由。
- 映射表：`method`→Type+`a2amethod`；`id`→`collaborationid`（response）/ 保留（request）；`mcptype` request/response；`params._agentId`→`targetagent`；`params._topic`→`subject`；`params._seq`→`seq`。

### 网关运行时组件（`runtime/a2a/`）
- [A2AGatewayServer.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/a2a/A2AGatewayServer.java) —— Netty HTTP 服务器。
- [A2AGatewayHttpHandler.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/a2a/A2AGatewayHttpHandler.java) —— 支持 SSE。
- [A2AGatewayService.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/a2a/A2AGatewayService.java) —— 编排。
- [TaskRegistry.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/a2a/TaskRegistry.java) —— 任务状态机 + TTL（默认 5 分钟，60s 清理间隔）。
- [A2APublishSubscribeService.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/a2a/A2APublishSubscribeService.java) —— pub/sub 服务。
- [InMemoryA2AMessageTransport.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/a2a/InMemoryA2AMessageTransport.java) —— 内存传输实现（生产应替换为 EventMesh broker）。
- [EventMeshA2ATransport.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/a2a/EventMeshA2ATransport.java) —— EventMesh broker 传输。
- [A2ACardHttpHandler.java](file:///workspace/eventmesh-runtime/src/main/java/org/apache/eventmesh/runtime/a2a/A2ACardHttpHandler.java) —— AgentCard HTTP 处理。

### 任务生命周期
`SUBMITTED → WORKING → COMPLETED | FAILED | CANCELLED`；TTL 自动清理；竞态预防（`pendingTasks.put` 在 `transport.publish` 之前）。

### REST API（端口 10105）
`POST /a2a/tasks?mode=sync|async`、`GET /a2a/tasks`、`GET /a2a/tasks/{id}`、`DELETE`、`/wait`、`/stream`（SSE）、`/a2a/agents`、`/a2a/heartbeat`、`/a2a/cards/*`。

### 配置
[file:///workspace/eventmesh-runtime/conf/a2a-protocol-config.yaml](file:///workspace/eventmesh-runtime/conf/a2a-protocol-config.yaml)

---

## 6. 关键数据流与端到端流程

### 发布流（Publish）
```
publish ─▶ UniHttpServer.publish
        ─▶ FilterChain（ACL/Token/签名）
        ─▶ UniIngressService.publish
        ─▶ TokenBucketRateLimiter（超限 429）
        ─▶ MeshStoragePlugin.send（WAL，CloudEvents 结构化 JSON）
        ─▶ SendCallback → 202 Accepted
```

### 拉取-分发流（Pull & Dispatch）
```
pullLoop（每 200ms）─▶ UniRuntime.pullLoop
                    ─▶ UniIngressService.pullAndDispatch
                    ─▶ MeshStoragePlugin.poll（集群时仅 ownedPartitions）
                    ─▶ [丢弃 TTL 过期事件]
                    ─▶ ClusterCoordinator.dispatch（集群）/ 直接
                       ├─ 本地: UniIngressService.deliverLocal ─▶ ReliableDispatcher.deliver
                       └─ 远程: HttpForwarder.forward ─▶ peer /internal/forward ─▶ deliverLocal
```

### 投递与推送流（Dispatch & Push）
```
dispatch ─▶ ReliableDispatcher.deliver
         ─▶ PushChannel.deliver
         ─▶ PushService.offer（每客户端缓冲，慢消费者状态机）
poll ◀── UniHttpServer.poll / ConnectionPushPump（SSE/WS） ◀── PushService.poll
```

### ACK 与 offset 推进流（ACK）
```
ack ─▶ PushService.ack
    ─▶ AckCallback.ack
    ─▶ ReliableDispatcher.ack
    ─▶ OffsetStore.writeOffset（offset 仅在 ACK 时前进）
    集群: MetaBackedOffsetStore 后台异步刷脏键到 Meta
```

### 重试与 DLQ 流（Retry & DLQ）
```
tick（每 500ms）─▶ ReliableDispatcher.tick
               ─▶ 找到 nextAttemptAtMs 已到的投递
               ─▶ 重投（attempt+1，新 ACK 窗口，退避+抖动）
               ─▶ maxAttempts 后转 DeadLetterSink（写 <topic>_DLQ）
```

### 连接器流（Connector）
```
Source: source.poll() ─▶ endpoint.publish ─▶ source.commit ─▶ offsetStore.put（仅成功后）
Sink:   endpoint.pollForSink ─▶ sink.put（失败不 ack）─▶ sink.commit ─▶ endpoint.ack ─▶ offsetStore.put
```

### Request-Reply 流
```
request ─▶ UniIngressService.request ─▶ 发布带 emcorrelationid 的事件 ─▶ 阻塞 CompletableFuture
reply   ─▶ UniIngressService.reply ─▶ 按 corrId 唤醒 pendingRequests
         跨实例: emreplyinstance ─▶ HttpForwarder.forwardReply ─▶ peer /internal/reply-forward
```

---

## 7. 构建与运行方式

### 7.1 环境要求
- **JDK 21**（`eventmesh-runtime` 的 sourceCompatibility/targetCompatibility 为 21；Docker 镜像用 `eclipse-temurin:21-jre`）
- **Gradle 8.5+**（wrapper 为 8.7，Docker 内用系统 8.5）
- 存储后端：Kafka（默认）/ RocketMQ 4.x / RocketMQ 5.x

### 7.2 本地构建

```shell
# 完整构建（含 dist 资源收集 + tar/zip）
gradle clean -Pdev=true -Pjdk=1.8 dist tar zip

# 仅打包 jar
gradle clean -Pdev=true -Pjdk=1.8 jar

# 或使用 install.sh
./install.sh
```

`dist` 任务组装 `dist/{apps,lib,conf,bin}` + 存储/协议插件到 `dist/plugin/<type>/<name>/`；`dist-connector` 任务组装 `dist-connector/`（连接器 runtime + 所有连接器插件）。

构建产出：
- `dist/` —— EventMesh Runtime 镜像内容
- `dist-connector/` —— Connector Runtime 镜像内容

### 7.3 本地运行 EventMesh Runtime

**方式一：Docker（推荐快速开始）**
```shell
sudo docker pull apache/eventmesh:latest
sudo docker run -d --name eventmesh \
  -p 8080:8080 -p 8081:8081 -p 8082:8082 \
  -e EVENTMESH_STORAGE_TYPE=kafka \
  apache/eventmesh:latest
```
端口：`8080`=流量 HTTP（`/events/*` CloudEvents API），`8081`=管理 HTTP（`/admin/*`），`8082`=WebSocket 推送（可选）。

**方式二：从源码启动**
```shell
cd /workspace
gradle clean dist installPlugin --no-daemon
cd dist
EVENTMESH_STORAGE_TYPE=kafka bash bin/start.sh
# 停止
bash bin/stop.sh
```
[start.sh](file:///workspace/eventmesh-runtime/bin/start.sh) 组装 classpath（`conf:apps/*:lib/*`）并启动 `org.apache.eventmesh.runtime.boot.EventMeshApplication`，插件由 SPI `JarExtensionClassLoader` 从 `./plugin/` 发现。

### 7.4 运行 Connector Runtime

```shell
cd /workspace
gradle clean dist-connector --no-daemon
cd dist-connector

# 单连接器示例
EVENTMESH_RUNTIME_URL=http://localhost:8080 \
CONNECTOR_OPTS="-Dconnector.class=org.apache.eventmesh.connector.kafka.source.KafkaSourceConnector \
                -Dconnector.mode=source -Dconnector.topic=src-topic" \
bash bin/start-connector.sh
```

[Dockerfile.connector](file:///workspace/docker/Dockerfile.connector) 暴露 `8083`（可选管理端口）。环境变量：`EVENTMESH_RUNTIME_URL`、`CONNECTOR_ADMIN_PORT`（0=关闭）、`CONNECTOR_OFFSET_MODE`（remote|rocksdb|inmemory）、`CONNECTOR_OFFSET_PATH`、`CONNECTOR_OPTS`、`JAVA_OPTS`。

### 7.5 发布与订阅示例（CloudEvents 1.0 over HTTP）

**发布：**
```shell
POST /events/publish HTTP/1.1
Host: localhost:8080
Content-Type: application/cloudevents+json

{
  "specversion": "1.0",
  "id": "89010a5a-3c6f-4a1e-9b2d-0f7c1f2e3a4b",
  "source": "/example/producer",
  "type": "com.example.order.created",
  "subject": "orders",
  "datacontenttype": "application/json",
  "data": { "content": "Hello, EventMesh!" }
}
```

**订阅：**
```shell
POST /events/subscribe HTTP/1.1
Host: localhost:8080
Content-Type: application/json

{ "clientId": "order-svc", "topic": "orders", "mode": "LOAD_BALANCE" }
```

**接收（三选一）：**
- HTTP 长轮询：`GET /events/poll?clientId=order-svc&topics=orders&timeout=30000`
- SSE：`GET /events/stream?clientId=order-svc&topics=orders` + `Accept: text/event-stream`
- WebSocket：`ws://localhost:8082/events/stream`

**ACK（长轮询/SSE 后）：**
```shell
POST /events/ack HTTP/1.1
{ "subId": "sub-123", "clientId": "order-svc", "topic": "orders", "partition": 0, "offset": 42 }
```

**退订：**
```shell
POST /events/unsubscribe HTTP/1.1
{ "clientId": "order-svc", "topic": "orders" }
```

### 7.6 Docker 镜像构建

```shell
# Runtime 镜像
docker build -f docker/Dockerfile -t eventmesh:local .

# Connector 镜像
docker build -f docker/Dockerfile.connector -t eventmesh-connector:local .
```

Runtime 镜像：`gradle:8.5.0-jdk21` 构建 → `eclipse-temurin:21-jre` 运行；默认 `EVENTMESH_STORAGE_TYPE=kafka`，挂载卷覆盖 `conf/` 即可换 RocketMQ。

---

## 8. 配置参考

### 8.1 EventMesh Runtime 配置

**文件**: [eventmesh.properties](file:///workspace/eventmesh-runtime/conf/eventmesh.properties)（classpath 加载，`-D` 覆盖）

**存储后端（按 `-Deventmesh.storage.type` 选择，取消注释对应段）：**
```properties
# RocketMQ 4.x (eventmesh.storage.type=rocketmq)
eventMesh.server.rocketmq.namesrvAddr=127.0.0.1:9876
eventMesh.server.rocketmq.cluster=DefaultCluster

# RocketMQ 5.x (eventmesh.storage.type=rocketmq5)
eventMesh.server.rocketmq5.namesrvAddr=127.0.0.1:9876
eventMesh.server.rocketmq5.cluster=DefaultCluster

# Kafka (eventmesh.storage.type=kafka，默认)
eventMesh.server.kafka.namesrvAddr=localhost:9092
# Kafka SASL/SSL（安全集群）
#security.protocol=SASL_PLAINTEXT
#sasl.mechanism=PLAIN
#sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="USER" password="PASS";
```

**Runtime 端口（通常 `-D` 由 start.sh 设置）：**
```properties
eventmesh.http.port=8080      # 流量 HTTP
eventmesh.admin.port=8081     # 管理 HTTP（独立端口）
eventmesh.ws.port=-1          # WebSocket（-1 关闭）
eventmesh.offset.path=./data/offset   # RocksDB offset 目录
```

**集群（可选 `-D`）：**
- `eventmesh.meta.type` / `eventmesh.meta.addr` —— MetaStore（Nacos 等）
- `eventmesh.tls.keystore` —— TLS

### 8.2 Connector Runtime 配置

**模板**: [connector.properties](file:///workspace/eventmesh-connector-runtime/conf/connector.properties)（`ConnectorApplication` 全部从 `-D` 读取，`start-connector.sh` 把 ENV 转 `-D`）

| ENV | -D | 默认 | 说明 |
|---|---|---|---|
| `EVENTMESH_RUNTIME_URL` | `eventmesh.runtime.url` | `http://localhost:8080` | EventMesh Runtime 地址 |
| `CONNECTOR_ADMIN_PORT` | `connector.admin.port` | `0`（关闭） | 连接器管理端口 |
| `CONNECTOR_OFFSET_MODE` | `connector.offset.mode` | `remote` | `remote`/`rocksdb`/`inmemory` |
| `CONNECTOR_OFFSET_PATH` | `connector.offset.path` | — | rocksdb 路径 |
| `CONNECTOR_OPTS` | 额外 `-D` | — | `connector.class`/`connector.N.*` 等 |

**单连接器示例：**
```shell
CONNECTOR_OPTS="-Dconnector.class=org.apache.eventmesh.connector.kafka.source.KafkaSourceConnector \
                -Dconnector.mode=source -Dconnector.topic=src-topic"
```

**多连接器示例：**
```shell
CONNECTOR_OPTS="-Dconnector.1.class=...KafkaSourceConnector -Dconnector.1.mode=source -Dconnector.1.topic=t1 \
                -Dconnector.2.class=...RedisSinkConnector   -Dconnector.2.mode=sink   -Dconnector.2.clientId=c1"
```

### 8.3 关键系统属性（`-D`）

| 属性 | 默认 | 说明 |
|---|---|---|
| `eventmesh.storage.type` | `kafka` | 存储插件名（kafka/rocketmq/rocketmq5） |
| `eventmesh.http.port` | `8080` | 流量 HTTP 端口 |
| `eventmesh.admin.port` | `8081` | 管理 HTTP 端口 |
| `eventmesh.ws.port` | `-1` | WebSocket 端口（-1 关闭） |
| `eventmesh.offset.path` | `./data/offset` | RocksDB offset 目录 |
| `eventmesh.meta.type` | — | MetaStore 类型（集群） |
| `eventmesh.meta.addr` | — | MetaStore 地址 |
| `eventmesh.tls.keystore` | — | TLS keystore |
| `eventMeshPluginDir` | `./plugin` | 外部插件 jar 根目录 |

---

## 附录：版本与社区

- **版本**: `1.12.0-release`（gradle.properties）
- **License**: Apache License 2.0
- **官方文档**: https://eventmesh.apache.org/docs/introduction
- **社区**: Slack、邮件列表（users/dev/commits/issues@eventmesh.apache.org）、双周会议
- **CNCF Landscape**: Apache EventMesh 丰富了 CNCF 云原生景观

> 本 Code Wiki 基于仓库源码静态分析生成，反映了统一架构（uni-architecture）重写后的代码状态。遗留的 api/registry/retry/security/trace/meta/metrics/starter/runtime-v2/openconnect 模块已在统一重写中删除。
