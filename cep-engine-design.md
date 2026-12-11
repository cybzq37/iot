# 纯 Java 物联网 CEP 引擎：微内核架构蓝图（长期方向）

> **本文件是长期架构蓝图，不是 V0.1 的实施依据。**
> V0.1 只实现"事件 / 规则 / 匹配 / 状态"四件事，实施规格见 `cep-core-implementation-v0.1.md`。
> 两者冲突时，以实施规格为准。
>
> 定位：**可嵌入、可独立运行、可集群部署的通用 CEP 计算内核**。
> 只做一件事：接收事件流，按规则做连续事件匹配，输出匹配结果。
> 不绑定数据库、Redis、Kafka、MQTT 或任何外部存储与消息系统——这些全部通过输入/输出接口从外部注入。

## 文档说明

### 与既有设计的关系

仓库现有五份文档，构成一条演进线：

| 文档 | 定位 | 本文的处理 |
| --- | --- | --- |
| `plan.md`（V1.0） | 端到端系统设计，含 MySQL/Redis 库表、告警动作、部署 | 作为需求来源保留，不直接继承 |
| `plan-v1.1.md` | 补齐时间语义、分区模型、状态矩阵、异常降级 | 时间语义与状态矩阵**继承** |
| `plan-v1.2.md` | 引入一致性提交单元、双通道、双水位雏形 | 提交单元**下沉为适配器**，双水位**继承并收敛** |
| `plan-v1.2.1.md` | 关闭接口/位置协议/水位/定时器权威四类缺口 | **主要继承对象**（见第 12 章映射表） |
| `plan-v1.2.1-revision-checklist.md` | 上一轮施工单 | 历史依据，不再演进 |

**最重要的变化**：V1.2.1 的设计重心是"围绕 MySQL + Redis + 双通道输入，构建一个可靠的物联网规则执行系统"；本文的重心是"围绕 CEP 计算模型，构建一个可嵌入、可分布式部署的引擎"。前者把可靠性设施长在内核里，后者把可靠性设施长在运行时与适配器上。

这不是推翻，是**重新划分边界**。V1.2.1 中凡是与"Cep 计算语义"相关的部分（状态机、水位、模式匹配、fold + effects、幂等键）全部保留；凡是与"某个具体存储/消息系统"相关的部分（CommitUnit、Redis Key、WAL、Outbox、Kafka offset）全部下沉。

### 当前项目状态

仓库内**尚无代码**，只有上述设计文档。因此本文同时承担两个角色：

1. 架构基线：定义模块边界、接口契约、依赖约束。
2. 实施起点：第 11 章给出可直接排期的里程碑，附录 A 给出可编译的最小 API。

### 阅读顺序建议

- 想知道"这东西到底做什么"→ 第 1 章
- 想知道"代码怎么分层"→ 第 2、3 章
- 想知道"一条事件怎么走完"→ 第 4 章
- 想知道"接入方要提供什么"→ 第 5 章
- 想知道"能嵌多深、能扩多大"→ 第 7、8 章
- 想知道"和之前的设计差在哪"→ 第 12 章

---

# 一、设计目标与边界

## 1.1 一句话定位

> 一个纯 Java 的 CEP 内核：**输入是事件，输出是匹配结果，中间的一切状态由内核自己管理，且这份管理不依赖任何外部系统。**

它像 `java.util.stream` 之于数据处理、像嵌入式数据库之于持久化——是一个**被别人引入的库**，不是一个需要被运维的系统。

## 1.2 设计目标

| # | 目标 | 可验收的判据 |
| --- | --- | --- |
| G1 | 零外部依赖 | `cep-core` 的运行时依赖只有 JDK（+ 可选 slf4j）。引入 `cep-core` + `cep-runtime` 即可跑起来 |
| G2 | 同一套计算模型覆盖三种部署 | embedded / standalone / cluster 共用同一个 `Matcher` 与 `CepState`，不出现"集群版另写一套" |
| G3 | 时间语义正确 | Event Time 权威、双水位（PW/DW）、迟到策略、空闲推进，且由确定性模拟器验证 |
| G4 | 状态可快照、可恢复、可迁移 | `snapshot()` / `restore()` 是内核一等能力，输出标准字节流，不假设存储介质 |
| G5 | 分区内单写者、分区间并行 | 状态只被所属分区线程修改，无需锁；分区数可配且与线程数解耦 |
| G6 | 规则可热更新且不影响在途实例 | 老实例绑旧版本跑完，新事件走新版本 |
| G7 | 可嵌入 | 无 `main`、无 `static` 单例、无后台线程必需项；`start()` / `stop()` 可重复调用 |
| G8 | 可验证 | 提供 Reference Matcher 对拍与确定性模拟器，作为正确性的唯一判据 |
| G9 | 演进友好 | 集群、持久化、消息接入均为可选模块，不引入即不生效 |

## 1.3 边界：内核负责什么

**内核负责（不可外包）：**

- 事件在时间轴上的位置判定（水位、乱序、迟到）
- 规则编译与条件求值
- 八类模式的匹配算法与状态迁移
- 实例生命周期与定时器语义
- 分区内顺序性与单写者
- 状态快照的**语义与格式**

**内核不负责（明确外包）：**

- 事件的可靠接收、重放、offset 管理 → 输入适配器
- 快照落到哪里、怎么复制 → `CheckpointStore` 适配器
- 匹配结果怎么变成告警/指令/HTTP → 输出适配器
- 节点协调、分区分配、成员变更 → `cep-cluster`
- 规则的可视化编辑、审批、多租户 → 外部平台
- 端到端 exactly-once → 不承诺（见 5.5）

## 1.4 三条关键取舍

**取舍一：内核不持有时钟循环。**

定时器的"到点检查"由 `Runtime` 驱动（调用 `engine.tick(now)`），内核只负责"给定 now 与当前水位，哪些定时器该判定、判定的结果是什么"。原因：时钟循环是 IO/调度关注点，把它放进内核会让 embedded 模式被迫起线程，也让确定性测试变难。

**取舍二：`Effect` 分内外两类，而不是全部外抛。**

评审建议"Effect 只描述 CEP 计算结果，具体投递由 Runtime 决定"。这条方向正确，但不能一刀切：**注册/取消定时器是 CEP 语义的一部分，不是基础设施**。若把定时器也外抛，等于把"时间是内核的一部分"这个前提让给运行时，集群迁移时定时器语义会散落到两处。因此拆为：

- `InternalEffect`：定时器登记、内部状态派生、诊断 —— 由 `StateRuntime` 就地执行
- `OutputEffect`：匹配、超时、错误 —— 交给 `ResultSink`

**取舍三：跨分区关联不是内核能力，是路由能力。**

V1.2.1 用"双通道（DEVICE / CORRELATION）"在内核里解决跨设备关联。微内核化之后必须改：内核只认"一个事件属于一个分区"，**跨分区关联由输入侧的 `PartitionRouter` 或集群运行时的聚合层承担**。内核只负责在编译期拒绝"状态无法归属单一分区"的规则（见 8.5）。

---

# 二、总体架构

## 2.1 分层视图

```
┌─────────────────────────────────────────────────────────────┐
│  外部环境（用户自己的系统）                                    │
│  设备接入 / 消息队列 / 数据库 / 告警平台 / 运维平台             │
└───────────────┬─────────────────────────────┬───────────────┘
                │ 实现 SPI                     │ 实现 SPI
┌───────────────▼──────────────┐  ┌───────────▼───────────────┐
│  cep-adapters（可选）         │  │  cep-cluster（可选）        │
│  kafka / mqtt / redis /      │  │  coordinator / assignment /│
│  mysql / rocksdb / outbox    │  │  migration / fencing       │
└───────────────┬──────────────┘  └───────────┬───────────────┘
                │                             │
┌───────────────▼─────────────────────────────▼───────────────┐
│  cep-runtime（运行时基础设施）                                 │
│  worker / partition mailbox / scheduler / backpressure /      │
│  snapshot orchestration                                       │
└───────────────────────────┬─────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────┐
│  cep-core（纯 CEP 计算）                                      │
│  watermark → matcher → state machine → effects               │
└───────────────────────────┬─────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────┐
│  cep-api（模型 + SPI，无实现）                                 │
│  Event / CepRule / MatchResult / CepState / 全部扩展接口       │
└─────────────────────────────────────────────────────────────┘
```

**依赖只能向下**。`cep-core` 不知道 `cep-runtime` 存在，`cep-runtime` 不知道 `cep-adapters` 存在。

## 2.2 模块与依赖

```
cep-parent
├── cep-api            模型 + SPI 接口（无实现、无依赖）
├── cep-core           compiler / pattern / matcher / state / timer / watermark
├── cep-runtime        worker / partition / scheduler / backpressure / snapshot
├── cep-cluster        coordinator / assignment / migration / fencing
├── cep-adapters       按需子模块：kafka / mqtt / redis / mysql / rocksdb / outbox
└── cep-test           reference matcher / deterministic simulator / property tests
```

| 模块 | 允许依赖 | 禁止依赖 |
| --- | --- | --- |
| `cep-api` | 无（仅 JDK） | 任何东西 |
| `cep-core` | `cep-api` | `cep-runtime`、Spring、任何 IO、任何第三方存储客户端 |
| `cep-runtime` | `cep-api`、`cep-core` | `cep-cluster`、`cep-adapters`、Spring |
| `cep-cluster` | `cep-api`、`cep-runtime` | `cep-adapters` |
| `cep-adapters` | `cep-api`（+ 对应第三方客户端） | `cep-core` 内部实现（只能用 api） |
| `cep-test` | `cep-api`、`cep-core`、`cep-runtime` | `cep-cluster`（除非做集群测试） |

**与评审建议结构的差异（一处，需说明）**：评审把 `cep-spi` 单列。本文把它并入 `cep-api` 的两个包（`cep.api.model` / `cep.api.spi`）。理由：SPI 只有 10 个接口，单列会让每个适配器同时依赖两个 jar，且二者的版本必须严格同步——合并收益大于隔离收益。若将来 SPI 膨胀到需要独立版本线，再拆不迟。

## 2.3 三种部署形态，同一计算模型

```
Embedded（一个 JVM，一个分区，无 IO）
┌────────────────────────────┐
│ 你的应用进程                 │
│  └─ CepEngine（内存状态）    │
└────────────────────────────┘

Standalone（一个 JVM，N 个逻辑分区，可用快照）
┌────────────────────────────┐
│ cep-runtime                │
│  ├─ P0 ─┐                  │
│  ├─ P1 ─┼─ Worker 池       │
│  └─ P2 ─┘                  │
│  └─ Snapshot → StateStore  │
└────────────────────────────┘

Cluster（M 个 JVM，同一组逻辑分区）
┌──────────┐  ┌──────────┐  ┌──────────┐
│ Node A   │  │ Node B   │  │ Node C   │
│ P0,P1    │  │ P2,P3    │  │ P4,P5    │
└──────────┘  └──────────┘  └──────────┘
      └──────── Coordinator ────────┘
```

**三者共用同一个 `Matcher`、同一个 `CepState`、同一套迁移矩阵**。差异只在于：

| 维度 | Embedded | Standalone | Cluster |
| --- | --- | --- | --- |
| 分区数 | 1（或少量） | 可配（默认 64） | 同 Standalone，跨节点分配 |
| 状态位置 | 堆内 | 堆内 + 快照 | 堆内 + 快照 + 迁移 |
| 线程 | 调用方线程（无内部线程） | Worker 池 | Worker 池 × 节点 |
| 定时器驱动 | 调用方周期性 `tick()` | 内置 Scheduler | 各节点 Scheduler |
| 失败语义 | 状态随进程消失 | 从快照恢复 | 分区重新分配 + 恢复 |

这条原则的工程含义：**任何"只在集群模式下才成立"的语义都不允许进 `cep-core`**。如果某个设计需要集群才能正确，说明它不属于内核。

## 2.4 硬约束（ArchUnit 强制）

```java
// 依赖方向
noClasses().that().resideInAPackage("..core..")
    .should().dependOnClassesThat().resideInAnyPackage("..runtime..", "..cluster..", "..adapters..");

noClasses().that().resideInAPackage("..core..")
    .should().dependOnClassesThat().resideInAnyPackage("java.sql..", "java.net..", "redis..", "kafka..");

// 无静态状态
noClasses().that().resideInAnyPackage("..core..", "..runtime..")
    .should().haveStaticFieldsOfType(/* 可变容器 */);   // 禁止 static Map/List 缓存

// 无隐式时钟
noClasses().that().resideInAPackage("..core..")
    .should().callMethod(System.class, "currentTimeMillis")
    .orShould().callMethod(Instant.class, "now");

// 状态不可变
classes().that().implement(CepState.class).should().beRecords();
```

---

# 三、核心模块职责

## 3.1 cep-api

**职责**：定义所有人共同遵守的词汇与契约。只有 `record`、`interface`、枚举，**零逻辑**。

| 包 | 内容 |
| --- | --- |
| `cep.api.model` | `Event`、`CepRule`、`CompiledRule`、`MatchResult`、`CepError`、`CepState`、`InstanceState`、`TimerTask`、`PartitionKey` |
| `cep.api.spi` | `EventSource`、`ResultSink`、`StateStore`、`CheckpointStore`、`PartitionAssignor`、`ClusterCoordinator`、`Clock`、`MetricsSink`、`RuleRepository`、`DiagnosticsSink` |

**不该做**：任何算法、任何默认实现（默认实现放 `cep-core` 或 `cep-runtime` 的 `internal` 包）。

## 3.2 cep-core

内核五层，每层只依赖下一层：

```
┌──────────────────────────────────────────────┐
│ 5. Execution Facade  CepEngineImpl            │  组装五层，对外一个类
├──────────────────────────────────────────────┤
│ 4. State Runtime     state / timer / watermark│  迁移、定时器、水位
├──────────────────────────────────────────────┤
│ 3. Matcher           8 个 PatternMatcher      │  匹配算法
├──────────────────────────────────────────────┤
│ 2. Pattern Model     编译产物（不可变）         │  执行计划
├──────────────────────────────────────────────┤
│ 1. Event & Rule Model  事件视图、条件节点       │  最底层数据
└──────────────────────────────────────────────┘
```

| 层 | 职责 | 不该做 |
| --- | --- | --- |
| Event & Rule Model | 事件字段的类型化访问、条件表达式节点 | 不做 IO、不解析 JSON |
| Pattern Model | 由编译器产出的不可变执行计划 | 不含运行期可变状态 |
| Matcher | 纯函数：`(InstanceState, InstanceSignal) → Transition` | 不写日志、不碰存储、不加锁 |
| State Runtime | 执行 `InternalEffect`、维护水位、推进定时器 | 不决定何时 tick（由 runtime 调） |
| Execution Facade | 组装前面四层，暴露 `CepEngine` | 不包含业务逻辑 |

**`cep-core` 的反常识要求**：它必须能在**没有 `cep-runtime` 的情况下被单测驱动**——给定一串 `(state, signal)`，得到确定的 `Transition` 序列。做不到这一点，说明调度逻辑漏进内核了。

## 3.3 cep-runtime

**职责**：把 `cep-core` 变成能跑的东西。它拥有线程、队列、时钟循环与背压。

| 组件 | 职责 |
| --- | --- |
| `PartitionMailbox` | 每分区一个有界队列 |
| `WorkerPool` | N 个线程，通过 `scheduled` CAS 抢占分区执行权（V1.2.1 的 10.7.2 直接沿用） |
| `Scheduler` | 周期性 `tick(now)`：推进水位、扫描定时器、触发快照 |
| `Backpressure` | 队列水位 → 拒绝/阻塞/降级 |
| `SnapshotOrchestrator` | 调 `core.snapshot()`，交给 `CheckpointStore` |
| `EngineFacade` | `CepEngine` 的默认实现，串起 Source → Router → Mailbox → Worker → Sink |

**关键**：`cep-runtime` **默认不依赖任何外部系统**。开箱即用的默认装配是：内存状态 + 无快照 + 无持久化。这是 Embedded 模式，也是第一次跑通的目标。

## 3.4 cep-cluster

**职责**：把多个 `cep-runtime` 组织成一个逻辑引擎。**不重新实现任何匹配逻辑。**

| 组件 | 职责 |
| --- | --- |
| `CoordinatorAdapter` | 对接外部协调器（ZooKeeper/etcd/K8s Lease/自研），只做"成员与领导者" |
| `PartitionAssignor` | 逻辑分区 → 节点的分配算法（默认一致性哈希 + 最小迁移） |
| `OwnershipRegistry` | 分区所有权 + fencing token（epoch） |
| `Migrator` | 暂停 → 快照 → 交接 → 恢复 的协议驱动 |
| `InputPositionCoordinator` | 输入位置与状态快照的联合提交（8.4） |

**边界**：`cep-cluster` 可以依赖 `cep-runtime` 的 API，但**不能触碰 `cep-core` 的状态结构**——迁移只通过 `snapshot()/restore()` 这两个方法。

## 3.5 cep-adapters

**职责**：把外部世界翻译成 SPI。每个子模块可独立引入。

| 适配器 | 实现 | 说明 |
| --- | --- | --- |
| `cep-adapter-kafka` | `EventSource` | 消费 + offset 管理，位置随 `Event` 带给内核 |
| `cep-adapter-mqtt` | `EventSource` / `ResultSink` | 订阅与下发，QoS 语义映射到 5.5 |
| `cep-adapter-redis` | `StateStore` | 高速 KV 快照 |
| `cep-adapter-mysql` | `CheckpointStore` | 事务化快照 + 位置联合提交 |
| `cep-adapter-rocksdb` | `StateStore` | 本地大状态 |
| `cep-adapter-outbox` | 可靠输出 | 从 `ResultSink` 派生的可选模块（见 5.4） |

**约束**：适配器**不得**把"Cep 语义"带进内核。例如不要为了让 Redis 好存而要求状态是扁平 KV——`StateStore` 只接受 `byte[]`，序列化由内核负责。

## 3.6 cep-test

**职责**：正确性的唯一裁判。

| 组件 | 作用 |
| --- | --- |
| `ReferenceMatcher` | 朴素全量实现，不复用 `core` 任何代码，用于对拍 |
| `DeterministicSim` | 虚拟时钟 + 单线程调度 + 可控乱序，同一 seed 完全可重现 |
| `PropertyFuzzer` | 随机生成事件流（乱序/重复/空闲/崩溃），断言与 Reference 一致 |
| `SnapshotRoundTripTest` | `snapshot → restore → snapshot` 字节级一致 |

---

---

# 四、事件处理流程

## 4.1 端到端时序

```
        EventSource                CepEngine                cep-core              ResultSink
             │                        │                        │                      │
   ① poll() │──── Event ────────────►│                        │                      │
             │                        │ ② 校验 + 计算分区       │                      │
             │                        │ ③ 入分区 Mailbox        │                      │
             │◄─── 受理结果 ───────────│                        │                      │
             │                        │                        │                      │
             │        (Worker 抢占分区) │                        │                      │
             │                        │ ④ 取批 ───────────────►│                      │
             │                        │                        │ ⑤ fold(state,signal) │
             │                        │◄─── Transition ────────│                      │
             │                        │ ⑥ 应用 InternalEffect   │                      │
             │                        │ ⑦ OutputEffect ────────┼─────────────────────►│
             │                        │                        │                      │
             │        (Scheduler tick) │                        │                      │
             │                        │ ⑧ tick(now) ──────────►│                      │
             │                        │                        │ ⑨ 推进 PW/DW          │
             │                        │◄─── 到期定时器 ─────────┤                      │
             │                        │ ⑩ 转为 TimerFired 信号  │                      │
             │                        │    → 回到 ④ 的循环      │                      │
```

关键点：**⑩ 不是新的执行路径**。定时器到期被转换成 `TimerFired` 信号，走同一套 `process`，与事件到达完全同构。这是 V1.2.1 "定时器只唤醒、判定靠水位"的直接延续。

## 4.2 一次 `process` 的内部步骤

```java
Transition process(InstanceState state, InstanceSignal signal, RuntimeContext ctx) {
    // 1. 信号归一：取出本信号的时间戳（事件时间或定时器截止时间）
    // 2. 时间门禁：若 signalTime > ctx.decisionWatermark()，说明数据尚未"到齐"
    //    → 返回 DEFERRED（不改变状态，不产出效果），由调度层挂起
    // 3. 查迁移矩阵：(state.genericState(), signal.type()) → 目标状态
    //    → 非法迁移返回 REJECTED + 计数
    // 4. 交给对应 Matcher：patternState 演进（八类模式各自的算法）
    // 5. 产出 InternalEffect（定时器）与 OutputEffect（匹配/超时）
    // 6. 返回新的不可变 InstanceState + effects
}
```

三条不可违反的规则：

| # | 规则 | 违反后果 |
| --- | --- | --- |
| 1 | `process` 必须是纯函数：同样的 `(state, signal, ctx)` 必得同样的 `Transition` | 无法回放、无法对拍、无法快照恢复 |
| 2 | 禁止在 `process` 内读时钟。时间只从 `ctx` 取 | 确定性测试失效，回放结果不一致 |
| 3 | 时间门禁必须在匹配之前。`signalTime > DW` 时不得推进任何状态 | ABSENCE 提前误报（V1.2 踩过的坑） |

## 4.3 时间推进与 `tick` 契约

内核对时间只做三件事，全部由外部驱动：

```java
public interface CepEngine {

    /** 时间推进：由调用方（或内置 Scheduler）周期性调用 */
    TickResult tick(long nowEpochMillis);

    /** 事件进入 */
    boolean offer(Event event);

    void start();
    void stop(Duration drainTimeout);
}

public record TickResult(
    long decisionWatermark,      // 推进后的 DW
    long processingWatermark,    // 推进后的 PW
    int  timersFired,            // 本次触发的定时器数
    int  instancesExpired        // 本次过期的实例数
) {}
```

| 调用方 | `tick` 频率 | 说明 |
| --- | --- | --- |
| Embedded 模式 | 由业务线程顺带调用（每批事件后） | 无后台线程也能工作 |
| Standalone | `Scheduler` 每 100ms | 保证 `idleTimeout` 能推进水位 |
| Cluster | 各节点 `Scheduler` 每 100ms | 与所有权绑定，非所有者不 tick |

**`tick` 的语义边界**：

- `tick` 只推进时间、只判定"到期的定时器"，不读取外部数据。
- `tick` 可重入（同一毫秒调用两次是幂等的）。
- `tick(now)` 中 `now` 必须来自 `Clock`，便于测试注入。

## 4.4 背压与拒绝

`offer` 的返回值必须让调用方能够决策，不能只有 boolean：

```java
public enum OfferResult {
    ACCEPTED,       // 已入队
    THROTTLED,      // 队列接近上限，建议上游降速（仍已入队）
    REJECTED_FULL,  // 队列满，未入队，上游需重试
    REJECTED_LATE,  // 事件时间早于当前水位，按迟到策略丢弃
    REJECTED_GATE   // 引擎未运行或正在 drain
}
```

| 状态 | 语义 | 上游应做什么 |
| --- | --- | --- |
| `ACCEPTED` | 正常 | — |
| `THROTTLED` | 已收，但请降速 | 降低拉取速率；**不要重试**（会重复） |
| `REJECTED_FULL` | 未收 | 重试（有 Kafka 时不 commit offset；有 MQTT 时不 ack） |
| `REJECTED_LATE` | 已丢弃（按策略） | 不重试；计指标 |
| `REJECTED_GATE` | 未收，引擎不可用 | 重试或切换实例 |

**为什么不用 `boolean`**：`THROTTLED` 与 `ACCEPTED` 都返回 `true` 但语义不同；`REJECTED_LATE` 与 `REJECTED_FULL` 都返回 `false` 但上游动作完全相反。一个 boolean 会把"该重试"和"不该重试"混为一谈，是丢数据的常见源头。

全局预算仍是自顶向下分配（沿用 V1.2.1 的 10.2.1）：

```
globalQueueCapacity = 状态预算 / 平均事件字节
perPartitionCapacity = globalQueueCapacity / partitionCount × 0.6
```

但不给默认值——因为内核不知道部署规格。由 `CepEngineConfig` 显式传入，并校验"分区数 × 单分区容量 ≤ 全局容量"。

## 4.5 Embedded 模式的最小用例

```java
// 1. 装配（无 Spring、无外部依赖）
CepEngineConfig config = CepEngineConfig.builder()
        .partitions(1)
        .queueCapacityPerPartition(10_000)
        .allowedLateness(Duration.ofSeconds(5))
        .idleTimeout(Duration.ofSeconds(30))
        .build();

CepEngine engine = CepEngineFactory.inMemory(config)
        .sink(match -> log.info("matched: {}", match))
        .build();

engine.start();

// 2. 注册规则（编译失败抛 CompileException，带错误码）
engine.registerRule(CepRules.parse(jsonDsl));

// 3. 喂事件 + 推进时间
engine.offer(Event.of("dev-1", "telemetry", Map.of("temperature", 85)));
engine.tick(System.currentTimeMillis());

// 4. 退出
engine.stop(Duration.ofSeconds(5));
```

这段代码是 `cep-api` + `cep-core` + `cep-runtime` 三者的唯一验收标准：**如果它不能这样写，架构就没落地。**

---

# 五、输入 / 输出接口约定

## 5.1 输入：`EventSource`

支持拉与推两种形态，二者都只是"产事件"，不参与分区决策：

```java
public interface EventSource extends AutoCloseable {

    /** 拉模式：返回一批事件，空批表示暂无数据。实现方负责 offset/ack 语义 */
    default List<Event> poll(int maxBatch) { throw new UnsupportedOperationException("push-only"); }

    /** 推模式：源把事件推给内核（回调在源自己的线程） */
    default void subscribe(EventConsumer consumer) { throw new UnsupportedOperationException("pull-only"); }

    /** 关闭；是否提交 offset 由实现方与 5.5 的语义共同决定 */
    @Override void close();
}
```

**约定**：

1. `EventSource` **不提供 ack 回调**。ack 语义由适配器自己把握——它知道自己什么时候该 commit offset。内核只通过 `OfferResult` 表达"收没收下"。
2. `EventSource` 不保证顺序。**顺序由 `partitionKey` 决定**（5.3）。
3. 一个引擎可以挂多个 `EventSource`（多路输入），此时水位按"活跃源取 min"聚合（见 6.5）。

## 5.2 `Event` 模型

```java
public interface Event {
    String  eventId();            // 去重键，需在 partitionKey 范围内唯一
    String  eventType();          // 规则索引的一级维度
    String  partitionKey();       // 路由与顺序的唯一依据
    long    eventTime();          // 毫秒，设备事件时间（权威时间轴）
    default long ingestTime() { return 0L; }   // 可选：用于时钟偏移估计
    Map<String, Object> attributes();          // 业务属性（扁平或嵌套）
    default InputPosition position() { return null; }  // 可选：上游位置，可靠恢复时使用
}
```

设计约束：

| 约束 | 原因 |
| --- | --- |
| `eventId` 只在同一 `partitionKey` 内要求唯一，不要求全局 | 免去全局序列号依赖，内核不产生 ID |
| `eventTime` 是**唯一**业务时间轴 | `ingestTime` 只用于观测与时钟偏移，不参与判定 |
| `attributes` 只读 | 内核会缓存路径解析结果，可变集合会让缓存失效 |
| `position` 可为 null | Embedded 模式无上游位置概念；有值时才参与快照联合提交 |
| 不引入 `tenantId` / `deviceId` 等域概念 | 内核不认识业务，只认识 `partitionKey` 与 `eventType` |

**与 V1.2.1 的差别**：V1.2.1 的 `IotEvent` 硬编码了 `tenantId`/`productId`/`deviceId`/`properties`。微内核必须泛化——`tenantId` 对引擎来说只是一个可放进 `partitionKey` 的字符串，不该是字段。

## 5.3 分区键与路由

内核只保证一件事：

> **相同的 `partitionKey` 一定路由到同一个逻辑分区，且在该分区内严格按到达顺序串行处理。**

```java
public interface Partitioner {
    int partitionOf(String partitionKey, int partitionCount);
    default int partitionCount() { return -1; }
}
```

默认实现：`Math.floorMod(partitionKey.hashCode(), partitionCount)`，但**建议外部传入，便于与上游共谋分区**（例如让 Kafka 分区号与 CEP 分区号对齐，减少一次重排）。

### 5.3.1 跨分区规则的处理（这是微内核化的最大语义变化）

V1.2.1 用双通道在内核里解决"区域级关联"。微内核化之后：

| 情形 | 处理 |
| --- | --- |
| 规则的状态完全由单个 `partitionKey` 的事件决定 | 内核直接接受 |
| 规则需要多个 `partitionKey` 的事件（如"3 台不同设备 1 分钟内都故障"） | **内核在编译期拒绝**（`E_CROSS_PARTITION_RULE`），并提示改用路由层聚合 |
| 业务确实需要跨设备关联 | 由 `PartitionRouter`（外部）把相关设备的事件**路由到同一个关联分区**，用 `partitionKey = regionId` 投递副本；规则本身在一个分区内就能完成 |

**换言之：跨设备关联从"引擎内的双通道"变成了"引擎外的路由策略"。**

这是正确的分工：内核不该知道"设备"与"区域"的区别，那是业务拓扑。代价是需要外部组件做路由，收益是内核保持单一分区键语义、不需要双份状态、也不需要 `RouteCompletionBarrier`（那块逻辑随双通道一起移出内核）。

### 5.3.2 跨分区规则被拒绝后，业务如何落地

三条可行路径，按推荐度排序：

1. **路由层聚合**（推荐）：上游把同区域设备的事件以 `regionId` 为键再投一份副本给引擎，并在规则里声明 `partitionKey 来自 regionId`。引擎仍是单分区语义。
2. **结果后处理**：设备级规则各自触发，输出到外部聚合器做二次关联（牺牲实时性，简单可靠）。
3. **扩展 Matcher**（不推荐）：在 `cep-core` 之外实现自定义跨分区聚合器，通过 `cep-runtime` 的扩展点接入。这会破坏"分区内单写者"的前提，需自行承担一致性。

## 5.4 输出：`ResultSink`

```java
public interface ResultSink {
    void onMatch(MatchResult result);
    void onTimeout(TimeoutResult result);      // 缺失类规则（ABSENCE）
    void onError(CepError error);              // 诊断，不是业务失败
}
```

`MatchResult` 的最小形态：

```java
public record MatchResult(
    String     ruleId,
    int        ruleVersion,
    String     partitionKey,
    String     instanceId,     // 无实例的规则为 null
    long       occurrence,     // 该实例第 N 次匹配
    int        actionIndex,    // 多动作时的序号
    String     idempotencyKey, // 稳定幂等键，见 5.5
    Instant    matchedAt,      // 事件时间，不是处理时间
    Map<String, Object> bindings   // 匹配到的字段快照，供下游渲染
) {}
```

**约定**：

1. `onMatch` 在**分区线程内同步调用**。实现方必须快速返回；任何阻塞 IO 都应自行异步化。
2. `onMatch` 抛异常**不得影响分区继续处理**——内核会隔离并转 `onError`。
3. 内核不保证 `onMatch` 只调用一次（见 5.5），`idempotencyKey` 是下游去重的唯一依据。
4. `bindings` 只包含规则声明要用的字段，不是整条事件——避免把大对象穿过边界。

## 5.5 语义承诺（必须写进 README，不能只写在这里）

| 维度 | 承诺 | 不承诺 |
| --- | --- | --- |
| 顺序 | 同一 `partitionKey` 内按到达顺序串行；`eventTime` 顺序由水位与重排保证 | 跨分区有序 |
| 输入 | 进程存活期内，`ACCEPTED` 的事件一定会被处理 | 进程崩溃后的持久性（取决于适配器与快照） |
| 输入 | 重复事件按 `eventId` 去重（窗口受迟到策略约束） | 全局唯一去重（仅分区内唯一） |
| 输出 | 至少一次：每次匹配至少产生一次 `onMatch` | 恰好一次 |
| 输出 | `idempotencyKey` 在 `(ruleId, instanceId, occurrence, actionIndex)` 上稳定 | 下游自动去重 |
| 时间 | 迟到事件按策略处理，丢弃时通过 `CepError` 上报 | 无限期等待迟到事件 |
| 状态 | 快照可完整重建匹配状态 | 快照包含外部副作用 |

**为什么明确不承诺 exactly-once**：内核不持有时钟、不持有存储，无法对"已输出但未确认"做任何补偿。承认这一点，比在文档里写一个做不到的承诺更有价值。需要端到端幂等时，由适配器提供 outbox 与下游幂等键配合（5.6）。

## 5.6 可靠输出：为什么 Outbox 不在内核里

V1.2.1 的 Outbox 与 `CommitUnit` 同事务提交，是因为它假设了 MySQL 存在。微内核没有这个假设，因此：

```
内核 ──onMatch──► Sink ──► 你的 Outbox（可选模块）──► MQTT/HTTP
                     │
                     └─ 若你的存储支持事务，事务边界在这里，不在内核
```

`cep-adapter-outbox` 提供参考实现，但它**依赖你的存储**，所以是可选模块。内核只保证"给你稳定的 `idempotencyKey` 与至少一次投递"。

## 5.7 诊断通道

`CepError` 不是业务异常，而是**可观测性事件**。分类必须固定，否则运维无法聚合：

```java
public record CepError(
    Code   code,          // 枚举，固定集合
    String ruleId,
    int    ruleVersion,
    String partitionKey,
    String detail,
    long   at             // 事件时间或系统时间，视 code 而定
) {}
```

| Code | 含义 | 是否影响正确性 |
| --- | --- | --- |
| `LATE_EVENT_DROPPED` | 迟到事件被丢弃 | 是（可接受的损失） |
| `RULE_EVAL_ERROR` | 规则求值异常 | 是（该规则该事件跳过） |
| `ILLEGAL_TRANSITION` | 非法状态迁移 | 是（缺陷） |
| `WATERMARK_REGRESSION` | 水位回退 | 是（缺陷） |
| `BUFFER_OVERFLOW` | 重排缓冲溢出，PW 被强制推进 | 否（仅顺序让步） |
| `INSTANCE_LIMIT_EXCEEDED` | 活跃实例超限，拒绝新建 | 是 |
| `SNAPSHOT_FAILED` | 快照失败 | 否（影响恢复能力） |
| `CROSS_PARTITION_RULE_REJECTED` | 编译期拒绝跨分区规则 | —（编译期） |

`ILLEGAL_TRANSITION` 与 `WATERMARK_REGRESSION` 的期望值是 **0**，非 0 即缺陷，应直接进告警而不是计数观察。

---

---

# 六、规则与运行模型

## 6.1 规则模型三层

| 层 | 类型 | 谁产生 | 生命周期 | 可变性 |
| --- | --- | --- | --- | --- |
| 定义层 | `CepRule` | 用户（JSON DSL / 代码 API） | 持久化在外部，内核只读 | 不可变 |
| 编译层 | `CompiledRule` | `cep-core` 编译器 | 由 `RuleRepository` 加载后常驻 | 不可变，可共享 |
| 实例层 | `InstanceState` | Matcher 产出 | 运行期，随快照持久化 | 不可变，每次演进产生新对象 |

```java
public interface CepRule {
    String  ruleId();
    int     version();
    String  name();
    String  patternType();      // SIMPLE / COUNT / WINDOW / SEQUENCE / ABSENCE / DURATION
    String  source();           // 原始定义文本（JSON），内核不解释语义，只做透传与哈希
}

public record CompiledRule(
    String ruleId,
    int    version,
    String checksum,            // 定义内容的哈希，用于校验热更新一致性
    PatternPlan plan,           // 编译器产出的不可变执行计划
    CostEstimate cost,          // 静态成本估算，见 6.2
    Set<String> eventTypes      // 索引维度，空集表示通配
) {}
```

**为什么 `CepRule.source()` 是字符串而不是 AST**：DSL 格式属于上层选择。内核提供一个 `RuleParser` 扩展点，默认实现解析 JSON；换 YAML、Protobuf 或代码式 API 都不影响内核。

## 6.2 模式与 Matcher

第一版支持五类（评审给出的范围），其余按同一接口后补：

| 模式 | 语义 | Matcher | 状态规模 | V0.1 是否实现 |
| --- | --- | --- | --- | --- |
| `SIMPLE` | 单事件条件，命中即输出 | `SimpleMatcher`（无状态） | 0 | ✅ |
| `COUNT` | 窗口内满足条件的事件数达阈值 | `WindowMatcher`（COUNT 是 TUMBLING 的特例） | 每 group 一个窗口 | ✅ |
| `WINDOW` | 时间窗口聚合 + having | `WindowMatcher` | 每 group 一个桶数组 | ✅ |
| `SEQUENCE` | 有序多步匹配 | `SequenceMatcher` | 每实例 step + 已匹配事件 | ✅ |
| `ABSENCE` | 起始事件后一定时间内无目标事件 | `AbsenceMatcher` | 每实例 deadline | ✅ |
| `DURATION` | 条件持续成立达时长 | `DurationMatcher` | 每实例 since | 后续 |
| `CORRELATION` | 多实体槽位绑定 | `CorrelationMatcher` | 每实例槽位表 | 后续（见 5.3.1 的边界） |
| `COMPOSITE` | 组合条件 | `SimpleMatcher` 的语法糖 | 0 | ✅（与 SIMPLE 同实现） |

**统一接口**：

```java
public interface PatternMatcher {
    /** 纯函数：不读时钟、不写状态、不产生副作用对象以外的任何东西 */
    Transition process(InstanceState state, InstanceSignal signal, RuntimeContext ctx);

    /** 窗口/水位驱动的判定，与事件驱动走同一条路径 */
    default Transition onWatermark(InstanceState state, long newWatermark, RuntimeContext ctx) {
        return Transition.noop();
    }
}
```

**成本估算**（编译期产出，运行期据此拒绝）：

```java
public record CostEstimate(
    int    stateBytesPerInstance,   // 单实例堆占用估算
    long   maxInstances,            // 由规则配置或全局上限
    int    cpuMicrosP99,            // 单事件处理耗时估算
    double windowBuckets            // 窗口桶数，非窗口模式为 0
) {}
```

编译期拒绝条件：`stateBytesPerInstance × maxInstances > 预算` 或 `cpuMicrosP99 > 单事件预算` 或 `windowBuckets > 1024`。**这是唯一能在发布阶段挡住"一条规则拖垮整个分区"的手段。**

## 6.3 Fold + Effects（保留，但重新定义 Effect 边界）

```java
/**
 * 内核唯一输出。newState 必须是与入参不同的新对象（或同一个表示无变更）。
 */
public record Transition(
    InstanceState     newState,
    List<InternalEffect> internal,
    List<OutputEffect>   output,
    String            reason          // explain 用，不影响执行
) {}

public sealed interface InternalEffect permits ScheduleTimer, CancelTimer, DropInstance {}
public record ScheduleTimer(String instanceId, TimerTask task)    implements InternalEffect {}
public record CancelTimer(String instanceId, String timerId)      implements InternalEffect {}
public record DropInstance(String instanceId, DropReason reason)  implements InternalEffect {}

public sealed interface OutputEffect permits EmitMatch, EmitTimeout {}
public record EmitMatch(MatchResult result)      implements OutputEffect {}
public record EmitTimeout(TimeoutResult result)  implements OutputEffect {}
```

| 类别 | 谁执行 | 为什么不外抛 |
| --- | --- | --- |
| `InternalEffect` | `StateRuntime` 就地执行 | 定时器是时间语义的一部分；外抛会让"时间"散落到运行时，快照迁移时无法一起走 |
| `OutputEffect` | `Runtime` → `ResultSink` | 输出必然涉及外部世界，内核不该知道怎么投递 |

**SIMPLE 的 Effect 形状**：无实例、无定时器，只产出 `EmitMatch`。不需要为它编造 `instanceId`（V1.2 踩过的坑）。

## 6.4 状态模型与单写者

```java
public interface CepState {
    int formatVersion();     // 快照格式版本，用于迁移兼容
}

/** 单个分区在某一时刻的完整状态。不可变。 */
public record PartitionState(
    int  formatVersion,                                 // 快照格式版本，见 CepState
    int  partitionId,
    long stateVersion,                                  // 单调递增，每次变更 +1
    long decisionWatermark,                             // DW（6.5）
    long processingWatermark,                           // PW
    Map<String, InstanceState> instances,               // instanceId → 状态
    Map<String, WindowState>   windows,                 // windowId → 桶
    List<TimerTask>            pendingTimers,
    Map<String, Long>          dedupSeen,               // eventId → eventTime，容量受限
    String                     ruleSnapshotId            // 该状态绑定的规则快照
) implements CepState {}
```

**这是内核最核心的数据结构**，三条规则：

| 规则 | 说明 |
| --- | --- |
| 不可变 | 每次变更产出新 `PartitionState`；`Map` 用持久化数据结构或写时复制，避免全量拷贝 |
| 单写者 | 只有所属分区的执行线程能替换 `PartitionState` 引用；其它线程只能投消息 |
| 可序列化 | `snapshot()` 输出 `PartitionState` 的字节流；`restore(bytes)` 还原。**不含任何外部引用** |

**为 10 万级实例做的取舍**：不要求"每次变更都复制整个 Map"。实现上用 `PersistentHashMap` 或"分段 COW"（按 `instanceId` 前缀分段，只复制被改动的段）。这条要在实现阶段验证 —— 如果全量拷贝，10 万实例下每次事件 10 万次 `put` 是不可接受的。

## 6.5 时间语义：PW / DW（继承 V1.2.1，收敛进内核）

```java
// 推进逻辑（每分区独立，由 tick 或事件到达触发）
DW = max(DW, maxEventTimeSeen - allowedLateness);
if (now - lastArrival > idleTimeout) {
    DW = max(DW, idleAnchor(now));       // 用时钟偏移换算，不用裸墙钟
}
PW = max(PW, DW);                        // 缓冲满时 PW 可被强制推进，DW 不可
```

| 水位 | 可强制 | 用途 |
| --- | --- | --- |
| `DW`（Decision） | 否 | 到期判定、窗口关闭、ABSENCE |
| `PW`（Processing） | 是（仅缓冲满） | 重排缓冲释放 |

三条不可违反：

1. `PW >= DW` 恒成立。
2. `DW` 只能由 `maxEventTimeSeen - allowedLateness` 与 `idleAnchor` 推进。**没有第三个来源。**
3. 业务判定只读 `DW`；用 `PW` 判定的代码路径直接打回。

**单源与多源**：一个分区可能挂多个 `EventSource`（多路输入）。此时 `maxEventTimeSeen` 按源分别维护，分区水位取"活跃源的最小值"，空闲源被排除在聚合之外。单源分区（Embedded 常态）退化为单值。

## 6.6 规则版本与热更新

```
发布 v2
  → 编译 v2（失败则拒绝，旧版本不动）
  → 原子替换注册表快照引用
  → 新事件走 v2；v1 的在途实例继续绑 v1 直到终态
  → v1 活跃实例数归零后，按保留策略回收编译产物
```

| 规则 | 说明 |
| --- | --- |
| 不阻塞 | 编译在控制面完成，事件处理线程不参与 |
| 不中断 | 老实例用老版本跑完，语义不会中途改变 |
| 可回滚 | 注册表保留历史快照，回滚只是换引用 |
| 可校验 | `checksum` 比对，不一致拒绝加载（防止存储被篡改或损坏） |
| 落地 | 编译产物的持久化由 `RuleRepository` 负责，内核只接受 `CompiledRule` |

**不兼容变更**（pattern 类型变了、状态结构变了）：不得热更新。必须显式迁移，或在旧实例全部终态后发布。内核在编译期比对 `patternType` 与 `formatVersion`，不一致时拒绝热更新并要求显式处置。

## 6.7 `RuleRepository`（可选 SPI）

```java
public interface RuleRepository {
    List<CepRule> loadAll();
    default void onRuleChanged(Runnable listener) {}   // 支持推送；不支持则由 Runtime 轮询
}
```

内核**不假设规则来自数据库**。默认实现从 classpath 或内存加载；MySQL/配置中心/Nacos 由适配器提供。

---

# 七、单机部署方式

## 7.1 Embedded 模式（第一目标）

**特征**：无内部线程、无后台任务、无外部依赖、状态在堆里。

```java
CepEngine engine = CepEngineFactory.inMemory()
        .config(CepEngineConfig.minimal())     // 1 分区，内存状态，无快照
        .rules(RuleRepository.ofClasspath("rules/"))
        .sink(mySink)
        .build();
```

| 项 | 行为 |
| --- | --- |
| 线程 | 无。`offer` 与 `tick` 在调用方线程执行 |
| 背压 | 队列满直接返回 `REJECTED_FULL` |
| 定时器 | 需要调用方周期性 `tick`；`offer` 内部也会顺带 tick（可关） |
| 失败 | 进程退出即丢状态，这是设计选择，不是缺陷 |
| 适用 | 边缘网关、单元测试、规则原型验证、单机小规模 |

**验收标准**：`cep-core` + `cep-runtime` 两个 jar，无任何第三方依赖，能跑通 4.5 的用例。

## 7.2 Standalone 模式

**特征**：有 Worker 池、有 Scheduler、可选快照。

```java
CepEngine engine = CepEngineFactory.standalone()
        .config(CepEngineConfig.builder()
                .partitions(64)
                .workers(8)
                .queueCapacityPerPartition(2_000)
                .build())
        .stateStore(new RocksDbStateStore(path))       // 可选，不给则纯内存
        .checkpointStore(new FileCheckpointStore(dir))  // 可选
        .snapshotInterval(Duration.ofSeconds(10))
        .sink(mySink)
        .build();
```

| 项 | 行为 |
| --- | --- |
| 线程 | `workers` 个（默认 `2 × CPU`），共享 Ready Queue，`scheduled` CAS 抢占分区 |
| 背压 | 分区队列水位 → `THROTTLED` / `REJECTED_FULL` |
| 定时器 | 内置 `Scheduler` 每 100ms `tick` |
| 恢复 | 启动时从 `CheckpointStore` 读最新快照 → `restore()` → 开放 `offer` |
| 适用 | 单机中等规模（单机万级 TPS） |

**启动顺序（不可调换）**：

```
加载规则 → 编译 → 恢复快照（若有）→ 重建水位与定时器 → 启动 Scheduler → 启动 Worker → 开放 offer
```

任何一步失败都必须**拒绝启动**，不允许"降级启动"——那会让状态在不完整的前提下开始接受事件，比不启动更危险。

## 7.3 容量与线程

| 参数 | 建议默认 | 说明 |
| --- | --- | --- |
| 逻辑分区数 | 64（Embedded 为 1） | **架构常量**，运行期不可改（改了要全量迁移） |
| Worker 线程数 | `min(2 × CPU, 分区数)` | 与分区数解耦 |
| 单分区队列 | 全局预算 ÷ 分区数 × 0.6 | 由配置显式给出，内核不猜 |
| 单批处理量 | 64 | 降低调度开销 |
| `allowedLateness` | 由调用方给 | 内核不设默认值（不同业务差一个数量级） |
| `idleTimeout` | 30s | 影响 ABSENCE 的触发时机 |
| 快照间隔 | 10s（Standalone） | 决定 RPO，但 RPO 的最终语义由适配器定义 |

**内存预算公式**（供配置校验，不作为默认值）：

```
heap ≈ instances × stateBytesPerInstance + Σ(windowBuckets × 32B)
     + queues × avgEventBytes + ruleSnapshotBytes
```

配置加载时校验：`预算 > 堆 × 60%` → 启动失败并给出需要下调的项。**内核不做动态内存管理，只做启动期校验。**

## 7.4 与 Spring 的关系

**不依赖**。`cep-core` / `cep-runtime` 不引入任何 Spring 注解或类。

需要 Spring 的用户自行写 10 行 `@Configuration`。如果确实要提供便利，单独出 `cep-spring-boot-starter`（可选模块，不进主依赖链）。

理由：嵌入式库的第一原则是"不给宿主引入传递依赖"。V1.0 的 11 个模块里 `starter` 与 `server` 曾是正式模块，微内核化后必须降级为可选。

---

# 八、集群扩展方式

## 8.1 逻辑分区与物理节点彻底分离

```
逻辑分区（架构常量，与节点数无关）
  P0  P1  P2  P3  P4  P5  P6  P7

节点（可增减）
  Node A: P0 P1 P2
  Node B: P3 P4 P5
  Node C: P6 P7
```

**分区数是引擎的属性，不是部署的属性。** 扩容时增加节点、减少每节点承载的分区数，**不改分区数**——改分区数意味着 `partitionKey → partition` 的映射全变，所有状态都要重算归属。

| 事件 | 影响 |
| --- | --- |
| 加节点 | 部分分区迁移到新节点；未迁移分区的状态不动 |
| 减节点 | 其分区先迁移出去，再退出 |
| 改分区数 | **不支持在线进行**。等价于新建引擎 + 全量重放 |

## 8.2 所有权与 fencing

所有权必须有**单调递增的 epoch**，否则"旧主未死、新主已起"会双写同一份状态：

```java
public interface OwnershipRegistry {
    /** 尝试接管分区，返回本次的 fencing token（epoch）；失败返回 empty */
    Optional<Long> acquire(int partitionId, String nodeId, Duration lease);

    Optional<Long> currentOwner(int partitionId);

    void release(int partitionId, String nodeId, long epoch);
}
```

**每一次状态写入、每一次快照提交、每一次输出，都必须带 epoch**：

- `CheckpointStore.save(partitionId, epoch, bytes)`：epoch 过旧则拒绝（旧主被 fencing）。
- `ResultSink` 的 `MatchResult` 携带 epoch，便于下游识别重复来源。

这条是集群可靠性的核心。**没有 fencing 的集群协调必然产生双主**，而双主直接破坏"分区内单写者"这一前提。

## 8.3 迁移协议

```
① Pause      旧主停止 offer（新事件返 REJECTED_GATE），drain 在途
② Snapshot   core.snapshot() → bytes（含 PartitionState + 规则快照 ID + epoch）
③ Handoff    bytes + 输入位置 写入 CheckpointStore（携带 epoch）
④ Acquire    新主 acquire(partition)，得到更大 epoch
⑤ Restore    新主 core.restore(bytes)，校验 formatVersion 与 ruleSnapshotId
⑥ Resume     新主开放 offer，旧主释放分区并拒绝任何后续写入
```

每一步的失败处理：

| 失败点 | 处理 |
| --- | --- |
| ① 后崩溃 | 分区无主；协调器重新分配，新主从上一快照恢复，重放输入 |
| ② 失败 | 迁移中止，旧主继续服务（快照失败不影响运行） |
| ③ 失败 | 同上；epoch 不变 |
| ④ 成功但 ⑤ 失败 | 新主**主动放弃**并释放，协调器重新分配；不得带着不完整状态服务 |
| ⑥ 部分完成 | 新主已服务、旧主未释放 → 由 epoch fencing 保证旧主写入被拒 |

**迁移期间不允许 `tick` 之外的任何状态变更**，否则快照与在途信号会产生不确定的组合。

## 8.4 输入位置与状态快照必须联合迁移（最易漏的一条）

> **状态快照可以迁移，不代表事件输入位置也自动迁移。**

```
Node A 处理到 offset 1000，快照里记录 committedPositions=[...980~1000]
       ↓ 迁移
Node B 恢复状态（含 980~1000 的处理结果）
       ↓ 但 Kafka 消费组把 offset 重置到 900
       ↓ 900~1000 被重新投递
       ↓ 状态已被这 1000 条事件推进过 → 重复推进
```

**结论**：输入位置与状态快照必须在**同一个原子单元**里迁移。V1.2.1 的 `CommitUnit` 正是这个思路，微内核化后它不该消失，而应下沉为 `CheckpointStore` 的契约：

```java
public interface CheckpointStore {
    /** 原子写入：状态字节 + 输入位置 + epoch + 规则快照 ID */
    void save(Checkpoint checkpoint);

    Optional<Checkpoint> loadLatest(int partitionId, String ruleSnapshotId);

    void delete(int partitionId);
}

public record Checkpoint(
    int    partitionId,
    long   epoch,
    long   formatVersion,
    String ruleSnapshotId,
    byte[] state,
    Map<String, Long> committedPositions,   // sourceId → offset，可为空（Embedded 不用）
    Instant createdAt
) {}
```

**语义由内核定义（`Checkpoint` 的结构），存储由适配器实现**。这条线划在 `cep-api`，而不是 `cep-core`——内核负责"快照里有什么"，不负责"快照写去哪"。

`cep-cluster` 的 `InputPositionCoordinator`负责把各分区上报的 `committedPositions` 聚合成"可提交的连续前缀"，再 commit offset。这正是 V1.2.1 的路由完成屏障，**但范围缩小**：不再需要处理双通道，因为双通道已移出内核（5.3.1）。

## 8.5 跨分区规则在集群下的落地

| 需求 | 方案 | 代价 |
| --- | --- | --- |
| 区域级关联（多设备） | `PartitionRouter` 以 `regionId` 为键投递副本到关联分区 | 一份副本，主通道不受影响 |
| 全局计数（全租户） | 路由到一个"全局分区"（`partitionKey = tenantId` 固定值） | 该分区成为热点，需要限流 |
| 跨租户统计 | **不做**，属于分析系统职责 | — |

`cep-cluster` 提供 `AggregationRouter` 作为参考实现，但它属于运行时，不属于内核。

## 8.6 V0.1 的集群边界

**做**：

- `PartitionAssignor` 接口 + 一致性哈希默认实现
- `OwnershipRegistry` 接口 + 基于外部协调器的单实现
- 迁移协议的状态机（可单机双线程模拟测试）
- `Checkpoint` 结构与联合提交流程

**不做**：

- 分布式成员发现（交给外部协调器，不自研 gossip）
- 状态复制（不做多副本；靠快照 + 重放，而非同步复制）
- 跨节点事务
- 自动扩缩容策略（只提供 API，不提供决策）

**验收方式**：单进程内起 3 个 `cep-cluster` 实例（各自独立 `CepEngine`），跑迁移与故障注入。**不要在 V0.1 就上真实多机**——先用确定性模拟把协议跑对。

---

---

# 九、扩展点

所有的"外部世界"入口都收敛为下面 10 个接口。**内核不认识任何第三方库**，只认识这张表。

| # | SPI | 作用 | 默认实现 | 何时需要实现 | V0.1 |
| --- | --- | --- | --- | --- | --- |
| 1 | `EventSource` | 产事件 | `CollectionEventSource`（测试用） | 接真实数据源 | ✅ 接口 |
| 2 | `ResultSink` | 收匹配结果 | `LoggingSink` | 接告警/指令系统 | ✅ |
| 3 | `StateStore` | 存快照字节 | `NoopStateStore` / `RocksDbStateStore` | 需要恢复 | ✅ Noop |
| 4 | `CheckpointStore` | 原子存"状态+位置+epoch" | `FileCheckpointStore` | 集群 / 恢复 | ✅ 接口 |
| 5 | `RuleRepository` | 提供规则定义 | `ClasspathRuleRepository` | 规则在 DB/配置中心 | ✅ |
| 6 | `Partitioner` | `partitionKey → 分区号` | `HashPartitioner` | 与上游分区共谋 | ✅ |
| 7 | `PartitionAssignor` | 分区 → 节点 | `HashAssignor` | 集群 | 接口 |
| 8 | `ClusterCoordinator` | 成员/领导者/租约 | 无（必须外部提供） | 集群 | 接口 |
| 9 | `Clock` | 时间源 | `SystemClock` | 测试/回放 | ✅ |
| 10 | `MetricsSink` | 指标出口 | `NoopMetrics` | 监控 | ✅ |

补充说明：

| 接口 | 设计要点 |
| --- | --- |
| `StateStore` | 纯 KV（`byte[]`），**不理解语义**。语义在 `Checkpoint` 结构里，不在存储里 |
| `CheckpointStore` | 必须支持"原子写三件套"，否则 8.4 的重复推进无法避免 |
| `Partitioner` | 抽出来是为了允许"上游分区号 = 下游分区号"，省掉一次重排 |
| `Clock` | 内核所有时间取值唯一入口；ArchUnit 禁止直接调 `System.currentTimeMillis` |
| `MetricsSink` | 只接受预定义的指标名，不允许动态标签（防止基数爆炸） |

**反模式（明确不允许的扩展方式）**：

| 反模式 | 为什么不行 |
| --- | --- |
| 实现自定义 `PatternMatcher` 并注册进内核 | 绕过迁移矩阵与水位判定，破坏可快照性。若确有需要，应扩展 `PatternPlan` 而非 Matcher |
| 在 `ResultSink` 里同步调用数据库 | 阻塞分区线程，直接拖垮吞吐 |
| 在 `EventSource` 里做分区路由 | 路由必须在内核统一做，否则同一 `partitionKey` 可能落到两个分区 |
| 直接序列化 `InstanceState` 存外部 | 绕过 `formatVersion` 与 `snapshot()`，升级即不兼容 |

---

# 十、非目标

明确不做的，比明确要做的更能定义产品。

| # | 非目标 | 原因 | 若需要，谁来做 |
| --- | --- | --- | --- |
| N1 | 不内置任何数据库/缓存/消息中间件 | 违背"零依赖"的第一原则 | 适配器 |
| N2 | 不提供 HTTP/REST 服务 | 内核是库，不是服务 | 宿主应用 |
| N3 | 不做规则可视化编辑、审批流、多租户管理 | 属于平台层 | 外部平台 |
| N4 | 不做告警生命周期（确认/恢复/关闭/排班） | 属于告警系统 | 下游 |
| N5 | 不做设备影子、物模型管理 | 属于设备管理 | 外部系统 |
| N6 | 不承诺端到端 exactly-once | 内核无存储无时钟，无法补偿 | 适配器 + 下游幂等 |
| N7 | 不做跨节点状态复制（同步多副本） | 复杂度远超收益 | 快照 + 重放 |
| N8 | 不做自动扩缩容决策 | 依赖上层调度器 | K8s / 自研 |
| N9 | 不做 SQL/Streaming SQL 前端 | 与 DSL 语义模型冲突 | 后续可选 |
| N10 | 不做规则间编排（规则链/工作流） | 与 CEP 语义冲突，两套并存难维护 | 外部编排器 |
| N11 | 不做历史数据批量分析 | 是 OLAP 职责 | 数仓 |
| N12 | 不绑定 Spring / Jakarta EE 生命周期 | 嵌入式库必须可被任意宿主托管 | 可选 starter |

**N6 与 N7 值得强调**：这两条是"看着能加、实际会毁掉内核简洁性"的典型。一旦内核开始管存储复制，它就不再是 CEP 引擎，而是一个半成品的分布式流处理系统——那正是本方案要避免的（也是当初拒绝 Flink 的原因）。

---

# 十一、演进路线

每个里程碑都有**可验收的产物**，不按时间排，按依赖排。

## M0：内核正确性（最优先，其它都等它）

| 交付 | 验收 |
| --- | --- |
| `cep-api` 模型与 SPI | 接口冻结，`ArchUnit` 通过 |
| `cep-core` 的 Model + Pattern + Matcher（SIMPLE / COUNT / WINDOW / SEQUENCE / ABSENCE） | 单测全部走 `(state, signal) → Transition`，无 mock |
| 时间语义（PW/DW、乱序、迟到、空闲推进） | `DeterministicSim` 覆盖 6 个场景（乱序/离线/回上线/时钟偏移/多源/恢复后首个事件） |
| 快照 `snapshot()/restore()` | `roundTrip` 字节一致；跨 `formatVersion` 行为明确 |
| `ReferenceMatcher` 对拍 | 10 万条随机流差异 = 0 |

**M0 的关键约束**：不写 `cep-runtime`。内核必须能在没有线程、没有队列的情况下被驱动。如果做不到，说明边界没划清。

## M1：单机运行时

| 交付 | 验收 |
| --- | --- |
| `WorkerPool` + `PartitionMailbox` + `scheduled` 抢占 | 单机 1 万 TPS 稳定；同分区无并发 |
| `Scheduler` + `tick` | 定时器精度 ±100ms；`idleTimeout` 能推进水位 |
| 背压（4 档 `OfferResult`） | 队列满时上游行为可预期 |
| Embedded / Standalone 两套装配 | 4.5 的用例可直接跑 |

## M2：恢复能力

| 交付 | 验收 |
| --- | --- |
| `Checkpoint` + `CheckpointStore` | 杀进程后恢复，状态与定时器一致（三方对账 = 0 差异） |
| 启动顺序强校验 | 快照损坏/版本不符 → 拒绝启动，不降级 |

## M3：集群接口 + 迁移

| 交付 | 验收 |
| --- | --- |
| `PartitionAssignor` / `OwnershipRegistry` / epoch fencing | 同进程 3 实例，迁移 100 次无重复状态推进 |
| 迁移协议状态机 | 6 个失败点逐个注入，均有确定行为 |
| `InputPositionCoordinator` | 位置与快照联合迁移，重放不重复推进 |

## M4：适配器

按需实现，不进主依赖。优先级：Kafka（输入）→ MQTT（输入/输出）→ RocksDB（状态）→ MySQL（检查点）。

## 版本节奏建议

| 版本 | 含里程碑 | 可对外承诺 |
| --- | --- | --- |
| `0.1` | M0 | "内核语义正确，可用于验证与原型" |
| `0.5` | M0 + M1 | "可嵌入生产（无持久化）" |
| `1.0` | + M2 | "可恢复的单机引擎" |
| `1.x` | + M3 | "可集群" |
| `2.x` | + M4 | "开箱可接主流生态" |

**不要在 0.x 承诺吞吐数字**。正确性没验证完就谈 TPS，只会逼出错误的优化。

---

# 十二、与 V1.2.1 的映射

## 12.1 哪些保留、哪些下沉

| V1.2.1 内容 | 本文处理 | 理由 |
| --- | --- | --- |
| Fold + Effects | **保留**（6.3），Effect 拆内外 | 最核心的抽象，且解决了 SIMPLE 无实例的问题 |
| 八类 CEP 模式 | **保留**（6.2），V0.1 实现五类 | 模式是内核职责 |
| 分区内单写者 | **保留**（6.4、8.3） | 正确性前提 |
| PW / DW 双水位 | **保留并收敛**（6.5），明确属于内核时间语义 | 上一轮最重要的修正 |
| 状态迁移矩阵 | **保留**，进 `cep-core` 的 `state` 包 | 防止实现发散 |
| `TriggerKey` 幂等键 | **保留**（5.4），改为 `idempotencyKey` 字段 | 与实例解耦 |
| Reference Matcher | **保留并升级**为一等模块（`cep-test`） | 正确性唯一判据 |
| `MySQL CommitUnit` | **下沉**为 `CheckpointStore` 适配器（8.4） | 结构留下，事务能力交出去 |
| `Redis 状态/定时器索引` | **移出**（`StateStore` 用 KV 表达） | 内核不假设 Redis |
| `WAL` | **移出**到 `cep-runtime` 可选模块 | 本地持久化是运行时选择 |
| `Outbox` | **移出**到 `cep-adapters-outbox`（5.6） | 依赖具体存储 |
| `RouteCompletionBarrier` / 双通道 | **移出**到 `cep-cluster`，范围缩小（5.3.1、8.4） | 双通道是业务拓扑，不是 CEP 语义 |
| `SourcePosition` | **改为可选** `Event.position()`（5.2） | Embedded 模式不需要 |
| 安全 / 审计 / 告警治理 / 数据生命周期 | **移出**到平台层 | 非内核职责 |
| 10 万 TPS 分级承诺 | **暂不继承** | 先验证正确性，再谈容量 |

## 12.2 V1.2.1 已经解决的问题，本文不能重犯

这一节是"负面清单"，来自前三轮评审的真实教训：

| 教训 | 在本文的防护 |
| --- | --- |
| 水位定义自相矛盾（`min(buffered) - lateness`） | 6.5 只允许两个推进来源，且 `signalTime > DW` 的时间门禁在匹配之前 |
| 接口三处并存（`TransitionResult` / `Transition` / `MatchResult`） | 3.2 规定内核只产出 `Transition`；`MatchResult` 是输出投影 |
| `Effect.instanceId` 对无实例规则无解 | 6.3 拆 `InternalEffect` / `OutputEffect`，SIMPLE 只产 `EmitMatch` |
| 把 COUNT/WINDOW 当无状态允许拆分 | 6.2 明确它们有聚合状态；分区拆分不属于内核能力（内核不改分区数） |
| `catch (Throwable)` 吞掉 OOM | 11 章之外单列：见附录 A 的错误处理约定 |
| 队列容量写死 10,000/分区 | 4.4 由配置显式给出，启动期校验总预算 |
| "对外动作不会重复下发"的过度承诺 | 5.5 明确"至少一次 + 稳定幂等键"，不承诺下游只执行一次 |

---

# 附录 A：最小 API（可编译）

```java
package cep.api;

public interface CepEngine extends AutoCloseable {
    void start();
    void stop(Duration drainTimeout);

    void registerRule(CepRule rule) throws CompileException;
    void unregisterRule(String ruleId);

    OfferResult offer(Event event);
    TickResult  tick(long nowEpochMillis);

    EngineStatus status();
    PartitionSnapshot snapshot(int partitionId);
    void restore(PartitionSnapshot snapshot) throws RestoreException;

    @Override void close();
}

public record EngineStatus(
    State state,              // NEW / STARTING / RUNNING / DEGRADING / FAILED / STOPPED
    int   partitions,
    long  instances,
    long  pendingTimers,
    long  decisionWatermark,
    Duration lastSnapshotAge
) {}

public enum State { NEW, STARTING, RUNNING, DEGRADING, FAILED, STOPPED }
```

```java
package cep.api.spi;

public interface CheckpointStore {
    void save(Checkpoint cp);
    Optional<Checkpoint> loadLatest(int partitionId, String ruleSnapshotId);
    void delete(int partitionId);
}

public interface StateStore {          // 备用：只存字节，不理解语义
    byte[] get(StateKey key);
    void put(StateKey key, byte[] value);
    void delete(StateKey key);
}

public interface Clock {
    long nowEpochMillis();
}
```

**错误处理约定（内核全局一致）**：

| 场景 | 行为 |
| --- | --- |
| 规则编译失败 | 抛 `CompileException`（含错误码），不改动现有注册表 |
| 快照/恢复失败 | 抛 `RestoreException`，引擎停留在 `FAILED`，**不降级启动** |
| 单规则求值异常 | 捕获 `Exception` 与 `StackOverflowError` → 隔离该规则 → `CepError(RULE_EVAL_ERROR)` |
| JVM 级错误（`OutOfMemoryError` 等） | 置 `FAILED`，停止 `offer`，**外抛**，不假装健康 |
| `Sink` 抛异常 | 捕获 → `CepError(SINK_ERROR)`，分区继续处理 |
| 非法状态迁移 | 返回 `REJECTED` + `CepError(ILLEGAL_TRANSITION)`，不静默忽略 |

---

# 附录 B：术语

| 术语 | 含义 |
| --- | --- |
| 逻辑分区 | 状态归属与串行单位，架构常量，与线程/节点解耦 |
| 单写者 | 同一分区在任一时刻只被一个执行者持有 |
| `DW` / `PW` | 判定水位（不可强制）/ 处理水位（可强制，仅释放缓冲） |
| `Transition` | 内核唯一输出：新状态 + 内部效果 + 输出效果 |
| `InternalEffect` | 内核内闭环的效果（定时器、实例回收） |
| `OutputEffect` | 交给 `ResultSink` 的效果（匹配、超时） |
| `InstanceSignal` | 进入状态机的信号（事件、定时器、窗口关闭、过期） |
| `Snapshot` | `PartitionState` 的标准字节表示，含 `formatVersion` |
| `Checkpoint` | 快照 + 输入位置 + epoch + 规则快照 ID 的原子单元 |
| epoch / fencing | 分区所有权的单调版本号，防止双主写入 |
| Embedded / Standalone / Cluster | 三种部署形态，共用同一计算模型 |
| Reference Matcher | 朴素参考实现，用于对拍，不复用内核代码 |

---

## 最后一句

这份设计的成败不在功能多少，而在一条判据：

> **`cep-core` 能否在不启动任何线程、不连接任何外部系统的情况下，被一段 20 行的测试代码完整驱动，并产出与 Reference Matcher 完全一致的结果。**

能做到，剩下的都是装配问题；做不到，说明"内核"这个词用错了。



