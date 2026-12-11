# 纯 Java CEP 微内核：实施设计 V0.1.3（P1 冻结版）

> **状态：P1 规格冻结。此版之后不再修订本文档，转入编码。**
>
> 本文件是 P1 的唯一实施依据；`cep-engine-design.md` 是长期架构蓝图，不作为编码依据。两者冲突时以本文件为准。
>
> V0.1.3 相对 V0.1.2 只做"实施契约收尾"（见 11.6）：COUNT 超限改为规则级拒绝、`ON_TRANSITION` 的精确定义、
> 三个 Evaluator 的类型安全返回、跨边界深不可变的逐项落实、6 处文档内部不一致。
> **没有新增章节，没有架构变更。**

## 文档定位

| 文档 | 角色 |
| --- | --- |
| `cep-engine-design.md` | 长期架构蓝图（集群、适配器、演进路线） |
| **本文件** | 唯一编码依据；阶段验收以此为准 |
| `plan-v1.2.1.md` | 上一代端到端系统设计，需求与踩坑来源 |

## P1 的一句话说清

> **一个没有乱序处理能力的、事件时间有序的、内存状态的 CEP 引擎。**

这不是缺陷，是主动收窄。P1 的核心约束只有一条，其它语义都从它推导：

> **同一分区内，`eventTime` 必须非递减。违反即拒绝。**

这条约束同时解决了三个问题：COUNT 的精确性、SEQUENCE 的顺序语义、以及"到达顺序 = 事件时间顺序"的一致性假设。P2 引入水位后才放开。

---

# 一、范围与验收

## 1.1 P1 的能力边界

| 能力 | P1 约束 | 不做 |
| --- | --- | --- |
| SIMPLE | 无状态，事件到达立即求值 | — |
| COUNT | 精确滑动窗口 `[t-size, t]`，`eventTime` 非递减 | TUMBLING、窗口关闭 |
| SEQUENCE | 按 `eventTime` 顺序推进（等价于到达顺序） | 乱序重排、`until`、`stepTimeout` |
| 去重 | 最近 N 个 `eventId` 的**有界**去重 | 永久去重 |
| 时间 | **不做 watermark、不做 idle、不做 timer** | 迟到处理（P2） |
| 状态 | 内部可变、分区单写者 | 外部存储、迁移 |
| 快照 | 安全点冻结、确定性序列化 | 自动落盘、增量快照 |
| 规则 | **结构化定义**（非 JSON 字符串），编译产物不可变；**运行期禁止替换同一 `ruleId` 的版本**；有活跃实例或 COUNT 状态时禁止注销 | 热更新、灰度、JSON 解析器 |
| 输出 | 同步调用一次 | 至少一次、重试 |

### 1.1.1 必须写进 README 的三条限制

P1 的三条取舍会被使用者误判，必须前置说明：

| 限制 | 含义 | 误解的后果 |
| --- | --- | --- |
| **非递减是引擎级、不是设备级** | Embedded 只有 1 个分区，所有 `partitionKey` 的事件共享同一条时间轴。A 设备 1000ms 后，B 设备上报 900ms 的事件会被拒绝 | 多设备接入时大量 `REJECTED_OUT_OF_ORDER`，误以为引擎有 bug |
| **有界去重，不是永久去重** | 超过 `dedupCapacity` 个不同 `eventId` 后，旧 ID 不再保证去重 | 以为重复一定被吃掉，实际上游仍需兜底 |
| **非线程安全，调用方负责串行化** | `offer`/`tick`/`registerRule`/`snapshot`/`restore` 不得并发调用；Sink 回调不得重入 Engine | 多设备接入线程并发调用，导致状态错乱且无锁保护 |

### 1.1.2 COUNT 超限事件不会被补算

COUNT 规则因 `maxWindowEventsPerGroup` / `maxCountGroupsPerRule` 返回 `WINDOW_OVERFLOW` 时：

- 事件本身**已被接受**（4.4.4.1），`dedup` 与 `lastAcceptedEventTime` 已推进；
- 该 COUNT 规则**跳过本次事件**，窗口不更新、不触发；
- **窗口容量恢复后不会自动补算**——同一 `eventId` 重投会命中去重，直接丢弃。

需要补算时，上游必须用**新的事件标识**并按明确的重放策略重发。这一点必须写进 README，否则会被当成"数据丢了但没报错"。

多设备时钟不一致的场景，P1 需要上游先做时间对齐（或等待 P3 的多分区）。

## 1.2 明确不做（一票否决项）

| 不做 | 理由 |
| --- | --- |
| 任何数据库 / Redis / Kafka / MQTT 客户端 | 零外部依赖 |
| Spring / Jakarta 注解 | 不污染宿主 |
| 后台线程（`Scheduler`） | P1 由调用方 `tick()` 驱动 |
| 集群、分区分配、epoch/fencing | P3 之后 |
| `StateStore` / `CheckpointStore` / `committedPositions` | 只留 `snapshot()` |
| 多源水位、per-source 空闲检测 | 接口无 `sourceId`，V0.1 单一时域 |
| WAL / Outbox / 可靠投递 | 见 6.3 |
| `allowedLateness` 等 P2 配置 | **P1 不暴露**，避免"配了不生效"（11.3） |
| 通配规则（`eventTypes` 为空） | 迫使每事件遍历全部规则 |
| 自定义 `PatternMatcher` 注册 | 绕过迁移矩阵与门禁 |

## 1.3 三条验收判据

**判据 1：内核可被无框架驱动**

```java
CoreConfig cfg = CoreConfig.builder()
        .partitionId(0)
        .dedupCapacity(10_000)
        .maxInstancesPerRule(1_000)
        .maxWindowEventsPerGroup(50_000)
        .maxCountGroupsPerRule(500)
        .build();

PartitionProcessor p = PartitionProcessors.create(rules, cfg);   // 工厂，不暴露实现类
ProcessResult r = p.process(new EventArrived(normalize(event)), 0L);
assertThat(p.snapshot().data()).isNotEmpty();
```
无线程、无 IO、无 `static` 状态、无 Spring。**注意参数是 `CoreConfig`（在 `cep-core`），不是 `CepEngineConfig`（在 `cep-runtime`）**——否则判据 1 本身就无法在只依赖 `core` 的模块里编译。

**判据 2：确定性可重现**

同一输入序列跑 100 次，`snapshot().data()` 字节完全一致。

**判据 3：与参考实现对拍一致**

`ReferenceMatcher` 独立实现（不复用 `cep-core` 任何代码），`ordered()` 随机流 10 万条，比较**输出序列 + 最终状态**，差异 0。

## 1.4 三个阶段

| 阶段 | 交付 | 退出条件 |
| --- | --- | --- |
| **P1** | SIMPLE / COUNT / SEQUENCE + 内存状态 + 快照 | 判据 1/2/3 全绿；无水位 |
| **P2** | DW 水位、迟到、闭区间边界、`ABSENCE`、虚拟时钟 | 时间边界用例 8 条全绿 |
| **P3** | 多分区、Worker、有界队列、背压 | 8 分区 1 万 TPS；同分区无并发 |

---

# 二、模块与包

## 2.1 四个模块

```
cep-parent
├── cep-api     模型 + 2 个接口（CepEngine / ResultSink）
├── cep-core    编译、模式、匹配、状态
├── cep-runtime 分区、Worker、tick 驱动、CepEngine 实现
└── cep-test    ReferenceMatcher、虚拟时钟、随机流
```

**`cep.api.exception` 是第三个包，且是必要的（Errata-4）**：`CepEngine` 的三个方法签名都声明了自定义异常。这些异常若放 `cep-core`，`cep-api` 就会反向依赖 core——`SnapshotCodec` 那类错误第五次出现。异常属于 API 契约的一部分，必须和接口同模块。

**Java 版本固定为 21**（`record`、`sealed`、模式匹配 `switch` 需要 17+；选 21 是为了 LTS 与后续虚拟线程）。`maven.compiler.release=21`。

| 模块 | 允许依赖 | 硬约束 |
| --- | --- | --- |
| `cep-api` | JDK only | `record` / `interface` / `enum`，外加：**包级工具类** `Immutables`、`EventFields`、`RuleCanonicalEncoder`；**公开工厂** `Rules`；**公开异常** `CompileException`、`RuleInUseException`、`SnapshotException`（异常必须继承 `Throwable`，不能用 record 替代） |
| `cep-core` | `cep-api` | 无线程、无 IO、不读时钟、无 `static` 可变状态 |
| `cep-runtime` | `cep-api`、`cep-core` | 线程与队列只在此层 |
| `cep-test` | 三者 | 不进生产依赖 |

`cep-cluster` / `cep-adapters` **现在不建**。等 P3 有代码再建模块。

## 2.2 包结构

```
cep-api/cep/api/
├── model/    Event, NormalizedEvent, CepRule, PatternDefinition, ConditionExpr（含全部子类型）,
│             FieldPath, Operator, LiteralValue, InstanceState, PartitionSnapshot,
│             ProcessResult, Effect, InstanceSignal, MatchResult, CepError, EngineStatus
│             Immutables, EventFields, RuleCanonicalEncoder（包级工具，JDK only）
├── spi/      CepEngine, ResultSink        // 只有两个，序列化在 core 内部（见 5.1）
└── exception/ CompileException, RuleInUseException, SnapshotException

cep-core/cep/core/              ← 公开类型与内部实现同一个包（Errata-5 E1）
├── PartitionProcessor.java    public interface
├── PartitionProcessors.java   public factory
├── CoreConfig.java            public config
├── PartitionStats.java        public counters（Errata-5 E3）
├── DefaultPartitionProcessor  package-private
├── MutablePartitionContext    package-private
├── DedupWindow, CountState    package-private
├── InstanceIndex, TransitionTable  package-private
├── SimpleEvaluator, CountEvaluator, SequenceEvaluator  package-private
└── PartitionCodec, Fingerprints  package-private

（不再有 cep.core.internal：Java 的子包不共享包级可见性，
 工厂放在 cep.core 就访问不到 cep.core.internal 里的实现类）

cep-runtime/cep/runtime/
├── engine/  CepEngineImpl（Embedded / Standalone）
└── config/  CepEngineConfig → 转换为 CoreConfig
```

**两处模块边界必须在第一个 PR 就写对（Errata-1 / Errata-2）**：

| 问题 | 错误做法 | 正确做法 |
| --- | --- | --- |
| `Immutables` 的位置 | 放 `cep-core`，则 `cep-api` 的 `NormalizedEvent`、`MatchResult` 要 use 它 → `api → core`，编译不过 | 放 `cep.api.model` 内，**包级可见、只依赖 JDK**。防御性复制是模型完整性要求，不是计算逻辑 |
| `DefaultPartitionProcessor` 的配置参数 | 直接收 `CepEngineConfig`（在 `cep-runtime`） → `core → runtime`，编译不过 | 在 `cep-core` 定义 `CoreConfig`；`CepEngineConfig` 在 runtime 侧转换。**Core 只知道分区号、上限、去重容量，不知道引擎怎么被配置** |

### 2.2.1 公开面只有四个类型（Errata-3 修正，Errata-5 补 `PartitionStats`）

Errata-2 把 `CoreConfig`、`DefaultPartitionProcessor` 也划进 `internal` 并标为 package-private，但 1.3 的验收代码（在 `cep-test`，另一个包）要 `new DefaultPartitionProcessor(rules, cfg)`——**编译不过**。

正确划分：

| 类型 | 可见性 | 理由 |
| --- | --- | --- |
| `cep.core.PartitionProcessor` | **public interface** | 判据 1 的唯一入口 |
| `cep.core.PartitionProcessors` | **public factory** | 暴露"怎么造"，不暴露"造出来是什么类" |
| `cep.core.CoreConfig` | **public record** | 调用方必须能构造它 |
| `cep.core.PartitionStats` | **public record** | `PartitionProcessor.stats()` 的返回类型，运行时用它拼 `EngineStatus` |
| 其余全部（含 `DefaultPartitionProcessor`、三个 Evaluator、`CountState`、`PartitionCodec`） | **package-private** | 内部实现，不进 API |

公开面由 `DependencyDirectionTest` 断言为恰好这四个，多一个就红。

**三个 Evaluator 一并转内部（P0-3）**：`CountEvaluator.evaluate(...)` 的参数是 `CountState`，而 `CountState` 必须是内部类型；1.2 又明确"禁止自定义 Matcher 注册"。既然外部既不该实现也不该调用它们，把它们标成 public 只会制造"公开接口引用不可访问类型"的编译错误。

**`@Nullable` 也不可用**（P0-3）：Java 21 不自带该注解，引入外部注解依赖违背"零依赖"。凡"可能没有"的返回一律用 `Optional`。

### 2.2.2 Java 子包不共享包级可见性（Errata-2 修正的结构性错误）

V0.1.3 把 `MutablePartitionContext` / `InstanceIndex` / `DedupWindow` / `PartitionCodec` / `DefaultPartitionProcessor` 分散在 `cep.core.state`、`cep.core.codec`、`cep.core.internal` 三个包里，同时要求它们是**包级可见**。

**这在 Java 里不成立**：`cep.core.state`、`cep.core.codec`、`cep.core.internal` 是三个独立的包，彼此之间没有包级访问权限。结果是：

- `DefaultPartitionProcessor` 访问不到 `MutablePartitionContext`；
- `PartitionCodec` 访问不到它要序列化的状态对象；
- 编译直接失败。

**两种修法，本规格选第一种**：

| 方案 | 做法 | 评价 |
| --- | --- | --- |
| **A. 合并到一个内部包**（采用） | 所有内部状态、索引、编解码器、处理器都放 `cep.core.internal`，保持 package-private | 保住封装，不需要任何访问修饰符妥协 |
| B. 全部改 public | 牺牲封装，内部实现全暴露成 API | 违背"内部状态不应被 API 暴露"，不可接受 |

原则写死：**不要为了让代码编译通过，把 `MutablePartitionContext` 变成公共 API。** 内部包可以大一点，接口边界不能退。

同时修正 5.1 的说法：`PartitionCodec` 位于 `cep.core.internal`（V0.1.3 在 2.2 写 `cep.core.codec`、在 5.1 写 `cep.core.state`，两处不一致）。

---

# 三、核心模型

## 3.1 `Event` 与输入规范化

```java
/** 调用方传入的原始事件（可以是任意实现） */
public interface Event {
    String eventId();
    String eventType();
    String partitionKey();
    long   eventTime();
    Map<String, Object> attributes();
}

/** 内核内部的不可变事件。offer() 时生成一次，之后只读 */
public record NormalizedEvent(
    String eventId,
    String eventType,
    String partitionKey,
    long   eventTime,
    Map<String, Object> attributes      // 构造时深拷贝（见 3.2）
) {}
```

**为什么必须在 `offer()` 时规范化**：`Event` 是接口，`attributes()` 返回的 `Map` 可能是调用方的可变集合。若内核保存了原始引用，事件被接受后再改外部 Map，求值与快照就会读到变化后的值——这是不确定性来源，且极难复现。

```java
// offer() 的第一步
NormalizedEvent normalize(Event e) {
    Map<String, Object> copy = deepImmutableCopy(e.attributes());   // 类型约束见 3.2
    return new NormalizedEvent(e.eventId(), e.eventType(),
                               e.partitionKey(), e.eventTime(), copy);
}
```

### 3.1.1 事件基础字段的校验（Errata-3 补齐）

V0.1.3 把大量约束放在 `attributes` 上，事件自身的字段却没有同级别的校验。

| 字段 | 约束 | 违反 |
| --- | --- | --- |
| `eventId` | 非 null、非空、≤ 128 UTF-8 字节 | `REJECTED_BAD_ATTRIBUTE` |
| `eventType` | 非 null、非空、≤ 64 字节、**大小写敏感、不允许 `*`** | `REJECTED_BAD_ATTRIBUTE` |
| `partitionKey` | 非 null、非空、≤ 128 字节 | `REJECTED_BAD_ATTRIBUTE` |
| `eventTime` | Unix epoch **毫秒**；允许 0 与负值（历史数据）。**不做 `t - size` 溢出校验**——`size` 是规则属性，同一条事件对不同规则结果不同，只能在规则级判定（见下） | — |
| `attributes` | `null` 视为**空 Map**（记一次 WARN），不是拒绝——JSON 无属性是常见情况 | — |
| `attributes` 的 key | 非 null `String`、≤ 64 字节、不允许空串 | `REJECTED_BAD_ATTRIBUTE` |

`SimpleDefinition` / `CountDefinition` 的 `eventType` 与 `StepDefinition` 同样适用上表（V0.1.3 只对 `StepDefinition` 写了限制，另两种漏了）。

`groupByField` 复用 `ConditionExpr` 的 `FieldPath`（3.4.1），**最大深度 3**，与条件路径一致——V0.1.3 只给了 `String groupByField`，没说它能不能写 `device.location.zone`。

**规范化是逐字段复制，不是整体引用。** 覆盖三层：`Map`、`List`、以及嵌套的 `Map`/`List`（P1 允许嵌套，深度 ≤ 3，超过直接拒绝）。

## 3.2 属性类型约束（P1 白名单）

属性来自 JSON，数字可能被解析成 `Integer` / `Long` / `Double` / `BigDecimal`。不统一类型，`ReferenceMatcher` 与生产 Matcher 必然在边界上给出不同结果。

| 允许类型 | 规范化动作 |
| --- | --- |
| `String` | 原样（长度 ≤ 4KB） |
| `Boolean` | 原样 |
| `Integer` / `Long` | 统一升为 `Long` |
| `Double` | `BigDecimal.valueOf(double)`（不用 `new BigDecimal(double)`，避免二进制展开的十进制尾巴） |
| `Float` | **先 `Float.toString(f)` 再 `new BigDecimal(str)`**。`BigDecimal.valueOf(f.doubleValue())` 会把 `0.1f` 变成 `0.100000001490116...` |
| `BigDecimal` | 原样（保留 scale） |
| `null` | **保留为 null**，比较语义见 3.3；但 **Map 的 key 不允许为 null** |
| `Map<String,Object>` / `List<Object>` | 递归复制，深度 ≤ 3 |
| `Double.NaN` / `±Infinity`、`Float.NaN` / `±Infinity` | **拒绝**（`REJECTED_BAD_ATTRIBUTE`）。它们无法转成合法 `BigDecimal`，且任何比较都返回 false，会让条件静默失效 |
| **其他任何类型** | **拒绝**（`REJECTED_BAD_ATTRIBUTE`），不做 `toString()` 兜底 |

**不能用 `Map.copyOf()` / `List.copyOf()` 做防御性复制**：它们对 `null` 值直接抛 NPE，而 3.3 允许属性值为 `null`。必须用**自写的不可变包装**（`Collections.unmodifiableMap(new LinkedHashMap<>(src))`，并保留 `null` 值），或在复制时显式跳过 null 键。

### 3.2.1 输入的结构与数值边界（防止"类型合规但体积爆炸"）

白名单只挡住了任意对象，挡不住"合法的巨大输入"。以下边界在 `normalize()` 内检查，超限即 `REJECTED_BAD_ATTRIBUTE`：

| 边界 | 上限 | 原因 |
| --- | --- | --- |
| 属性总数（含嵌套） | 200 | 避免超大对象 |
| 单 `List` 元素数 | 1 000 | — |
| 嵌套深度 | 3 | 与条件路径深度一致 |
| 单 `String` 长度 | 4 096 | — |
| `BigDecimal` precision | ≤ 18 | 超过后与 `long` 定点的兼容性无从保证 |
| `BigDecimal` 的 scale 绝对值 | ≤ 6 | 无边界的 scale 在 `toPlainString()` 时会展开成极长字符串（4.5.6 的 `groupKey` 构造会放大这个问题） |
| 序列化后总大小 | ≤ 32 KB | 与接入层限制一致 |

**循环引用检测用"递归路径集"，不是"全局访问集"（Errata-4）**：

```java
Map<String,Object> shared = new HashMap<>();  shared.put("v", 100);
Map<String,Object> attrs  = new HashMap<>();
attrs.put("a", shared);
attrs.put("b", shared);        // 合法：同一个对象被引用两次，不是环
```

用全局 `IdentityHashMap` 会在第二次遇到 `shared` 时误判为循环并拒绝。正确做法是**进入容器时压入路径、离开时弹出**，只有对象出现在**当前递归路径**上才判环。深度 ≤ 3 本身就限制了路径长度，实现上用一个 `ArrayDeque` 即可。

**32KB 的度量口径必须统一（Errata-4）**：`Immutables` 在 `cep-api`，不能调用 `cep-core` 的 `PartitionCodec`。因此定义一条独立的、API 层可算的规则——`attributes` 的规范化编码大小 = 递归累加：

```
每个 key:  u32le(utf8Len) + utf8 + 1 字节类型标签 + 值编码
值编码:    STRING → u32le(len)+utf8 ; BOOL → 1B ; NUM → u32le(scale) + varint(unscaled)
容器:      1 字节标签 + u32le(元素数) + 逐元素
```

这条公式只用于**限流校验**，不要求与快照格式一致；但必须是确定性的，否则同一输入在不同实现下"超不超 32KB"结论不同。

**禁止把业务对象放进 attributes。** 允许任意对象等于放弃"输入之后计算可重现"。

## 3.3 条件表达式语义表（P1 冻结）

这张表是 `ReferenceMatcher` 与生产实现必须逐条一致的部分。任何一条含糊，都会在边界上产生差异。

| 情形 | P1 语义 |
| --- | --- |
| 属性不存在 | 条件求值为 `false`，计 `missingField`，不抛异常 |
| 属性为 `null` | 条件求值为 `false`（与"不存在"等价；P1 不提供 `IS_NULL`） |
| 数值比较 | 两侧统一转 `BigDecimal` 后比较。**P1 优先正确性，不做定点优化**（P2 再换 `long` + scale） |
| 整数与浮点混比 | 走同一 `BigDecimal` 路径，`80` 与 `80.0` 视为相等 |
| 数值与字符串比较 | **不允许隐式转换**，编译期拒绝（`E_TYPE_MISMATCH`） |
| 字符串比较 | `EQ`/`NE` 区分大小写；`GT`/`LT` 使用 **`String.compareTo()` 语义（UTF-16 code unit 顺序）**，不是 Unicode 码点顺序。V0.1.1 写"逐码点"是错的：含代理对（emoji、部分 CJK 扩展）时两者结果不同。**固定用 `String.compareTo` 并在文档写明**，保证与 Reference 一致 |
| 布尔比较 | 只允许 `EQ`/`NE` |
| `AND` / `OR` | 短路求值，从左到右 |
| `IN` | 逐元素 `EQ`，列表长度 ≤ 1000；**只有 `InExpr` 一条求值路径**，`Operator` 里没有 `IN` |
| `IN` 候选类型 | **必须全部同一字面量类型**，混合类型在构造时即拒绝（`E_IN_MIXED_TYPES`）。否则"事件是数值、候选含字符串"时，结果会取决于短路顺序 |
| `NOT_IN` | 用 `NotExpr(InExpr(...))` 表达，不单独建节点 |
| 运行期字段类型与操作符不匹配 | **规则求值错误**：该事件对该规则跳过，`CepError(RULE_EVAL_ERROR)`，其它规则不受影响 |
| `NOT` 与缺失字段 | **二值逻辑，不引入 UNKNOWN**：原子条件先按上表求值（缺失 → false），`NOT` 再取反。因此 `NOT(temperature > 80)` 在 `temperature` 缺失时**为 true**。这是二值逻辑的必然结果，不是缺陷；P1 **没有** `NullLit`，因此**无法**用条件表达式表达"字段存在且不满足"。需要这个语义时只能拆成两条规则（一条判存在、一条判不满足），或在事件入口把"缺失"与"不满足"编码成不同的事件类型。**不要试图实现一个 AST 里不存在的 `NE null`** |
| 属性路径深度 | ≤ 3（`a.b.c`），超出编译期拒绝 |

**P1 的 AST 里没有算术表达式**（无加减乘除、无函数调用），因此**不存在除零**。V0.1.3 在语义表里留了"除零 → RULE_EVAL_ERROR"，是从旧版条件引擎抄来的残留——P1 永远不会触发，留着只会让实现者去找"哪个操作符会除零"。

**编译期能检查什么、不能检查什么**：P1 没有事件字段 Schema，因此 `event.data.temperature` 的**实际类型在编译期不可知**。编译器只能校验"字面量与操作符是否自洽"（如 `GT` 配字符串即拒绝），不能校验"字段是否真是数值"。运行期类型不符按 `RULE_EVAL_ERROR` 处理（3.3 表最后一行）。等引入字段 Schema 后再把校验前移到编译期——那时是增强，不是返工。

**为什么数值统一用 `BigDecimal`**：`Integer(85)` 与 `Double(85.0)` 直接比较会因装箱类型不同产生不同结果；`double` 的 `0.1 + 0.2 != 0.3` 会让 `EQ 0.3` 永远不成立。P1 宁可慢一点，也不要一个"看起来对、边界上错"的实现。

## 3.4 规则：结构化定义（修正 V0.1 的缺口）

V0.1 的 `CepRule.source()` 是 JSON 字符串，同时又规定"解析由调用方负责"——那内核拿什么编译 `PatternPlan`？逻辑是断的。

V0.1.1 改为**内核只接收已结构化的定义**：

```java
public record CepRule(String ruleId, int version, PatternDefinition definition) {}

public sealed interface PatternDefinition
        permits SimpleDefinition, CountDefinition, SequenceDefinition {}

public record SimpleDefinition(
    String eventType,
    ConditionExpr where
) implements PatternDefinition {}

public record CountDefinition(
    String eventType,
    ConditionExpr where,
    Duration      size,          // 窗口长度。P1 无 slide：每条事件都是右边界
    int           threshold,
    TriggerMode   triggerMode
) implements PatternDefinition {}

public record SequenceDefinition(
    List<StepDefinition> steps,
    SequenceMode mode,          // STRICT / SKIP_UNMATCHED
    FieldPath groupByField      // null 表示按 partitionKey 分组（Errata-4：不再是 String）
) implements PatternDefinition {}

public record StepDefinition(String name, String eventType, ConditionExpr where) {}
```

### 3.4.1 `ConditionExpr` 的完整 AST（Errata-3 补齐）

`ConditionExpr` 是 `cep-api` 的**公开规则定义类型**（`PatternDefinition` 引用它），必须在 `cep.api.model` 内定义完整，否则又会形成 `api → core`。V0.1.3 只在 2.2 的注释里提了一句，从未定义结构。

```java
public sealed interface ConditionExpr
        permits CompareExpr, AndExpr, OrExpr, NotExpr, InExpr {}

public record CompareExpr(FieldPath field, Operator op, LiteralValue value) implements ConditionExpr {}

public record AndExpr(List<ConditionExpr> children) implements ConditionExpr {}   // 至少 2 个
public record OrExpr(List<ConditionExpr> children)  implements ConditionExpr {}   // 至少 2 个
public record NotExpr(ConditionExpr inner)          implements ConditionExpr {}

public record InExpr(FieldPath field, List<LiteralValue> candidates) implements ConditionExpr {}  // 1..1000 个

/** 属性路径，如 temperature / device.location.zone，最大深度 3 */
public record FieldPath(List<String> segments) {
    public FieldPath {
        if (segments == null || segments.isEmpty() || segments.size() > 3)
            throw new IllegalArgumentException("E_FIELD_PATH_DEPTH");
        for (String seg : segments) {
            if (seg == null || seg.isEmpty() || seg.length() > 64)
                throw new IllegalArgumentException("E_FIELD_PATH_SEGMENT");
        }
        segments = List.copyOf(segments);
    }
}

public enum Operator { EQ, NE, GT, GE, LT, LE }   // IN 由 InExpr 表达；NOT_IN 用 NotExpr(InExpr)，不重复建模

/** 字面量：只允许标量，不允许 null、不允许嵌套结构 */
public sealed interface LiteralValue permits StringLit, BoolLit, NumLit {}
public record StringLit(String value)      implements LiteralValue {}
public record BoolLit(boolean value)       implements LiteralValue {}
public record NumLit(BigDecimal value)     implements LiteralValue {}   // 编译期已归一与 scale 校验
```

约束（编译期校验）：

| 约束 | 说明 |
| --- | --- |
| 不可变 | 所有列表在构造时 `List.copyOf`；`FieldPath.segments` 同样 |
| 复杂度上限 | 节点总数 ≤ 64、`AND/OR` 子节点 ≤ 16、`IN` 候选 ≤ 1000、路径深度 ≤ 3 |
| **没有 `NullLit`** | V0.1.3 允许 `EQ null` / `NE null`，与 3.3"属性为 null → 条件为 false"直接冲突（`NE null` 在属性为 null 时该给 true 还是 false？两种读法都说得通）。P1 直接不提供 null 字面量：3.3 的"缺失与 null 都判 false"就是唯一语义，不需要三态表 |
| 不接受嵌套的 `Map` / `List` 字面量 | 属性值可以是容器，但**条件里的字面量**只能是标量 |
| 与运行期类型的匹配 | 编译期只校验"字面量与操作符自洽"，字段实际类型在运行期校验（3.3） |
| `FieldPath.segments` | 每段非 null、非空、≤ 64 字符；段数 1..3；构造时 `List.copyOf` |
| `CepRule.ruleId` | 非空、≤ 64 字符、`[A-Za-z0-9_.-]`（要进快照与幂等键，不允许空白与分隔符） |
| `CepRule.version` | `> 0` |
| `StepDefinition.name` | 非空、≤ 32 字符、规则内唯一 |
| `steps.size()` | 2..16（1 步应写成 SIMPLE；> 16 会让 `patternState` 超 2KB） |

**为什么字面量单独建模而不复用 `Object`**：`NumLit` 必须在编译期完成 `BigDecimal` 归一与 scale 校验（3.2.1），用 `Object` 会把这些检查推到运行期。

`StepDefinition.name` 的用途与 `bindings` 的关系必须写死（Errata-2）：

| 模式 | `bindings` 内容 | `actionIndex` |
| --- | --- | --- |
| SIMPLE | 空 Map（P1 不把整条事件塞进结果，见 4.3） | 恒 0 |
| COUNT | `count` / `windowStart` / `windowEnd` / `groupKey` / `threshold`（4.4.5） | 恒 0 |
| SEQUENCE | 键 = `StepDefinition.name()`，值 = 该步匹配到的 `eventId`（**不存整个事件**） | 恒 0 |

- `StepDefinition.name` 在一条规则内**必须唯一**（编译期校验 `E_DUPLICATE_STEP_NAME`），它就是 bindings 的键，不参与匹配、不加前缀。
- P1 没有多动作概念，`actionIndex` 恒为 0；字段保留是为了不让未来加动作时改键格式（3.7）。
```

**JSON / YAML / 代码 API 都是 `PatternDefinition` 的生产者，不是内核的职责。**

```
JSON 文本 ──(调用方或 cep-json 可选模块)──► CepRule ──► RuleCompiler ──► CompiledRule
代码 API ───────────────────────────────────┘
```

**编译期必须校验的数值与结构约束**：

| 规则 | 校验 | 错误码 |
| --- | --- | --- |
| `CountDefinition.threshold` | `> 0` | `E_INVALID_THRESHOLD` |
| `CountDefinition.size` | `> 0` 且为**整数毫秒**（判据：`size.getNano() % 1_000_000 == 0`；不能只看 `toMillis()`——它会把不足 1ms 的纳秒**静默截断**，截断后当然"无余数"） | `E_INVALID_WINDOW_SIZE` |
| `size` 转毫秒 | `Math.addExact(Math.multiplyExact(size.getSeconds(), 1000L), size.getNano() / 1_000_000L)`。**乘法必须单独 `multiplyExact`**：`getSeconds() * 1000` 会先按普通 `long` 溢出，外层 `addExact` 看不到 | `E_INVALID_WINDOW_SIZE` |
| `t - size` 计算 | `Math.subtractExact(t, sizeMillis)`，溢出时**该规则**产出 `RULE_EVAL_ERROR`，事件本身仍被接受、其他规则正常执行 | — |
| `SequenceDefinition.steps` | 至少 **2** 步（1 步的"序列"应写成 SIMPLE） | `E_SEQUENCE_TOO_SHORT` |
| `StepDefinition.eventType` | 非空、非通配 | `E_WILDCARD_NOT_SUPPORTED` |
| `maxWindowEventsPerGroup` / `maxCountGroupsPerRule` / `dedupCapacity` / `maxInstancesPerRule` | **四个都始终必填、均为正数**，在 `CoreConfig` 构造时统一校验（Errata-2） | `IllegalArgumentException` |

**为什么"始终必填"而不是"用了 COUNT 才必填"**：`CoreConfig` 不该推测当前规则集合里有哪些模式——那会让"加一条 COUNT 规则"变成"配置对象突然失效"。校验只发生在一个地方（`CoreConfig` 构造），后续新增规则不会改变配置的有效性。6.1 的示例已按此统一。

**`record` 本身不提供默认值**。所有默认值只在统一的工厂入口（`Rules.simple(...)` / `Rules.count(...)` / `Rules.sequence(...)`）里给一次，避免 `record`、`RuleCompiler`、`Builder` 各有一套默认逻辑：

| 字段 | 工厂默认 | 说明 |
| --- | --- | --- |
| `CountDefinition.triggerMode` | `ON_TRANSITION` | P1 唯一实现 |
| `SequenceDefinition.mode` | `SKIP_UNMATCHED` | — |
| `SequenceDefinition.groupByField` | `null`（按 `partitionKey`） | — |

直接 `new CountDefinition(...)` 必须显式传全部字段。

**未实现的选项在编译期拒绝，不在运行期抛异常**：

| 选项 | P1 处理 |
| --- | --- |
| `TriggerMode.EACH_EVENT_ABOVE` / `ONCE_PER_WINDOW` | 编译期 `E_UNSUPPORTED_TRIGGER_MODE` |
| `SequenceMode` 以外的扩展选项（`until`、`stepTimeout`） | 编译期 `E_UNSUPPORTED_OPTION` |
| 通配 `eventType` | 编译期 `E_WILDCARD_NOT_SUPPORTED` |

规则能建成、却在处理事件时才抛 `UnsupportedOperationException`，是最差的一种失败方式——它把配置错误推迟到了生产。

**P1 运行期禁止替换同一 `ruleId` 的已有版本**：`registerRule` 检测到同 `ruleId` 已注册（无论版本是否相同）即抛 `CompileException(E_RULE_VERSION_IMMUTABLE)`。修改规则必须重启引擎并清理对应状态（1.1 表）。这条直接消掉了 COUNT 窗口跨版本的归属问题（见 4.4.4）。

好处有三个，都是实打实的：

1. 内核不需要 JSON 解析器，`cep-core` 的依赖保持最小。
2. 规则可以用 Java 代码直接构造，写单测不用拼字符串。
3. `checksum` 从**规范化后的定义**计算（字段顺序固定、集合排序），不依赖原始文本格式——同一规则用 JSON 或代码写，checksum 相同。

## 3.5 `InstanceState`

```java
public record InstanceState(
    String instanceId,
    String ruleId,
    int    ruleVersion,
    String ruleChecksum,          // 恢复时校验编译产物未变
    String partitionKey,          // 起始事件的 partitionKey，输出与诊断用（Errata-3）
    String groupKey,              // 规范化分组键，重建两个索引的唯一依据（Errata-3）
    long   startEventTime,
    long   lastEventTime,
    GenericState state,           // CREATED / RUNNING / WAITING_EVENT / MATCHED / EXPIRED
    long   stateVersion,          // 单调递增
    long   creationSeq,           // 创建序号：候选集排序依据，快照必须保存（Errata-4）
    byte[] patternState,          // 模式专属状态，进出都 clone
    long   occurrence             // 已触发次数（SEQUENCE 用；COUNT 恒为 0，见 4.4.6）
) {
    public InstanceState {
        patternState = (patternState == null) ? new byte[0] : patternState.clone();
    }
    @Override public byte[] patternState() { return patternState.clone(); }
}
```

**`patternState` 的 P1 格式（Errata-2 新增）**：不定格式，生产 Matcher、`ReferenceMatcher`、`PartitionCodec` 三处会用三种表示，输出相同但快照字节不同。

```
byte[0]        formatVersion = 1
byte[1..]      nextStepIndex（unsigned LEB128，最短编码）
byte[..]       matchedCount（unsigned LEB128）
byte[..]       逐个 matchedEventId（u32le 长度前缀 + UTF-8），共 matchedCount 个
```

**必须存已匹配的 `eventId`（Errata-3）**：3.4 规定 SEQUENCE 的 `bindings` 是"各步匹配到的 `eventId`"，但 V0.1.3 的 `patternState` 只有 `nextStepIndex`——走完 `A→B→C` 时只剩当前的 `C001`，`A001`/`B001` 无处可读，**bindings 生成不出来**。

约束：

| 项 | 规定 |
| --- | --- |
| `matchedCount` | 等于 `nextStepIndex`（第 i 个元素是第 i 步匹配的事件） |
| `eventId` 长度 | ≤ 128 UTF-8 字节（输入校验 3.1 同步限制） |
| 步数上限 | ≤ 16（编译期 `E_SEQUENCE_TOO_LONG`），故 `patternState` 上界约 2KB |
| bindings 键 | **直接用 `StepDefinition.name`**，不做前缀拼接（与 3.4 的表格统一） |

```
bindings.put(step.name(), matchedEventIds.get(i))
```

V0.1.3 在表格写 `step0..stepN`、正文说"用 name 作前缀"，两处不一致——以 `step.name()` 为键，不加前缀。

- **`nextStepIndex` = 当前等待的下一步索引**（0 基）。刚创建、已消费第 0 步的实例为 `1`。
- COUNT **不使用 `patternState`**（它的状态是独立的 `CountState`），SIMPLE 不创建实例。
- 首字节是格式版本，将来若要加字段（如"已匹配事件 ID 列表"）可升到 2，恢复时按版本分派。

**V0.1.2 只在注释里写了"进出都 clone"，代码没写。** 与 `PartitionSnapshot` 是同一个错误：record 是浅不可变，`byte[]` 字段不 clone 就等于暴露了内部数组。凡是跨 API 边界的数组和集合，都必须有实际的复制代码，不能只靠文字承诺。

**为什么必须存 `groupKey` 与 `partitionKey`（Errata-3）**：

| 字段 | 不存会怎样 |
| --- | --- |
| `groupKey` | 索引 A/B 的键都含 `groupKey`；3.6.1 说"索引可从实例状态确定性重建"——但 `groupByField` 允许用属性分组，而**原始事件属性不保存在实例里**。恢复时无从得知该实例属于哪个组，索引重建不出来 |
| `partitionKey` | 序列完成时 `MatchResult` 需要它。一个 `groupKey` 可能跨多个 `partitionKey`（`groupByField = device.location.zone` 时尤其明显），不能从"最后一个事件"取，也不能事后回查原始事件 |

两个字段都进 6.3.1 的序列化格式（见 6.3.1 第 6 段）。

**`ruleVersion` 必须在实例上，但这不代表 P1 支持多版本并存**（Errata-2 澄清）：

| P1 的事实 | 说明 |
| --- | --- |
| 同一 `ruleId` **只有一个注册版本** | 3.4 规定运行期禁止替换，`registerRule` 遇同 ID 直接拒绝 |
| 实例仍保存 `ruleVersion` + `ruleChecksum` | 不是为了支持并存，是为了**恢复时校验**：状态是按哪个版本算出来的，必须能核对 |
| 多版本并存 | 属于未来版本的扩展能力，P1 不实现、也不为它设计 |

V0.1.3 在这里写了"可能同时存在 v1 与 v2 活跃实例"，与 3.4 直接冲突——实现者会误以为要处理并存场景，进而写出 P1 根本不需要的版本路由逻辑。

## 3.6 状态模型：内部可变 + 快照不可变（修正 V0.1 的矛盾）

V0.1 同时规定"`PartitionState` 深不可变"和"内部用可变 `HashMap` 就地更新"。这两条不能同时成立：如果内部 Map 被原地修改，外部拿到的 `PartitionState` 就不是不可变对象，`Transition.next` 的纯函数契约也随之失效。

V0.1.1 把两层拆开：

```java
/** 内部运行状态：可变，但只允许分区执行者访问（包级可见） */
final class MutablePartitionContext {
    final Map<String, InstanceState> instances = new HashMap<>();
    final Map<String, CountState>    counts    = new HashMap<>();   // 见 4.4.4
    final InstanceIndex              index;         // 见 4.5.1
    final DedupWindow                dedup;         // 见 3.8
    boolean hasAcceptedEvent;                       // 是否已接受过事件（避免用 Long.MIN_VALUE 当哨兵）
    long lastAcceptedEventTime;                     // P1 顺序检查的依据，必须进快照
    long instanceSequence;                          // 实例 ID 生成器，必须进快照
    long decisionWatermark;                          // P2 起有效
    long stateVersion;
}

/** 对外快照：深不可变，字节即事实 */
public record PartitionSnapshot(int formatVersion, int partitionId, byte[] data) {
    public PartitionSnapshot {
        data = data.clone();        // record 是浅不可变，byte[] 必须进出都 clone
    }
    @Override public byte[] data() { return data.clone(); }
}
```

**V0.1.1 的 `PartitionSnapshot` 只做了 record，没做 clone**：调用方拿 `snapshot.data()[0] = 0` 就能改掉快照内容，恢复出来的状态与保存时的不同，而且完全静默。这条与 `InstanceState.patternState` 是同一个错误，只改了一处。

### 3.6.1 快照必须包含的状态（逐项核对）

恢复后行为要与"不中断运行"完全一致，下列状态缺一即不一致：

| 状态 | 必须保存 | 原因 |
| --- | --- | --- |
| `hasAcceptedEvent` + `lastAcceptedEventTime` | **是** | 顺序检查依据。**不能用 `Long.MIN_VALUE` 当"未初始化"哨兵**：`Long.MIN_VALUE` 本身是一个合法时间戳，用它做哨兵会让"恰好等于该值的事件"被判成重复或跳过 |
| `DedupWindow` 内容 **及 FIFO 插入顺序** | **是** | 只存内容不存顺序，恢复后淘汰次序会变，去重边界随之后移 |
| COUNT 时间戳队列 | **是** | 窗口内历史事件，不存则计数从 0 重新开始 |
| SEQUENCE 活跃实例（含 `patternState`） | **是** | — |
| `instanceSequence` | **是** | 否则恢复后生成的 `instanceId` 会与旧实例冲突 |
| 每个实例的 `creationSeq` | **是** | 候选集排序依据；不从 `instanceId` 反解（Errata-4） |
| **规则集指纹** `ruleSetFingerprint` | **是** | 覆盖**全部已注册规则**，不只是有状态的（Errata-5，见 5.2） |
| `stateVersion`（实例级） | **是** | 每次该实例发生**有效迁移**（ADVANCED / COMPLETED）时 +1。不参与幂等键计算（3.7 的键里没有它） |
| 诊断计数（`acceptedEvents`、`duplicateDropped`、`outOfOrderRejected`、`badAttributeRejected`、`countWindowOverflow`、`sinkErrorSuppressed`、`missingField`） | **不进快照**，恢复后从 0 开始 | 它们是进程级诊断，不是业务状态。放进快照会让"同一个数"有两种含义 |
| `stateVersion`（分区级） | **是** | 见下方递增表。V0.1.3 写"每提交一个被接受事件 +1"却又说"COUNT 超限不推进"——**自相矛盾**：超限事件同样进了 dedup、推进了 `lastAcceptedEventTime`，它就是被接受的事件 |
| `occurrence` | 不必单独存 | P1 恒为 0（4.4.6），值可推导 |
| 活跃规则版本集合 `(ruleId, version, checksum)` | **不单独存** | 可由 `instances` 与 `counts` 确定性推导；`restore` 用推导结果 + `ruleSetFingerprint` 双重校验（5.2） |
| `coreConfigFingerprint` | **是** | 配置参与语义（6.3.1） |
| 实例索引 | 否 | 可从实例状态**确定性重建**（按 4.5.1 的规则重排），重建成本低于存储成本 |
| `decisionWatermark` | P2 起必需 | P1 恒为 `NOT_INITIALIZED` |

**分区级 `stateVersion` 的递增条件（Errata-4 固定）**：

| 处理结果 | 分区 `stateVersion` | 理由 |
| --- | --- | --- |
| 正常接受（无论是否产出匹配） | **+1** | dedup 与 `lastAcceptedEventTime` 都变了 |
| 接受，但某条 COUNT 规则 `WINDOW_OVERFLOW` | **+1** | 事件已接受；被跳过的只是那条规则的状态 |
| 接受，但某条规则 `RULE_EVAL_ERROR` | **+1** | 同上 |
| 重复事件（`DUPLICATE_DROPPED`） | 不变 | 状态零变更 |
| 乱序拒绝 / 属性非法 / 门禁拒绝 | 不变 | 事件未被接受 |

**实例级 `stateVersion` 是另一回事**：只有该实例发生 `ADVANCED` / `COMPLETED` 时 +1，`UNCHANGED` / `EXPIRED` 不变。两个版本号职责不同，必须分别测试——否则会出现"输出一致、实例一致，但分区版本号不一致"的恢复差异。

**判定原则**：能由其它状态**确定性重建**的不存（索引）；不能重建的一律存（时间游标、序号、顺序）。

| 层 | 可变性 | 谁访问 | 用途 |
| --- | --- | --- | --- |
| `MutablePartitionContext` | 可变 | **只有**分区执行线程 | 运行期读写，零拷贝 |
| `PartitionSnapshot` | 深不可变 | 任何人 | 落盘、恢复、对拍 |

**外部调用者永远拿不到内部 Map。** `CepEngine.snapshot()` 返回 `PartitionSnapshot`，`restore()` 只接受 `PartitionSnapshot`。

**性能约定**：不再需要 `PersistentHashMap`，也不需要每次事件全量拷贝。代价是"运行状态不可回滚"——P1 接受（崩溃即丢，由 P2 的快照解决）。

## 3.7 输出与幂等键

```java
public record MatchResult(
    String ruleId,
    int    ruleVersion,
    String partitionKey,
    String instanceId,        // SIMPLE 为 null
    String triggerEventId,
    long   occurrence,
    int    actionIndex,
    String idempotencyKey,
    long   matchedAt,         // 事件时间
    Map<String, Object> bindings      // 构造时不可变包装，Sink 改不动
) {
    public MatchResult {
        bindings = Immutables.copyAllowingNull(bindings);   // 见 3.9
    }
}
```

**幂等键用长度前缀编码，不用 `|` 拼接**（V0.1 的拼接法在两字段含分隔符时会碰撞）：

```
key = SHA-256(
    u32le(len(ruleId))               || utf8(ruleId)
  || u32le(ruleVersion)
  || u32le(len(partitionKey))        || utf8(partitionKey)
  || u32le(len(instanceIdOrEmpty))   || utf8(instanceIdOrEmpty)
  || u32le(len(triggerEventId))      || utf8(triggerEventId)
  || u64le(occurrence)
  || u32le(actionIndex)
)
输出：小写十六进制，64 字符
```

固定 UTF-8、固定小端整数、固定 SHA-256，保证跨 JVM、跨语言生成同一个键。

**`len(...)` 是 UTF-8 字节长度，不是 Java `String.length()`**（那是 UTF-16 code unit 数，遇到代理对或中文时会不同）。长度前缀用字节数才能与语言无关。

**`occurrence` 在 P1 恒为 0**（4.4.6 / 4.5.8），因此它在键里不承担区分作用；区分靠 `triggerEventId`。字段保留在编码里是为了格式稳定，未来 P2 启用真实 `occurrence` 时无需改键格式。

## 3.8 去重：有界，不是永久

```java
/** 最近 N 个不同 (partitionKey, eventId) 的 FIFO。N 由配置给出 */
final class DedupWindow {
    private final int capacity;                                   // 必须由配置显式提供，无默认值（1.1 表）
    // 插入顺序 FIFO，不是访问顺序 LRU
    private final LinkedHashMap<DedupKey, Long> seen;             // 插入序 → eventTime

    record DedupKey(String partitionKey, String eventId) {}
}
```

**两处修正**：

1. **键必须是 `(partitionKey, eventId)`，不能只用 `eventId`。** 一个分区可能承载多个 `partitionKey`（P3 的分区是哈希分桶，P1 虽只有 1 个分区但 `partitionKey` 仍各不相同），两台设备上报相同 `eventId` 是合法的，只用 `eventId` 会把合法事件当重复丢掉。
2. **淘汰必须按插入顺序（FIFO），不能用 `accessOrder=true` 的 LRU。** LRU 下，一个持续被重投的旧 `eventId` 会不断刷新自己的位置，永远不出窗口——去重的保留期被上游的重投频率反向拉长，这既不是"最近 N 个"，也无法预测。

**语义必须写清（V0.1 漏了这条）**：

> 在最近 `N` 个**不同** `eventId` 范围内，重复事件只处理一次。
> 超过 `N` 之后，旧 `eventId` **不再保证去重**。

为什么不能承诺永久去重：P1 没有水位，无法证明"某个 eventId 永远不会再出现"。要么内存无限增长，要么就得承认是有界去重。**承认后者，比写一个会 OOM 的承诺好。**

`dedupCapacity` 必须是必填配置（不给默认值推导），并在 README 说明：若上游无法保证"重复窗口小于 N 条事件"，应在上游去重。

**被判重的事件不刷新保留期**：重复事件直接返回，不 `put` 回 Map（否则 FIFO 变成 LRU，同 1 的问题）。

## 3.9 跨 API 边界必须真正不可变（逐项清单）

V0.1.2 反复出现同一个问题：**文字承诺了不可变，代码没做**。这里一次性列清，作为 Code Review 的核对表。

| 对象 | 字段 | 处理 |
| --- | --- | --- |
| `InstanceState` | `patternState` | 构造与取值都 `clone()`（3.5） |
| `PartitionSnapshot` | `data` | 构造与取值都 `clone()`（3.6） |
| `NormalizedEvent` | `attributes` | **构造时递归复制**。不能只在 `normalize()` 里复制——外部可直接 `new NormalizedEvent(..., mutableMap)` 绕过去（3.9.1） |
| `CepRule` | `definition.steps` | 构造时 `List.copyOf` + 每个 `StepDefinition` 的元素同样不可变 |
| `ConditionExpr` | 子表达式列表、`IN` 的取值列表 | 构造时复制；P1 的 `ConditionExpr` 一律用不可变实现 |
| `MatchResult` | `bindings` | 构造时不可变包装 |
| `ProcessResult` / `MatcherResult` | `effects` | 返回不可变列表；内核不持有可被外部追加的列表 |
| `CountState` | 时间戳队列 | 对外只读视图；变更产出新队列（4.4.2 的纯函数要求） |

### 3.9.1 `NormalizedEvent` 必须自己防御，不能依赖调用方

```java
public record NormalizedEvent(
    String eventId, String eventType, String partitionKey,
    long eventTime, Map<String, Object> attributes
) {
    public NormalizedEvent {
        EventFields.validate(eventId, eventType, partitionKey);   // 3.1.1 的基础字段校验
        attributes = Immutables.copyAllowingNull(
                attributes == null ? Map.of() : attributes);      // 递归复制 + 允许 null 值
    }
    @Override public Map<String, Object> attributes() { return attributes; }  // 已是不可变包装
}
```

**为什么不能只靠 `normalize()`**：`NormalizedEvent` 是 public record，任何代码都能直接构造它并把可变 Map 塞进去。契约不能依赖"大家都会走 `offer()`"这个假设。

**基础字段校验也必须在构造器里做（Errata-4）**：V0.1.3 只把 `eventId`/`eventType`/`partitionKey` 的校验放在 `normalize()`，于是

```java
new NormalizedEvent(null, "", null, Long.MIN_VALUE, mutableMap)
```

可以构造出一个违反 3.1.1 的对象，之后一路流进 Matcher 与快照。**校验只能有一个位置：能构造它的地方。**

`EventFields.validate` 与 `Immutables` 同包、同样只依赖 JDK。`normalize(Event)` 是唯一推荐的入口，但它内部也只是 `new NormalizedEvent(...)`，校验不会重复也不会分叉。

`Immutables.copyAllowingNull` 是 `cep.api.model` 内的**包级工具类**（`Errata-1`）：递归复制 `Map`/`List`，保留 `null` 值，拒绝 `null` key，检测循环引用，并按 3.2.1 的边界校验。

**它必须在 `cep-api` 里，不能在 `cep-core`。** `NormalizedEvent` 与 `MatchResult` 都在 `cep-api`，它们要调这个工具；若工具在 core，就形成 `api → core` 的反向依赖，与 2.1 的"`cep-api` 只依赖 JDK"冲突——这是和 `SnapshotCodec` 同一类错误（文档看着自洽，代码编译不过）。

放 `cep-api` 不违反"api 只有模型"的原则：防御性复制属于**模型不变量**的守护，不是 CEP 计算逻辑。

---

# 四、匹配模型

## 4.1 信号

```java
public sealed interface InstanceSignal
        permits EventArrived {}

public record EventArrived(NormalizedEvent event) implements InstanceSignal {}
```

**注意 `EventArrived` 不再带 `instanceId`**（V0.1 的错误：外部传入的事件没有实例 ID，这个字段只能是 null 或伪造）。实例归属由内核在 4.5.1 的索引里决定。

**P1 只有一种信号（V0.1.3 删除了 `InstanceExpired`）**：P1 没有定时器、没有 `stepTimeout`、没有过期扫描，它没有任何外部来源。它想表达的两种情形——`STRICT` 终止、序列完成后结束——都由 `SequenceEvaluator` 的返回值直接完成，不需要包装成输入信号。留一个没人产生的信号，只会让实现者去找"谁该发它"。

`TimerFired` / `WindowClosed` / `InstanceExpired` 属于 P2，届时以同一 `permits` 追加。

## 4.2 计算契约（V0.1.2 拆三种模式入口）

V0.1 一边写 `Transition process(InstanceSignal signal)`，一边要求"同一 `(state, signal, ctx)` 得同一结果"——签名里没有 `state`，说明它是从内部读状态并修改的，那就**不是**纯函数。

V0.1.1 明确采用**分层契约**：

```java
// 外层：确定性状态处理器（有状态，但不声称纯函数）
public interface PartitionProcessor {
    ProcessResult     process(InstanceSignal signal, long processingTime);
    void              advanceWatermark(long nowEpochMillis);   // P1 为 no-op
    void              unregisterRule(String ruleId) throws RuleInUseException;
    void              closeRegistration();                     // restore 成功后调用
    PartitionSnapshot snapshot();
    void              restore(PartitionSnapshot snapshot) throws SnapshotException;
}

// 内层：三个入口，各自的状态形态与返回类型（Errata-2 修正了返回类型）
interface SimpleEvaluator {
    SimpleResult evaluate(CompiledSimple rule, NormalizedEvent event, MatchContext ctx);
}

interface CountEvaluator {
    CountResult evaluate(CompiledCount rule, CountState state, NormalizedEvent event, MatchContext ctx);
}

interface SequenceEvaluator {

    /** 已有实例的推进 */
    SequenceResult step(CompiledSequence rule, InstanceState state, NormalizedEvent event, MatchContext ctx);

    /** 判断本事件能否作为新序列的第一步；不满足返回 Optional.empty()（Errata-3） */
    Optional<SequenceStartPlan> start(CompiledSequence rule, NormalizedEvent event,
                                      String groupKey, MatchContext ctx);
}

// 三种结果类型，都携带结构化错误与不可变列表（Errata-3）
public record SimpleResult(List<Effect> effects, List<CepError> errors,
                           EvalStatus status, String reason) {}

public record CountResult(CountState nextState, List<Effect> effects, List<CepError> errors,
                          EvalStatus status, String reason) {}

public record SequenceResult(InstanceState nextState, MigrationOutcome outcome,
                             List<Effect> effects, List<CepError> errors, String reason) {
    // outcome == EXPIRED 时 nextState 允许为 null：终态实例不写回、只删除（4.5.5）
    // 其余三种 outcome 必须非 null，构造器断言
}

public enum EvalStatus { APPLIED, NO_MATCH, WINDOW_OVERFLOW, RULE_EVAL_ERROR }
public enum MigrationOutcome { UNCHANGED, ADVANCED, COMPLETED, EXPIRED }

/** 只描述"能否起始"与模式状态，不含任何全局身份（Errata-3） */
record SequenceStartPlan(byte[] patternState, List<Effect> effects, String reason) {
    SequenceStartPlan {
        patternState = (patternState == null) ? new byte[0] : patternState.clone();
        effects = List.copyOf(effects);
    }
    @Override public byte[] patternState() { return patternState.clone(); }
}

public record ProcessResult(List<Effect> effects, List<CepError> errors,
                            Outcome outcome, String reason) {}
```

**Errata-2 改正了一处低级但不修就编不过的错误**：V0.1.3 把结果拆成三个 record，却忘了改前两个接口的返回类型，`SimpleEvaluator` / `CountEvaluator` 的方法签名仍写着 `EvalResult`——而这个类型已经不存在了。**这是"改了 A 忘了 B"的典型，必须在第一个 PR 的编译测试里锁死。**

**为什么结果里必须有 `errors`（Errata-3）**：P1 要求产出 `WINDOW_OVERFLOW`、`RULE_EVAL_ERROR`、`INSTANCE_LIMIT_EXCEEDED`、`MISSING_GROUP_FIELD`、`BAD_GROUP_FIELD`、`ILLEGAL_TRANSITION` 六类错误，最终都要走 `ResultSink.onError`。V0.1.3 的 `ProcessResult` 只有一个 `String reason`——Runtime 拿不到错误码、`ruleId`、`groupKey`，只能去解析字符串。**错误类型不能从自由文本推断。**

`EvalStatus` 存在的意义：让 Processor 一眼区分"没匹配"与"溢出跳过"，而不必去读 `reason` 或判断 `errors` 是否为空。

**四个结果 record 都必须在构造时 `List.copyOf`**（3.9 清单），否则外部能往里追加 `Effect`。

**错误与匹配的回调顺序固定**（否则同一事件的输出顺序随实现变化）：

```
Core 侧：errors 按 (规则序, creationSeq) 排列；effects 同样
Runtime 侧：先按顺序交付全部 errors，再按顺序交付全部 effects
输入级错误（乱序、属性非法、重复）由 Engine 层直接构造 CepError，不经 Core
```

**V0.1.2 用 `EvalResult(@Nullable Object nextState)` 把状态重新混在一起**：SIMPLE 不需要状态、COUNT 需要 `CountState`，`Object` 让编译器无从检查，最终还是要强转——拆三个入口的意义被抵消。现在三种结果各自携带自己的状态类型。

**V0.1.1 用一个 `PatternMatcher` 统一三种模式，是错的**：SIMPLE 无实例（`InstanceState` 无处安放），COUNT 的状态是"按 group 的窗口队列"而不是实例状态。为了套同一个签名，只能伪造一个空 `InstanceState`——这正是前面反复批评过的"为统一接口牺牲语义"。

V0.1.2 的做法：**统一契约，不统一类型。**

| 统一的 | 不统一的 |
| --- | --- |
| 输入 = 规则 + 当前状态 + 事件 + 上下文 | 状态类型（无 / `CountState` / `InstanceState`） |
| 输出 = 新状态 + `Effect` 列表 | 新状态的具体类型 |
| 只计算：不读时钟、不碰 IO、不调 `Sink` | — |
| 同输入必得同输出 | — |

| 层 | 性质 | 保证 |
| --- | --- | --- |
| `PartitionProcessor` | 有状态、单写者 | **确定性**：同一输入序列 + 同一 `processingTime` 序列 → 同一快照字节 |
| 三个 Evaluator | 纯函数 | 同一入参 → 同一结果；不读时钟、不写存储、不调 `Sink` |

**为什么不选"真纯函数"（每次传整个 `PartitionState`）**：那要求每次变更返回整个状态对象，在 10 万实例下要么全量拷贝、要么引入持久化数据结构——两个成本都比收益大。选择"外层有状态 + 内层纯函数"，既保住可测试性，也保住实现的经济性。

## 4.3 SIMPLE

```
状态：无。不创建实例
求值：condition.test(normalizedEvent) == true → 产出 1 个 EmitMatch
输出次数：每条满足条件的不同事件输出一次（去重由 DedupWindow 负责）
occurrence：恒为 0
instanceId：null
```

## 4.4 COUNT（V0.1.3 固定七步算法与规则级拒绝）

### 4.4.1 窗口语义

P1 用**精确时间戳队列**，不用桶数组：

```
CountState 维护一个按 eventTime 升序的 Deque<Long>
（键见 4.4.3；P1 要求 eventTime 非递减，队列天然有序，无需排序）

处理一条 eventType 匹配的事件 t（Errata-3 改为"先算候选、再提交"，七步）：

  1. 只读计算候选：从队头数出 eventTime < t - size 的元素个数 expiredCount
     （不真的删除，只在候选视图上跳过它们）
  2. beforeCount = 队列长度 - expiredCount                ← 清理后、追加前
  3. where(t) == false：
       提交"清理"（实际删除 expiredCount 个元素），不追加，结束（不触发）
  4. where(t) == true：
       afterCount = beforeCount + 1
  5. 容量与分组数检查（都在提交之前）：
       - afterCount > maxWindowEventsPerGroup → 返回 WINDOW_OVERFLOW，
         **原 CountState 完全不变**（连清理都不做）
       - 该规则的分组数已达 maxCountGroupsPerRule 且本事件要新建分组
         → 返回 WINDOW_OVERFLOW，不新建分组，原状态不变
  6. 提交：实际删除 expiredCount 个元素 + 追加 t
  7. 仅 ON_TRANSITION：若 beforeCount < threshold && afterCount >= threshold
       → 产出 EmitMatch（occurrence 固定 0，见 4.4.6）
     若提交后队列非空则为常态；若清理后为空 → 删除该 CountState（见 4.4.6）
```

**为什么必须"先算候选、再提交"（Errata-3）**：V0.1.3 的顺序是"先清理、再判断追加"，但清理会**实际修改状态**。假设队列 `[100,110,120]`、`t=150`、容量已满——如果先删掉过期的 100，再发现"再加就超限"而返回 `WINDOW_OVERFLOW`，**原状态已经被改了一半**，违背 4.4.4.1 的"状态完全不变"。

超限路径必须零副作用：不清理、不追加、不改分组表。实现上不需要复制整个队列，只需要"用游标跳过过期元素算计数，确认能提交后再真删"。

**`beforeCount` 的定义必须钉死**：它是"**本次事件时间下、清理过期元素之后、追加当前事件之前**"的计数，**不是**上一次事件处理时保存的计数。两种理解的边界结果不同：

```
threshold=3, size=60s
t=100  有 3 条 → 达标
t=300  清理后只剩 1 条（低位）
t=310  清理后 2 条 + 本事件 = 3 条
```

按"清理后即时重算"：`before=2 < 3`，`after=3 >= 3` → **触发**（正确，计数确实从低位重新达标）。
按"沿用上次保存的计数"：上次是 3，认为仍在高位 → 不触发（漏报）。

**`where == false` 的事件仍然执行第 1 步清理**：否则窗口过期依赖"下一条满足条件的事件"，如果一直不满足，过期元素会长期滞留并在下一次满足时一次性计入（虽然结果可能相同，但队列内存会先涨上去）。

**为什么必须用队列而不是分桶**：`bucketWidth = slide` 的桶数组，在评估时刻对齐不到桶边界时，无法给出精确的 `[t-size, t]` 计数。要么让评估时刻对齐桶边界（语义怪），要么加残留处理（复杂）。P1 用队列——10 万 TPS 不是 P1 目标，精确才是。

**分组**：P1 的 COUNT 只按 `partitionKey` 分组，`CountDefinition` 不开放 `groupByField`。理由：一开启二级分组，`windows` 的键空间就从"每分区一条"变成"每分区 N 条"，内存与快照体积都会失控，而 `groupByField` 的业务必要性尚未验证。SEQUENCE 需要它是因为"实例归属"必须有分组键，COUNT 不需要。

### 4.4.2 触发语义（V0.1 完全没定义）

阈值达到后，后续事件是否重复触发？三种语义完全不同，必须由规则配置选择：

| `TriggerMode` | 行为 | 适用 |
| --- | --- | --- |
| `ON_TRANSITION`（默认，P1 唯一实现） | 仅当 `count` 由 `< threshold` 变为 `>= threshold` 时触发一次 | 告警类："刚刚超过阈值" |
| `EACH_EVENT_ABOVE` | 每次 `count >= threshold` 都触发 | 采样类："持续超过就持续上报" |
| `ONCE_PER_WINDOW` | 每个滑动周期最多触发一次 | 周期统计类 |

**P1 只实现 `ON_TRANSITION`，另两种在编译期拒绝（`E_UNSUPPORTED_TRIGGER_MODE`）**，不在运行期抛 `UnsupportedOperationException`——V0.1.2 在 3.4 写了编译期拒绝，这里却还留着运行期抛，两处必须一致。规则能建成、处理事件时才炸，是最差的失败方式。

`occurrence` 的处理见 4.4.6：**COUNT 固定为 0**，不在此处递增。

### 4.4.3 生命周期与状态归属

COUNT **不创建实例**，没有 `InstanceState`，因此没有"实例何时结束"的问题。窗口状态存于 `counts`，键为：

```
(ruleId, ruleVersion, ruleChecksum, groupKey)
```

**必须带版本，不能只有 `(ruleId, groupKey)`。** 否则规则升级后，v2 会继续使用 v1 窗口里的历史事件：v1 是 `temperature > 80`、v2 改成 `> 90`，旧窗口里那些 85 度的历史事件会被 v2 当作"符合条件"计入——结果既不是 v1 也不是 v2 的语义。

P1 的简化做法是 **3.4 的"运行期禁止替换同一 `ruleId` 的版本"**，从源头避免多版本并存；但**快照仍必须记录版本与 `checksum`**，因为恢复时要用它校验"状态是按哪个规则算出来的"（5.2）。

**P1 不实现 TUMBLING**：滚动窗口需要"窗口关闭"才能判定，而关闭必须有水位。P1 没有水位，硬做只能得到"永远不关闭"或"按墙钟关闭"，两者都是错的。

### 4.4.4 容量上限与超限行为

时间戳队列的内存随窗口内事件数线性增长，必须有硬上限和明确的超限语义——不能只写在风险表里。

| 配置 | 必填 | 语义 |
| --- | --- | --- |
| `maxWindowEventsPerGroup` | **是** | **每个 `(ruleId, version, groupKey)` 队列内的事件数上限**（不是"每条规则所有分组的总数"） |
| `maxCountGroupsPerRule` | **是**（Errata-3） | **每条规则允许的分组状态数上限**。超限时新分组的事件返回 `WINDOW_OVERFLOW`，不新建分组 |

**为什么两个上限都要**：`maxWindowEventsPerGroup` 只管"单个队列多长"，管不住"有多少个队列"。设备标识不断变化时（`dev-1`、`dev-2`、…），每个分组只留一两条事件，`counts` 里的键却持续增长。

而且 4.4.6 的"窗口清空即删"在这里不起作用：如果某规则的分组只在很久以前收到过一条事件，之后再没有这个 `eventType` 的事件，那条事件**永远不会被清理触发**（清理是事件驱动的，没有事件就没有清理）——这个分组状态会一直留在 Map 里。

`maxCountGroupsPerRule` 是 P1 唯一能真正封住这个缺口的手段（不需要定时器、不需要后台扫描），所以它是**必填**，不是可选优化。

### 4.4.4.1 超限是**规则级**拒绝，不是事件级（V0.1.3 修正）

V0.1.2 让超限返回 `REJECTED_WINDOW_OVERFLOW`，这在多规则场景下会破坏事件的原子性：

```
一条事件同时匹配三条规则：
  Rule A：SIMPLE        → 已产出 EmitMatch
  Rule B：COUNT，窗口未满 → 已更新计数
  Rule C：COUNT，窗口已满 → 要求整条事件"被拒绝"
```

此时事件到底算不算接受？上游若重试，A 和 B 会再触发一次。**这是个无法用实现弥补的语义漏洞**，必须在规格层面选一边。

V0.1.3 选**规则级拒绝**：

| 项 | 行为 |
| --- | --- |
| 事件本身 | **正常接受**（`ACCEPTED`），`dedup` 与 `lastAcceptedEventTime` 正常推进 |
| 超限的那条 COUNT 规则 | 跳过本事件：不追加、不清理、不触发、状态完全不变 |
| 其他规则 | 照常执行 |
| 可观测性 | 产出 `CepError(WINDOW_OVERFLOW, ruleId, groupKey)`，内部计数 `countWindowOverflow` |

理由：一个 CEP 事件被多条规则消费是常态，**一条规则的容量问题不应否决其他规则对这个事件的解释**。事件级原子拒绝需要"先全量预检再统一应用"的两阶段处理，对精简微内核是过度设计。

由此删除 `OfferResult.REJECTED_WINDOW_OVERFLOW`，改为 `CepError.Code.WINDOW_OVERFLOW`。

**为什么规则级拒绝也不能"丢旧事件"**：丢旧事件会悄悄改变 COUNT 的结果（本该触发的阈值可能不再触发），且从输出上完全看不出来。跳过整条规则至少是可观测、可解释的。

### 4.4.5 `bindings` 必须包含什么

`EmitMatch` 的 `bindings` 不允许塞"窗口内全部事件"（会带来不可控的对象分配与快照体积）。P1 固定为：

| 字段 | 含义 |
| --- | --- |
| `count` | 当前窗口内满足条件的事件数 |
| `windowStart` | `t - size`（闭区间左端） |
| `windowEnd` | `t`（当前事件时间） |
| `groupKey` | 分组键 |
| `threshold` | 规则阈值，便于下游展示"3/5" |

需要原始事件明细时，由下游按 `windowStart`/`windowEnd` 自行回查，而不是让内核把历史事件穿过边界。

### 4.4.6 `occurrence` 固定为 0 与状态回收（V0.1.3 新增）

COUNT 的 `CountState` 按完整状态键存在 `counts` 里（Errata-2 补回漏掉的 `checksum`）：

```java
record CountKey(String ruleId, int ruleVersion, String ruleChecksum, String groupKey) {}
```

4.4.3 写的是四元组、4.4.6 写的是三元组，实现时以**四元组**为准。虽然 P1 禁止版本替换、`checksum` 在实践中不会变，但它仍是"状态归属哪个规则定义"的一部分——省掉它，将来放开热更新时会出现新旧窗口混用，而那时已经很难回溯。如果每次触发都要长期累计 `occurrence`，分组状态就不能删——删了计数就重置。因此：

> **P1 的 `occurrence` 在所有模式下恒为 `0`**（Errata-2 扩展到 SEQUENCE，见 4.5.8）。
> 幂等键靠 `ruleId + ruleVersion + partitionKey + triggerEventId` 区分不同匹配（3.7 的键本来就有 `triggerEventId`）。
> **窗口清理后队列为空 → 立即删除该 `CountState`。**

这样分组状态的生命周期等于"窗口内有事件"的区间，不会随时间无限增长。字段 `occurrence` 保留在模型里（未来 P2 若要"第 N 次触发"的语义），但 P1 恒为 0，不参与任何计算。

### 4.4.7 分组回收：不能只靠"窗口清空"（Errata-2 新增）

4.4.6 的"窗口清空即删"有一个前提：**该分组还能收到事件**。如果某个设备上报过一次 COUNT 事件之后再也不报，它的分组队列里那条事件**永远不会被清理**——清理是事件驱动的，没有事件就没有清理。于是：

```
maxCountGroupsPerRule = 500
dev-001 … dev-500 各上报一次后静默
→ 500 个分组永久驻留
→ dev-501 起全部 WINDOW_OVERFLOW
→ 即使窗口早已过期，也永远建不了新分组
```

只靠 `maxCountGroupsPerRule` 只限制了内存，没有解决**配额被永久锁死**。

P1 的解法：**在事件到达时顺带回收过期分组**（不需要 Scheduler、不需要定时器、不需要水位）。

### 4.4.7.1 过期判定必须用严格大于（Errata-3 修正边界错误）

V0.1.3 写的是 `g.lastEventTime + size <= t` 就删——**这是错的**，因为 COUNT 窗口是**闭区间** `[t-size, t]`（4.4.1）。

```
size = 60, 某分组最后一条事件 eventTime = 100, 当前 t = 160
窗口 = [100, 160]，那条 100 的事件仍在窗口内
但 100 + 60 <= 160 成立 → 分组被误删 → 漏计
```

正确条件：

```
过期 ⟺ t > lastEventTime + size        （等价于 lastEventTime < t - size）
保留 ⟺ lastEventTime >= t - size
```

**边界必须与 4.4.1 的 `eventTime < t - size` 清理条件严格一致**：清理是"严格小于左边界才移出队列"，回收是"整条队列都严格小于左边界才删分组"。一个用 `<`、一个用 `<=`，就会出现"队列里还有元素、分组已被删"。

同 `eventTime` 的事件（P1 允许）会让这个错误更隐蔽：`E1=100`、`E2=160`、`E3=160`，处理 `E2` 时若删了分组，`E3` 的窗口本应包含 `E1`，却统计不到。

`lastEventTime + size` 用 `Math.addExact`；溢出时该分组标记为"不可回收"（宁可不删，不可误删）。

### 4.4.7.2 过期索引：用 `TreeMap` 而不是维护一个 `min`（Errata-3）

V0.1.3 说"维护 `earliestGroupExpiry = min(...)`"，但没说分组更新时怎么改这个值：

```
dev-A expiry = 160, dev-B expiry = 180, earliest = 160
dev-A 收到新事件 → expiry = 250
若只做 min(160, 250) → earliest 仍是 160 → 之后每条事件都触发一次无谓的全扫
若每次更新都全扫 → 回到要避免的性能问题
```

正确做法是一个**派生的有序索引**：

```java
TreeMap<Long, TreeSet<CountState.Key>> expiryIndex;   // expiry → 完整四元组键（分区级全局）
```

| 操作 | 做法 |
| --- | --- |
| 分组新增/更新 | 先从旧 expiry 的 `TreeSet` 移除该 `groupKey`（空则删 `TreeMap` 项），再插入新 expiry |
| 取最早过期时间 | `expiryIndex.firstKey()`，O(log n) |
| 回收 | `while (!empty && firstKey() < t)` 逐个弹出（4.4.7.1 的严格小于） |
| 是否进快照 | **不进**。它可由 `counts` 确定性重建（按 `lastEventTime + size` 重算），进快照只会增加不一致风险 |
| 作用域 | **分区级全局一张表**，不是每规则一张。元素是完整 `CountKey`（含 `ruleId`/`version`/`checksum`），否则 `Rule-A` 与 `Rule-B` 在 `groupKey="dev-1"`、expiry 相同时无法区分该删哪个 |
| 不可回收的分组 | `lastEventTime + size` 溢出时放进 `Long.MAX_VALUE` bucket。合法 `eventTime` 不可能大于它，因此严格 `< t` 的回收条件永远不会误删；恢复校验也按这个位置检查 |
| 由谁驱动 | 全局索引驱动：**任何事件**到达都能取 `firstKey()` 判断是否有分组过期，与该事件的 `eventType` 是否匹配无关（4.4.7.3 第 4 行） |

### 4.4.7.3 回收与超限必须同一个提交点（Errata-3）

4.4.4.1 要求"超限时该规则状态完全不变"，4.4.7 又要求"事件到达时顺带回收"——如果先回收再判超限，超限路径就产生了副作用，违反前者。

**每条 COUNT 规则内部统一为"候选视图 + 单次提交"**：

```
① 只读计算：按 t 从 expiryIndex 弹出"确定过期"的分组（严格小于），记为 reclaimable（不真删）
② 基于"回收后的候选视图"计算该规则的现有分组数
③ 计算目标分组的 COUNT 候选状态（4.4.1 的七步）
④ 若候选状态是 WINDOW_OVERFLOW：
       整条规则状态不变——不回收、不追加、不新建分组
       （回收的收益留到下一次，代价只是配额晚释放一个事件）
   否则：
       一次性提交：删除 reclaimable + 追加/新建目标分组 + 更新 expiryIndex
```

| 场景 | 行为 |
| --- | --- |
| 事件匹配该规则且不超限 | 回收 + 更新，一次提交 |
| 事件匹配该规则但超限 | **零副作用**（含不回收） |
| 事件不匹配该规则的 `eventType` | 只提交正常回收（回收与匹配无关，可以单独做） |

第 4 行是唯一允许"只回收不更新"的情形：它与该规则的窗口计算无关，不会破坏任何匹配语义。

**若不做这一项，必须在 README 明确接受**："某条 COUNT 规则可能在窗口过期后永久拒绝新分组。"本规格不采用这个默认值——容量永久锁死比多一次扫描糟糕得多。

### 4.4.8 COUNT 的"存在/不存在"协议（Errata-5 E5）

COUNT 有两处天然涉及"没有状态"：**首次建组**与**窗口清空**。若不写死，`null` 就会变成两套实现各自解释的隐式协议。

| 位置 | 协议 |
| --- | --- |
| 输入 | `Optional<CountState>`：首次建组传 `Optional.empty()`，**不用 `null`** |
| 输出 | `Optional<CountState> nextState`：窗口清空时返回 `Optional.empty()`，表示"删除该分组状态" |
| 超限 | 返回 `Optional.of(原状态)` 且 `EvalStatus = WINDOW_OVERFLOW`，**原对象不变**（4.4.7.3） |

**跨分组信息不进 `CountState`**：目标分组的窗口、该规则的分组数、可回收集合、是否允许新建，全部由 Processor 计算后经 `MatchContext` 传入。`CountEvaluator` 只回答"这条事件对这个分组意味着什么"，不回答"这个规则还有没有配额"——后者需要看别的分组，属于 Processor 的职责。

`MatchContext` 因此至少要有：

```java
record MatchContext(
    long decisionWatermark,      // P1 恒为 NOT_INITIALIZED
    int  groupsOfThisRule,       // 回收后的候选视图，不是当前值
    int  maxCountGroupsPerRule,
    int  maxWindowEventsPerGroup,
    boolean canCreateGroup       // Processor 已算好，Evaluator 不重复判断
) {}
```

`canCreateGroup` 是 Processor 算出来的结论而不是原始计数：否则 Evaluator 就要复制一遍"回收后是否还有配额"的逻辑，两处必然分叉。

## 4.5 SEQUENCE

### 4.5.1 实例索引（V0.1 缺失的关键结构）

V0.1 的 `EventArrived(event, instanceId)` 无法回答"B 该交给哪个实例"。V0.1.1 用索引解决：

需要**两个**索引，缺一不可：

```
索引 A（按期望类型）：(ruleId, ruleVersion, groupKey, expectedEventType) → List<instanceId>
索引 B（按分组）：    (ruleId, ruleVersion, groupKey)                    → List<instanceId>   ← V0.1.2 新增
```

- `groupKey` 默认 = `partitionKey`；可由 `groupByField` 指定为某个属性值（规范化见 4.5.6）。
- `expectedEventType` = 当前步骤期望的事件类型。
- 一条事件到达时：
  1. 查**索引 A** 拿到"可以推进"的实例；
  2. 若 `mode = STRICT`，还要查**索引 B** 拿到同组全部活跃实例，把"当前步骤不期望该类型"的那些实例终止。

**为什么必须有索引 B（V0.1.1 的缺口）**：`STRICT` 的语义是"期待 B 时来了 C，实例终止"。而那些实例挂在 `expectedEventType=B` 下，只查索引 A（键含当前事件类型 C）永远找不到它们——`STRICT` 会退化成 `SKIP_UNMATCHED`，且**没有任何报错**。这是个静默的语义错误，不是性能问题。

**没有索引 A，每条事件都要遍历该分区全部活跃实例**，P1 在 1 万实例下就会退化。

### 4.5.1.1 索引必须与状态迁移同步（V0.1.3 新增）

索引是**派生数据**，唯一允许的修改入口是 `InstanceIndex` 的方法，Matcher **不得**直接操作索引。

```
InstanceIndex.register(instance)                      // CREATED → 加入 A（按期望类型）与 B
InstanceIndex.advance(instance, fromStep, toStep)     // 同时：从 A[from 的 eventType] 移除，加入 A[to 的 eventType]
InstanceIndex.remove(instance, reason)                // 从 A 与 B 同时移除
```

**最容易被写错的地方**：

```
Instance 1 原来等待 B
  索引 A：B → [Instance 1]

处理 B 之后，Instance 1 现在等待 C
  若只做了"加入 C"、"忘记从 B 移除"
  → 索引 A 里 B 仍指向一个已经不在 B 步骤的实例
  → 下一条 B 事件会被错误分发到它，推进错误的状态
```

因此固定的执行顺序是：

```
① 冻结候选集（按 4.5.2 规则 2）
② 按 creationSeq 逐个计算迁移
③ 每个迁移**先更新索引、再写回 instances**（或反过来，但必须在同一处成对完成）
④ 全部迁移完成后才产出 Effect
```

**禁止**在迁移循环中途重新查询索引——那会让本事件新建的实例被立即处理（4.5.2 规则 2 的反面）。

### 4.5.2 分发策略与确定性（V0.1.2 收敛）

**P1 只有一种策略**：一条事件推进**所有**当前步骤期望该事件类型的实例。

V0.1.1 引入的 `advancePolicy = LATEST_ONLY` 被删除，理由：它不是性能开关，而是**语义变更**（"只喂最新实例"会改变匹配结果），且 R5 把它当限流手段 → 同一字段两种用途。P1 只保留 `ALL_MATCHING`，`SequenceDefinition` 不暴露该字段。

「一条事件推进多个实例」本身不会导致结果不确定，但**处理顺序**会。因此必须固定四条：

| # | 规则 |
| --- | --- |
| 1 | 候选实例按 **`creationSeq` 递增**处理（不是 `HashMap`/`HashSet` 的遍历序）。`creationSeq` 是 `InstanceState` 的显式字段，**不从 `instanceId` 字符串解析**（Errata-4） |
| 2 | **先冻结候选集**，再逐个迁移；迁移过程中**不得**重新查询索引、也不得处理本事件新建的实例 |
| 3 | 规则按 `(ruleId, ruleVersion)` 字典序执行，`Effect` 按"规则序 → 实例 `creationSeq`"稳定排列 |
| 4 | 同一事件对同一实例**最多推进一次** |

**规则 2 专治 `A → A` 这类规则**：一条 A 事件既推进了旧实例、又在规则 2 下新建了实例，新实例**不能在同一条事件里再前进一步**，否则一条事件会推进两次。

**`instanceId` 必须确定性生成，不能用 `UUID.randomUUID()`**：

```
instanceId = partitionId + "-" + creationSeq      // creationSeq 来自 MutablePartitionContext.instanceSequence
```

`instanceSequence` 必须进快照（3.6.1），否则恢复后生成的 ID 会与已有实例冲突。

### 4.5.3 顺序与不匹配（V0.1 表述有误）

V0.1 写"乱序会降低匹配率，但不会产生错误匹配"——**这句不成立**：

```
规则 A → B
到达顺序：A(eventTime=2000)，B(eventTime=1000)
按到达顺序 → 匹配成功
按事件时间 → 实际是 B 在 A 之前，不应匹配
```

因此 P1 只能二选一。V0.1.1 选：

> **P1 要求同一分区 `eventTime` 非递减，因此到达顺序 ≡ 事件时间顺序。**
> SEQUENCE 按到达顺序推进，此时等价于按事件时间推进。

乱序事件在 P1 直接被 `offer()` 拒绝（4.6），不会进入匹配器，所以"错误匹配"不可能发生——但这是**靠输入约束保证的**，不是靠算法鲁棒性。

### 4.5.4 `mode` 的确切行为

| 场景 | `STRICT` | `SKIP_UNMATCHED`（默认） |
| --- | --- | --- |
| 期望 B，来了一条无关类型 | 实例 `EXPIRED`（终止） | 忽略，继续等待 B |
| 期望 B，来了 B 但 `where` 不满足 | 实例 `EXPIRED` | 忽略，继续等待 |
| 期望 B，来了 B 且满足 | 推进到下一步 | 同 |

### 4.5.5 完成后的生命周期

| 项 | P1 行为 |
| --- | --- |
| 序列完成 | 产出 `EmitMatch`，实例立即 `EXPIRED` |
| 可否重复匹配 | 不可。相同序列再次发生需新建实例（由新的起始事件触发） |
| 同一事件可否参与多个实例 | 可以（不同实例是不同序列） |
| 实例上限 | `maxInstancesPerRule`（`CoreConfig` 必填），超限拒绝新建 + `CepError(INSTANCE_LIMIT_EXCEEDED)` |
| **终态实例的回收** | 实例进入 `EXPIRED` 后，必须从 `instances` 与两个索引中**同时删除**（Errata-4）。`instances` **只保存活跃实例** |

**为什么必须删**：`EXPIRED` 只是给 `SequenceEvaluator` 的返回值一个明确终态，它不需要被保留。留在 `instances` 里的终态实例会随运行时间无限累积——活跃实例数看着不涨，堆却一直涨，而这在"实例数"这个指标上完全看不出来。终态的对外表达通过 `Effect` 完成，不需要状态驻留。

### 4.5.6 `groupByField` 的取值语义

`groupByField` 若不定死取值规则，不同实现者会用 `toString()`、JSON 序列化、对象比较三种方式构造 `groupKey`，得到三种分组结果。

| 情形 | P1 行为 |
| --- | --- |
| `null`（未配置） | 用 `partitionKey` 作为 `groupKey` |
| 字段不存在 | **不创建实例**，产出 `CepError(MISSING_GROUP_FIELD)` |
| 字段为 `null` | 同"不存在"（不归入任何组，避免所有缺值事件挤进同一个 null 组） |
| 字段为 `String` | `"s:" + value` |
| 字段为 `Boolean` | `"b:" + value` |
| 字段为数值 | `"n:" + 规范化十进制字符串`（`BigDecimal.toPlainString()`，去掉末尾 0） |
| 字段为 `Map` / `List` / 其它 | **拒绝**，`CepError(BAD_GROUP_FIELD)` |

**类型前缀是必需的**：否则数值 `1`、字符串 `"1"`、布尔 `true` 会被归进同一组。`groupKey` 是一个**规范化字符串**，不做任何隐式相等。

### 4.5.7 实例创建入口（Errata-2 补齐）

V0.1.3 只定义了 `step(state, event, ctx)`——它只能推进**已存在**的实例。第一次收到 A 时谁创建实例？文档没有答案，而这是 SEQUENCE 无法实现的关键缺口。

补一个独立入口（纯函数，4.2）：

```java
Optional<SequenceStartPlan> start(CompiledSequence rule, NormalizedEvent event,
                                  String groupKey, MatchContext ctx);
```

`PartitionProcessor` 的编排顺序固定为七步（Errata-3 增加了身份分配一步）：

```
① 按 mode 决定冻结哪个集合（Errata-3 明确来源）
     SKIP_UNMATCHED：只冻结索引 A（本 eventType 期望的实例）
     STRICT        ：冻结索引 B 的整个分组（同组全部活跃实例），
                     因为它要终止"当前步骤不期望本 eventType"的实例，
                     而那些实例不在索引 A 里
② 冻结后不再查询索引
③ STRICT：把冻结集中"当前步骤不期望本 eventType"的实例直接标记 EXPIRED
④ 按 creationSeq 升序，对剩余实例逐个调用 step()
⑤ 调用 start()，得到 Optional<SequenceStartPlan>（**纯函数，不产生身份**）
     - empty：跳过
     - present：进入 ⑤' 的身份分配
⑤' Processor 分配身份并构造实例（这是 start 不返回 InstanceState 的原因）
     a. 先校验"该规则在本分区的活跃实例总数"是否已达 maxInstancesPerRule
        —— 必须在 start 判定"确实匹配第一步"之后才检查，
           否则每条同类型但 where 不满足的事件都会误报 INSTANCE_LIMIT_EXCEEDED
     b. creationSeq = ++context.instanceSequence（只有真创建时才消耗）
        - 初始值 0；**第一个实例的 creationSeq 是 1**（0 保留给"未初始化"）
        - 到达 Long.MAX_VALUE 时拒绝创建并产出 `INSTANCE_LIMIT_EXCEEDED`，
          **不得回绕**（回绕会让新实例 ID 与历史实例撞车，而历史实例可能还在快照里）
     c. instanceId = partitionId + "-" + creationSeq
     d. 构造 InstanceState：partitionKey = 起始事件的 partitionKey，
        groupKey = 传入值，state = CREATED，patternState = plan.patternState
     e. 写入 instances、索引 A、索引 B
⑥ 统一按"规则序 → creationSeq"排列输出 Effect 与 errors
⑦ Processor 依据每个 SequenceResult 的 MigrationOutcome 统一处理：
     UNCHANGED → 不写回、不动索引
     ADVANCED  → 写回实例；索引 A：从旧 eventType 桶移除、加入新桶；索引 B 不变
     COMPLETED → 写回后产出 Match；从 instances 与两个索引**全部删除**
     EXPIRED   → 直接删除，不写回终态
```

**Matcher 不得直接修改索引**（4.5.1.1）：它只返回 `MigrationOutcome` 与新的 `patternState`，索引与 `instances` 的增删一律由 Processor 按上表执行。
```

**关于 `A → A` 的关键约束**（4.5.2 规则 2 的落地）：

> 第 ⑤ 步新建的实例**不参与第 ④ 步**。一条 A 事件最多让"已有实例前进一步"和"新建一个实例"各发生一次，绝不让新实例在同一条事件里再前进。

实现上表现为：第 ② 步冻结的候选集**不含**第 ⑤ 步新建的实例；新建实例的 `nextStepIndex` 直接设为 1（已消费第 0 步），不需要再"推进"。

### 4.5.8 SEQUENCE 的 `occurrence`（Errata-2）

P1 的 SEQUENCE 实例"完成即 `EXPIRED`、并从 `instances` 删除"（4.5.5），因此一个实例从生到死**最多触发一次**。

若保留"跨实例累计触发次数"，就需要一个与实例生命周期无关的全局计数器，还要处理"计数存哪、删了实例后怎么续"——P1 不需要这个复杂度。

因此：

> **SEQUENCE 的 `occurrence` 也恒为 0**，与 COUNT 一致。幂等键靠 `instanceId` + `triggerEventId` 区分不同序列的不同完成事件。

这也让 8.1 的用例 17d（"恢复后 occurrence 从快照值继续"）失去意义——该用例删除，替换为"恢复后同一实例的 `instanceId` 与 `creationSeq` 不变"。

## 4.6 输入顺序约束（P1 的核心约束）

```java
// offer() 的检查顺序，不可调换（V0.1.2 把去重提到顺序检查之前）
1. 引擎运行中？                       否 → REJECTED_GATE
2. 规范化 + 属性类型合规？             否 → REJECTED_BAD_ATTRIBUTE
3. (partitionKey, eventId) 在去重窗口内？
                                     是 → 返回 ACCEPTED，不处理，计 DUPLICATE_DROPPED
4. eventTime < lastAcceptedEventTime？
                                     是 → REJECTED_OUT_OF_ORDER
5. 接受：更新 dedup、更新 lastAcceptedEventTime
6. 执行匹配：逐条规则计算；某条 COUNT 规则超限 → 该规则跳过（4.4.4.1），事件仍算已接受
```

**为什么去重必须在顺序检查之前（V0.1.1 错了）**：

```
E1(eventTime=1000) → 接受
E2(eventTime=2000) → 接受
重投 E1(eventTime=1000) → ?
```

V0.1.1 的顺序会返回 `REJECTED_OUT_OF_ORDER`——但 E1 **是被处理过的重复事件**，不是乱序新事件。上游看到的信号是错的：它会以为需要排序，实际上只需要停止重投。诊断信息错了，排查方向就全错。

去重先行还有一个好处：重复投递不刷新 `lastAcceptedEventTime`，顺序游标只被真正处理过的事件推进。

```java
public enum OfferResult {
    ACCEPTED,
    REJECTED_OUT_OF_ORDER,     // eventTime 回退，P1 拒绝
    REJECTED_BAD_ATTRIBUTE,    // 属性类型不在白名单
    REJECTED_GATE,             // 未运行 / 停机中
    // 注：COUNT 窗口超限不在 OfferResult 里，它是规则级错误（4.4.4.1）
    REJECTED_LATE,             // P2 才有：迟到
    REJECTED_FULL              // P3 才有：队列满
}
```

**`REJECTED_OUT_OF_ORDER` 是 P1 最重要的返回值**：它把"引擎不支持乱序"从一句文档说明变成了可观测行为。上游看到它就知道要排序，而不是以为引擎静默吞了事件。

第 4 步返回 `ACCEPTED`（而非某个 REJECTED）的理由：重复投递是上游的正常行为，不该被当成错误；但要计 `CepError(DUPLICATE_DROPPED)`，便于观察重复率。

## 4.7 迁移矩阵（P1 子集）

| 当前 | EventArrived(推进) | EventArrived(无关·SKIP) | EventArrived(无关·STRICT) |
| --- | --- | --- | --- |
| CREATED | RUNNING | CREATED | EXPIRED |
| RUNNING | RUNNING / WAITING_EVENT / MATCHED | RUNNING | EXPIRED |
| WAITING_EVENT | WAITING_EVENT / MATCHED | WAITING_EVENT | EXPIRED |
| MATCHED | MATCHED | MATCHED | MATCHED |
| EXPIRED | — | — | — |

**删掉了 `InstanceExpired` 这一列**（Errata-2）：4.1 已规定 P1 只有 `EventArrived` 一种信号，`EXPIRED` 是 `step`/`start` 的**计算结果**，不是输入。矩阵里保留一列不存在的信号，等于让实现者去找"谁该发它"。

`—` 表示非法迁移：返回 `REJECTED`，产出 `CepError(ILLEGAL_TRANSITION)`，**期望值为 0**。

---

---

# 五、最小 API

## 5.1 两个扩展接口，一个门面

```java
// cep.api.spi —— 只有两个接口
public interface CepEngine {
    void start();
    void stop(Duration drainTimeout);

    void        registerRule(CepRule rule) throws CompileException;
    void        unregisterRule(String ruleId) throws RuleInUseException;   // 有活跃实例或 COUNT 状态时禁止
    OfferResult offer(Event event);
    void        tick(long nowEpochMillis);            // P1 为 no-op

    EngineStatus      status();
    PartitionSnapshot snapshot();
    void              restore(PartitionSnapshot snapshot) throws SnapshotException;
}

public interface ResultSink {
    void onMatch(MatchResult result);
    void onError(CepError error);
}

/** 引擎状态与内部计数快照（Errata-3：V0.1.3 引用了它却从未定义） */
public record EngineStatus(
    Lifecycle state,            // NEW / RUNNING / STOPPING / STOPPED / FAILED
    int  partitions,
    long instances,
    long countGroups,
    long pendingTimers,         // P1 恒为 0
    long acceptedEvents,
    long duplicateDropped,
    long outOfOrderRejected,
    long badAttributeRejected,
    long countWindowOverflow,
    long sinkErrorSuppressed,
    long missingField,
    long stateVersion
) {
    public enum Lifecycle { NEW, RUNNING, STOPPING, STOPPED, FAILED }
}
```

**`SnapshotCodec` 从 API 中删除（V0.1.2 修正了一处编译级错误）**：V0.1.1 把它放在 `cep.api.spi`，签名却是

```java
byte[] serialize(MutablePartitionContext ctx);         // ← MutablePartitionContext 在 cep-core，且包级可见
```

这要求 `cep-api` 反向依赖 `cep-core`，与 2.1 的"`cep-api` 只依赖 JDK"直接冲突；而 `MutablePartitionContext` 是包级可见的内部类，**这个接口根本无法编译**。

正确做法：**序列化是内核内部实现，不是扩展点。**

```
对外只暴露：PartitionSnapshot（int formatVersion, int partitionId, byte[] data）
内核内部：  PartitionCodec（package-private，core.state 包）
```

这与"等第二个真实使用者出现再抽接口"一致——P1 没有任何场景需要使用者替换序列化实现。等真出现（例如接入外部状态存储），再从 `PartitionSnapshot` 的字节格式派生 SPI。

**`PartitionCodec` 位于 `cep.core.internal`**（V0.1.3 在 2.2 写 `cep.core.codec`、在 5.1 写 `cep.core.state`，两处不一致，Errata-3 统一）。

`StateStore` / `CheckpointStore` / `Partitioner` / `Clock` / `MetricsSink` / `RuleRepository` **全部不定义**。

**那 `countWindowOverflow`、`sinkErrorSuppressed`、`missingField` 这些"指标"怎么读？**（Errata-3）P1 不提供 `MetricsSink`，它们只是内核内部的 `LongAdder` 计数。读取入口是 `CepEngine.status()` 返回的 `EngineStatus`（5.1 已定义，字段平铺）。**不要把它们写成"已对外提供的指标"**，那会让使用者以为可以接 Prometheus。

## 5.2 规则注册与恢复的先后顺序（V0.1 没写清）

V0.1 的用例是 `engine2.restore(0, snap)`，但没说 `engine2` 从哪里得到原来的编译产物——快照里只有 `(ruleId, version, checksum)` 引用，没有 `Matcher` 和 `ConditionPlan`。

V0.1.1 定为**强制顺序**：

```
① 调用方 registerRule(...) 逐条注册（可先于 restore）
② 引擎编译，建立注册表：Map<ruleId, Map<version, (CompiledRule, checksum)>>
③ 调用 restore(snapshot)
④ 结构校验（任一失败即拒绝，不尝试修复）：
     - formatVersion 与当前实现兼容？
     - snapshot.partitionId 与目标分区一致？
     - 数据长度字段与实际长度一致？
     - 头部校验和（CRC32 或 SHA-256 前 8 字节）匹配？
     - 反序列化过程完整消费了全部字节（无尾部垃圾）？
⑤ 规则校验（三步，Errata-5）：
     - 用当前已注册的全部规则计算 ruleSetFingerprint（按 (ruleId, version) 排序后哈希）
     - 与快照头部的 fingerprint 比对，不一致即失败
     - 快照里所有 activeRuleVersions 的 (ruleId, version) 都存在且 checksum 一致？
⑥ 全部通过 → 载入实例 / 计数窗口 / 去重窗口 / 各种游标与序号
     任一失败 → 抛 SnapshotException(具体原因)，产出 CepError(RULE_MISSING_ON_RESTORE 或 SNAPSHOT_CORRUPTED)，引擎停留 FAILED
```

三条推论，必须写进实现：

| 推论 | 说明 |
| --- | --- |
| `restore` 不自动注册规则 | 内核不持有规则来源（没有 `RuleRepository`），必须由调用方先注册 |
| `checksum` 是必需的 | 同一 `(ruleId, version)` 但定义被改过，静默加载会导致"状态按旧语义、行为按新语义" |
| **指纹覆盖全部注册规则，不只是有状态的**（Errata-5） | 只校验 `activeRuleVersions` 有漏洞：SIMPLE 不创建实例、不产生状态，它的版本根本不会出现在集合里。如果快照后新引擎把 `rule-A` 从 v1 换成 v2（同为 SIMPLE），旧校验会通过，但恢复后的行为已经变了 |
| 有活跃实例**或 COUNT 状态**时禁止注销 | V0.1.2 只检查了实例，漏了 COUNT：COUNT 不创建 `InstanceState`，但它的窗口状态同样引用着规则版本，直接注销会留下无归属的历史状态。检查两处后抛 `RuleInUseException`（用异常而不是 `false`，避免调用方只看日志才知道注销失败） |

`restore` 失败必须是**拒绝启动**，不允许"跳过坏实例继续跑"——那会让状态在不完整的前提下开始接受事件，比不启动更危险。

## 5.2.1 规则注册的生命周期（Errata-3 闭合）

V0.1.3 没说清"规则能不能在运行期加"，实现会有两种走法。P1 定死：

| 操作 | 时机 | 行为 |
| --- | --- | --- |
| `registerRule` | **仅 `start()` 之前** | 之后调用抛 `IllegalStateException`（`E_RULE_REGISTRATION_CLOSED`） |
| 替换同 `ruleId` 的版本 | **任何时刻都禁止** | `CompileException(E_RULE_VERSION_IMMUTABLE)`（3.4） |
| `restore` | `start()` 之前、规则全部注册之后 | 5.2 的六步校验；**成功后立即 `closeRegistration()`**（Errata-4） |
| `unregisterRule` | **运行期允许** | 检查实例与 COUNT 状态，占用则抛 `RuleInUseException` |

**`unregisterRule` 必须在 Core 有入口（Errata-4）**：Runtime 允许注销，但检查"是否有活跃实例 / COUNT 状态"必须看 Core 的内部状态，而 2.2.1 把实现类全划成 package-private——Runtime 既不该也**不能**直接改 Core 的规则表。因此 `PartitionProcessor` 上必须有 `unregisterRule(String)`，由 Core 完成：查规则存在 → 查实例 → 查 COUNT → 删除编译产物 → 重算 `ruleSetFingerprint`。

**`restore` 成功后必须关闭注册（Errata-4）**：否则调用方可以在 `restore` 与 `start` 之间再注册一条规则，此时快照里的 `ruleSetFingerprint` 已经与实际规则集不符，而恢复已经"成功"了——下一次快照会把这个不一致固化下来。

**为什么 `unregisterRule` 保留到运行期**：8.1 的用例 18b 要求"有 COUNT 状态时注销必须失败"，这是状态归属的最后一道闸。而"运行期新增规则"没有对应的必要性——它会让索引快照、`ruleSetFingerprint`、状态归属同时变复杂，P1 不做。

`PartitionProcessor` 因此**不需要** `registerRule` 方法：规则在构造时一次性传入，之后只减不增。

## 5.3 交付语义

| 项 | V0.1.1 承诺 | 不承诺 |
| --- | --- | --- |
| 匹配计算 | 每个被接受的事件按规则语义计算 | — |
| 结果生成 | 每次匹配产生**一个** `EmitMatch`；一条事件可产生**多个**（多规则命中、SEQUENCE 多实例） | 结果被持久化 |
| Sink 调用 | **尝试调用一次** | 自动重试、至少一次、恰好一次 |
| Sink 异常 | 捕获 → `CepError(SINK_ERROR)` → 分区继续 | 结果补偿 |
| `onMatch` 抛异常后剩余 Effect | **继续交付后续 Effect**，失败的那个不重试、不计入"已送达"。一条匹配失败不能连带丢弃同事件的其他匹配 |
| `onError` 自身再抛异常 | **吞掉并放弃本次诊断**（不得再抛给分区循环）。诊断通道不能成为新的故障源；实现上记一次 `sinkErrorSuppressed` 计数即可 | 保证诊断送达 |
| 幂等键 | 提供稳定的 `idempotencyKey` | 下游自动去重 |

**V0.1.1 是"尝试一次"（at-most-once）。** 这一点必须在 README 首屏写明，否则使用者会默认它可靠。

## 5.4 `CepError`

```java
public record CepError(Code code, String ruleId, int ruleVersion,
                       String partitionKey, String groupKey, String detail, long at) {

    public enum Code {
        // —— 输入级 ——
        OUT_OF_ORDER_REJECTED,     // P1：eventTime 回退
        BAD_ATTRIBUTE,             // P1：类型/边界不合规
        DUPLICATE_DROPPED,         // P1：去重命中（正常现象，仅观测）
        LATE_EVENT_DROPPED,        // P2

        // —— 规则级（事件仍被接受，仅该规则跳过）——
        RULE_EVAL_ERROR,           // P1
        WINDOW_OVERFLOW,           // P1：COUNT 队列超 maxWindowEventsPerGroup（4.4.4.1）
        INSTANCE_LIMIT_EXCEEDED,   // P1
        MISSING_GROUP_FIELD,       // P1：groupByField 缺失或为 null（4.5.6）
        BAD_GROUP_FIELD,           // P1：groupByField 类型不可用（4.5.6）
        ILLEGAL_TRANSITION,        // P1：期望值 0

        // —— 输出级 ——
        SINK_ERROR,                // P1

        // —— 持久化级 ——
        SNAPSHOT_FAILED,           // P1
        SNAPSHOT_CORRUPTED,        // P1：结构校验失败
        RULE_MISSING_ON_RESTORE    // P1：快照引用的规则版本不存在或 checksum 不符
    }
}
```

`groupKey` 字段承载规则级错误的分组（`WINDOW_OVERFLOW`、`MISSING_GROUP_FIELD`、`BAD_GROUP_FIELD`），非分组场景为 `null`（V0.1.3 用了 `groupKey` 却没说它在哪个字段）。

**`at` 的时间来源按错误类型固定**（否则同一类错误在不同实现里时间含义不同）：

| 错误类型 | `at` 取值 |
| --- | --- |
| 输入级（乱序、属性非法、重复） | 该事件的 `eventTime` |
| 规则级（求值错误、窗口溢出、分组非法） | 该事件的 `eventTime` |
| 输出级（`SINK_ERROR`） | 该匹配的 `matchedAt`（事件时间） |
| 持久化级（快照失败、恢复失败） | **不走 `onError`**：`snapshot()` / `restore()` 直接抛 `SnapshotException`（Errata-5 E4）。异常自带 `code`，时间戳由调用方在 catch 处自行记录——Core 不读时钟，也就没有资格填这个字段 |

`ILLEGAL_TRANSITION` 的期望值是 0。非 0 即缺陷，**让测试失败，不要当指标观察**。

**V0.1.2 的三处命名不一致已在 V0.1.3 统一**：恢复失败原名 `RESTORE_RULE_MISSING`（5.2）与 `RULE_MISSING_ON_RESTORE`（5.4）并存，现统一为后者；`WINDOW_OVERFLOW`、`MISSING_GROUP_FIELD`、`BAD_GROUP_FIELD` 三个在正文用过但枚举缺失，现补齐。

**分类要严格区分**：`OUT_OF_ORDER_REJECTED` / `BAD_ATTRIBUTE` 是"事件没被接受"；`RULE_EVAL_ERROR` / `WINDOW_OVERFLOW` 等是"事件被接受了，但某条规则没用它"。混淆这两类会让上游不知道该重试还是不该重试。

---

# 六、单机运行模型

## 6.1 Embedded：同步直执行（定死，不留两种语义）

V0.1 一边说"调用方线程、无队列"，一边配置里又有 `queueCapacityPerPartition`。V0.1.1 定死：

| 项 | Embedded 行为 |
| --- | --- |
| 线程 | 无（调用方线程） |
| 队列 | 无。给 `queueCapacity` 配置直接抛 `IllegalArgumentException` |
| 背压 | 不存在（上游速度 = 处理速度） |
| `offer` 返回 | `ACCEPTED` / `REJECTED_OUT_OF_ORDER` / `REJECTED_BAD_ATTRIBUTE` / `REJECTED_GATE` |
| Sink 调用 | 在 `offer` 返回前完成；**一条事件产生多个 `EmitMatch` 时按 Effect 顺序逐项调用**，不是每事件只调一次（Errata-2） |
| 分区数 | 1（`partitionKey` 不起作用，但 `MatchResult` 仍带它，便于未来迁移） |
| `stop(Duration)` | **立即停止，`drainTimeout` 不参与**（没有队列可排空）。保留参数是为了让 P3 的签名不变（Errata-2） |
| **线程安全** | **非线程安全。调用方负责串行化**（见下） |

### 6.1.1 并发契约（V0.1.3 明确）

"不创建线程"不等于"不会并发"。宿主可能从两个设备接入线程同时调 `offer`，而 `MutablePartitionContext`、`DedupWindow`、COUNT 队列、`InstanceIndex` 全是可变状态。

> **Embedded Engine 是单写者执行模型，非线程安全。**
> `offer` / `tick` / `registerRule` / `unregisterRule` / `snapshot` / `restore` **不允许并发调用**。
> **`ResultSink` 回调内不得重入调用同一个 Engine**（包括 `offer`）。

| 理由 | 说明 |
| --- | --- |
| 不加锁 | 内核保持零并发开销；锁一旦引入，"单写者"就失去意义 |
| 不重入 | Sink 在 `offer` 返回前被调用，此时状态正处在"本事件已应用、批次未结束"的中间点；重入会打乱输入顺序与输出顺序 |
| 可检测 | `offer` 入口用 **`AtomicReference<Thread>` + `compareAndSet(null, current)`**，`finally` 里 `set(null)`；发现并发或重入即抛 `IllegalStateException`。仅 debug 模式开启（Errata-2：普通 `boolean` 无法可靠检测两线程同时进入的竞争） |

需要并发接入时，由调用方在宿主侧串行化（单消费者队列），这正是 P3 的 `Worker` 要做的事——**把串行化外置到调用方，是 P1 保持精简的关键**。

```java
CepEngine engine = CepEngines.embedded()          // 返回 runtime 侧的装配器
        .rules(ruleList)
        .sink(mySink)
        .dedupCapacity(10_000)              // 必填
        .maxInstancesPerRule(1_000)         // 必填
        .maxWindowEventsPerGroup(50_000)    // 必填：每个 (rule,group) 队列上限
        .maxCountGroupsPerRule(500)         // 必填：每条规则的分组状态数上限
        .build();                            // 内部转换成 CoreConfig 再交给 DefaultPartitionProcessor
engine.start();

OfferResult r = engine.offer(event);        // 返回前已完成匹配与 Sink 调用
```

**没有 `.allowedLateness(...)`**：P1 不做水位，暴露它等于给使用者一个不生效的开关（11.3）。

## 6.2 `tick` 契约

| 项 | 规定 |
| --- | --- |
| P1 行为 | **no-op**（没有水位、没有定时器、没有窗口关闭） |
| 保留原因 | 让调用方代码在 P2 升级时不用改 |
| P2 行为 | 推进 DW、触发到期定时器、关闭到期窗口 |
| 幂等 | 同一 `now` 调两次，第二次无副作用 |

**P1 的 `tick` 在文档与 Javadoc 中必须标注 `@Deprecated(since="0.2", forRemoval=false)` 可读性意义上的 no-op**，避免使用者以为"调了 tick 时间就会推进"。

## 6.3 快照的安全点

```java
// 概念性伪代码：P1 单线程，没有 writeLock 这个对象
// P3 引入 Worker 后才需要真正的互斥；此处仅表达"快照必须发生在安全点"
PartitionSnapshot snapshot() {
    assertNotInProcess();                         // debug 断言，见 6.1.1
    return new PartitionSnapshot(formatVersion, partitionId, codec.serialize(context));
}
```

**V0.1.3 在这里写了 `synchronized (writeLock)`，容易让人以为 P1 有锁**。P1 是单写者、单线程模型（6.1.1），不存在锁；这段是"安全点"的概念表达，不是实现要求。

| 规则 | 说明 |
| --- | --- |
| 只能在安全点快照 | 不得在 `process` 中途、不得在批处理未完成时 |
| `restore` 只能在无活跃执行者时 | 否则会与在途信号竞争 |
| 快照期间拒绝新事件 | 返回 `REJECTED_GATE`（P1 单线程天然满足） |
| 序列化必须确定性 | 集合按 key 排序；字段顺序固定；禁 Java 原生序列化 |

**禁止 Java 原生序列化**（`Serializable` / `ObjectOutputStream`）：版本脆弱、体积大、跨 JDK 不兼容、有反序列化漏洞。手写二进制（varint + 长度前缀 + UTF-8），约 300 行。不引入 Protobuf/Avro——P1 不需要 schema 演进。

### 6.3.1 字节格式（Errata-2 固定为唯一实现）

V0.1.3 曾写"CRC32 或 SHA-256 前 8 字节"——**给了两种选择，就不是契约**。固定为 CRC32：

```
┌──────────────────────────────────────────────┐
│ 0..3    magic          "CEP1"（4B ASCII）     │
│ 4..7    formatVersion  int32                  │
│ 8..11   partitionId    int32                  │
│ 12..19  payloadLength  int64                  │
│ 20..23  payloadCrc32   uint32                 │
│ 24..    payload                               │
└──────────────────────────────────────────────┘
                                                头部 = 24 字节
```

**头部是 24 字节，不是 28**（Errata-4）：4+4+4+8+4 = 24。V0.1.3 在改成 4 字节 CRC 后忘了改偏移，正文里还写着"头部因此为 28 字节"，偏移表也停在 `20..27`。这种错误交给实现者自行判断，必然出现两套互不兼容的快照。

`payload` 内部按固定顺序写：

| # | 内容 | 编码 |
| --- | --- | --- |
| 1 | `ruleSetFingerprint` | 32B，SHA-256 原值 |
| 1b | `coreConfigFingerprint` | 32B（Errata-3）。输入 = 按序编码 `partitionId`、`dedupCapacity`、`maxInstancesPerRule`、`maxWindowEventsPerGroup`、`maxCountGroupsPerRule` 后 SHA-256 |
| 2 | `stateVersion` | int64 |
| 3 | `hasAcceptedEvent` | byte |
| 4 | `lastAcceptedEventTime` | int64 |
| 5 | `instanceSequence` | int64 |
| 6 | `instances` | **按 `instanceId` 字典序**；每项：`instanceId`(长度前缀 UTF-8) \| `ruleId` \| `ruleVersion`(int32) \| `ruleChecksum`(32B) \| **`partitionKey`** \| **`groupKey`** \| `startEventTime` \| `lastEventTime` \| `state`(byte) \| `stateVersion` \| `creationSeq` \| `patternLength`(int32) \| `patternState` |
| 7 | `counts` | **按 (ruleId, ruleVersion, ruleChecksum, groupKey) 字典序**；每项：键四元组 \| `lastEventTime` \| `queueLength`(int32) \| 逐个 `eventTime`(int64) |
| 8 | `dedup` | **保持 FIFO 插入顺序（顺序即语义，不能排序）**；`capacity` \| `entryCount` \| 逐项 (`partitionKey`,`eventId`,`eventTime`) |

**字节序与数值编码（Errata-3 固定）**：

| 项 | 规定 |
| --- | --- |
| 多字节整数 | **little-endian**（与 3.7 的幂等键一致） |
| `payloadCrc32` | **4 字节无符号**（`uint32`），头部合计 **24 字节** |
| 字符串 | UTF-8 + `u32le` 字节长度前缀 |
| 集合 | 显式写 `u32le` 元素个数，不依赖长度推算 |
| `varint` | **unsigned LEB128，且只接受最短编码**（`0x80 0x00` 这类冗余编码在反序列化时拒绝）。P1 的 `nextStepIndex` ≤ 16，实际只占 1 字节；固定为 LEB128 是为了将来放宽步数时不改格式 |

**三种哈希各司其职，不能混用**：

| 名称 | 用途 | 输入构造 |
| --- | --- | --- |
| 规则 `checksum` | 单条规则定义的内容校验 | 见下方 `RuleCanonicalEncoder` |
| `ruleSetFingerprint` | 全部注册规则的集合校验 | 见下：**必须带字段长度前缀**，不能直接拼接 |
| `payloadCrc32` | 快照字节完整性 | 仅 `payload` 区间 |

**单条规则的 `checksum` 也要有规范化编码（Errata-4）**：只写"规范化后的 `PatternDefinition`"等于没写——不同实现者会对同一规则算出不同 checksum，`ruleSetFingerprint` 随之全错，恢复时"规则未变"永远判不成立。

`RuleCanonicalEncoder`（在 `cep-api`，纯 JDK）：

| 项 | 编码 |
| --- | --- |
| 模式标签 | 1 字节：`1=SIMPLE` `2=COUNT` `3=SEQUENCE`（**不用 `enum.ordinal()`**，重排枚举会静默改 checksum） |
| `eventType` | `u32le(len)+utf8` |
| `ConditionExpr` | 递归：1 字节节点标签（`1=Compare 2=And 3=Or 4=Not 5=In`） + 各字段；`AND/OR` **保留子节点顺序**（短路语义依赖顺序）；`FieldPath` 用 `u32le(count)+逐段` |
| `Operator` | 1 字节固定编号（`EQ=1 … LE=6`），同样不用 `ordinal()` |
| `LiteralValue` | 1 字节标签 + 值；`NumLit` 见下，**不用 `toString()`** |
| `NumLit` 规范化 | `signum()==0 → BigDecimal.ZERO`；否则 `stripTrailingZeros()`。**先归一化再编码**——只编码 `scale + unscaled` 而不归一，`80` 与 `80.0` 仍会得到不同 checksum |
| `NumLit` 编码 | `i32le(scale)`（**有符号**，scale 可为负，如 `8E+1` 的 `-1`）+ `zigzag(unscaled)` 的 unsigned LEB128。precision ≤ 18 保证 `longValueExact()` 不溢出 |
| `NumLit` 边界 | precision ≤ 18、`abs(scale) ≤ 6`，构造时校验 |
| `size` / `threshold` / `triggerMode` / `mode` / `groupByField` | 按模式选择性写入；`groupByField` 为 `null` 时写 1 字节 `0` 标记 |
| `steps` | `u32le(count)` + 逐项（`name` + `eventType` + `where`），**保留顺序** |

字符串一律 UTF-8 + 长度前缀；Map 一律按 key 排序；整数一律 `u32le`/`u64le`。**只要这三条不破，checksum 就是跨 JVM、跨实现的。**

`ruleSetFingerprint` 的输入构造（**不能简单拼接**：`ruleId` 变长，不同字段边界会产生相同字节流）：

```
对每条规则按 (ruleId, version) 升序：
    u32le(len(ruleIdUtf8))  ||  ruleIdUtf8
    u32le(version)
    checksum 的 32 字节原始 SHA-256 值
整体再做 SHA-256，取 32 字节原值
```

**`ruleChecksum` 的两种表示必须区分**：对象模型里是**小写 64 位十六进制字符串**，二进制快照里是 **32 字节原始值**。序列化时解码、反序列化时重新编码，校验时比较字节而非字符串（避免大小写与前导零问题）。

**反序列化的拒绝规则**（任一命中即失败，不尝试修复）：魔数不符、`formatVersion` 不认识、`partitionId` 不符、`payloadLength` 与实际不符、CRC 不符、`instanceId` 重复、`CountKey` 重复、长度前缀超出剩余字节、`queueLength` 超过 `maxWindowEventsPerGroup`、尾部存在多余字节、**`coreConfigFingerprint` 与当前配置不符**。

**为什么要 `coreConfigFingerprint`（Errata-3）**：快照时 `dedupCapacity = 10000`、恢复时 100，去重保留期会突变；`maxInstancesPerRule` 从 1000 降到 100，后续事件的接收/拒绝结果也会变。**恢复后行为与不中断运行一致**这条承诺，光校验规则指纹不够，配置同样参与语义。

**外层 `PartitionSnapshot` 的 `formatVersion` / `partitionId` 与二进制头部必须相等**，restore 时任何不一致即拒绝——同一信息存两遍，必须规定哪个是权威（取二进制头部，外层仅作冗余校验）。

### 6.3.2 恢复必须"先构建、后提交"（Errata-2）

```
① 反序列化到一个全新的临时 context
② 结构校验（6.3.1 的拒绝规则）
③ 规则集指纹 + 配置指纹校验（5.2 第 ⑤ 步）
④ 重建派生索引：
     a. SEQUENCE 索引 A（groupKey + expectedEventType → instanceIds）
     b. SEQUENCE 索引 B（groupKey → instanceIds）
     c. COUNT 的 expiryIndex（TreeMap<expiry, TreeSet<groupKey>>）
⑤ 校验派生索引与主状态一致：每个活跃实例在 A、B 中各出现恰好一次；
   每个 CountState 在 expiryIndex 中恰好属于一个 bucket；计数相等
⑥ 全部通过 → 原子替换当前 context
   任一失败 → 抛异常，当前 context 保持不变
```

**`expiryIndex` 必须重建（Errata-4）**：4.4.7.2 说它不进快照（可由 `counts` 确定性重建），但 6.3.2 只写了重建 SEQUENCE 索引。漏掉它的后果很隐蔽——COUNT 队列恢复正确、分组数正确、SEQUENCE 也正常，只有**分组回收失效**：`expiryIndex` 为空时取不到 `firstKey()`，过期分组永远不被清理，最终又回到"配额被锁死"。

**派生索引一律重建、不存快照**。存了就要维护两份一致性，而它们本来就能从主状态推出来。

**不允许边反序列化边写正式状态**：中途失败会留下半重建的分区，比拒绝恢复更危险——它"看起来能用"，但缺实例或缺分组，后续行为无法预测。

---

# 七、P2 路线图（未冻结）

> **本章是路线图，不是可编码的规格。** P1 的接口与字段按本章的结论留位，但 P2 的算法与验收需要单独设计。

**V0.1.2 的重要更正**：V0.1.1 隐含了一个错误的假设——"P2 放开乱序 = 加一个 DW 和迟到判定"。**这不成立。**

```
P2 天真的做法：if (eventTime <= DW) dropLate(); else matcher.process(event);

到达顺序：A(2000)，B(1000)
两条都没超过 DW → 都交给 Matcher
→ SEQUENCE 仍会按到达顺序匹配成功，而事件时间上 B 在 A 之前
→ 错误匹配照旧发生
```

也就是说：**只要 Matcher 按到达顺序推进，加水位不改变任何匹配结果。** 要让乱序真正可用，必须动"喂给 Matcher 的顺序"，而不只是"决定丢弃哪些事件"。

P2 必须先选一条路：

| 方案 | 做法 | 代价 | 结论 |
| --- | --- | --- | --- |
| **A. 有界重排缓冲** | 事件先进缓冲，按 `eventTime` 排序后再喂 Matcher；同时间戳按输入序号稳定 | 需要一个"缓冲释放水位"，它与 DW 不是同一个东西；缓冲容量与溢出策略要定 | 唯一能让 SEQUENCE 支持乱序的路 |
| **B. P2 不放开的 SEQUENCE** | 只有对乱序不敏感的模式（SIMPLE、以及"按事件时间分桶"的 COUNT）享受水位与迟到策略；SEQUENCE 仍要求非递减 | SEQUENCE 的乱序能力继续缺失 | P2 的最小代价路线 |

**如果选 A，就要重新引入一个"缓冲释放水位"**——这正是 V0.1.1 删掉的 `PW`。删除 `PW` 的理由是"它没有独立语义"，那个判断在**没有重排缓冲**时成立；一旦有了缓冲，它的语义就回来了：

```
DW：此时间点之前的数据已足够完整，可做最终判定（业务语义）
PW：此时间点之前的事件已经从缓冲区释放完毕（调度语义）
PW >= DW 不再成立，两者关系由缓冲容量决定
```

因此本章的正确表述是：**P1 不需要 PW（因为不需要缓冲）；P2 若选方案 A，PW 会以真实语义回归。** 这不是"留个字段备用"，而是"到期再引入"。

**结论：P2 不是"P1 + DW"，而是"P1 + 一个排序/缓冲层"。** 这一章只固定 P1 必须留出的接口位（7.5），其余待 P2 单独立项。

## 7.1 DW 留位，PW 待缓冲出现后再引入

V0.1 保留了 `PW`，但算法里只有 `PW = max(PW, DW)`——它没有独立语义，也没有重排缓冲可释放。这是"为了延续上一代双水位而保留的字段"。

V0.1.1 决定：

> **P2 只实现 DW。** 等真正引入重排缓冲、且存在"独立于最终判定的缓冲释放需求"时，再引入 PW。

`MutablePartitionContext` 里**保留 `decisionWatermark` 字段**（P1 恒为 `NOT_INITIALIZED`，为 P2 留位）；**P1 不引入 `processingWatermark`**。
理由见上：没有重排缓冲时它没有独立语义；P2 若选方案 A，再以真实语义引入。

## 7.2 迟到与定时器用**同一个闭区间边界**

V0.1 的定义：

```
迟到：eventTime <  DW
定时器可触发：deadline <= DW
```

这会冲突。设 `DW = 1000`、ABSENCE 的 `deadline = 1000`：

1. 定时器允许触发 → 判定"缺失"，告警。
2. 随后到达 `eventTime = 1000` 的目标事件 → 因严格小于，不算迟到，被接受。

同一条时间边界上出现"已确认缺失"与"事件仍被接受"两个互斥动作。

V0.1.1 统一为**闭区间**：

```
DW = T 表示：时间戳 <= T 的事件已经完整
isLate       = event.eventTime() <= DW
timerCanFire = timer.deadline()    <= DW
```

两者同一边界，不可能再出现上述冲突。

## 7.3 DW 的不变量与初始状态

V0.1 写了两条互相矛盾的不变量：`DW <= maxSeen` 与 `idleAnchor <= maxSeen + idleTimeout`。修正为：

| 场景 | 不变量 |
| --- | --- |
| 非空闲推进 | `DW <= maxSeen` |
| 空闲推进 | `DW <= maxSeen + idleTimeout` |
| 统一写法 | **`DW <= maxSeen + idleTimeout`（恒成立）** |

**初始状态**：分区未收到任何事件时，`DW = NOT_INITIALIZED`（用哨兵或 `OptionalLong`）。不得因为"系统启动已超过 `idleTimeout`"就推进一个没有任何事件的分区——那会让新建引擎的第一条事件直接被判迟到。

## 7.4 空闲推进是策略，不是事实

```java
public enum IdleAdvancePolicy {
    DISABLED,          // 默认：不按墙钟推进事件时间
    BOUNDED            // 启用：按静默时长有界外推
}
```

`BOUNDED` 的算法：

```
if (now - lastArrival > idleTimeout) {
    idleAnchor = min( maxSeen + (now - lastArrival - idleTimeout),
                      maxSeen + idleTimeout )
    DW = max(DW, idleAnchor)
}
```

**它隐含一个业务假设**：设备事件时间在静默期间与本机墙钟同速前进。这个假设在下列情形不成立：

- 设备休眠 / 时钟停止
- 设备校时后回拨
- 断网后积压事件批量上传
- 设备时间本身偏差较大

因此：

| 要求 | 说明 |
| --- | --- |
| 默认 `DISABLED` | 不配置就不自动推进 |
| 命名体现假设 | `BoundedIdleAdvancePolicy`，不用 `idleAdvance` 这种中性词 |
| 影响必须写明 | 启用后 ABSENCE 可能"认为缺失事件不会再来了"，这是业务决策 |
| 配置项进 README | 与"迟到容忍度"一起作为时间语义的两个必选项 |

**没有它 ABSENCE 会永不触发**（设备沉默 → 水位冻结）。所以它是必需品，但必须让使用者明确接受，不能默认打开。

## 7.5 `processingTime` 的注入

V0.1 删了 `Clock` SPI，但算法里又用 `clock.now()` 更新 `lastArrival`——矛盾。V0.1.1 从签名解决：

```java
ProcessResult process(InstanceSignal signal, long processingTime);
```

- `processingTime` 由 `Runtime` 传入（P1 传 `0L` 即可，因为不用它）。
- 内核**永不调用** `System.currentTimeMillis()`。
- 虚拟时钟测试只需控制 `processingTime` 序列，确定性自然成立。

---

# 八、分阶段实施与验收

## 8.1 P1 验收用例（必须全绿）

| # | 场景 | 期望 |
| --- | --- | --- |
| 1 | SIMPLE 命中 | 1 个 `EmitMatch`，`idempotencyKey` 稳定 |
| 2 | SIMPLE 不命中 | 0 输出 |
| 3 | 属性缺失 | 条件 `false`，无异常，无输出 |
| 4 | 属性为 `null` | 同 3 |
| 属性含 `null` 值（非 key） | 规范化不抛 NPE，条件按 `null` 语义求值（不能用 `Map.copyOf`） |
| 5 | 数值混类型：`Integer(85)` 与 `BigDecimal(80)` 比较 | 与同类型比较结果一致 |
| 6 | COUNT 阈值 3：3 次 | 第 3 次触发 1 次 |
| 7 | COUNT 阈值 3：第 4、5 次 | **不再触发**（`ON_TRANSITION`） |
| 8 | COUNT 左边界：`t-size` 上的事件 | **计入**（闭区间） |
| 9 | COUNT 左边界外：`t-size-1` 的事件 | 不计入 |
| 10 | SEQUENCE A→B→C 顺序到达 | 1 个 `EmitMatch` |
| 11 | SEQUENCE A→C，`SKIP_UNMATCHED` | 实例仍等待 B，无输出 |
| 12 | SEQUENCE A→C，`STRICT` | 实例 `EXPIRED`，无输出 |
| 13 | 同一事件推进两个实例 | 两个实例都推进；输出顺序按 `creationSeq` 递增，两次运行的字节一致 |
| 13b | 规则 `A → A`，一条 A 事件 | 旧实例前进到第 2 步；本事件新建的实例**停留在第 1 步**（不得在同事件内再前进） |
| 13c | `STRICT` 模式，实例等 B 时来了 C | 实例 `EXPIRED`（验证索引 B 生效；只查索引 A 会漏掉） |
| 14 | `eventTime` 回退 | `REJECTED_OUT_OF_ORDER`，状态不变 |
| 15 | 同 `(partitionKey, eventId)` 重复投递 | 第二次不处理，`DUPLICATE_DROPPED` 计数 +1 |
| 15b | 不同 `partitionKey`、相同 `eventId` | **两条都正常处理**（去重键含 `partitionKey`） |
| 15c | E1(1000)→E2(2000)→重投 E1(1000) | `ACCEPTED` + `DUPLICATE_DROPPED`，**不是** `REJECTED_OUT_OF_ORDER` |
| 16 | 去重容量溢出后，用**与当前最大时间相同**的 eventTime 重投旧 ID | **会被再次处理**（验证"有界去重"的边界）。注意不能用原始 eventTime，否则先被乱序检查拦掉，测不到去重 |
| 17 | 快照 → 恢复 → 继续喂 | 与不中断的结果一致 |
| 17b | 快照后修改 `data()[0]` | 恢复出来的状态**不受影响**（深拷贝生效） |
| 17c | 恢复后投一条 `eventTime` 略小于快照中 `lastAcceptedEventTime` 的事件 | `REJECTED_OUT_OF_ORDER`（该游标进了快照） |
| 17d | 恢复后同一实例继续推进 | 实例的 `instanceId` 与 `creationSeq` 不变；`occurrence` 仍为 0（4.5.8） |
| 18 | 恢复时缺少规则版本 | `SnapshotException(RULE_MISSING_ON_RESTORE)`，引擎 `FAILED` |
| 18b | 有 COUNT 窗口状态时注销规则 | `RuleInUseException`（验证 5.2 的两处检查） |
| 19 | 对拍 `ordered()` 10 万条 | 差异 0（比对输出 + 状态 + 快照字节） |

第 16 条**故意测"会重复处理"**——把已知边界做成用例，比藏起来强。

## 8.1.1 P1 的开发顺序（按依赖排，每步接对拍）

| 步 | 内容 | 完成标志 |
| --- | --- | --- |
| 1 | 基础模型与输入规范化：`Event`/`NormalizedEvent`/`PatternDefinition`/`ConditionExpr`/`Immutables`/`PartitionCodec` | 判据 1 通过（空转引擎能快照/恢复）；3.2.1 的边界用例全绿 |
| 2 | `SIMPLE` + `ReferenceMatcher`（只实现 SIMPLE 部分） | 用例 1~5、15、15b、15c 全绿；对拍 1 万条 |
| 3 | `COUNT` + Reference 补 COUNT | 用例 6~9、16 全绿；含闭区间、`before/after` 转换、超限规则级跳过 |
| 4 | `SEQUENCE` + Reference 补 SEQUENCE | 用例 10~13c 全绿；含两索引、`STRICT`、确定性顺序、`A→A` |
| 5 | 完整恢复与随机对拍 | 用例 17~19 全绿；10 万条 ordered 流，输出 + 实例 + 窗口 + 快照字节全等 |

**为什么每步都接对拍**：三个 Matcher 一次写完再对拍，差异会混在一起，定位成本是分段做的数倍。SIMPLE 只有条件求值，最容易验证；先把它钉住，后两个的差异才有干净的基线。

## 8.2 P2 验收用例

| # | 场景 | 期望 |
| --- | --- | --- |
| 1 | `allowedLateness=5s`，迟到 4s | 正常处理 |
| 2 | 迟到 5s（等于 DW） | `LATE_EVENT_DROPPED`（**闭区间**，7.2） |
| 3 | 迟到 6s | `LATE_EVENT_DROPPED` |
| 4 | 设备静默 > `idleTimeout`（`BOUNDED`） | DW 推进；ABSENCE 在预期时刻触发 |
| 5 | 静默 1 小时后恢复 | DW 最多领先 `maxSeen + idleTimeout`；恢复事件不全判迟到 |
| 6 | `eventTime > DW` 的正常事件 | **正常处理，绝不 DEFERRED**（V0.1 的 bug，必须守住） |
| 7 | 定时器到期但 `deadline > DW` | DEFERRED，不改状态，下次 tick 再判 |
| 8 | `deadline == DW` 的 ABSENCE + 随后 `eventTime == DW` 的事件 | **不允许同时发生**（7.2 的闭区间保证） |
| 9 | `IdleAdvancePolicy.DISABLED` 且设备静默 | DW 不推进，ABSENCE **不触发**（预期行为） |
| 10 | 无事件的空分区，启动 1 小时后 | DW 仍为 `NOT_INITIALIZED`，首条事件不被判迟到 |

## 8.3 P3 验收

| # | 场景 | 期望 |
| --- | --- | --- |
| 1 | 8 分区、4 Worker、1 万 TPS | 稳定，P99 可测 |
| 2 | 同 `partitionKey` 高并发投递 | 无并发处理（计数器断言） |
| 3 | 分区异常注入 | `finally` 复位 `scheduled`，30s 巡检可发现停摆 |
| 4 | 快照期间投递 | `REJECTED_GATE`，不产生撕裂快照 |
| 5 | 长稳 1 小时 | 实例数不增长 |

---

# 九、测试策略

## 9.1 两个事件流生成器（P1 必须区分）

```java
// cep-test
public final class RandomStreams {
    /** 事件时间非递减，P1 唯一合法输入 */
    public static List<Event> ordered(int n, long seed);

    /** 乱序，仅用于 P2 的时间语义测试 */
    public static List<Event> outOfOrder(int n, double disorderRatio, long seed);
}
```

V0.1 只写 `uniform(100_000, seed)`，无法区分"实现缺陷"与"输入超出 P1 支持范围"。`ordered()` 用于对拍，`outOfOrder()` 在 P1 **应当产生 `REJECTED_OUT_OF_ORDER`**，这本身也是 P1 的用例。

## 9.2 对拍必须比状态，不只比输出

| 比较项 | 目的 |
| --- | --- |
| `MatchResult` 数量 | 漏匹配 / 重复匹配 |
| `MatchResult` 内容（含 `bindings`） | 匹配字段与触发事件是否正确 |
| `MatchResult` 顺序 | 执行顺序 |
| 实例数量与 `state` | SEQUENCE 生命周期 |
| COUNT 窗口计数 | 边界事件与计数 |
| **`snapshot().data()` 字节** | 状态序列化确定性 |

**两类测试必须分开，不能混成一种（Errata-2）**：

| 类别 | 目的 | 做法 |
| --- | --- | --- |
| **A. 生产快照确定性** | 同一输入必得同一快照 | `Engine A` → snapshot A；`Engine B`（同输入）→ snapshot B；断言 `A.data == B.data` |
| **B. 参考实现对拍** | 语义正确 | `Engine` 输出 / 状态 vs `ReferenceMatcher` 输出 / 状态 |

**B 类不得让 `ReferenceMatcher` 调用生产的 `PartitionCodec` 来生成期望状态**。否则"生产序列化错误"与"参考实现"会共用同一个错误，对拍就失去了独立验证的意义。参考实现用自己的**状态投影**（`Map<String,Object>` 之类的朴素结构）做比较，不经过生产的字节格式。

### 9.2.1 对拍失败必须输出最小反例（Errata-2）

10 万条随机流出现差异后，只给一个 seed 是没法定位的。要求实现**失败序列缩减**（delta debugging）：

```
输入：失败的事件序列 + 失败的规则集
过程：二分/逐段删除，反复重跑，直到无法再缩减
输出：
  - 最小规则定义（JSON）
  - 最小事件序列（逐条 eventTime / eventId / attributes）
  - 预期结果 / 实际结果
  - 首次状态分歧点（第几条事件、哪个实例或分组、字段级 diff）
```

这一步加起来约 100 行代码，但它把"10 万条里有一条不对"变成"3 条事件就复现"，是后续所有调试的基础设施。

只比输出会出现"输出暂时一致、内部状态已不同，继续喂事件才分歧"的情况——那时已经很难定位了。

## 9.3 必须为 0 的指标

| 指标 | 期望 | 非 0 时 |
| --- | --- | --- |
| `ILLEGAL_TRANSITION` | 0 | 测试失败 |
| 对拍差异 | 0 | 测试失败 |
| 快照 `roundTrip` 字节差 | 0 | 测试失败 |

### 9.3.1 P1 必须进 CI 的四条硬门禁

第七轮评审要求"完成 P1 前至少让这四项成为 CI 测试"。它们不是普通用例，是**阻断合并**的：

| # | 门禁 | 断言方式 |
| --- | --- | --- |
| 1 | COUNT 超限时该规则状态**完全不变**，其他规则正常处理 | 同一事件匹配 `SIMPLE` + `COUNT(满)`；断言 `SIMPLE` 产出 1 个 `EmitMatch`、`COUNT` 的队列字节与触发前逐字节相同、`counts` 分组数不变；再断言"若先清理后超限"的旧实现会失败 |
| 2 | SEQUENCE 多实例匹配顺序固定，**终态实例被彻底回收** | 一条事件推进 3 个实例，断言输出顺序 = `creationSeq` 升序；终态后断言 `instances` 中无该 `instanceId`、两个索引均无残留；连续 10 万次序列后 `instances.size()` 回到基线 |
| 3 | 快照恢复前后**规则集指纹**一致、状态字节一致 | 快照 → 换一个"把 SIMPLE 规则从 v1 改成 v2"的引擎 → `restore` 必须失败（`RULE_MISSING_ON_RESTORE`）；用同一规则集则字节完全相等 |
| 4 | `cep-api` / `cep-core` / `cep-runtime` **分别独立编译**，依赖方向检查通过 | 三个模块各自 `mvn -pl ... compile`；ArchUnit 断言 `api` 不依赖 `core`，`core` 不依赖 `runtime` |
| 5 | **SEQUENCE 起始实例创建** | A→B、A→A 两条规则各跑一遍：断言 A→A 下"旧实例进第 2 步、新实例停在第 1 步"；断言新实例未参与本事件的候选集 |
| 6 | **COUNT 分组过期回收** | 500 个分组静默后事件时间推进超过 `size`；断言 501 号新分组能建立，且 500 个旧分组已删除、`CountState` 数回落到 1 |
| 7 | **COUNT 超限不补算** | 超限事件被接受且只跳过该规则；用同一 `eventId` 重投命中去重、不重新执行；用**新** `eventId` 且时间在窗口外时才正常进入 |
| 8 | **三种模式的 `occurrence`** | SIMPLE / COUNT / SEQUENCE 断言 `occurrence == 0`；恢复前后一致；幂等键随 `triggerEventId` 变化 |
| 9 | **快照恶意输入** | 非法长度、重复 `instanceId`、错误 CRC、错误指纹、尾部垃圾 → 全部 `SnapshotException`，且**当前 context 字节不变**（6.3.2） |
| 11 | **COUNT 回收不依赖 eventType 匹配** | 500 个分组过期后，投一条**不属于该规则 eventType** 的事件；断言旧分组已被清理（4.4.7.3 第 4 行：不匹配时也允许单独提交回收） |
| 12 | **COUNT 超限仍推进分区 stateVersion** | 超限事件前后对比 `snapshot()` 中的分区 `stateVersion`，必须 +1；同时该规则队列字节不变 |
| 13 | **闭区间左边界不被回收** | `lastEventTime + size == t` 时分组的队列必须保留，且该事件仍被计入窗口；`+1ms` 后才允许回收 |
| 10 | **并发与重入检测** | debug 模式：两线程并发 `offer`、Sink 回调内重入 `offer` → 均抛 `IllegalStateException`；非 debug 模式不检测（明确不保证并发安全） |

第 4 条是这轮新增的、也是最容易被跳过的一条：前三轮的 `SnapshotCodec`、`Immutables`、`CoreConfig`、以及这轮的 `EvalResult` 残留与**子包包级可见性**，全是"文档自洽、代码编译不过"。**模块能独立编译比文档写得多漂亮都重要。**

第 5~10 条对应 Errata-2 补上的六处语义，每条都能在功能测试全绿之后才暴露，所以必须做成门禁而不是普通用例。

---

# 十、风险清单

| # | 风险 | 影响 | 应对 |
| --- | --- | --- | --- |
| R1 | `eventTime` 非递减约束在真实 IoT 数据上冲突 | 上游大量 `REJECTED_OUT_OF_ORDER` | P1 先用它换正确性；README 写明需要上游排序；P2 用重排缓冲解决 |
| R2 | `BigDecimal` 比较的分配开销 | P99 偏高 | P1 接受；P2 换定点 `long` + 声明 scale |
| R3 | `patternState` 用 `byte[]` 带来编解码开销 | 每次事件多次序列化 | 先换取"状态演进不破坏外层"；超出预算再换类型化子类 |
| R4 | COUNT 用时间戳队列，内存随窗口内事件数线性增长 | 大窗口 + 高频时内存高 | 设 `maxWindowEvents`，超限拒绝 + 告警；P2 再评估分桶 |
| R5 | SEQUENCE 的 `ALL_MATCHING` 在实例密集时放大 | 一条事件推进 N 个实例，输出与 CPU 放大 | 只靠 `maxInstancesPerRule` 兜底。**不提供 `LATEST_ONLY`**——它是语义变更（改变匹配结果），不是限流手段（4.5.2） |
| R6 | 有界去重会在容量边界产生"重复处理" | 下游收到重复 | 用例 16 显式覆盖；README 写明需上游兜底 |
| R7 | 门禁与边界（7.2 的闭区间）只是代码里一条 `if`，后续改动易绕过 | 时间语义回归 | 不变量写成 `assert`；8.2 的用例 6/8 进 CI 门禁 |

---

# 十一、修订记录（V0.1 → V0.1.3）

## 11.1 P0 修正（7 项）

| # | V0.1 的问题 | V0.1.1 的处理 | 位置 |
| --- | --- | --- | --- |
| 1 | COUNT 声称"乱序不会算错"，但 A(10000)/C(12000)/B(11000) 的例子会漏掉"3 条"的窗口；触发语义未定义 | 强制 `eventTime` 非递减 + 时间戳队列精确窗口 + `TriggerMode` 三选一（P1 只实现 `ON_TRANSITION`） | 4.4、4.6 |
| 2 | SEQUENCE 的 B 该交给哪个实例未定义；`EventArrived` 的 `instanceId` 无法填 | 新增 `(ruleId, version, groupKey, expectedEventType) → instanceIds` 索引 + `advancePolicy` + `mode` 确切行为表 | 4.5 |
| 3 | `PartitionState` 深不可变与内部可变 Map 自相矛盾 | 拆为 `MutablePartitionContext`（内部可变，单写者）+ `PartitionSnapshot`（对外深不可变字节） | 3.6 |
| 4 | `process(InstanceSignal)` 不接 `state`，不是纯函数却声称是 | 分层契约：`PartitionProcessor` 有状态但确定性；`PatternMatcher.step(state,...)` 才是纯函数 | 4.2 |
| 5 | `dedupSeen` 无保留期限 | 有界 FIFO（V0.1.2 已把 LRU 改为 FIFO，11.1 此处措辞滞后），语义写明"超过 N 不保证去重"，并做成用例 16 | 3.8 |
| 6 | `CepRule.source()` 是字符串，与"解析由调用方负责"矛盾 | `CepRule(ruleId, version, PatternDefinition)`，JSON 解析移出内核 | 3.4 |
| 7 | 条件表达式语义（缺失/null/数值类型/字符串比较）未定义 | 新增 3.3 语义表，逐条冻结 | 3.3 |

## 11.2 P1 修正（5 项）

| # | 问题 | 处理 |
| --- | --- | --- |
| 8 | 恢复时规则版本从哪来未定义 | 5.2 强制顺序：先 `registerRule` → `restore` 校验 `activeRuleVersions` 与 `checksum`；缺失即 `FAILED` |
| 9 | `attributes` 可能被外部改写 | 3.1 `offer()` 时规范化 + 3.2 类型白名单 + 深拷贝 |
| 10 | 幂等键用 `\|` 拼接会碰撞 | 3.7 改长度前缀 + 固定 UTF-8/小端/SHA-256 |
| 11 | 事件时间乱序时 SEQUENCE 会"错误匹配" | 4.5.3 承认 V0.1 表述错误；用非递减约束保证到达顺序 ≡ 事件时间顺序 |
| 12 | P1 示例暴露 `allowedLateness`（不生效） | 6.1 删除；「配了不生效」列入 1.2 一票否决项 |

## 11.3 P2 提前修正（5 项）

| # | 问题 | 处理 |
| --- | --- | --- |
| 13 | `DW <= maxSeen` 与 `idleAnchor <= maxSeen + idleTimeout` 矛盾 | 7.3 统一为 `DW <= maxSeen + idleTimeout`；无事件分区保持 `NOT_INITIALIZED` |
| 14 | `PW` 只跟着 `DW` 走，没有独立语义 | 7.1 删除 PW，等重排缓冲真实存在再引入 |
| 15 | 迟到用严格小于、定时器用小于等于，边界冲突 | 7.2 统一为闭区间：`isLate = eventTime <= DW`，`timerCanFire = deadline <= DW` |
| 16 | `idleAnchor` 是业务假设却当事实 | 7.4 改 `IdleAdvancePolicy`，默认 `DISABLED`；`BOUNDED` 需显式开启 |
| 17 | 删除 `Clock` SPI 后 Core 仍要读时间 | 7.5 `process(signal, processingTime)`，内核永不读系统时钟 |

## 11.4 结构变化（无新增章节）

| 变化 | 原因 |
| --- | --- |
| 章节顺序：时间语义从第 4 章后移到第 7 章 | P1 没有水位，把时间语义放前面会让读者以为 P1 就要实现 |
| 新增 3.3 条件语义表、4.4.2 触发语义、4.5.1 实例索引、5.2 恢复顺序 | 都是"填补已存在章节的空洞"，不是新章节 |
| 删除 `PartitionState` 类型 | 由 `MutablePartitionContext` + `PartitionSnapshot` 替代 |

---

## 11.5 V0.1.1 → V0.1.2 修订（第六轮评审）

### 8 项 P0

| # | 问题 | 性质 | 处理 |
| --- | --- | --- | --- |
| 1 | `SnapshotCodec` 在 `cep-api` 却引用 `cep-core` 的包级可见 `MutablePartitionContext` | **编译层面就不成立** | 从 API 删除，序列化改为 core 内部 `PartitionCodec`；对外只留 `PartitionSnapshot` |
| 2 | `CountDefinition` 保留 `slide`，但算法每条事件都求值，`slide` 不参与任何判断 | 参数空转 | 删除 `WindowSpec`/`slide`，改 `Duration size`；明确"每条事件都是右边界" |
| 3 | 去重检查排在乱序检查之后 | 诊断信息错误 | 4.6 调整顺序：去重先行；重投旧事件不再误报 `REJECTED_OUT_OF_ORDER` |
| 3b | 去重键只有 `eventId` | 跨设备误删 | 改 `(partitionKey, eventId)` |
| 3c | 去重淘汰用 `accessOrder=true`（LRU） | 重投可延长保留期 | 改插入顺序 FIFO；命中不刷新 |
| 4 | `STRICT` 语义与索引不匹配：等 B 的实例挂 `expectedEventType=B`，事件 C 查不到它 | **静默语义错误** | 新增索引 B `(ruleId, version, groupKey) → instances`；`STRICT` 查全集 |
| 5 | 一个 `PatternMatcher` 无法承载三种模式（SIMPLE 无实例、COUNT 是分组窗口） | 接口错配 | 拆三个入口（`SimpleEvaluator`/`CountEvaluator`/`SequenceEvaluator`）；统一契约不统一类型 |
| 6 | `PartitionSnapshot` 的 `byte[]` 未防御性复制 | 快照可被外部改写 | 构造与取值都 `clone()` |
| 7 | COUNT 状态键 `(ruleId, groupKey)` 未绑版本 | 规则升级后新旧窗口混用 | 键加 `ruleVersion` + `checksum`；P1 另用"运行期禁止替换 ruleId"从源头规避 |

### 5 项 P1 细节

| # | 问题 | 处理 |
| --- | --- | --- |
| 8 | SEQUENCE 未定义实例处理顺序、`instanceId` 生成 | 4.5.2 四条确定性规则（`creationSeq` 排序、冻结候选集、`A→A` 不二次推进、规则字典序）；ID = `partitionId-creationSeq`，序号进快照 |
| 9 | `groupByField` 取值语义缺失 | 4.5.6 规范化表（类型前缀、缺失/null/非标量各有处理） |
| 10 | COUNT 窗口容量只在风险表 | 4.4.4 新增必填 `maxWindowEventsPerRule`（V0.1.3 改名 `...PerGroup`）+ `REJECTED_WINDOW_OVERFLOW`（V0.1.3 改为规则级）+ 4.4.5 `bindings` 固定字段 |
| 11 | 未实现选项在运行期才抛异常 | 3.4 改编译期拒绝（`E_UNSUPPORTED_TRIGGER_MODE` 等） |
| 12 | 快照缺 `lastAcceptedEventTime`、去重顺序、实例序号 | 3.6.1 新增"必须保存的状态"清单 + 判定原则（能确定性重建的不存） |

### 7 项实现细节

| # | 问题 | 处理 |
| --- | --- | --- |
| 13 | `Map.copyOf()` 不接受 null 值 | 3.2 改自写不可变包装；禁止 null key |
| 14 | 字符串"逐码点比较"与 `String.compareTo`（UTF-16 code unit）不同 | 3.3 明确固定为 `String.compareTo` 语义 |
| 15 | `Float` 经 `double` 转换引入浮点尾巴 | 3.2 改 `Float.toString()` 再转 `BigDecimal` |
| 16 | `SequenceDefinition` 无 `advancePolicy` 字段，R5 又提 `LATEST_ONLY` | 4.5.2 删除该策略（语义变更而非性能开关），P1 只有 `ALL_MATCHING` |
| 17 | 单机限制未前置说明 | 1.1.1 新增"非递减是引擎级、不是设备级"与"有界去重"两条 README 必读 |

### P2 降级

| 变化 | 说明 |
| --- | --- |
| 第 7 章从"规格"降级为"路线图" | 原以为"放开乱序 = 加 DW"，实际必须引入排序/缓冲层，否则 SEQUENCE 仍按到达顺序误匹配 |
| 记录方案 A / B | A：有界重排缓冲（PW 以真实语义回归）；B：P2 不放开的 SEQUENCE |
| 明确 P2 需单独立项 | 本章只固定 P1 要留的接口位（`decisionWatermark` 字段、`processingTime` 参数） |

## 11.6 V0.1.2 → V0.1.3 修订（第七轮评审，P1 冻结）

### 5 项 P0 级契约

| # | 问题 | 处理 |
| --- | --- | --- |
| 1 | `REJECTED_WINDOW_OVERFLOW` 破坏事件原子性：事件匹配三条规则，A 已产出、B 已更新、C 要求整条拒绝 | 改为**规则级拒绝**（4.4.4.1）：事件正常接受，超限的 COUNT 规则跳过、状态不变，产出 `CepError(WINDOW_OVERFLOW)`；删除该 `OfferResult` 值 |
| 2 | `ON_TRANSITION` 未定义"由低到高"的比较基准 | 4.4.1 固定七步（V0.1.3 后扩为"先算候选再提交"）：清理候选 → `beforeCount` → 容量/分组检查 → 提交 → 比较；`where=false` 仍执行清理 |
| 3 | `EvalResult(Object nextState)` 让类型检查失效 | 拆 `SimpleResult` / `CountResult(CountState)` / `SequenceResult(InstanceState)` |
| 4 | `InstanceState.patternState` 只写了"进出都 clone"，代码没有 | 3.5 补 compact constructor + 覆写访问器 |
| 5 | `dedupCapacity` 注释写"默认 10_000"，正文要求必填 | 注释改为"必须由配置显式提供" |

### 6 项内部不一致

| # | 冲突 | 处理 |
| --- | --- | --- |
| 6 | 3.4 要求编译期拒绝，4.4.2 仍写运行期抛 `UnsupportedOperationException` | 统一编译期 `E_UNSUPPORTED_TRIGGER_MODE` |
| 7 | R5 仍建议"可配 `LATEST_ONLY`" | 删除该建议，注明是语义变更不是限流 |
| 8 | `WINDOW_OVERFLOW` / `MISSING_GROUP_FIELD` / `BAD_GROUP_FIELD` 用过但枚举缺失 | 5.4 补齐并分四类 |
| 9 | `RESTORE_RULE_MISSING` 与 `RULE_MISSING_ON_RESTORE` 并存 | 统一为后者 |
| 10 | `triggerMode` / `mode` 写着"默认"，但 record 要求传参 | 3.4 明确"record 无默认值，默认值只在 `Rules.*` 工厂入口" |
| 11 | `maxWindowEventsPerRule` 是"每规则总数"还是"每分组上限"未定 | 改名 `maxWindowEventsPerGroup`，明确是**每队列上限** |

### 4 项长期隐患

| # | 问题 | 处理 |
| --- | --- | --- |
| 12 | COUNT 的 `CountState` 随 `partitionKey` 增多无限累积 | 4.4.6：`occurrence` 固定 0，窗口清空即删除 `CountState` |
| 13 | `InstanceExpired` 在 P1 没有任何产生者 | 4.1 删除，P1 只有 `EventArrived` |
| 14 | 索引未定义"迁移时必须同步更新" | 4.5.1.1：唯一入口 `InstanceIndex.register/advance/remove`，Matcher 不得直接改 |
| 15 | `unregisterRule` 只检查实例，漏了 COUNT 状态；返回 `void` 无法感知失败 | 5.1/5.2：同时检查两处，抛 `RuleInUseException` |

### 3 项边界

| # | 问题 | 处理 |
| --- | --- | --- |
| 16 | `NormalizedEvent` 可被外部直接构造绕过 `normalize()` | 3.9.1：record 构造时自己递归复制 |
| 17 | Embedded 的并发契约未定义 | 6.1.1：非线程安全、调用方串行化、Sink 不得重入、debug 模式断言 |
| 18 | 输入边界只挡类型不挡体积 | 3.2.1：属性数/列表长度/深度/字符串/BigDecimal precision-scale/总大小/循环引用 |

## 11.7 编码前勘误 Errata-1（不改变版本号）

第七轮评审接受 V0.1.3 冻结，同时指出 5 处"必须在第一个 PR 就修掉"的问题。按评审建议**不升版本号**，在此登记并把正文改掉。

| # | 问题 | 性质 | 处理 |
| --- | --- | --- | --- |
| E1 | `Immutables` 若放 `cep-core`，则 `cep-api` 的 `NormalizedEvent`/`MatchResult` 调它会形成 `api → core` | **编译不过** | 放 `cep.api.model`，包级可见、只依赖 JDK（2.2、3.9.1） |
| E2 | `DefaultPartitionProcessor(rules, config)` 的 `config` 若是 `CepEngineConfig`（在 runtime），形成 `core → runtime` | **编译不过** | 在 core 定义 `CoreConfig`，runtime 的 `CepEngineConfig` 转换过去（1.3、2.2） |
| E3 | COUNT 先清理再判容量，超限时状态已被改了一半 | **违反 4.4.4.1 的"完全不变"** | 4.4.1 改七步"先算候选、再提交"；补 `maxCountGroupsPerRule`（4.4.4） |
| E4 | `InstanceState` 无 `creationSeq` 字段（排序只能靠解析 ID）；终态实例未要求从 `instances` 删除 | **正确性 + 泄漏** | 3.5 加字段；4.5.5 要求终态即删，`instances` 只存活跃；3.6.1 快照清单补两项 |
| E5 | 恢复只校验 `activeRuleVersions`，SIMPLE 无状态规则不在其中，换版本也能通过 | **恢复后行为不一致** | 快照加 `ruleSetFingerprint`（覆盖全部注册规则），5.2 三步校验 |

### 同批采纳的实现细节

| 项 | 处理 |
| --- | --- |
| 编译期无法校验动态字段类型 | 3.3 明确：编译器只校验字面量与操作符自洽；字段类型不符按 `RULE_EVAL_ERROR`，等有 Schema 再前移 |
| `Duration size` 边界 | 3.4：`> 0`、整数毫秒；`t - size` 用 `subtractExact`，溢出即拒绝 |
| `lastAcceptedEventTime` 哨兵 | 3.6：改用 `hasAcceptedEvent` 布尔；`Long.MIN_VALUE` 本身是合法时间戳，不能当"未初始化" |
| `ProcessResult.effects` | 3.9 清单已覆盖：构造与访问都返回不可变列表 |
| `CountState` 纯函数 | 4.4.1 七步已含："先算候选"不修改入参，"提交"才产生新队列 |
| `onError` 再抛异常 | 5.3：吞掉并计 `sinkErrorSuppressed`，诊断通道不得成为新故障源 |
| 幂等键的 `len` | 3.7：明确是 **UTF-8 字节长度**，不是 `String.length()` |
| 规则数值校验 | 3.4：`threshold > 0`、`steps >= 2`、`size` 整数毫秒、各项上限为正 |
| NaN / Infinity | 3.2：拒绝（无法转 `BigDecimal`，且任何比较都为 false，会让条件静默失效） |

## 11.8 编码前勘误 Errata-2（P0 实施修复）

第七轮之后我说过"不再出 Errata-2"。这一条要收回：本轮发现的问题里有**三处会让代码直接编不过、一处让 SEQUENCE 根本无法实现**，属于"规格不可实施"，不是文档润色。修完即止。

### P0：不修就无法开工

| # | 问题 | 性质 | 处理 |
| --- | --- | --- | --- |
| E1 | `SimpleEvaluator` / `CountEvaluator` 的返回类型仍写 `EvalResult`，而该类型已被删除 | **编不过** | 4.2 改为 `SimpleResult` / `CountResult` |
| E2 | `MutablePartitionContext`、`PartitionCodec`、`Processor` 分散在三个子包且都是 package-private | **编不过**（Java 子包不共享包级可见性） | 2.2.1：全部并入 `cep.core.internal`；明确"宁可内部包大，不能让内部状态变 public" |
| E3 | `SequenceEvaluator` 只有 `step`，缺"创建首个实例"的入口 | **无法实现 SEQUENCE** | 4.2 加 `start(...)`；4.5.7 给出六步编排与 `A→A` 的落地约束 |
| E4 | 3.5 写"可能同时存在 v1/v2 活跃实例"，与 3.4"禁止替换版本"冲突 | 实施者会写不需要的版本路由 | 3.5 澄清：P1 单版本，字段用于恢复校验而非并存 |
| E5 | 四个配置项一处"始终必填"、一处"用了 COUNT 才必填" | 配置对象有效性随规则集合变化 | 3.4 / 6.1 统一为**始终必填** |
| E6 | `CountKey` 4.4.3 是四元组、4.4.6 是三元组 | 状态归属缺 `checksum` | 统一四元组，并给出 `record CountKey` |

### P1：功能测试全绿之后才会暴露

| # | 问题 | 后果 | 处理 |
| --- | --- | --- | --- |
| E7 | "窗口清空即删分组"是事件驱动的，静默分组永不清理 | **分组配额被永久锁死**，新设备全部溢出 | 4.4.7：事件到达时用 `earliestGroupExpiry` 做守卫、按需扫描回收 |
| E8 | `occurrence` 与"实例完成即删除"矛盾；3.6.1 又把它列为幂等键依据 | 快照语义与幂等语义不一致 | 4.4.6 / 4.5.8：**三种模式 `occurrence` 恒为 0**；3.6.1 修正为"不参与幂等键"；删除用例 17d |
| E9 | COUNT 超限事件被接受但不会补算，未写进限制 | 上游以为窗口恢复后会补 | 1.1.2 新增限制说明 + `countWindowOverflow` 指标 |
| E10 | `patternState` 内部格式未定义 | 生产 / 参考 / 编解码器三种表示 | 3.5 固定：`formatVersion(1B) + nextStepIndex(varint)` |
| E11 | 快照"CRC32 或 SHA-256 前 8 字节"二选一 | 不是契约 | 6.3.1 固定 CRC32 + 完整字节布局 + 三种哈希的分工 + 拒绝规则；6.3.2 恢复"先构建后提交" |
| E12 | `ReferenceMatcher` 可以复用生产 codec 生成期望状态 | 对拍失去独立性 | 9.2 拆成 A（生产确定性）/ B（参考对拍）两类，B 类用独立状态投影 |

### P2：语义细节

| 项 | 处理 |
| --- | --- |
| `StepDefinition.name` 用途 | 3.4：仅作 `bindings` 键前缀，规则内唯一（`E_DUPLICATE_STEP_NAME`） |
| `bindings` / `actionIndex` | 3.4：SIMPLE 空 Map、COUNT 五字段、SEQUENCE 存各步 `eventId`；`actionIndex` 恒 0 |
| `CepError.groupKey` 承载 | 5.4：显式加字段；并固定每类错误的 `at` 时间来源 |
| `stop(Duration)` | 6.1：P1 立即停止，`drainTimeout` 不参与 |
| Sink 调用次数 | 6.1：按 Effect 顺序**逐项**调用，不是每事件一次 |
| 并发检测 | 6.1.1：`AtomicReference<Thread>` + CAS（普通 `boolean` 检测不到竞争） |
| Java 版本 | 2.1：固定 21 |
| `ConditionExpr` 位置 | 2.2：补进 API 模型清单 |
| `Immutables` 例外 | 2.1：明确它是 `cep-api` 内唯一的工具类例外 |

### 本轮对拍基础设施

9.2.1 新增**失败序列缩减**要求：对拍失败必须输出"最小规则集 + 最小事件序列 + 首次状态分歧点"，而不是只给 seed。约 100 行代码，但它是后续所有调试的地基。

## 11.9 编码前勘误 Errata-3（第二轮实施审查）

上一轮我已说"不再出 Errata-2"，结果出了；这一轮同理——本轮 8 项 P0 里 **3 项是"公开类型引用包级私有类型"**、**1 项是 COUNT 回收的闭区间边界算错**（会漏计），都不是文档润色。

### P0：阻止首个 PR

| # | 问题 | 性质 | 处理 |
| --- | --- | --- | --- |
| E1 | `CoreConfig` / `DefaultPartitionProcessor` 被划入 `internal` 且 package-private，但 1.3 的验收代码（在 `cep-test`）要 `new` 它们 | **编不过** | 2.2.1：公开 `PartitionProcessor` / `PartitionProcessors` / `CoreConfig` 三个类型，其余全内部 |
| E2 | `ConditionExpr` 只在 2.2 注释里提了一句，AST 从未定义 | 规则模型不完整；若放 core 则 `api → core` | 3.4.1：完整 sealed AST（Compare/And/Or/Not/In + FieldPath + Operator + LiteralValue）+ 复杂度上限 |
| E3 | `CountEvaluator` 是 public 但参数 `CountState` 是 package-private；`@Nullable` 非 JDK 自带 | **编不过** | 三个 Evaluator 全部转内部（1.2 本就禁止自定义 Matcher）；`@Nullable` 改 `Optional` |
| E4 | `InstanceState` 缺 `partitionKey` / `groupKey` | **索引无法重建、bindings 无法生成** | 3.5 加两字段 + 进 6.3.1 序列化 |
| E5 | SEQUENCE bindings 要各步 `eventId`，但 `patternState` 只有 `nextStepIndex` | **输出契约无法满足** | 3.5：`patternState` 存 `matchedEventIds`；bindings 键直接用 `step.name()` |
| E6 | `start()` 返回完整 `InstanceState`，却无法分配 `creationSeq`/`instanceId` | 纯函数契约被破坏 | 4.2/4.5.7：`Optional<SequenceStartPlan>` + Processor 分配身份；实例上限在"确认匹配第一步"之后才检查 |
| E7 | `ProcessResult` 只有 `String reason`，六类错误无法结构化送达 `ResultSink.onError` | **错误通道断裂** | 4.2：结果类型加 `List<CepError> errors` + `EvalStatus`；固定 errors/effects 的回调顺序 |
| E8 | COUNT 回收用 `lastEventTime + size <= t` | **闭区间漏计** | 4.4.7.1 改严格大于；4.4.7.2 用 `TreeMap` 过期索引；4.4.7.3 回收与超限同一提交点 |

### P1：完整验收前

| # | 问题 | 处理 |
| --- | --- | --- |
| E9 | 字节序未定、`payloadCrc32` 占 8 字节却只用低 32 位 | 6.3.1：统一 little-endian；CRC 改 4 字节 |
| E10 | 规则集指纹直接拼接变长 `ruleId` | 6.3.1：长度前缀编码；并区分"对象里十六进制字符串 / 快照里 32 字节" |
| E11 | 快照不校验 `CoreConfig` | 6.3.1：`coreConfigFingerprint`；5 个字段参与语义 |
| E12 | `activeRuleVersions` 存不存、两级 `stateVersion` 语义 | 3.6.1：前者由实例与分组推导、不单独存；后者分别定义递增条件（超限/重复/乱序不推进分区级） |
| E13 | 规则能否运行期新增未定 | 5.2.1：`registerRule` 仅 `start()` 前；`unregisterRule` 运行期允许（保留 18b 用例） |
| E14 | 事件基础字段缺校验 | 3.1.1：五个字段的长度/空值/编码规则；`attributes = null` 视为空 Map |
| E15 | STRICT 候选集来源不清、迁移结果无枚举 | 4.5.7：STRICT 冻结索引 B、SKIP 冻结索引 A；`MigrationOutcome` 四值 + Processor 统一处理索引 |

### 文档不一致（顺手清）

| 位置 | 修正 |
| --- | --- |
| 1.1.1 | "两条取舍" → "三条取舍" |
| 4.6 | 章节标题丢失，已恢复 |
| 5.1 | `PartitionCodec` 位置统一为 `cep.core.internal` |
| 5.3 | "产生一个 `EmitMatch`" → 每次匹配一个，单事件可多个 |
| 11.1 / 11.6 | LRU → FIFO；"五步" → 七步 |
| 5.1 | 补 `EngineStatus` 定义（被引用但从未定义），并说明"内部计数"不等于"对外指标" |

## 11.10 编码前勘误 Errata-4（第三轮实施审查）

这轮之后**不再改文档**。下面 15 项里，5 项是"代码写出来就错"的，其余是"两套实现会分叉"的。

### P0：不修就编不过或算错

| # | 问题 | 性质 | 处理 |
| --- | --- | --- | --- |
| E1 | `unregisterRule` 在 Runtime 允许，但 `PartitionProcessor` 没有该方法，实现类又是 package-private | **接口断裂** | 4.2 补 `unregisterRule` + `closeRegistration` |
| E2 | 4.2 的 Evaluator 仍写 `public interface`，与 2.2.1 的 package-private 冲突 | 可见性矛盾 | 去掉 `public`；`SequenceStartPlan` 改 `record` + `byte[]` clone |
| E3 | `maxInstancesPerRule` 在 4.5.7 被写成"每个 groupKey 的上限" | **容量保护失效** | 改为规则在本分区的活跃实例总数 |
| E4 | `eventTime` 在事件级校验 `t - size`，但 `size` 是规则属性 | **同事件不同规则结论不同** | 事件级不校验；溢出降为规则级 `RULE_EVAL_ERROR`。`size` 的整数毫秒判据改用 `getNano()%1e6`（`toMillis()` 会先截断，"无余数"恒真） |
| E5 | 6.3.2 只重建 SEQUENCE 索引，漏了 COUNT `expiryIndex` | **恢复后分组回收失效** | 补重建 + 派生索引与主状态一致性校验 |

### P1：两套实现会分叉

| # | 问题 | 处理 |
| --- | --- | --- |
| E6 | `Operator` 含 `IN`/`NOT_IN`，与 `InExpr` 重复，且 `CompareExpr` 只有一个字面量表达不了列表 | `Operator` 只留 6 个比较；`NOT_IN` 用 `NotExpr(InExpr)` |
| E7 | `NullLit` 与 3.3"null → false"冲突（`NE null` 无解） | **删除 `NullLit`**，P1 不提供 null 字面量 |
| E8 | `NOT` 的缺失值语义未定义 | 明确二值逻辑：`NOT(缺失条件)` 为 **true**，并写明这是必然结果 |
| E9 | 语义表残留"除零" | P1 的 AST 无算术表达式，删除该行 |
| E10 | `NormalizedEvent` 可被直接构造绕过 3.1.1 校验 | compact constructor 内调 `EventFields.validate` |
| E11 | 循环检测用全局 `IdentityHashMap` 会误拒合法共享对象 | 改递归路径集；并固定 32KB 的度量口径 |
| E12 | 分区级 `stateVersion` 的递增条件自相矛盾 | 给出 6 行递增表：COUNT 超限 / RULE_EVAL_ERROR **都推进** |
| E13 | 快照头部写成 28 字节，偏移表停在 `20..27` | 改 24 字节，`20..23` 为 `uint32` |
| E14 | `varint` 未固定 | unsigned LEB128 + 只接受最短编码 |
| E15 | 单条规则的 `checksum` 只说"规范化后"，无具体编码 | 新增 `RuleCanonicalEncoder`：类型标签不用 `ordinal()`、`NumLit` 用 scale+unscaled、`AND/OR` 保序 |

### 其他

| 项 | 处理 |
| --- | --- |
| `groupByField` | `String` → `FieldPath`（正文早就在用 `FieldPath`） |
| `cep.api.exception` | 新增该包，放三个公开异常；否则 `CepEngine` 的签名无法在 `cep-api` 内成立 |
| `EngineStatus` | 补进 2.2 的模型清单（被 `status()` 返回却不在清单里） |
| `onMatch` 抛异常 | 继续交付后续 `Effect`，失败项不重试 |
| `restore` 成功后 | 立即 `closeRegistration()`，防止恢复与启动之间再注册规则 |
| `creationSeq` | 初始 0、首个实例为 1；到 `Long.MAX_VALUE` 拒绝创建、不回绕 |
| `EXPIRED` 的 `nextState` | 允许为 null（终态不写回） |
| 字段校验 | `FieldPath.segments`、`ruleId`、`version`、`StepDefinition.name`、`steps.size()` 逐项补齐 |

### 新增门禁

9.3.1 增加第 11~13 条：COUNT 回收不依赖 `eventType` 匹配、超限仍推进分区 `stateVersion`、闭区间左边界不被回收。

## 11.11 Errata-5（编码后回填，仅记录既成事实）

骨架落地时撞到两处结构问题，代码已按正确方式实现，这里回填以免文档与代码不一致。

| # | 问题 | 处理 |
| --- | --- | --- |
| E1 | `cep.core` 与 `cep.core.internal` 是**两个包**，工厂在 `cep.core` 就访问不到 internal 里的 package-private 实现——2.2.1 的"公开三类型 + internal 全私有"在 Java 里无法同时成立（除非把实现类改 public） | **内部类与公开类型同包 `cep.core`**，靠 package-private 保证不可见。包大一点是可接受的代价；`internal` 子包在这个规模下只会制造访问障碍。2.2.1 的可见性表仍然有效，只是包名统一 |
| E2 | 规则 `checksum` 需要 `RuleCanonicalEncoder`，而它按设计是 `cep.api.model` 的包级工具，`cep-core` 用不了 | 暴露为 `CepRule.checksum()`。规范化逻辑留在 api 内部，core 只调方法——比把工具类改 public 更收敛 |
| E3 | `EngineStatus` 需要分区计数，但 `PartitionProcessor` 没有暴露计数的入口 | 新增 `PartitionStats`（public record）与 `PartitionProcessor.stats()`。运行时把 `PartitionStats` + 自身门禁计数拼成 `EngineStatus` |

### 编码阶段被测试抓到的两个真实缺陷

| 缺陷 | 症状 | 原因 |
| --- | --- | --- |
| `restore` 丢失去重窗口 | 恢复后快照比原快照短 46 字节 | `MutablePartitionContext.dedup` 是 `final`，恢复时只换了 instances/counts，dedup 没换。**"派生状态可重建"不等于"主状态可以漏拷"** |
| 重复事件没有送达 `onError` | 调用方完全看不到 `DUPLICATE_DROPPED` | 运行时把该错误过滤掉了。规格 5.3 说输入级错误由 Engine 构造并交付，过滤等于让"重复"变成静默 |

两条都只有靠"快照字节相等"和"错误必须可达"这两个断言才能发现，功能测试不会暴露。

## 11.12 Errata-6（第二轮代码同步，只改被代码证伪的段落）

这轮不再新增设计，只把"文档说的"与"代码已经这么做"对齐。

| # | 文档原状 | 实际 | 处理 |
| --- | --- | --- | --- |
| E1 | 2.2 仍画着 `cep-core/cep/core/internal/` | 代码全部在 `cep.core`（子包不共享包级访问） | 目录树改为单包，注明原因 |
| E2 | 2.2.1 说"公开面只有三个类型" | 实际四个（多了 `PartitionStats`） | 改为四个，并说明由测试断言 |
| E3 | 2.1 说 api 只有 record/interface/enum + `Immutables` | 实际还有 `EventFields`、`RuleCanonicalEncoder`、`Rules`、三个异常类 | 逐项列出，说明异常不能用 record 替代 |
| E4 | `Math.addExact(seconds * 1000, ...)` | 乘法先溢出，`addExact` 看不到 | 改 `multiplyExact` + `addExact` 两层 |
| E5 | `NumLit` 编码 `u32le(scale) + varint(unscaled)` | 负数无法按 unsigned LEB128 编码；`80` 与 `80.0` 仍不同 | 先 `stripTrailingZeros()` 归一，再 `i32le(scale)` + ZigZag uvarint；零单独规定 |
| E6 | `NOT` 的说明里写 `AND (temperature NE null)` | `NullLit` 已删除，该表达式构造不出来 | 改为"P1 无法表达，只能拆两条规则" |
| E7 | `IN` 未限制候选类型 | 混合类型的结果取决于短路顺序 | 构造期拒绝（`E_IN_MIXED_TYPES`） |
| E8 | 快照失败的 `at` 用 `processingTime` | `snapshot()` 没有该参数，Core 也不读时钟 | 改为只抛 `SnapshotException`，时间由调用方记录 |
| E9 | 未说明诊断计数是否进快照 | 实现上未进 | 明确：诊断计数恢复后归零，只有 `stateVersion` 持久化 |
| E10 | `expiryIndex` 键只有 `groupKey` | 不同规则可能撞键 | 改为 `TreeSet<CountKey>`，分区级全局；不可回收放 `Long.MAX_VALUE` |
| E11 | COUNT 的"无状态"用 `null` 隐含表达 | 与"一律 Optional"的约定冲突 | 新增 4.4.8：输入输出都用 `Optional`，跨分组信息走 `MatchContext` |

### 本轮新增的代码门禁

`CanonicalEncodingTest`（7 条）：`80` 与 `80.0` 同 checksum、零的唯一表示、负数与负 scale 稳定、`IN` 混合类型拒绝、`Duration` 溢出拒绝。

`RestoreSemanticsTest`（2 条）：`stateVersion` 随快照恢复、诊断计数归零、去重窗口随快照恢复。

---

## 冻结判据

**P1 已冻结。** 开工前只需确认一条：

> **3.6 / 4.2 / 4.4 / 4.5 四节的语义没有第二种读法，且接口能按 2.1 的模块边界编译通过。**

第二条是 V0.1.2 新增的——上一版就栽在这里：`SnapshotCodec` 的签名让 `cep-api` 依赖了 `cep-core`，文档看着自洽，代码编译不过。

如果开发人员看完这四节能直接写出 `ReferenceMatcher`，规格就够用了；如果还需要口头确认，就还没冻结。

**此版之后不再出 V0.1.4，也不再出 Errata-2。** 若编码时再发现规格歧义，直接写对拍用例让差异决定，不回文档。 争议一律回到代码里解决：如果实现时发现规格有歧义，先写对拍用例，让 Reference 与生产实现的差异来决定哪种读法正确——而不是再写一轮文档。

剩下的事只有一件：按 8.1.1 的五步顺序，SIMPLE → COUNT → SEQUENCE，每步接对拍。

