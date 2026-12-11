# 纯 Java CEP 微内核（P1）

单机、无外部依赖的复杂事件处理内核。P1 的目标不是吞吐，而是**语义正确 + 可确定性验证**。

## 当前状态

骨架可独立编译、可运行，**26 个测试全绿**。已实现：

- 输入门禁：字段校验、`(partitionKey, eventId)` 有界 FIFO 去重、分区内 `eventTime` 非递减
- 确定性快照：手写二进制（24 字节头 + CRC32 + 规则集指纹 + 配置指纹），`snapshot → restore → snapshot` 字节相等
- 恢复的"先构建后提交"：任一校验失败则当前状态不变
- 模块边界由字节码扫描强制（`cep-api` 不引用 `cep-core`，`cep-core` 不引用 `cep-runtime`；`cep.core` 的 public 类型恰好四个）
- 规则 checksum 的规范化编码：`80` 与 `80.0` 同哈希、零唯一表示、负数与负 scale 稳定

**尚未实现**：SIMPLE / COUNT / SEQUENCE 三个 Matcher。`DefaultPartitionProcessor#evaluate` 是它们唯一的接入点。

## 模块

| 模块 | 职责 | 允许依赖 |
| --- | --- | --- |
| `cep-api` | 模型、`ConditionExpr` AST、2 个 SPI、3 个公开异常 | JDK only |
| `cep-core` | 编译、匹配、状态、快照编解码 | `cep-api` |
| `cep-runtime` | 门面、输入校验、Sink 交付 | `cep-core` |
| `cep-test` | 判据与门禁 | `cep-runtime` + JUnit |

## 构建

```bash
# 需要 JDK 21 + Maven 3.9
mvn -o test          # 全量测试
mvn -o -pl cep-api compile    # 单模块独立编译（门禁 4）
```

本机工具链在 `D:/Devpkg`：

```bash
export JAVA_HOME=/d/Devpkg/Java/jdk-21.0.10+7
export PATH="$JAVA_HOME/bin:/d/Devpkg/maven/maven-3.9.6/bin:$PATH"
```

## 使用

```java
CepRule rule = new CepRule("high-temp", 1, new PatternDefinition.Simple(
        "temperature",
        new ConditionExpr.Compare(FieldPath.of("temperature"), Operator.GT,
                new LiteralValue.Num(new BigDecimal("80")))));

CepEngineImpl engine = CepEngines.embedded()
        .rule(rule)
        .sink(new ResultSink() {
            public void onMatch(MatchResult r) { /* ... */ }
            public void onError(CepError e) { /* ... */ }
        })
        .dedupCapacity(10_000)          // 必填
        .maxInstancesPerRule(1_000)     // 必填
        .maxWindowEventsPerGroup(50_000)// 必填
        .maxCountGroupsPerRule(500)     // 必填
        .build();

engine.start();
engine.offer(event);
```

四个容量参数**没有默认值**：配置的有效性不应随规则集合变化。

## 三条必须知道的限制

1. **非递减是引擎级，不是设备级。** 单分区下所有 `partitionKey` 共享一条时间轴。设备 A 报 1000ms 之后，设备 B 报 900ms 会被 `REJECTED_OUT_OF_ORDER`。多设备时钟不一致时，需要上游先做时间对齐。
2. **去重是有界的，不是永久的。** 超过 `dedupCapacity` 个不同 `eventId` 后，旧 ID 不再保证去重，上游仍需兜底。
3. **非线程安全。** `offer` / `tick` / `registerRule` / `unregisterRule` / `snapshot` / `restore` 不得并发调用，`ResultSink` 回调内不得重入引擎。引擎用 `AtomicReference` 做 debug 断言，那是诊断，不是并发保证。

## 语义承诺

| 承诺 | 不承诺 |
| --- | --- |
| 同 `partitionKey` 内按到达顺序串行 | 跨分区有序 |
| 快照字节确定性 | 快照包含外部副作用 |
| 恢复后行为与不中断运行一致（规则集 + 配置指纹双重校验） | 恢复能补上未提交的外部动作 |
| 每次匹配产生一个 `EmitMatch`，失败不重试 | 至少一次交付、下游去重 |

## 文档

- `cep-core-implementation-v0.1.md` —— **唯一实施依据**（P1 冻结版 + Errata 1~5）
- `cep-engine-design.md` —— 长期架构蓝图，不作为编码依据
- `plan-v1.2.1.md` —— 上一代端到端设计，作为需求与踩坑记录

## 下一步

按 `cep-core-implementation-v0.1.md` 8.1.1 的五步：

1. ~~基础模型与输入规范化~~ ✅
2. SIMPLE + ReferenceMatcher（1 万条对拍）
3. COUNT（闭区间、阈值跃迁、超限零副作用）
4. SEQUENCE（双索引、`STRICT`、`A→A`、确定性顺序）
5. 完整恢复与 10 万条对拍
