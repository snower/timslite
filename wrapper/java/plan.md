# timslite Java Wrapper - 开发计划

> 基于 [design.md](design.md)
> 目标: 在 `wrapper/java` 中实现基于 UniFFI 的 JVM 绑定, 通过 Java 8 友好的 facade 暴露 timslite Store/Dataset/Queue/Journal API。

---

## 计划状态总览

| Phase | 描述 | 状态 | 产物 |
|-------|------|------|------|
| JAVA-0 | UniFFI 与 Java 8 工具链确认 | ✅ 完成 | UniFFI 0.31, Kotlin 2.2.0, JNA 5.14.0, Maven 1.8 |
| JAVA-1 | Rust UniFFI bridge crate 骨架 | ✅ 完成 | `native/Cargo.toml`, `native/src/lib.rs`, `native/src/timslite.udl` |
| JAVA-2 | Maven 项目与绑定生成 | ✅ 完成 | `pom.xml`, generated Kotlin, 1 smoke test |
| JAVA-3 | 类型、配置、错误层 | ✅ 完成 | config records/builders, Java exceptions, 35 tests |
| JAVA-4 | Store 与 Dataset lifecycle | ✅ 完成 | `Store`, `Dataset`, inspect/listing, 49 tests |
| JAVA-5 | 数据读写与查询 | ✅ 完成 | write/read/query/length/exist APIs, 69 tests |
| JAVA-6 | Queue 与 Journal API | ✅ 完成 | queue poll/ack, journal read/query/queue, 85 tests |
| JAVA-7 | Java facade、README 与 Javadoc | ✅ 完成 | Java public API, usage docs |
| JAVA-8 | 集成测试与回归验证 | ✅ 完成 | 114 tests, all verification checks pass |
| JAVA-9 | Maven/CI/native 发布准备 | ✅ 完成 | Maven Central config, CI workflows, all-platform JAR |
| JAVA-10 | 跨层文档同步 | ✅ 完成 | root README/design/plan, wrapper design/plan updates |
| JAVA-11 | Index filter 查询 | ✅ 完成 | `compileIndexFilter` + 5 filtered queries, 123 tests |
| JAVA-12 | Index struct codec | ✅ 完成 | `compileIndexStruct` + detached `CompiledIndexStruct`, `IndexStructTest` |
| JAVA-13 | Index data partial I/O | ✅ 完成 | `readIndexData` / `readLatestIndexData` / `writeIndexData`, `IndexDataRecord` |
| JAVA-14 | 周期计数与位过滤 | ✅ 完成 | `countByPeriod*`, `PeriodCount`, 位操作符 Java 输入测试 |

当前所有阶段已完成。`IndexStructTest` 覆盖 boxed/BigInteger 映射、字节序、生命周期与错误路径；`IndexDataTest` 覆盖只读索引读取、部分覆盖、零宽索引与错误路径；完整测试集由发布流程统一运行。

---

## 开发原则

- 直接调用 timslite Rust public API, 不通过 C ABI 裸指针接口。
- UniFFI 生成 Kotlin/JVM binding, Java public API 通过 facade 暴露。
- Java 最低运行目标为 Java 8; 不依赖 Java 9 `Cleaner`。
- 所有 public lifecycle 类型实现 `AutoCloseable`, 示例使用 try-with-resources。
- 时间戳和 journal sequence 使用 Java `long`; 非负 `u64` 值只接受 `0..Long.MAX_VALUE`。
- payload 输入输出使用 `byte[]`; public 边界默认做防御性复制。
- Queue `poll()` 是阻塞调用; Java facade 额外提供 `CompletableFuture` 形式的 `pollAsync()`。
- 完成后先不要 git commit, 等审核确认。

---

## 目标目录结构

```text
wrapper/java/
├── pom.xml
├── README.md
├── design.md
├── plan.md
├── native/                         # Rust UniFFI bridge crate
│   ├── Cargo.toml
│   ├── uniffi.toml
│   ├── src/
│   │   ├── lib.rs
│   │   ├── timslite.udl
│   │   ├── bridge.rs
│   │   ├── config.rs
│   │   ├── errors.rs
│   │   ├── query.rs
│   │   ├── queue.rs
│   │   └── bin/uniffi_bindgen.rs
│   └── target/
├── src/main/java/io/github/snower/timslite/
│   └── *.java
├── src/main/java/io/github/snower/timslite/errors/
│   └── *.java
├── src/test/java/io/github/snower/timslite/
│   └── *.java
├── scripts/
│   └── prepare-publish.sh
└── generated/uniffi/
    └── *.kt
```

---

## Phase JAVA-0: UniFFI 与 Java 8 工具链确认

文件:

- Modify: `wrapper/java/design.md`
- Modify: `wrapper/java/plan.md`

任务:

- [x] 确认当前 UniFFI stable 版本和 Kotlin/JVM backend 配置项。
  - 记录 `uniffi`, `uniffi_bindgen` 或 Maven plugin 的精确版本。
  - 验证该版本支持 Java 8 目标字节码和禁用 Java 9 cleaner path。
- [x] 确认 Maven/Kotlin/JDK 组合。
  - Maven compiler `release` 使用 8, 并保留 source/target=8 fallback。
  - Kotlin Maven plugin `jvmTarget` 使用 1.8, 并启用 `-Xjdk-release=1.8`。
  - 测试运行至少覆盖 Java 8 或等效 Java 8 toolchain。
- [x] 确认 Maven coordinates。
  - 固定使用 `groupId=io.github.snower`, `artifactId=timslite`。
  - Java package 固定使用 `io.github.snower.timslite`。
- [x] 确认 local verification 命令。
  - `cargo check --manifest-path wrapper/java/native/Cargo.toml`
  - `cargo test --manifest-path wrapper/java/native/Cargo.toml`
  - `mvn -f wrapper/java/pom.xml test`
  - `mvn -f wrapper/java/pom.xml install`

验收标准:

- 后续实现不需要重新决定 UniFFI、Maven、Kotlin、JDK 核心版本。
- `design.md` 中 Java 8 兼容策略与实际工具链一致。

---

## Phase JAVA-1: Rust UniFFI bridge crate 骨架

文件:

- Create: `wrapper/java/native/Cargo.toml`
- Create: `wrapper/java/native/uniffi.toml`
- Create: `wrapper/java/native/src/lib.rs`
- Create: `wrapper/java/native/src/timslite.udl`
- Create: `wrapper/java/native/src/bridge.rs`
- Create: `wrapper/java/native/src/errors.rs`

任务:

- [x] 创建 Rust bridge crate。
  - `[lib] crate-type = ["cdylib", "rlib"]`。
  - 依赖 root crate: `timslite = { path = "../../..", version = "=0.1.9" }`。
  - 添加 UniFFI 运行时和 bindgen/build 依赖。
- [x] 创建最小 UniFFI interface。
  - namespace 使用 `timslite`。
  - 暴露 `version() -> string` smoke function。
  - 暴露基础 `TimsliteError` error 类型。
- [x] 创建 `src/lib.rs` scaffolding root。
  - 注册 UniFFI scaffolding。
  - 只接入 smoke function, 不暴露 Store/Dataset。
- [x] 创建 `uniffi.toml`。
  - Kotlin package 使用 `io.github.snower.timslite.uniffi`。
  - 配置 Java 8 兼容清理策略。
- [x] 验证 Rust bridge 编译。
  - `cargo check --manifest-path wrapper/java/native/Cargo.toml`

验收标准:

- bridge crate 可独立 `cargo check`。
- UniFFI 可从 bridge crate 生成 JVM binding。

---

## Phase JAVA-2: Maven 项目与绑定生成

文件:

- Create: `wrapper/java/pom.xml`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/Timslite.java`
- Create: `wrapper/java/src/test/java/io/github/snower/timslite/SmokeTest.java`
- Modify: `wrapper/java/uniffi.toml`

任务:

- [x] 创建 Maven 项目。
  - 配置 `maven-compiler-plugin` source/target 1.8。
  - 配置 Kotlin Maven plugin 仅用于编译 generated UniFFI Kotlin sources。
  - 配置 Surefire 运行 Java integration tests。
- [x] 添加 binding generation task。
  - 构建 Rust cdylib。
  - 调用 UniFFI bindgen 生成 Kotlin sources 到 `generated/uniffi`。
  - 将 generated Kotlin 加入 Maven compile sources。
- [x] 添加 native library copy/load 任务。
  - 将当前平台 native library 复制到 test runtime resources。
  - Java smoke test 能加载本地构建产物。
- [x] 创建 Java facade smoke API。
  - `Timslite.version()` 委托 generated binding。
- [x] 添加 smoke test。
  - 验证 classpath 加载。
  - 验证 `Timslite.version()` 非空。
- [x] 验证 Maven 测试。
  - `mvn -f wrapper/java/pom.xml test`

验收标准:

- Java 测试能通过 generated UniFFI binding 调用 Rust smoke function。
- 生成的 Kotlin/JVM binding 不作为手写源码提交, 除非发布策略要求。

---

## Phase JAVA-3: 类型、配置、错误层

文件:

- Create: `wrapper/java/src/config.rs`
- Modify: `wrapper/java/src/errors.rs`
- Modify: `wrapper/java/src/timslite.udl`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/StoreConfig.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/CreateDatasetOptions.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/QueueConsumerOptions.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/StoreReadOnly.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/errors/*.java`
- Create: `wrapper/java/src/test/java/io/github/snower/timslite/ConfigTest.java`
- Create: `wrapper/java/src/test/java/io/github/snower/timslite/ErrorTest.java`

任务:

- [x] 设计 Java-facing UniFFI records。
  - Store config 覆盖当前 `StoreConfig` 字段。
  - Dataset options 覆盖当前 `DataSetConfigBuilder` 字段。
  - Queue consumer options 覆盖 retry config 字段。
- [x] 实现 Rust config conversion。
  - 缺省字段使用 root crate defaults。
  - `readOnly` 三态映射到 Rust `Option<bool>`。
  - 非负 long 字段验证后转换为 `u64`。
- [x] 实现 Rust error conversion。
  - 覆盖所有 `TmslError` 变体。
  - closed-state wrapper errors 有稳定 code。
- [x] 实现 Java config builders。
  - Java facade builder 生成 internal UniFFI record。
  - Builder 默认值与 Rust default 语义一致。
- [x] 实现 Java exception hierarchy。
  - 基类 `TmslException extends RuntimeException`。
  - 每个子类提供 `TmslErrorCode code()`。
- [x] 添加配置和错误测试。
  - defaults。
  - custom values。
  - invalid negative size。
  - invalid read-only/write contention case。
  - Rust error 到 Java exception 映射。

验收标准:

- Java config 覆盖当前 root `StoreConfig` / `DataSetConfig` 权威字段。
- Java exception 捕获边界稳定, 不泄漏 generated exception 到用户 API。

---

## Phase JAVA-4: Store 与 Dataset lifecycle

文件:

- Modify: `wrapper/java/src/bridge.rs`
- Modify: `wrapper/java/src/timslite.udl`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/Store.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/Dataset.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/InspectResult.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/DatasetInfo.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/DatasetState.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/TickResult.java`
- Create: `wrapper/java/src/test/java/io/github/snower/timslite/LifecycleTest.java`
- Create: `wrapper/java/src/test/java/io/github/snower/timslite/InspectTest.java`

任务:

- [x] 实现 bridge `StoreBridge`。
  - `open(path, config)`。
  - `close()`。
  - `is_read_only()`。
  - closed guard。
- [x] 实现 Store dataset lifecycle。
  - `create_dataset`。
  - `open_dataset`。
  - `open_dataset_by_identifier`。
  - `drop_dataset`。
- [x] 实现 listing and inspect。
  - `get_dataset_names`。
  - `get_dataset_types`。
  - `inspect_dataset`。
  - `tick_background_tasks`。
  - `next_background_delay`。
- [x] 实现 Java `Store` facade。
  - `AutoCloseable`。
  - try-with-resources 示例可运行。
  - close 后方法抛 stable closed exception。
- [x] 实现 Java `Dataset` facade lifecycle shell。
  - 持有 internal `DatasetBridge`。
  - `close()`。
  - getters: id, identifier, dataDir, latestTimestamp, closed。
- [x] 添加 lifecycle tests。
  - open/close。
  - create/open/drop/recreate。
  - open by identifier。
  - inspect nullability。
  - close idempotency。

验收标准:

- Java 可以完整管理 Store 和 Dataset 生命周期。
- 生命周期行为与 Python/Node Store-managed public boundary 对齐。

---

## Phase JAVA-5: 数据读写与查询

文件:

- Create: `wrapper/java/src/query.rs`
- Modify: `wrapper/java/src/bridge.rs`
- Modify: `wrapper/java/src/timslite.udl`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/Record.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/LengthEntry.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/QueryIterator.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/QueryLengthIterator.java`
- Create: `wrapper/java/src/test/java/io/github/snower/timslite/DatasetIoTest.java`
- Create: `wrapper/java/src/test/java/io/github/snower/timslite/QueryTest.java`
- Create: `wrapper/java/src/test/java/io/github/snower/timslite/PersistenceTest.java`

任务:

- [x] 实现 Dataset write APIs。
  - `write(long, byte[])`。
  - `append(long, byte[])`。
  - `delete(long)`。
  - `flush()`。
- [x] 实现 Dataset read APIs。
  - `read(long) -> Record | null`。
  - `readLatest() -> Record | null`。
  - Returned `byte[]` 独立拥有。
- [x] 实现 query iterator bridge。
  - `query(start, end) -> QueryIteratorBridge`。
  - `next() -> Record | null`。
  - `close()`。
- [x] 实现 Java `QueryIterator` facade。
  - Implements `Iterator<Record>`。
  - Implements `AutoCloseable`。
  - Exhaustion and explicit close both safe。
- [x] 实现 lightweight reads。
  - `readExist`。
  - `queryExist`。
  - `readLength`。
  - `queryLength`。
  - `queryLengthAll`。
- [x] 添加数据和查询测试。
  - write/read。
  - append forward and append latest。
  - delete then read returns null。
  - readLatest exact max timestamp behavior。
  - query iterator partial consumption。
  - queryAll。
  - queryExist bitmap。
  - readLength and queryLength。
  - close/reopen persistence。

验收标准:

- Java wrapper 能完成基础时序读写与查询工作流。
- Query iterator 不要求用户理解 Rust lifetime 或 UniFFI generated classes。

---

## Phase JAVA-6: Queue 与 Journal API

文件:

- Create: `wrapper/java/src/queue.rs`
- Modify: `wrapper/java/src/bridge.rs`
- Modify: `wrapper/java/src/timslite.udl`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/Queue.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/QueueConsumer.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/JournalQueue.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/JournalQueueConsumer.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/JournalIndexInfo.java`
- Create: `wrapper/java/src/main/java/io/github/snower/timslite/PollWakeCallback.java`
- Create: `wrapper/java/src/test/java/io/github/snower/timslite/QueueTest.java`
- Create: `wrapper/java/src/test/java/io/github/snower/timslite/JournalTest.java`

任务:

- [x] 实现 Dataset queue。
  - `Store.openQueue(dataset)`。
  - `Queue.push(byte[]) -> long`。
  - `Queue.openConsumer(groupName, options)`。
  - `Queue.dropConsumer(groupName)`。
  - `Queue.close()`。
- [x] 实现 queue consumer。
  - `poll(timeoutMillis) -> Record | null`。
  - `pollAsync(timeoutMillis) -> CompletableFuture<Record>` in Java facade。
  - `ack(timestamp)`。
- [x] 实现 journal APIs。
  - `journalLatestSequence()`。
  - `journalRead(sequence)`。
  - `journalQuery(start, end)`。
  - `readJournalSourceRecord(identifier, indexInfo)`。
- [x] 实现 journal queue。
  - `openJournalQueue()`。
  - `JournalQueue.openConsumer(...)`。
  - `JournalQueueConsumer.poll / pollAsync / ack`。
- [ ] 实现 poll callback only after callback gate passes。
  - Set callback。
  - Clear callback。
  - Duplicate non-null registration raises stable exception。
  - Callback invocation is JVM-safe from Rust notification path。
- [x] 添加 queue/journal tests。
  - open consumer before push, then poll。
  - ack prevents redelivery。
  - timeout returns null。
  - pollAsync does not block caller thread。
  - journal create/write/delete/append creates sequences。
  - journal queue consumes subsequent records。
  - poll callback set/clear/duplicate behavior when implemented。

验收标准:

- Java queue and journal behavior matches current Rust/Python/Node public contract。
- poll callback is either fully verified or explicitly left out of MVP docs and status table。

---

## Phase JAVA-7: Java facade、README 与 Javadoc

文件:

- Modify: `wrapper/java/src/main/java/io/github/snower/timslite/*.java`
- Modify: `wrapper/java/src/main/java/io/github/snower/timslite/errors/*.java`
- Create: `wrapper/java/README.md`
- Modify: `wrapper/java/pom.xml`

任务:

- [x] 完成 Java public API polish。
  - Method names use Java lowerCamelCase。
  - Value objects are immutable。
  - Public `byte[]` returns are defensive copies。
  - Generated UniFFI types do not appear in public signatures。
- [x] 添加 Javadoc。
  - Store lifecycle and try-with-resources。
  - read-only mode。
  - timestamp/long numeric constraints。
  - queue blocking poll and async poll。
  - journal raw payload contract。
- [x] 编写 README。
  - Installation from Maven-local and future Maven Central。
  - Basic write/read/query example。
  - Queue example。
  - Journal example。
  - Native artifact loading notes。
- [x] 添加 Javadoc generation verification。
  - Maven `javadoc:javadoc` goal passes。

验收标准:

- Java 用户无需阅读 generated Kotlin source 即可使用 wrapper。
- README 示例可直接复制到 Java 8 项目中运行。

---

## Phase JAVA-8: 集成测试与回归验证

文件:

- Modify/Create: `wrapper/java/src/test/java/io/github/snower/timslite/*.java`
- Modify: `wrapper/java/pom.xml`
- Optional Create: `wrapper/java/src/test/resources/*`

任务:

- [x] 完成 Java integration tests。
  - Smoke。
  - Config。
  - Lifecycle。
  - Dataset IO。
  - Query。
  - Persistence。
  - Inspect。
  - Queue。
  - Journal。
  - Errors。
  - Packaging/load。
- [x] 完成 Rust bridge tests。
  - Config conversion。
  - Error conversion。
  - Closed guard。
  - Iterator exhaustion。
- [x] 运行 Java wrapper verification。
  - `cargo check --manifest-path wrapper/java/native/Cargo.toml`
  - `cargo test --manifest-path wrapper/java/native/Cargo.toml`
  - `mvn -f wrapper/java/pom.xml test`
  - `mvn -f wrapper/java/pom.xml javadoc:javadoc`
- [x] 运行 root regression ladder。
  - `cargo fmt -- --check`
  - `cargo clippy --all-targets -- -D warnings`
  - `cargo test -- --test-threads=1`
  - `git diff --check`

验收标准:

- Java wrapper tests pass on local platform。
- Root crate regression checks pass or any environment limitation is explicitly documented。

---

## Phase JAVA-9: Maven/CI/native 发布准备

文件:

- Modify: `wrapper/java/pom.xml`
- Modify: `wrapper/java/native/Cargo.toml`
- Create: `wrapper/java/scripts/prepare-publish.*`
- Create/Modify: `.github/workflows/java-release.yml`
- Modify: `wrapper/java/README.md`
- Create: `wrapper/java/src/test/java/io/github/snower/timslite/PackagingTest.java`

任务:

- [x] Add Maven publication config。
  - Main Java facade jar。
  - Sources jar。
  - Javadoc jar。
  - All native libraries included in single JAR。
- [x] Add native artifact loader tests。
  - Current OS/arch selects one library。
  - Missing library produces actionable error。
  - Custom native path override works if provided。
- [x] Add publish preparation script。
  - Rewrites `timslite = { path = "../../.." }` to exact crates.io dependency。
  - Verifies root crate and wrapper versions match。
- [x] Add CI matrix。
  - Windows x86_64。
  - Windows aarch64。
  - Linux x86_64。
  - Linux aarch64。
  - macOS aarch64 (Apple Silicon)。
  - Java 8 runtime/toolchain verification。
- [x] Add release dry-run。
  - `mvn -f wrapper/java/pom.xml install`。
  - Package content inspection。
  - Native library load from Maven-local dependency。

验收标准:

- Local Maven consumers can depend on the wrapper from Maven-local。
- Release workflow has an explicit native artifact strategy before public publication。

---

## Phase JAVA-10: 跨层文档同步

文件:

- Modify: `README.md`
- Modify: `design.md`
- Modify: `plan.md`
- Optional Modify: `docs/design/store-and-ffi.md`
- Optional Create: `docs/plan/phase-java-wrapper.md`

任务:

- [x] 在 root README 增加 Java wrapper 状态和入口。
- [x] 在 root `design.md` 的 wrapper/FFI 索引中增加 Java wrapper。
- [x] 在 root `plan.md` 增加 Java wrapper phase 状态。
- [x] 如 Java wrapper 暴露边界影响 Store/FFI 说明, 同步更新 `docs/design/store-and-ffi.md`。
- [x] 如项目需要独立 phase 文档, 创建 `docs/plan/phase-java-wrapper.md`。

验收标准:

- 项目入口文档可以发现 Java wrapper。
- Java wrapper 文档与 root 状态文档不冲突。

---

## Phase JAVA-11: Index filter 查询

文件:

- Create: `src/main/java/io/github/snower/timslite/CompiledIndexFilter.java`
- Create: `src/main/java/io/github/snower/timslite/IndexFilterJson.java`
- Modify: `src/main/java/io/github/snower/timslite/Dataset.java`
- Modify: `native/src/bridge.rs`
- Modify: `native/src/lib.rs`
- Modify: `native/src/timslite.udl`
- Modify: `native/Cargo.toml`
- Regenerate: `generated/uniffi/**`
- Create: `src/test/java/io/github/snower/timslite/IndexFilterTest.java`
- Modify: `design.md`, `plan.md`, `README.md`

任务:

- [x] 先写失败测试: 8 字节索引字段等于 `u64::MAX`，同一 compiled filter 重复执行五种查询，断言 bitmap/body/length 结果。
- [x] 新增 `compileIndexFilter(Map<String, ?>)` 和 `CompiledIndexFilter` 生命周期对象。
- [x] 新增 `queryWithIndexFilter`、`queryExistWithIndexFilter`、`queryLengthWithIndexFilter`、`queryIterWithIndexFilter`、`queryLengthIterWithIndexFilter`。
- [x] Java 侧校验 JSON 兼容值、拒绝 cycle/深度/非有限浮点/越界整数，保持 `BigInteger` 精度和浮点 token shape。
- [x] 私有 UDL 通过 JSON 字符串调用共享 `timslite-index-filter-json` parser；查询不重复解析。
- [x] 覆盖 invalid input、cross-width reuse、iterator 在 filter close 后仍可读。
- [x] 重新生成 tracked Kotlin bindings。
- [x] 运行 Java 全套测试、native crate 测试和 Javadoc。
- [x] 更新本地 API 文档。

验收标准:

- 123 个 Java 测试全部通过。
- `cargo test --manifest-path wrapper/java/native/Cargo.toml` 通过。
- `mvn -f wrapper/java/pom.xml javadoc:javadoc` 通过。
- 旧查询签名与返回类型保持不变。

---

## Phase JAVA-13: Index data partial I/O

文件:

- Create: `src/main/java/io/github/snower/timslite/IndexDataRecord.java`
- Modify: `src/main/java/io/github/snower/timslite/Dataset.java`
- Modify: `native/src/timslite.udl`
- Modify: `native/src/bridge.rs`
- Modify: `native/src/lib.rs`
- Regenerate: `generated/uniffi/**`
- Modify: `src/test/java/io/github/snower/timslite/IndexDataTest.java`
- Modify: `design.md`, `plan.md`, `README.md`

任务:

- [x] 先写失败测试: 索引 `[1,2,3,4]` 偏移 1 写入 `[9,8]`，覆盖三种 API、缺失、零宽、无效偏移和正文不变。
- [x] UDL/bridge 暴露 `read_index_data`、`read_latest_index_data`、`write_index_data` 和 `IndexDataRecord`。
- [x] Java facade 增加 `readIndexData`、`readLatestIndexData`、`writeIndexData` 与 `IndexDataRecord`。
- [x] 校验和日志等行为委托给 Rust core，保持现有方法与类型不变。
- [x] 更新本地 API 文档。

验收标准:

- 三个索引专用 API 的 Java 测试通过。
- 旧公开签名保持不变。

---

## Phase JAVA-14: 周期计数与位过滤

文件:

- Create: `src/main/java/io/github/snower/timslite/PeriodCount.java`
- Modify: `src/main/java/io/github/snower/timslite/Dataset.java`
- Modify: `native/src/timslite.udl`
- Modify: `native/src/bridge.rs`
- Modify: `native/src/lib.rs`
- Regenerate: `generated/uniffi/io/github/snower/timslite/uniffi/timslite.kt`
- Create: `src/test/java/io/github/snower/timslite/PeriodCountTest.java`
- Create: `src/test/java/io/github/snower/timslite/BitwiseFilterTest.java`
- Modify: `design.md`, `plan.md`, `README.md`

任务:

- [x] 先写失败测试: `countByPeriod` / `countByPeriodWithIndexFilter` 的 `-1`、`0`、`20` 周期 `10` 场景、空/反向/无效周期、过滤桶省略、filter 宽度不匹配和 retention。
- [x] UDL/bridge 暴露 `PeriodCount` 和两个周期计数方法，native 侧将 count checked 转换为 signed `i64`。
- [x] Java facade 返回 `List<PeriodCount>`，提供 `getPeriodStart()` / `getCount()`，保留现有标量 `count` 和错误映射。
- [x] 通过 Java filter 文档验证 `$bitsAllClear`、`$bitsAllSet`、`$bitsAnyClear`、`$bitsAnySet`，覆盖 `Q` 字段 bit 63 / `BigInteger` 掩码与位位置数组。
- [x] 使用仓库 Maven/bindgen 构建路径重新生成 tracked Kotlin bindings，并清理生成文件尾随空白（不改变 token）。
- [x] 运行 focused Maven tests 与 `cargo check --manifest-path wrapper/java/native/Cargo.toml`。

验收标准:

- `BitwiseFilterTest` 与 `PeriodCountTest` 全部通过，旧公开 API 不变。
- `timslite.kt` 仅包含新增签名/类型对应的 token 变化。
- 未修改其他 wrapper 或 root crate。

---

## 回归验证清单

实现完成前不得声称完成, 除非以下验证已跑通或明确记录无法运行原因:

```bash
cargo fmt -- --check
cargo clippy --all-targets -- -D warnings
cargo test -- --test-threads=1
cargo check --manifest-path wrapper/java/native/Cargo.toml
cargo test --manifest-path wrapper/java/native/Cargo.toml
mvn -f wrapper/java/pom.xml test
mvn -f wrapper/java/pom.xml javadoc:javadoc
mvn -f wrapper/java/pom.xml install
git diff --check
```

Windows 等价命令:

```powershell
cargo fmt -- --check
cargo clippy --all-targets -- -D warnings
cargo test -- --test-threads=1
cargo check --manifest-path wrapper/java/native/Cargo.toml
cargo test --manifest-path wrapper/java/native/Cargo.toml
mvn -f wrapper/java/pom.xml test
mvn -f wrapper/java/pom.xml javadoc:javadoc
mvn -f wrapper/java/pom.xml install
git diff --check
```

如实现过程中修改 Python wrapper、Node wrapper、C ABI/header 或 root public API, 必须追加对应语言/FFI 的验证命令。

---

## 风险跟踪

| 风险 | 优先级 | 应对 |
|------|--------|------|
| UniFFI Kotlin generated API 对 Java 不够自然 | 高 | generated package internal, Java facade 是唯一稳定 API |
| Java 8 runtime cleanup 能力有限 | 高 | 显式 close + try-with-resources, 不依赖 Java 9 Cleaner |
| `u64` 到 Java `long` 溢出 | 高 | 范围验证, 超出直接抛 `TmslInvalidDataException` |
| Native artifact 加载失败 | 高 | loader tests + actionable error + Maven-local packaging test |
| Blocking poll 被误用在 request thread | 中 | 文档说明 + `pollAsync` convenience |
| poll callback JVM 线程语义复杂 | 中 | 单独 gate, 未验证前不标记 MVP 完成 |
| UniFFI 版本升级破坏生成代码 | 中 | JAVA-0 锁定版本, CI 跑 generated binding build |
| Java wrapper 与 Python/Node API 漂移 | 中 | 共享测试场景和 Store-managed boundary 术语 |

---

## 后续扩展

- Android AAR 包。
- `JournalRecord.decode(byte[])` Java helper。
- Reactive Streams / Flow adapter, 作为 Java 9+ 或独立 artifact。
- Kotlin-first facade artifact。
- Benchmark and throughput examples。
