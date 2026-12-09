# Dataset Dictionary 架构与存储契约

> 状态：Rust 核心已实现。语言封装见[实施与验证清单](../plan/dataset-dictionary-wrappers.md)。

## 1. 目标与边界

字典为同一 dataset type 内数量有限、很少新增的业务 key 分配稳定的整数 ID。映射只增不删；关闭并重新打开后，已经持久化的映射保持不变。每个字典独立从 `1` 分配，ID 不跨字典或 dataset type 唯一，也与 [Store 分配的 Dataset Identifier](dataset-identifier.md) 无关。

采用**追加文本文件 + 按需加载的 `HashMap`**。已有 key 的查找不做文件 I/O，新增只追加一行，不重写整个文件；不引入独立存储引擎、锁文件或常驻文件句柄。不提供删除、重编号或跨 Store 实时刷新。C ABI、Python、Node.js、Java、.NET 封装直接调用 Rust 字典，不单独维护状态。字典是 dataset 的附属文件，不参与时间索引、retention、queue、journal 或后台 flush；仅重放 journal 不会重建字典。

## 2. 公开 API

```rust
impl DataSet {
    pub fn open_dictionary(&self, dictionary_name: &str) -> Result<DatasetDictionary>;
}

impl DatasetDictionary {
    pub fn key_identifier(&self, key: &str) -> Result<u32>;
    pub fn list_keys(&self) -> Result<Vec<String>>;
}
```

| 操作 | 可写 Store | 只读 Store |
|------|------------|------------|
| `open_dictionary` | 打开已有文件；不存在时创建空文件，并按需创建父目录 | 只打开已有文件；不存在返回 `NotFound`，不创建文件或目录 |
| `key_identifier` | 已有 key 返回原 ID；新 key 在同步成功后返回新 ID | 已有 key 返回原 ID；未知 key 返回 `NotFound`，不分配 |
| `list_keys` | 返回当前字典中所有 key，按 ID 升序；空字典返回空数组 | 同样按 ID 升序，但只列出已加载的快照 |

`DatasetDictionary` 从主 crate 导出，由 `DataSet` 打开，不在 `Store` 上增加转发 API。参数非法、磁盘格式损坏、ID 耗尽或 I/O 失败通过 `Result` 报告；dataset 已关闭时沿用现有的关闭错误语义。

| 封装 | 打开、查找及列举 | ID 类型 |
|------|------------------|---------|
| C ABI | `tmsl_dataset_dictionary_open`、`tmsl_dataset_dictionary_key_identifier`、`tmsl_dataset_dictionary_list_keys` | `uint32_t` |
| Python | `open_dictionary`、`key_identifier`、`list_keys` | `int` |
| Node.js | `openDictionary`、`keyIdentifier`、`listKeys` | `number` |
| Java | `openDictionary`、`keyIdentifier`、`listKeys` | `long` |
| .NET | `OpenDictionary`、`KeyIdentifier`、`ListKeys` | `uint` |

C API 的 key 使用显式字节长度，列表结果用 `tmsl_dataset_dictionary_keys_free` 释放，句柄用 `tmsl_dataset_dictionary_close` 释放。Java 和 .NET 可分别通过 `AutoCloseable` 与 `IDisposable` 释放字典句柄。单独释放字典句柄不会关闭 dataset。

## 3. 目录布局与文件格式

```text
<data_dir>/<dataset_name>/<dataset_type>/
├── meta
├── ...
└── dictionary/
    ├── station
    └── metric
```

- **字典名**是文件名，不带扩展名。复用现有路径组件校验：只允许 `[0-9A-Za-z_-]+`，最多 255 字节。用实际目录项检查 ASCII 大小写冲突：已有 `station` 时，用 `Station` 打开应报错，在大小写敏感和不敏感的文件系统上行为一致。服务管理的字典文件不支持外部并发编辑或替换。
- **key** 是 UTF-8 字符串，可包含中文、空格，保留首尾空格，不做大小写折叠或 Unicode 归一化。拒绝空串、逗号、`\r`、`\n`；首版不定义转义语法。
- **记录**为 `key,id\n`。ID 是从 `1` 起连续递增的十进制 `u32`，不带前导零，每行以 LF 结束。空文件有效，没有文件头。例如 `station` 表示如下三行：

  ```text
  北京北站,1
  Shanghai West,2
  广州南站,3
  ```

首次加载逐行验证 UTF-8、key 规则、分隔符、数字范围、ID 顺序及 key 唯一性。缺失末尾 LF 的非空行视为不完整；不跳过坏行，不自动截断或重编号，也不发布只读到一半的映射。

## 4. 内存结构与锁

```text
DataSetInner ── 字典名 → DatasetDictionary
                              │
外部 DatasetDictionary ──────┴── Arc<DictionaryInner>
                                     ├── 文件路径、只读属性
                                     └── RwLock（生命周期、HashMap<String, u32>、写状态）
```

`src/dictionary.rs` 管理公开句柄、共享状态、锁、文本读写和校验；`src/dataset.rs` 负责打开、复用和失效。`DatasetDictionary` 不持有 `DataSet`；字典方法不读取 dataset registry、不获取 dataset mutex。registry 在 dataset 打开期间保留共享状态，释放单个字典句柄不销毁它。

首次加载在 dataset mutex 下执行，确保同名字典只有一份共享状态。已有 key 只获取所属字典的读锁，同一字典可并行读取，不同字典不会因读写争用同一把锁。可写字典未命中时，先释放读锁再获取写锁，重新检查生命周期和 key，然后在写锁内完成分配、追加、同步与发布。Store 已限制同一目录仅有一个可写实例，不增加文件锁。

只保留一份 key → ID 映射。已有 key 平均 `O(1)` 查找；连续 ID 验证通过后，下一个 ID 可由映射长度加一并做范围检查，不需要独立计数文件。`list_keys` 在字典读锁内复制一次 `(ID, key)` 快照，释放锁后再排序并返回 key，时间 `O(n log n)`，不常驻额外的 `Vec<String>`。

## 5. 打开、分配与持久化

1. **打开**：校验名称和 dataset 状态。命中当前 dataset 的缓存则返回引用同一状态的句柄；否则校验目录项、按读写模式打开文件，并在完整验证后发布映射。可写模式首次加载时同步字典文件；Unix 上还同步 `dictionary/` 和 dataset type 目录，依次确认文件条目和字典目录条目。其他平台同步字典文件，但不承诺掉电时新建目录项已持久化。只读模式不执行同步。
2. **命中**：校验 key 后直接返回已加载的 ID，不重开文件。只读模式查不到时直接返回错误；可写模式才进入分配流程。
3. **分配**：检查字典允许继续写入、下一 ID 未耗尽。以 append 模式打开既有字典文件，不使用自动创建，避免文件意外消失时把旧缓存接到新文件上。写入完整的 `key,id\n`，同步文件，关闭文件，然后更新 `HashMap` 并返回 ID。只关闭文件不等于同步成功。
4. **失败**：如果在可能已写入后报错，当前调用不返回 ID，不更新映射，并标记该字典状态为写入结果不确定。同一实例仍可查询此前已加载的 key，但不能再用旧映射继续分配。关闭并以可写模式重新打开 dataset 后重新加载和校验；如果磁盘上留有完整新行，则保留该映射，并在作为可写映射使用前同步确认；如果留下不完整行，则打开失败，不在 API 内自动修复。

同步成功与业务 record 写入是两个独立操作，不提供原子事务。调用方应先取得字典 ID，再把它写入 record。record 写入失败可能留下未引用的字典项，这是允许的；也不因此回收 ID。

## 6. 只读快照与生命周期

- 一个只读 dataset 实例在首次打开某字典时加载文件，之后复用该快照，不追踪其他 Store 的追加。需要看到新映射时，重新打开 dataset。首次加载如果恰好读到并发追加留下的半行，验证失败且不缓存，可重试；不保证与另一个 Store 的写入或同步完成点一致。
- 显式关闭 dataset 时，在 dataset mutex 下逐一取得字典写锁、等待已开始的追加完成并使共享状态失效，再完成关闭。锁顺序单向：dataset mutex → 字典写锁；字典内部不会反向获取 dataset mutex。关闭返回后，即使外部仍持有底层 `Arc`，其所有字典操作也会因状态失效而失败。段文件的后台 idle-close 不使字典句柄失效。
- 关闭或释放 Store 时，在释放 Store 写锁前使字典状态失效，即使 dataset 关闭步骤报错也不跳过失效。保留的旧 dataset 句柄不能重新打开字典，从而不会和接手写锁的新 Store 形成两份分配状态。
- 重复关闭已关闭的 dataset 不能再次使 Store 中同名的替代实例失效，否则再次打开可能产生两份分配状态。
- Store 重命名 dataset 时，`dictionary/` 随 dataset type 目录移动；删除时随目录删除。两者都不能让旧句柄继续写入原路径或同路径重新创建的 dataset。正常 dataset 加载不扫描字典，旧 dataset 不需要格式迁移，也不会因此创建 `dictionary/`。

## 7. 验证要点

| 场景 | 要验证的行为 |
|------|--------------|
| 分配、重开与排序 | 从 `1` 分配；重复 key 和重开后 ID 不变；中文及空格原样返回；列表按 ID 而非字典序排列 |
| 并发与隔离 | 同一 dataset 多句柄并发打开和分配时没有重复 ID；不同字典及 dataset type 独立从 `1` 起；已经打开的字典查询不依赖 dataset mutex |
| 路径与格式 | 非法名称、大小写别名、非法 key、坏 UTF-8、重复 key、跳号、溢出和半行均报错 |
| 耐久与失败 | 写入及同步成功才返回新 ID；注入写入或同步失败时不发布映射、不继续分配；重开可区分完整行和损坏尾行 |
| 只读与生命周期 | 不创建文件或分配未知 key；快照不刷新；关闭、重命名、删除后的旧句柄不能操作，新句柄按当前路径重新加载 |
