# Wrapper index struct implementation plan

> **For agentic workers:** Run focused red/green tests per lane. Do not stage, commit, or update files outside your assigned wrapper.

**Goal:** Bind the Rust codec in C, Python, Node.js, Java, and .NET using native high-level values.

**Architecture:** Thin wrappers around `DataSet::compile_index_struct` and `CompiledIndexStruct::encode/decode`. C uses validated tagged values; Java and .NET use private UniFFI types. No Rust core changes or new dependencies.

**Tech Stack:** C ABI, PyO3, Node-API, UniFFI/Java 8, UniFFI/.NET 8.

**Spec:** [Wrapper API and conversion policy](../specs/2026-12-09-wrapper-index-struct-design.md).

**Validation (macOS arm64):** Rust core 1121 passed (2 ignored); C 42, Python 186, Node.js 159, Java 140, and .NET 154 passed, with no failures. The C smoke program also compiled against the public header, linked to the rebuilt shared library, and ran an encode/decode round trip. Other release platforms were not tested locally.

## Pass 1 — usable codec across all bindings

- [ ] **C lane** (`wrapper/cffi/**`): first add focused ABI tests, then implement tagged value ABI, compile/encode/decode and ownership functions in header/Rust. Test malformed tags, NULL/empty combinations and failure outputs, byte and typed-array deallocation. Focused Cargo test; parent runs all C tests and a real C header/link check.
- [ ] **Python and Node lane** (`wrapper/python/**`, `wrapper/nodejs/**`): first write native-language negative/positive tests, then wire compiled classes, raw value validation, exports and JS type declarations. Verify Python `bool` rejection, Node safe integer boundaries, array holes and signed zero, plus full-width integers. Use repository build scripts and focused Python/Node tests.
- [ ] **Java lane** (`wrapper/java/**`): first write JUnit tests, then add private UniFFI codec/value types and Java native-number API, generate bindings per Maven convention, test lifecycle and boxed/BigInteger mappings. Parent runs `mvn verify`.
- [ ] **.NET lane** (`wrapper/dotnet/**`): first write xUnit tests, then add private UniFFI codec/value types and managed native-number API, regenerate checked-in bindings using repository tooling; test disposal, exact CLR types and invalid boxed values. Parent runs `dotnet test wrapper/dotnet/Timslite.slnx` with the rebuilt native library.

## Shared acceptance cases

- [ ] Dataset width 10, `>HBI`, `[42, 7, 1000]` → `00 2a 07 00 00 03 e8 00 00 00`; decode exact native values. Write with existing index-data API, filter via `H0/B2/I3`, read and decode. Repeat little-endian for byte order; test nonzero tail, wrong count/length, unsupported `T`, zero-width/empty and detached codec.
- [ ] Preserve `i64::MIN` and `u64::MAX`, reject overflow and fractional integer inputs, verify exact `1.5` vs rejection of double `0.1` for `f`, and preserve negative zero. Observe red before implementation, focused green afterward.
- [ ] Reconcile native and high-level APIs, update architecture/phase and usage docs, run wrapper suites with fresh native binaries plus root serial suite, then get one Oracle gate focused on value conversion, lifetime and C ABI ownership.
