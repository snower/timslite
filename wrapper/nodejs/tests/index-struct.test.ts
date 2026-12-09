import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { CompiledIndexStruct, Store } from "../index";

const I64_MIN = -(1n << 63n);
const U64_MAX = (1n << 64n) - 1n;

function makeTmpDir(): string {
  return mkdtempSync(join(tmpdir(), "timslite-index-struct-"));
}

function withStore(fn: (store: Store) => void): void {
  const dir = makeTmpDir();
  try {
    const store = Store.open(dir, { enableBackgroundThread: false });
    fn(store);
    store.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

function f64Be(value: number): Buffer {
  const buffer = Buffer.alloc(8);
  buffer.writeDoubleBE(value, 0);
  return buffer;
}

function f64Le(value: number): Buffer {
  const buffer = Buffer.alloc(8);
  buffer.writeDoubleLE(value, 0);
  return buffer;
}

describe("compiled index struct codec", () => {
  it("round-trips big-endian HBI into exact native numbers", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 10 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct(">HBI");

      const encoded = compiled.encode([42, 7, 1000]);
      assert(Buffer.isBuffer(encoded));
      assert.deepEqual(
        Buffer.from(encoded),
        Buffer.from([0x00, 0x2a, 0x07, 0x00, 0x00, 0x03, 0xe8, 0, 0, 0]),
      );
      assert.deepEqual(compiled.decode(encoded), [42, 7, 1000]);

      ds.close();
    });
  });

  it("treats an unqualified layout as big-endian and supports little-endian", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 10 });
      const ds = store.openDataset("idx", "data");
      const plain = ds.compileIndexStruct("HBI");
      const big = ds.compileIndexStruct(">HBI");
      const little = ds.compileIndexStruct("<HBI");

      assert.deepEqual(plain.encode([42, 7, 1000]), big.encode([42, 7, 1000]));
      const encoded = little.encode([42, 7, 1000]);
      assert.deepEqual(
        Buffer.from(encoded),
        Buffer.from([0x2a, 0x00, 0x07, 0xe8, 0x03, 0x00, 0x00, 0, 0, 0]),
      );
      assert.deepEqual(little.decode(encoded), [42, 7, 1000]);

      ds.close();
    });
  });

  it("encodes, writes, filters and decodes through existing index data APIs", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 10 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct(">HBI");
      ds.writeWithIndexData(100n, Buffer.from("a"), compiled.encode([42, 7, 1000]));

      const read = ds.readWithIndexData(100n);
      assert(read !== null);
      const [, data, storedIndex] = read!;
      assert.deepEqual(Buffer.from(data), Buffer.from("a"));
      assert.deepEqual(compiled.decode(storedIndex), [42, 7, 1000]);

      const filter = ds.compileIndexFilter({ H0: 42, B2: 7, I3: 1000 });
      assert.deepEqual(
        ds.queryAllWithIndexFilter(100n, 100n, filter).map(([ts]) => ts),
        [100n],
      );

      ds.close();
    });
  });

  it("ignores nonzero trailing bytes when decoding", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 10 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct(">HBI");
      const raw = Buffer.from(compiled.encode([42, 7, 1000]));
      raw[7] = 1;
      raw[8] = 2;
      raw[9] = 3;
      assert.deepEqual(compiled.decode(raw), [42, 7, 1000]);
      ds.close();
    });
  });

  it("decodes q and Q as bigint and preserves the full 64-bit domain", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 16 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct(">qQ");

      const encoded = compiled.encode([I64_MIN, U64_MAX]);
      assert.deepEqual(
        Buffer.from(encoded),
        Buffer.from([
          0x80, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        ]),
      );
      assert.deepEqual(compiled.decode(encoded), [I64_MIN, U64_MAX]);

      ds.close();
    });
  });

  it("decodes narrow and 32-bit integers as numbers", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 4 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct(">i");
      assert.deepEqual(compiled.decode(compiled.encode([1000])), [1000]);
      ds.close();
    });
  });

  it("preserves negative zero for double and accepts integral numbers in float fields", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 8 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct(">d");

      const encoded = compiled.encode([-0]);
      assert.deepEqual(Buffer.from(encoded), f64Be(-0));
      const decoded = compiled.decode(encoded);
      assert(Object.is(decoded[0], -0));

      // A JS number in a float field is always F64, even when integral.
      assert.deepEqual(compiled.decode(compiled.encode([1])), [1]);
      assert.deepEqual(compiled.decode(compiled.encode([1.5])), [1.5]);

      ds.close();
    });
  });

  it("supports little-endian doubles", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 8 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct("<d");
      assert.deepEqual(Buffer.from(compiled.encode([1.5])), f64Le(1.5));
      ds.close();
    });
  });

  it("keeps a compiled codec usable after the dataset and store close", () => {
    const dir = makeTmpDir();
    try {
      const store = Store.open(dir, { enableBackgroundThread: false });
      store.createDataset("idx", "data", { indexDataSize: 10 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct(">HBI");
      const encoded = compiled.encode([42, 7, 1000]);
      store.close();

      assert.deepEqual(compiled.decode(encoded), [42, 7, 1000]);
      assert.deepEqual(
        Buffer.from(compiled.encode([1, 2, 3])),
        Buffer.from([0, 1, 2, 0, 0, 0, 3, 0, 0, 0]),
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("supports a zero-width empty layout", () => {
    withStore((store) => {
      store.createDataset("zero", "data", { indexDataSize: 0 });
      const ds = store.openDataset("zero", "data");
      const compiled = ds.compileIndexStruct("");
      assert.equal(compiled.encode([]).length, 0);
      assert.deepEqual(compiled.decode(Buffer.alloc(0)), []);
      assert.throws(() => ds.compileIndexStruct("<"), /TMSL_INVALID_DATA/);
      ds.close();
    });
  });

  it("exports the compiled class from the package entry", () => {
    assert.equal(typeof CompiledIndexStruct, "function");
  });
});

describe("compiled index struct rejections", () => {
  it("rejects booleans, strings, null and undefined", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 10 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct(">HBI");

      const invalid: Array<[string, any]> = [
        ["boolean true", [true, 7, 1000]],
        ["boolean false", [42, false, 1000]],
        ["string", ["42", 7, 1000]],
        ["null", [42, null, 1000]],
        ["undefined", [42, undefined, 1000]],
        ["object", [42, {}, 1000]],
        ["array", [42, [7], 1000]],
        ["date", [42, new Date(), 1000]],
      ];
      for (const [label, values] of invalid) {
        assert.throws(() => compiled.encode(values), /TMSL_INVALID_DATA/, label);
      }
      ds.close();
    });
  });

  it("rejects array holes", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 10 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct(">HBI");

      const holey = [42, , 1000] as number[];
      assert.throws(() => compiled.encode(holey), /TMSL_INVALID_DATA/);
      ds.close();
    });
  });

  it("rejects wrong argument counts before classifying elements", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 10 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct(">HBI");

      assert.throws(() => compiled.encode([42, 7] as any), /fields/);
      assert.throws(() => compiled.encode([42, 7, 1000, 5] as any), /fields/);

      // The element accessor must never run: the count check precedes conversion.
      const guarded: any[] = [];
      Object.defineProperty(guarded, "0", {
        get() {
          throw new Error("element-classified");
        },
      });
      guarded.length = 2;
      assert.throws(() => compiled.encode(guarded), /fields/);

      ds.close();
    });
  });

  it("enforces safe integers for numbers in integer fields", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 8 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct(">Q");

      assert.doesNotThrow(() => compiled.encode([Number.MAX_SAFE_INTEGER]));
      assert.throws(() => compiled.encode([2 ** 53]), /TMSL_INVALID_DATA/);
      assert.throws(() => compiled.encode([-(2 ** 53)]), /TMSL_INVALID_DATA/);
      assert.doesNotThrow(() => compiled.encode([2n ** 53n]));
      ds.close();
    });
  });

  it("rejects fractional numbers in integer fields", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 8 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct(">Q");
      assert.throws(() => compiled.encode([1.5]), /TMSL_INVALID_DATA/);
      assert.throws(() => compiled.encode([Number.NaN]), /TMSL_INVALID_DATA/);
      assert.throws(() => compiled.encode([Number.POSITIVE_INFINITY]), /TMSL_INVALID_DATA/);
      ds.close();
    });
  });

  it("enforces the signed/unsigned 64-bit union for bigint", () => {
    withStore((store) => {
      store.createDataset("signed", "data", { indexDataSize: 8 });
      store.createDataset("unsigned", "data", { indexDataSize: 8 });
      const signed = store.openDataset("signed", "data");
      const unsigned = store.openDataset("unsigned", "data");

      const q = signed.compileIndexStruct(">q");
      assert.doesNotThrow(() => q.encode([I64_MIN]));
      assert.throws(() => q.encode([I64_MIN - 1n]), /TMSL_INVALID_DATA/);

      const Q = unsigned.compileIndexStruct(">Q");
      assert.doesNotThrow(() => Q.encode([U64_MAX]));
      assert.throws(() => Q.encode([1n << 64n]), /TMSL_INVALID_DATA/);
      assert.throws(() => Q.encode([-1n]), /TMSL_INVALID_DATA/);

      signed.close();
      unsigned.close();
    });
  });

  it("rejects bigint in a float field and cross-width NaN for f", () => {
    withStore((store) => {
      store.createDataset("d", "data", { indexDataSize: 8 });
      store.createDataset("f", "data", { indexDataSize: 4 });
      const d = store.openDataset("d", "data");
      const f = store.openDataset("f", "data");
      const double = d.compileIndexStruct(">d");
      const single = f.compileIndexStruct(">f");

      assert.throws(() => double.encode([1n]), /TMSL_INVALID_DATA/);
      assert.doesNotThrow(() => double.encode([Number.NaN]));
      assert.throws(() => single.encode([Number.NaN]), /TMSL_INVALID_DATA/);

      d.close();
      f.close();
    });
  });

  it("rejects wrong buffer lengths", () => {
    withStore((store) => {
      store.createDataset("idx", "data", { indexDataSize: 10 });
      const ds = store.openDataset("idx", "data");
      const compiled = ds.compileIndexStruct(">HBI");
      assert.throws(() => compiled.decode(Buffer.alloc(9)), /TMSL_INVALID_DATA/);
      assert.throws(() => compiled.decode(Buffer.alloc(11)), /TMSL_INVALID_DATA/);
      ds.close();
    });
  });

  it("rejects unsupported formats and oversized layouts", () => {
    withStore((store) => {
      store.createDataset("narrow", "data", { indexDataSize: 5 });
      const ds = store.openDataset("narrow", "data");
      assert.throws(() => ds.compileIndexStruct(">T"), /TMSL_INVALID_DATA/);
      assert.throws(() => ds.compileIndexStruct(">Z"), /TMSL_INVALID_DATA/);
      assert.throws(() => ds.compileIndexStruct(">HBI"), /TMSL_INVALID_DATA/);
      ds.close();
    });
  });
});