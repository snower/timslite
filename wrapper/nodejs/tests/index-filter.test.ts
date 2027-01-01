import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import { Store } from "../index";

function makeTmpDir(): string {
  return mkdtempSync(join(tmpdir(), "timslite-index-filter-"));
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

const U64_MAX = 0xffff_ffff_ffff_ffffn;
const U64_MAX_BYTES = Buffer.from([0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);

function u64Le(value: bigint): Buffer {
  const buffer = Buffer.alloc(8);
  buffer.writeBigUInt64LE(value);
  return buffer;
}

function f64Le(value: number): Buffer {
  const buffer = Buffer.alloc(8);
  buffer.writeDoubleLE(value, 0);
  return buffer;
}

function seed(store: Store) {
  store.createDataset("filtered", "data", { indexDataSize: 8 });
  const ds = store.openDataset("filtered", "data");
  ds.writeWithIndexData(1n, Buffer.from("max"), U64_MAX_BYTES);
  ds.writeWithIndexData(2n, Buffer.from("zero"), Buffer.alloc(8));
  ds.writeWithIndexData(3n, Buffer.from("float"), f64Le(1.5));
  ds.writeWithIndexData(4n, Buffer.from("one"), u64Le(1n));
  return ds;
}

describe("index filter", () => {
  it("matches an exact u64::MAX index field across every projection", () => {
    withStore((store) => {
      const ds = seed(store);
      const filter = ds.compileIndexFilter({ "<Q0": U64_MAX });

      const all = ds.queryAllWithIndexFilter(1n, 4n, filter);
      assert.equal(all.length, 1);
      assert.equal(all[0][0], 1n);
      assert.deepEqual(Buffer.from(all[0][1]), Buffer.from("max"));

      const iterated: Array<[number, Buffer]> = [];
      for (const row of ds.queryWithIndexFilter(1n, 4n, filter)) {
        iterated.push(row);
      }
      assert.equal(iterated.length, 1);
      assert.equal(iterated[0][0], 1);
      assert.deepEqual(Buffer.from(iterated[0][1]), Buffer.from("max"));

      const lengths = ds.queryLengthAllWithIndexFilter(1n, 4n, filter);
      assert.deepEqual(lengths, [[1n, 3]]);
      const lengthIterated = Array.from(ds.queryLengthWithIndexFilter(1n, 4n, filter));
      assert.deepEqual(lengthIterated, [[1, 3]]);

      const bitmap = ds.queryExistWithIndexFilter(1n, 4n, filter);
      assert(Buffer.isBuffer(bitmap));
      assert(bitmap.length > 0);
      // Bit 0 corresponds to start_ts (1n).
      assert.equal(bitmap[0] & 0b0001, 0b0001);
      assert.equal(bitmap[0] & 0b1110, 0);

      ds.close();
    });
  });

  it("reuses one compiled filter for the same dataset and width", () => {
    withStore((store) => {
      const ds = seed(store);
      const filter = ds.compileIndexFilter({ "<Q0": 1n });

      assert.deepEqual(
        ds.queryAllWithIndexFilter(1n, 4n, filter).map(([ts]) => ts),
        [4n],
      );
      assert.deepEqual(
        ds.queryLengthAllWithIndexFilter(1n, 4n, filter).map(([ts]) => ts),
        [4n],
      );
      assert.deepEqual([...ds.queryWithIndexFilter(1n, 4n, filter)].map(([ts]) => ts), [4]);
      ds.close();
    });
  });

  it("keeps the compiled filter alive inside an iterator after the source is dropped", () => {
    withStore((store) => {
      const ds = seed(store);
      let filter: any = ds.compileIndexFilter({ "<Q0": U64_MAX });
      const iter = ds.queryWithIndexFilter(1n, 4n, filter);
      filter = undefined;
      const rows = Array.from(iter);
      assert.equal(rows.length, 1);
      assert.equal(rows[0][0], 1);
      ds.close();
    });
  });

  it("accepts safe integral numbers and fractional floats", () => {
    withStore((store) => {
      const ds = seed(store);
      const intFilter = ds.compileIndexFilter({ "<Q0": 1 });
      assert.deepEqual(
        ds.queryAllWithIndexFilter(1n, 4n, intFilter).map(([ts]) => ts),
        [4n],
      );

      const floatFilter = ds.compileIndexFilter({ "<d0": 1.5 });
      assert.deepEqual(
        ds.queryAllWithIndexFilter(1n, 4n, floatFilter).map(([ts]) => ts),
        [3n],
      );

      const nullPrototype: Record<string, unknown> = Object.create(null);
      nullPrototype["<Q0"] = 1n;
      const nullProtoFilter = ds.compileIndexFilter(nullPrototype);
      assert.deepEqual(
        ds.queryAllWithIndexFilter(1n, 4n, nullProtoFilter).map(([ts]) => ts),
        [4n],
      );
      ds.close();
    });
  });

  it("supports nested query and field operator objects", () => {
    withStore((store) => {
      const ds = seed(store);
      const filter = ds.compileIndexFilter({
        $or: [
          { "<Q0": { $in: [U64_MAX, 2n] } },
          { "<Q0": 1n },
        ],
      });
      assert.deepEqual(
        ds.queryAllWithIndexFilter(1n, 4n, filter).map(([ts]) => ts),
        [1n, 4n],
      );
      ds.close();
    });
  });

  it("rejects cross-width reuse even for an empty range", () => {
    withStore((store) => {
      store.createDataset("w8", "data", { indexDataSize: 8 });
      store.createDataset("w4", "data", { indexDataSize: 4 });
      const ds8 = store.openDataset("w8", "data");
      const ds4 = store.openDataset("w4", "data");
      const filter = ds8.compileIndexFilter({ "<Q0": 1n });

      assert.throws(
        () => ds4.queryAllWithIndexFilter(1n, 4n, filter),
        /TMSL_INVALID_DATA/,
      );
      assert.throws(
        () => ds4.queryExistWithIndexFilter(10n, 10n, filter),
        /TMSL_INVALID_DATA/,
      );
      ds8.close();
      ds4.close();
    });
  });

  it("rejects unsupported values and malformed documents", () => {
    withStore((store) => {
      const ds = seed(store);
      const invalid: Array<[string, any]> = [
        ["null value", { "<Q0": null }],
        ["undefined value", { "<Q0": undefined }],
        ["string value", { "<Q0": "1" }],
        ["boolean value", { "<Q0": true }],
        ["NaN", { "<Q0": Number.NaN }],
        ["Infinity", { "<Q0": Number.POSITIVE_INFINITY }],
        ["unsafe integral number", { "<Q0": 2 ** 53 }],
        ["bigint above u64", { "<Q0": 1n << 64n }],
        ["bigint below i64", { "<Q0": -(1n << 63n) - 1n }],
        ["array hole", { "<Q0": { $in: [1, , 3] } }],
        ["Date value", { "<Q0": new Date() }],
        ["non-plain prototype", Object.assign(Object.create({ inherited: 1n }), { "<Q0": 1n })],
        ["top-level array", [{ "<Q0": 1n }]],
        ["top-level null", null],
        ["symbol value", { "<Q0": Symbol("x") }],
      ];

      for (const [label, document] of invalid) {
        assert.throws(
          () => ds.compileIndexFilter(document),
          /TMSL_INVALID_DATA/,
          label,
        );
      }

      const cyclic: any = {};
      cyclic.self = cyclic;
      assert.throws(() => ds.compileIndexFilter(cyclic), /TMSL_INVALID_DATA/);

      // A cycle reached through a second access creates a fresh N-API handle for
      // the same object, so cycle detection must use strict equality, not raw
      // handle pointer identity.
      const first: any = {};
      const second: any = { first };
      first.second = second;
      assert.throws(() => ds.compileIndexFilter(first), /cyclic/i);

      const nulKey: any = {};
      nulKey["<Q0\u0000evil"] = 1n;
      assert.throws(() => ds.compileIndexFilter(nulKey), /TMSL_INVALID_DATA/);

      let deep: any = 1n;
      for (let i = 0; i < 200; i++) {
        deep = { nested: deep };
      }
      assert.throws(() => ds.compileIndexFilter(deep), /TMSL_INVALID_DATA/);

      ds.close();
    });
  });

  it("does not mutate the compiled filter after an empty query", () => {
    withStore((store) => {
      const ds = seed(store);
      const filter = ds.compileIndexFilter({ "<Q0": U64_MAX });
      assert.equal(ds.queryAllWithIndexFilter(5n, 1n, filter).length, 0);
      assert.deepEqual(
        ds.queryAllWithIndexFilter(1n, 4n, filter).map(([ts]) => ts),
        [1n],
      );
      ds.close();
    });
  });

  it("accepts i64::MIN through the signed 8-byte field", () => {
    withStore((store) => {
      store.createDataset("signed", "data", { indexDataSize: 8 });
      const ds = store.openDataset("signed", "data");
      const i64MinBytes = Buffer.from([0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80]);
      ds.writeWithIndexData(1n, Buffer.from("min"), i64MinBytes);

      const filter = ds.compileIndexFilter({ "<q0": -(1n << 63n) });
      assert.deepEqual(
        ds.queryAllWithIndexFilter(1n, 1n, filter).map(([ts]) => ts),
        [1n],
      );
      ds.close();
    });
  });

  it("reads points only when the index filter matches", () => {
    withStore((store) => {
      const ds = seed(store);
      const filter = ds.compileIndexFilter({ "<Q0": U64_MAX });

      const hit = ds.readWithIndexFilter(1n, filter);
      assert(hit !== null);
      assert.equal(typeof hit[0], "bigint");
      assert.equal(hit[0], 1n);
      assert.deepEqual(Buffer.from(hit[1]), Buffer.from("max"));

      assert.equal(ds.readWithIndexFilter(2n, filter), null);
      assert.equal(ds.readWithIndexFilter(99n, filter), null);

      assert.equal(ds.readExistWithIndexFilter(1n, filter), true);
      assert.equal(ds.readExistWithIndexFilter(2n, filter), false);
      assert.equal(ds.readExistWithIndexFilter(99n, filter), false);

      assert.equal(ds.readLengthWithIndexFilter(1n, filter), 3);
      assert.equal(ds.readLengthWithIndexFilter(2n, filter), null);
      assert.equal(ds.readLengthWithIndexFilter(99n, filter), null);

      ds.close();
    });
  });

  it("returns length zero and existence for a stored empty record", () => {
    withStore((store) => {
      store.createDataset("empty", "data", { indexDataSize: 8 });
      const ds = store.openDataset("empty", "data");
      ds.writeWithIndexData(1n, Buffer.alloc(0), u64Le(7n));
      const filter = ds.compileIndexFilter({ "<Q0": 7n });

      assert.equal(ds.readExistWithIndexFilter(1n, filter), true);
      assert.equal(ds.readLengthWithIndexFilter(1n, filter), 0);
      const record = ds.readWithIndexFilter(1n, filter);
      assert(record !== null);
      assert.equal(record[1].length, 0);

      ds.close();
    });
  });

  it("never falls back from the latest written timestamp", () => {
    withStore((store) => {
      const ds = seed(store);

      const maxFilter = ds.compileIndexFilter({ "<Q0": U64_MAX });
      assert.equal(ds.readLatestWithIndexFilter(maxFilter), null);

      const oneFilter = ds.compileIndexFilter({ "<Q0": 1n });
      const latest = ds.readLatestWithIndexFilter(oneFilter);
      assert(latest !== null);
      assert.equal(latest[0], 4n);
      assert.deepEqual(Buffer.from(latest[1]), Buffer.from("one"));

      ds.close();
    });
  });

  it("counts the inclusive range as an ordinary number", () => {
    withStore((store) => {
      const ds = seed(store);
      assert.equal(typeof ds.count(1n, 4n), "number");
      assert.equal(ds.count(1n, 4n), 4);
      assert.equal(ds.count(2n, 3n), 2);
      assert.equal(ds.count(4n, 1n), 0);
      assert.equal(ds.count(10n, 20n), 0);

      const filter = ds.compileIndexFilter({ "<Q0": U64_MAX });
      assert.equal(ds.countWithIndexFilter(1n, 4n, filter), 1);
      assert.equal(ds.countWithIndexFilter(2n, 4n, filter), 0);
      assert.equal(ds.countWithIndexFilter(4n, 1n, filter), 0);

      store.createDataset("negative", "data");
      const negative = store.openDataset("negative", "data");
      negative.write(-2n, Buffer.from("minus-two"));
      negative.write(-1n, Buffer.from("minus-one"));
      assert.equal(negative.count(-2n, -1n), 2);
      assert.equal(negative.count(-1n, -2n), 0);
      assert.equal(negative.count(-3n, -3n), 0);

      negative.close();
      ds.close();
    });
  });

  it("rejects cross-width reuse on absent points, latest and counts", () => {
    withStore((store) => {
      store.createDataset("rf-w8", "data", { indexDataSize: 8 });
      store.createDataset("rf-w4", "data", { indexDataSize: 4 });
      const ds8 = store.openDataset("rf-w8", "data");
      const ds4 = store.openDataset("rf-w4", "data");
      const filter = ds8.compileIndexFilter({ "<Q0": 1n });

      assert.throws(
        () => ds4.readWithIndexFilter(99n, filter),
        /TMSL_INVALID_DATA/,
      );
      assert.throws(
        () => ds4.readLatestWithIndexFilter(filter),
        /TMSL_INVALID_DATA/,
      );
      assert.throws(
        () => ds4.readExistWithIndexFilter(99n, filter),
        /TMSL_INVALID_DATA/,
      );
      assert.throws(
        () => ds4.readLengthWithIndexFilter(99n, filter),
        /TMSL_INVALID_DATA/,
      );
      assert.throws(
        () => ds4.countWithIndexFilter(10n, 10n, filter),
        /TMSL_INVALID_DATA/,
      );
      assert.throws(
        () => ds4.countWithIndexFilter(10n, 1n, filter),
        /TMSL_INVALID_DATA/,
      );

      ds8.close();
      ds4.close();
    });
  });

  it("rejects pathological negative bigints and huge arrays without aborting the harness", () => {
    const indexPath = join(fileURLToPath(new URL(".", import.meta.url)), "..", "index.js");
    const childScript = `
      const { Store } = require(${JSON.stringify(indexPath)});
      const { mkdtempSync, rmSync } = require("node:fs");
      const { tmpdir } = require("node:os");
      const { join } = require("node:path");
      const dir = mkdtempSync(join(tmpdir(), "timslite-filter-child-"));
      try {
        const store = Store.open(dir, { enableBackgroundThread: false });
        store.createDataset("d", "data", { indexDataSize: 8 });
        const ds = store.openDataset("d", "data");
        ds.writeWithIndexData(1n, Buffer.from("x"), Buffer.alloc(8));

        function expectInvalid(label, doc) {
          try {
            ds.compileIndexFilter(doc);
          } catch (e) {
            if (/TMSL_INVALID_DATA/.test(String(e && e.message))) return;
            console.error("WRONG_ERROR " + label + ": " + (e && e.message));
            process.exit(4);
          }
          console.error("ACCEPTED " + label);
          process.exit(3);
        }

        try {
          ds.compileIndexFilter({ "<q0": -(1n << 63n) });
        } catch (e) {
          console.error("I64_MIN_REJECTED: " + (e && e.message));
          process.exit(5);
        }

        expectInvalid("neg_1_127", { "<q0": -(1n << 127n) });
        expectInvalid("neg_u128_max", { "<q0": -((1n << 128n) - 1n) });
        expectInvalid("huge_array", { "<Q0": { $in: new Array(0xfffffff0) } });

        console.log("CHILD_OK");
        store.close();
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    `;

    const scriptPath = join(
      tmpdir(),
      `timslite-filter-child-${process.pid}-${Date.now()}.cjs`,
    );
    writeFileSync(scriptPath, childScript);
    try {
      const result = spawnSync(process.execPath, [scriptPath], {
        encoding: "utf8",
        timeout: 30_000,
      });
      assert.equal(
        result.status,
        0,
        `child failed: status=${result.status} signal=${result.signal}\nstdout=${result.stdout}\nstderr=${result.stderr}`,
      );
      assert.match(result.stdout, /CHILD_OK/);
    } finally {
      rmSync(scriptPath, { force: true });
    }
  });
});

describe("period counts and bitwise filters", () => {
  it("counts by period with zero alignment, inclusive end, and gaps omitted", () => {
    withStore((store) => {
      store.createDataset("periods", "data");
      const ds = store.openDataset("periods", "data");
      ds.write(-1n, Buffer.from("minus-one"));
      ds.write(0n, Buffer.from("zero"));
      ds.write(20n, Buffer.from("twenty"));

      const rows = ds.countByPeriod(-1n, 20n, 10n);
      assert.deepEqual(rows, [
        [-10n, 1],
        [0n, 1],
        [20n, 1],
      ]);
      assert.equal(typeof rows[0][0], "bigint");
      assert.equal(typeof rows[0][1], "number");

      assert.deepEqual(ds.countByPeriod(-1n, 0n, 10n), [
        [-10n, 1],
        [0n, 1],
      ]);
      assert.deepEqual(ds.countByPeriod(20n, -1n, 10n), []);
      assert.deepEqual(ds.countByPeriod(100n, 200n, 10n), []);

      assert.throws(
        () => ds.countByPeriod(20n, -1n, 0n),
        /TMSL_INVALID_DATA/,
      );
      assert.throws(
        () => ds.countByPeriod(-1n, 20n, -10n),
        /TMSL_INVALID_DATA/,
      );
      assert.throws(() => ds.countByPeriod(0 as any, 0n, 10n));
      assert.throws(() => ds.countByPeriod(0n, 0 as any, 10n));
      assert.throws(() => ds.countByPeriod(0n, 0n, 10 as any));

      ds.close();
    });
  });

  it("counts by period with a compiled high-bit bitwise filter", () => {
    withStore((store) => {
      store.createDataset("filtered-periods", "data", { indexDataSize: 8 });
      const ds = store.openDataset("filtered-periods", "data");
      const highBit = 1n << 63n;
      ds.writeWithIndexData(-1n, Buffer.from("minus-one"), u64Le(highBit));
      ds.writeWithIndexData(0n, Buffer.from("zero"), u64Le(1n));
      ds.writeWithIndexData(20n, Buffer.from("twenty"), u64Le(highBit | 1n));

      const filter = ds.compileIndexFilter({
        "<Q0": { $bitsAllSet: highBit },
      });
      assert.deepEqual(
        ds.queryAllWithIndexFilter(-1n, 20n, filter).map(([ts]) => ts),
        [-1n, 20n],
      );
      assert.deepEqual(ds.countByPeriodWithIndexFilter(-1n, 20n, 10n, filter), [
        [-10n, 1],
        [20n, 1],
      ]);

      const none = ds.compileIndexFilter({
        "<Q0": { $bitsAnySet: 1n << 62n },
      });
      assert.deepEqual(ds.countByPeriodWithIndexFilter(-1n, 20n, 10n, none), []);

      assert.throws(
        () => ds.countByPeriodWithIndexFilter(20n, -1n, 0n, filter),
        /TMSL_INVALID_DATA/,
      );

      store.createDataset("filtered-periods-w4", "data", { indexDataSize: 4 });
      const ds4 = store.openDataset("filtered-periods-w4", "data");
      assert.throws(
        () => ds4.countByPeriodWithIndexFilter(20n, -1n, 10n, filter),
        /TMSL_INVALID_DATA/,
      );
      assert.throws(
        () => ds4.countByPeriodWithIndexFilter(20n, 20n, 10n, filter),
        /TMSL_INVALID_DATA/,
      );

      ds4.close();
      ds.close();
    });
  });

  it("supports all four bitwise operators with bigint masks and high-bit arrays", () => {
    withStore((store) => {
      store.createDataset("bitwise", "data", { indexDataSize: 8 });
      const ds = store.openDataset("bitwise", "data");
      const highBit = 1n << 63n;
      ds.writeWithIndexData(1n, Buffer.from("both"), u64Le(highBit | 1n));
      ds.writeWithIndexData(2n, Buffer.from("high"), u64Le(highBit));
      ds.writeWithIndexData(3n, Buffer.from("low"), u64Le(1n));
      ds.writeWithIndexData(4n, Buffer.from("none"), u64Le(0n));

      const cases: Array<[string, bigint | number[], bigint[]]> = [
        ["$bitsAllSet", highBit | 1n, [1n]],
        ["$bitsAllClear", highBit | 1n, [4n]],
        ["$bitsAnySet", highBit | 1n, [1n, 2n, 3n]],
        ["$bitsAnyClear", highBit | 1n, [2n, 3n, 4n]],
      ];

      for (const [operator, mask, expected] of cases) {
        const bigintFilter = ds.compileIndexFilter({
          "<Q0": { [operator]: mask },
        });
        assert.deepEqual(
          ds.queryAllWithIndexFilter(1n, 4n, bigintFilter).map(([ts]) => ts),
          expected,
          `${operator} bigint mask`,
        );

        const arrayFilter = ds.compileIndexFilter({
          "<Q0": { [operator]: [63, 0] },
        });
        assert.deepEqual(
          ds.queryAllWithIndexFilter(1n, 4n, arrayFilter).map(([ts]) => ts),
          expected,
          `${operator} bit-position array`,
        );
      }

      assert.throws(
        () => ds.compileIndexFilter({ "<Q0": { $bitsAllSet: [64] } }),
        /TMSL_INVALID_DATA/,
      );
      assert.throws(
        () => ds.compileIndexFilter({ "<Q0": { $bitsAnySet: 1n << 64n } }),
        /TMSL_INVALID_DATA/,
      );

      ds.close();
    });
  });
});
