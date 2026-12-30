import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { Store } from "../index";

function makeTmpDir(): string {
  return mkdtempSync(join(tmpdir(), "timslite-test-"));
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

describe("dataset", () => {
  describe("write and read", () => {
    it("single write and read", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.write(1n, Buffer.from("hello"));
        const result = ds.read(1n);
        assert(result !== null);
        const [ts, data] = result;
        assert.equal(ts, 1n);
        assert.deepEqual(Buffer.from(data), Buffer.from("hello"));
        ds.close();
      });
    });

    it("read nonexistent returns null", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        assert.equal(ds.read(999n), null);
        ds.close();
      });
    });

    it("multiple writes and reads", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 100n; i++) {
          ds.write(i, Buffer.from(`record_${i}`));
        }
        for (let i = 1n; i <= 100n; i++) {
          const result = ds.read(i);
          assert(result !== null);
          const [ts, data] = result;
          assert.equal(ts, i);
          assert.deepEqual(Buffer.from(data), Buffer.from(`record_${i}`));
        }
        ds.close();
      });
    });

    it("write with Uint8Array payload", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        const payload = new Uint8Array([0x00, 0x01, 0x02, 0xff]);
        ds.write(1n, payload);
        const result = ds.read(1n);
        assert(result !== null);
        assert.deepEqual(new Uint8Array(result[1]), payload);
        ds.close();
      });
    });

    it("write empty buffer", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.write(1n, Buffer.alloc(0));
        const result = ds.read(1n);
        assert(result !== null);
        assert.equal(result[1].length, 0);
        ds.close();
      });
    });

    it("negative timestamp reads are exact", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.write(-2n, Buffer.from("minus-two"));
        ds.write(-1n, Buffer.from("minus-one"));
        ds.write(1n, Buffer.from("one"));

        const r1 = ds.read(-1n);
        assert(r1 !== null);
        assert.equal(r1[0], -1n);
        assert.deepEqual(Buffer.from(r1[1]), Buffer.from("minus-one"));

        const r2 = ds.read(-2n);
        assert(r2 !== null);
        assert.equal(r2[0], -2n);
        assert.deepEqual(Buffer.from(r2[1]), Buffer.from("minus-two"));

        assert.equal(ds.read(-3n), null);

        assert.equal(ds.readExist(-1n), true);
        assert.equal(ds.readExist(-2n), true);
        assert.equal(ds.readExist(-3n), false);

        assert.equal(ds.readLength(-1n), 9);
        assert.equal(ds.readLength(-2n), 9);
        assert.equal(ds.readLength(-3n), null);

        assert.equal(ds.latestTimestamp, 1n);

        ds.close();
      });
    });
  });

  describe("readLatest", () => {
    it("returns latest written record", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.write(1n, Buffer.from("first"));
        ds.write(5n, Buffer.from("last"));
        const result = ds.readLatest();
        assert(result !== null);
        assert.equal(result[0], 5n);
        assert.deepEqual(Buffer.from(result[1]), Buffer.from("last"));
        ds.close();
      });
    });

    it("returns null for empty dataset", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        assert.equal(ds.readLatest(), null);
        ds.close();
      });
    });

    it("latestTimestamp property", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        assert.equal(ds.latestTimestamp, -(2n ** 63n));
        ds.write(10n, Buffer.from("data"));
        assert.equal(ds.latestTimestamp, 10n);
        ds.write(20n, Buffer.from("more"));
        assert.equal(ds.latestTimestamp, 20n);
        ds.close();
      });
    });
  });

  describe("append", () => {
    it("append creates new record", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.append(1n, Buffer.from("hello"));
        const result = ds.read(1n);
        assert(result !== null);
        assert.deepEqual(Buffer.from(result[1]), Buffer.from("hello"));
        ds.close();
      });
    });

    it("append to latest record concatenates", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.append(1n, Buffer.from("abc"));
        ds.append(1n, Buffer.from("de"));
        const result = ds.read(1n);
        assert(result !== null);
        assert.deepEqual(Buffer.from(result[1]), Buffer.from("abcde"));
        ds.close();
      });
    });

    it("append with empty buffer is no-op on existing", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.append(1n, Buffer.from("abc"));
        ds.append(1n, Buffer.alloc(0));
        const result = ds.read(1n);
        assert(result !== null);
        assert.deepEqual(Buffer.from(result[1]), Buffer.from("abc"));
        ds.close();
      });
    });

    it("append forward creates new timestamp", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.append(1n, Buffer.from("first"));
        ds.append(2n, Buffer.from("second"));
        const r1 = ds.read(1n);
        assert(r1 !== null);
        assert.deepEqual(Buffer.from(r1[1]), Buffer.from("first"));
        const r2 = ds.read(2n);
        assert(r2 !== null);
        assert.deepEqual(Buffer.from(r2[1]), Buffer.from("second"));
        ds.close();
      });
    });

    it("append with timestamp before latest throws", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.write(10n, Buffer.from("data"));
        assert.throws(() => ds.append(5n, Buffer.from("old")));
        ds.close();
      });
    });
  });

  describe("write_now and append_now", () => {
    it("write_now and append_now use current Unix timestamp", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");

        const before = Math.floor(Date.now() / 1000);
        ds.writeNow(Buffer.from("hello_now"));
        const after = Math.floor(Date.now() / 1000);

        const result = ds.readLatest();
        assert(result !== null);
        const [ts, data] = result;
        assert.equal(typeof ts, "bigint");
        assert(ts >= BigInt(before) && ts <= BigInt(after),
          `write_now timestamp ${ts} should be in [${before}, ${after}]`);
        assert.deepEqual(Buffer.from(data), Buffer.from("hello_now"));

        // Test appendNow
        ds.appendNow(Buffer.from("-appended"));
        const afterAppend = Math.floor(Date.now() / 1000);

        const appendResult = ds.readLatest();
        assert(appendResult !== null);
        const [appendTs, appendData] = appendResult;
        assert(appendTs >= ts && appendTs <= BigInt(afterAppend));
        if (appendTs === ts) {
          assert.deepEqual(Buffer.from(appendData), Buffer.from("hello_now-appended"));
        } else {
          assert.deepEqual(Buffer.from(appendData), Buffer.from("-appended"));
        }

        ds.close();
      });
    });
  });

  describe("delete", () => {
    it("delete removes record", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.write(1n, Buffer.from("temp"));
        const r1 = ds.read(1n);
        assert(r1 !== null);
        assert.deepEqual(Buffer.from(r1[1]), Buffer.from("temp"));
        ds.delete(1n);
        assert.equal(ds.read(1n), null);
        ds.close();
      });
    });

    it("delete nonexistent on non-empty dataset throws", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.write(1n, Buffer.from("data"));
        assert.throws(() => ds.delete(999n));
        ds.close();
      });
    });
  });

  describe("query", () => {
    it("query returns records in range", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 10n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const results: [number, Buffer][] = [];
        for (const [ts, data] of ds.query(3n, 7n)) {
          results.push([ts, Buffer.from(data)]);
        }
        assert.equal(results.length, 5);
        assert.equal(results[0][0], 3);
        assert.equal(results[4][0], 7);
        ds.close();
      });
    });

    it("queryAll returns all results as array", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const results = ds.queryAll(1n, 5n);
        assert.equal(results.length, 5);
        assert.equal(results[0][0], 1n);
        assert.equal(results[4][0], 5n);
        ds.close();
      });
    });

    it("query empty range returns no results", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.write(100n, Buffer.from("data"));
        const results = ds.queryAll(1n, 50n);
        assert.equal(results.length, 0);
        ds.close();
      });
    });

    it("queryExist returns bitmap buffer", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.write(1n, Buffer.from("data"));
        const bitmap = ds.queryExist(1n, 1n);
        assert(Buffer.isBuffer(bitmap));
        assert(bitmap.length > 0);
        ds.close();
      });
    });

    it("queryLength returns iterator of (timestamp, length)", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 10n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const results: [number, number][] = [];
        for (const [ts, len] of ds.queryLength(3n, 7n)) {
          results.push([ts, len]);
        }
        assert.equal(results.length, 5);
        assert.equal(results[0][0], 3);
        assert.equal(results[4][0], 7);
        for (const [, len] of results) {
          assert(typeof len === "number");
          assert(len > 0);
        }
        ds.close();
      });
    });

    it("queryLengthAll returns array of (timestamp, length)", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 20n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const results = ds.queryLengthAll(1n, 20n);
        assert.equal(results.length, 20);
        for (const [ts, len] of results) {
          assert(typeof ts === "bigint");
          assert(typeof len === "number");
          assert(len > 0);
        }
        ds.close();
      });
    });

    it("queryAll matches list(query())", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 10n; i++) {
          ds.write(i, Buffer.from(`d${i}`));
        }
        const arrayResult = ds.queryAll(1n, 10n);
        const iterResult: [bigint, Buffer][] = [];
        for (const [ts, data] of ds.query(1n, 10n)) {
          iterResult.push([BigInt(ts), Buffer.from(data)]);
        }
        assert.equal(arrayResult.length, iterResult.length);
        for (let i = 0; i < arrayResult.length; i++) {
          assert.equal(arrayResult[i][0], iterResult[i][0]);
          assert.deepEqual(arrayResult[i][1], iterResult[i][1]);
        }
        ds.close();
      });
    });
  });

  describe("query iterator methods", () => {
    it("query iterator reverse", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.query(1n, 5n);
        iter.reverse();
        const results: [number, Buffer][] = [];
        for (const [ts, data] of iter) {
          results.push([ts, Buffer.from(data)]);
        }
        assert.equal(results.length, 5);
        assert.equal(results[0][0], 5);
        assert.equal(results[1][0], 4);
        assert.equal(results[2][0], 3);
        assert.equal(results[3][0], 2);
        assert.equal(results[4][0], 1);
        assert.deepEqual(results[0][1], Buffer.from("r5"));
        assert.deepEqual(results[4][1], Buffer.from("r1"));
        ds.close();
      });
    });

    it("query iterator skip", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.query(1n, 5n);
        iter.skip(2);
        const results: [number, Buffer][] = [];
        for (const [ts, data] of iter) {
          results.push([ts, Buffer.from(data)]);
        }
        assert.equal(results.length, 3);
        assert.equal(results[0][0], 3);
        assert.equal(results[1][0], 4);
        assert.equal(results[2][0], 5);
        assert.deepEqual(results[0][1], Buffer.from("r3"));
        ds.close();
      });
    });

    it("query iterator collectAll", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.query(1n, 5n);
        const results = iter.collectAll();
        assert.equal(results.length, 5);
        assert.equal(results[0][0], 1);
        assert.equal(results[4][0], 5);
        assert.deepEqual(results[0][1], Buffer.from("r1"));
        assert.deepEqual(results[4][1], Buffer.from("r5"));
        ds.close();
      });
    });

    it("query iterator collectTake", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.query(1n, 5n);
        const results = iter.collectTake(3);
        assert.equal(results.length, 3);
        assert.equal(results[0][0], 1);
        assert.equal(results[1][0], 2);
        assert.equal(results[2][0], 3);
        assert.deepEqual(results[0][1], Buffer.from("r1"));
        assert.deepEqual(results[2][1], Buffer.from("r3"));
        ds.close();
      });
    });

    it("query iterator skip and reverse", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.query(1n, 5n);
        iter.skip(2);
        iter.reverse();
        const results: [number, Buffer][] = [];
        for (const [ts, data] of iter) {
          results.push([ts, Buffer.from(data)]);
        }
        assert.equal(results.length, 3);
        assert.equal(results[0][0], 5);
        assert.equal(results[1][0], 4);
        assert.equal(results[2][0], 3);
        assert.deepEqual(results[0][1], Buffer.from("r5"));
        assert.deepEqual(results[2][1], Buffer.from("r3"));
        ds.close();
      });
    });

    it("query iterator skip more than available", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 3n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.query(1n, 3n);
        iter.skip(100);
        const results = iter.collectAll();
        assert.equal(results.length, 0);
        ds.close();
      });
    });

    it("query length iterator reverse", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.queryLength(1n, 5n);
        iter.reverse();
        const results: [number, number][] = [];
        for (const [ts, len] of iter) {
          results.push([ts, len]);
        }
        assert.equal(results.length, 5);
        assert.equal(results[0][0], 5);
        assert.equal(results[1][0], 4);
        assert.equal(results[2][0], 3);
        assert.equal(results[3][0], 2);
        assert.equal(results[4][0], 1);
        for (const [, len] of results) {
          assert(typeof len === "number");
          assert(len > 0);
        }
        ds.close();
      });
    });

    it("query length iterator skip", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.queryLength(1n, 5n);
        iter.skip(2);
        const results: [number, number][] = [];
        for (const [ts, len] of iter) {
          results.push([ts, len]);
        }
        assert.equal(results.length, 3);
        assert.equal(results[0][0], 3);
        assert.equal(results[1][0], 4);
        assert.equal(results[2][0], 5);
        for (const [, len] of results) {
          assert(typeof len === "number");
          assert(len > 0);
        }
        ds.close();
      });
    });

    it("query length iterator collectAll", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.queryLength(1n, 5n);
        const results = iter.collectAll();
        assert.equal(results.length, 5);
        assert.equal(results[0][0], 1);
        assert.equal(results[4][0], 5);
        for (const [, len] of results) {
          assert(typeof len === "number");
          assert(len > 0);
        }
        ds.close();
      });
    });

    it("query length iterator collectTake", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.queryLength(1n, 5n);
        const results = iter.collectTake(3);
        assert.equal(results.length, 3);
        assert.equal(results[0][0], 1);
        assert.equal(results[1][0], 2);
        assert.equal(results[2][0], 3);
        for (const [, len] of results) {
          assert(typeof len === "number");
          assert(len > 0);
        }
        ds.close();
      });
    });
  });

  describe("query iterator reverse/skip support fluent chaining", () => {
    it("QueryIterator.reverse returns same iterator for chaining", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 3n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.query(1n, 3n);
        assert.equal(iter.reverse(), iter);
        const results = iter.collectAll();
        assert.equal(results.length, 3);
        assert.equal(results[0][0], 3);
        ds.close();
      });
    });

    it("QueryIterator.skip returns same iterator for chaining", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.query(1n, 5n);
        assert.equal(iter.skip(2), iter);
        const results = iter.collectAll();
        assert.equal(results.length, 3);
        assert.equal(results[0][0], 3);
        ds.close();
      });
    });

    it("QueryLengthIterator.reverse returns same iterator for chaining", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 3n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.queryLength(1n, 3n);
        assert.equal(iter.reverse(), iter);
        const results = iter.collectAll();
        assert.equal(results.length, 3);
        assert.equal(results[0][0], 3);
        ds.close();
      });
    });

    it("QueryLengthIterator.skip returns same iterator for chaining", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.queryLength(1n, 5n);
        assert.equal(iter.skip(2), iter);
        const results = iter.collectAll();
        assert.equal(results.length, 3);
        assert.equal(results[0][0], 3);
        ds.close();
      });
    });

    it("QueryIterator.skip(...).reverse().collectAll() fluent chain", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.query(1n, 5n);
        const results = iter.skip(1).reverse().collectAll();
        assert.equal(results.length, 4);
        assert.equal(results[0][0], 5);
        assert.equal(results[1][0], 4);
        assert.equal(results[2][0], 3);
        assert.equal(results[3][0], 2);
        ds.close();
      });
    });

    it("QueryLengthIterator.skip(...).reverse().collectAll() fluent chain", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        for (let i = 1n; i <= 5n; i++) {
          ds.write(i, Buffer.from(`r${i}`));
        }
        const iter = ds.queryLength(1n, 5n);
        const results = iter.skip(1).reverse().collectAll();
        assert.equal(results.length, 4);
        assert.equal(results[0][0], 5);
        assert.equal(results[1][0], 4);
        assert.equal(results[2][0], 3);
        assert.equal(results[3][0], 2);
        ds.close();
      });
    });
  });

  describe("sparse backfill", () => {
    it("live data and length scans resume after backfill without duplicating seen records", () => {
      withStore((store) => {
        store.createDataset("backfill", "data", { indexContinuous: false });
        const ds = store.openDataset("backfill", "data");
        ds.write(100n, Buffer.from("first"));
        ds.write(120n, Buffer.from("latest"));

        const dataIter = ds.query(0n, 200n);
        const lengthIter = ds.queryLength(0n, 200n);
        assert.equal(dataIter.next().value?.[0], 100);
        assert.equal(lengthIter.next().value?.[0], 100);

        // Sparse out-of-order writes backfill instead of being rejected.
        ds.write(85n, Buffer.from("before"));
        ds.write(70n, Buffer.from("earlier"));
        ds.write(110n, Buffer.from("between"));

        const liveData: number[] = [];
        for (const [ts] of dataIter) {
          liveData.push(ts);
        }
        const liveLengths: number[] = [];
        for (const [ts] of lengthIter) {
          liveLengths.push(ts);
        }
        assert.deepEqual(liveData, [110, 120]);
        assert.deepEqual(liveLengths, [110, 120]);

        // Fresh data and length scans see every backfilled timestamp.
        assert.deepEqual(
          ds.queryAll(0n, 200n).map(([ts]) => ts),
          [70n, 85n, 100n, 110n, 120n],
        );
        assert.deepEqual(
          ds.queryLengthAll(0n, 200n).map(([ts]) => ts),
          [70n, 85n, 100n, 110n, 120n],
        );

        const backfilled = ds.read(70n);
        assert(backfilled !== null);
        assert.equal(backfilled[0], 70n);
        assert.deepEqual(Buffer.from(backfilled[1]), Buffer.from("earlier"));
        assert.equal(ds.readLength(70n), 7);
        assert.equal(ds.readLatest()?.[0], 120n);
        assert.throws(() => ds.append(110n, Buffer.from("not-tail")));
        ds.close();
      });
    });

    it("live reverse data and length scans reseek after backfill", () => {
      withStore((store) => {
        store.createDataset("backfill-reverse", "data", { indexContinuous: false });
        const ds = store.openDataset("backfill-reverse", "data");
        for (const ts of [100n, 120n, 140n]) {
          ds.write(ts, Buffer.from("seed"));
        }

        const dataIter = ds.query(100n, 140n);
        const lengthIter = ds.queryLength(100n, 140n);
        dataIter.reverse();
        lengthIter.reverse();
        assert.equal(dataIter.next().value?.[0], 140);
        assert.equal(lengthIter.next().value?.[0], 140);
        assert.equal(dataIter.next().value?.[0], 120);
        assert.equal(lengthIter.next().value?.[0], 120);

        ds.write(110n, Buffer.from("backfill"));

        const dataTs: number[] = [];
        for (const [ts] of dataIter) {
          dataTs.push(ts);
        }
        const lengthTs: number[] = [];
        for (const [ts] of lengthIter) {
          lengthTs.push(ts);
        }
        assert.deepEqual(dataTs, [110, 100]);
        assert.deepEqual(lengthTs, [110, 100]);
        ds.close();
      });
    });
  });

  describe("flush and inspect", () => {
    it("flush does not throw", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.write(1n, Buffer.from("data"));
        ds.flush();
        ds.close();
      });
    });

    it("inspect returns info and state", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.write(1n, Buffer.from("data"));
        const result = ds.inspect();
        assert.equal(result.info.name, "test");
        assert.equal(result.info.datasetType, "data");
        assert(typeof result.info.identifier === "bigint");
        assert(typeof result.state.readOnly === "boolean");
        assert(typeof result.state.hasBlockCache === "boolean");
        assert(typeof result.state.hasJournal === "boolean");
        assert(typeof result.state.hasQueue === "boolean");
        ds.close();
      });
    });

    it("identifier is stable", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        const id = ds.identifier;
        assert(typeof id === "bigint");
        assert(id > 0n);
        ds.close();

        const ds2 = store.openDataset("test", "data");
        assert.equal(ds2.identifier, id);
        ds2.close();
      });
    });

    it("id getter returns handle id", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        const hid = ds.id;
        assert(typeof hid === "bigint");
        ds.close();
      });
    });

    it("dataDir getter returns path", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        const dir = ds.dataDir;
        assert(typeof dir === "string");
        assert(dir.length > 0);
        ds.close();
      });
    });
  });

  describe("index data", () => {
    it("write and append with index data roundtrip through point reads", () => {
      withStore((store) => {
        store.createDataset("indexed", "data", { indexDataSize: 3 });
        const ds = store.openDataset("indexed", "data");
        ds.writeWithIndexData(100n, Buffer.from("a"), Buffer.from([1, 2, 3]));
        ds.appendWithIndexData(100n, Buffer.from("b"), Buffer.from([4, 5, 6]));

        const result = ds.readWithIndexData(100n);
        assert(result !== null);
        const [ts, data, indexData] = result;
        assert.equal(ts, 100n);
        assert.deepEqual(Buffer.from(data), Buffer.from("ab"));
        assert.deepEqual(Buffer.from(indexData), Buffer.from([4, 5, 6]));

        // Ordinary read still returns the data without the extension.
        const plain = ds.read(100n);
        assert(plain !== null);
        assert.deepEqual(Buffer.from(plain[1]), Buffer.from("ab"));

        const latest = ds.readLatestWithIndexData();
        assert(latest !== null);
        assert.equal(latest[0], 100n);
        assert.deepEqual(Buffer.from(latest[1]), Buffer.from("ab"));
        assert.deepEqual(Buffer.from(latest[2]), Buffer.from([4, 5, 6]));
        ds.close();
      });
    });

    it("missing records and empty latest return null", () => {
      withStore((store) => {
        store.createDataset("indexed", "data", { indexDataSize: 2 });
        const ds = store.openDataset("indexed", "data");
        assert.equal(ds.readWithIndexData(1n), null);
        assert.equal(ds.readLatestWithIndexData(), null);

        ds.writeWithIndexData(5n, Buffer.from("only"), Buffer.from([7, 8]));
        assert.equal(ds.readWithIndexData(4n), null);
        ds.delete(5n);
        assert.equal(ds.readWithIndexData(5n), null);
        assert.equal(ds.readLatestWithIndexData(), null);
        ds.close();
      });
    });

    it("invalid index data length is rejected without mutation", () => {
      withStore((store) => {
        store.createDataset("indexed", "data", { indexDataSize: 3 });
        const ds = store.openDataset("indexed", "data");
        ds.writeWithIndexData(100n, Buffer.from("body"), Buffer.from([1, 2, 3]));

        assert.throws(() => ds.writeWithIndexData(100n, Buffer.from("x"), Buffer.from([1, 2])));
        assert.throws(
          () => ds.writeWithIndexData(200n, Buffer.from("y"), Buffer.from([1])),
          /TMSL_INVALID_DATA/,
        );
        assert.throws(() => ds.appendWithIndexData(100n, Buffer.from("z"), Buffer.from([1, 2])));
        assert.throws(() => ds.appendWithIndexData(100n, Buffer.from("z"), Buffer.from([1, 2])));

        const result = ds.readWithIndexData(100n);
        assert(result !== null);
        assert.deepEqual(Buffer.from(result[1]), Buffer.from("body"));
        assert.deepEqual(Buffer.from(result[2]), Buffer.from([1, 2, 3]));
        assert.equal(ds.readWithIndexData(200n), null);
        ds.close();
      });
    });

    it("zero index data size accepts only an empty extension", () => {
      withStore((store) => {
        store.createDataset("zero", "data");
        const ds = store.openDataset("zero", "data");
        ds.writeWithIndexData(1n, Buffer.from("a"), Buffer.alloc(0));
        const result = ds.readWithIndexData(1n);
        assert(result !== null);
        assert.equal(result[2].length, 0);
        assert.throws(() => ds.writeWithIndexData(2n, Buffer.from("b"), Buffer.from([9])));
        ds.close();
      });
    });

    it("ordinary writes fill zeros and updates preserve existing index data", () => {
      withStore((store) => {
        store.createDataset("indexed", "data", { indexDataSize: 3 });
        const ds = store.openDataset("indexed", "data");

        ds.write(1n, Buffer.from("plain"));
        let result = ds.readWithIndexData(1n);
        assert(result !== null);
        assert.deepEqual(Buffer.from(result[2]), Buffer.from([0, 0, 0]));

        ds.writeWithIndexData(1n, Buffer.from("explicit"), Buffer.from([1, 2, 3]));
        ds.write(1n, Buffer.from("corrected"));
        result = ds.readWithIndexData(1n);
        assert(result !== null);
        assert.deepEqual(Buffer.from(result[1]), Buffer.from("corrected"));
        assert.deepEqual(Buffer.from(result[2]), Buffer.from([1, 2, 3]));

        ds.append(1n, Buffer.from("!"));
        result = ds.readWithIndexData(1n);
        assert(result !== null);
        assert.deepEqual(Buffer.from(result[1]), Buffer.from("corrected!"));
        assert.deepEqual(Buffer.from(result[2]), Buffer.from([1, 2, 3]));
        ds.close();
      });
    });

    it("empty append keeps data and index data while validating length", () => {
      withStore((store) => {
        store.createDataset("indexed", "data", { indexDataSize: 3 });
        const ds = store.openDataset("indexed", "data");
        ds.writeWithIndexData(100n, Buffer.from("abc"), Buffer.from([1, 2, 3]));

        ds.appendWithIndexData(100n, Buffer.alloc(0), Buffer.from([7, 8, 9]));
        let result = ds.readWithIndexData(100n);
        assert(result !== null);
        assert.deepEqual(Buffer.from(result[1]), Buffer.from("abc"));
        assert.deepEqual(Buffer.from(result[2]), Buffer.from([1, 2, 3]));

        assert.throws(() =>
          ds.appendWithIndexData(100n, Buffer.alloc(0), Buffer.from([7, 8])),
        );
        result = ds.readWithIndexData(100n);
        assert(result !== null);
        assert.deepEqual(Buffer.from(result[2]), Buffer.from([1, 2, 3]));
        ds.close();
      });
    });

    it("write_now and append_now with index data follow existing clock conventions", () => {
      withStore((store) => {
        store.createDataset("indexed", "data", { indexDataSize: 2 });
        const ds = store.openDataset("indexed", "data");

        const before = Math.floor(Date.now() / 1000);
        ds.writeNowWithIndexData(Buffer.from("now"), Buffer.from([1, 2]));
        const after = Math.floor(Date.now() / 1000);

        const written = ds.readLatestWithIndexData();
        assert(written !== null);
        const [ts, data, indexData] = written;
        assert.equal(typeof ts, "bigint");
        assert(ts >= BigInt(before) && ts <= BigInt(after));
        assert.deepEqual(Buffer.from(data), Buffer.from("now"));
        assert.deepEqual(Buffer.from(indexData), Buffer.from([1, 2]));

        ds.appendNowWithIndexData(Buffer.from("-more"), Buffer.from([3, 4]));
        const appended = ds.readLatestWithIndexData();
        assert(appended !== null);
        assert.deepEqual(Buffer.from(appended[2]), Buffer.from([3, 4]));
        if (appended[0] === ts) {
          assert.deepEqual(Buffer.from(appended[1]), Buffer.from("now-more"));
        } else {
          assert.deepEqual(Buffer.from(appended[1]), Buffer.from("-more"));
        }
        ds.close();
      });
    });

    it("read-only datasets reject index-data writes", () => {
      const dir = makeTmpDir();
      try {
        const store = Store.open(dir, { enableBackgroundThread: false });
        store.createDataset("indexed", "data", { indexDataSize: 2 });
        store.close();

        const readOnly = Store.open(dir, {
          enableBackgroundThread: false,
          readOnly: true,
        });
        const ds = readOnly.openDataset("indexed", "data");
        assert.throws(() => ds.writeWithIndexData(1n, Buffer.from("a"), Buffer.from([1, 2])));
        assert.throws(() => ds.appendWithIndexData(1n, Buffer.from("a"), Buffer.from([1, 2])));
        ds.close();
        readOnly.close();
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });
  });

  describe("index-only data reads and patches", () => {
    it("reads index bytes and patches a subrange without changing the body", () => {
      withStore((store) => {
        store.createDataset("indexed", "data", { indexDataSize: 4 });
        const ds = store.openDataset("indexed", "data");
        ds.writeWithIndexData(100n, Buffer.from("payload"), Buffer.from([1, 2, 3, 4]));

        const before = ds.readIndexData(100n);
        assert(before !== null);
        assert.equal(before[0], 100n);
        assert.deepEqual(Buffer.from(before[1]), Buffer.from([1, 2, 3, 4]));

        ds.writeIndexData(100n, 1, Buffer.from([9, 8]));

        const after = ds.readIndexData(100n);
        assert(after !== null);
        assert.equal(after[0], 100n);
        assert.deepEqual(Buffer.from(after[1]), Buffer.from([1, 9, 8, 4]));

        const latest = ds.readLatestIndexData();
        assert(latest !== null);
        assert.equal(latest[0], 100n);
        assert.deepEqual(Buffer.from(latest[1]), Buffer.from([1, 9, 8, 4]));

        const body = ds.read(100n);
        assert(body !== null);
        assert.deepEqual(Buffer.from(body[1]), Buffer.from("payload"));
        const full = ds.readWithIndexData(100n);
        assert(full !== null);
        assert.deepEqual(Buffer.from(full[1]), Buffer.from("payload"));
        assert.deepEqual(Buffer.from(full[2]), Buffer.from([1, 9, 8, 4]));

        ds.writeIndexData(100n, 4, Buffer.alloc(0));
        const unchanged = ds.readIndexData(100n);
        assert(unchanged !== null);
        assert.deepEqual(Buffer.from(unchanged[1]), Buffer.from([1, 9, 8, 4]));

        ds.close();
      });
    });

    it("returns null for missing, deleted, and non-falling-back latest records", () => {
      withStore((store) => {
        store.createDataset("indexed", "data", { indexDataSize: 2 });
        const ds = store.openDataset("indexed", "data");
        assert.equal(ds.readIndexData(1n), null);
        assert.equal(ds.readLatestIndexData(), null);

        ds.writeWithIndexData(-1n, Buffer.from("minus"), Buffer.from([1, 2]));
        ds.writeWithIndexData(10n, Buffer.from("ten"), Buffer.from([3, 4]));
        const exact = ds.readIndexData(-1n);
        assert(exact !== null);
        assert.equal(exact[0], -1n);
        assert.deepEqual(Buffer.from(exact[1]), Buffer.from([1, 2]));
        assert.equal(ds.readIndexData(11n), null);

        ds.delete(10n);
        assert.equal(ds.readIndexData(10n), null);
        assert.equal(ds.readLatestIndexData(), null);

        assert.throws(() => ds.writeIndexData(10n, 0, Buffer.alloc(0)), /TMSL_NOT_FOUND/);
        assert.throws(() => ds.writeIndexData(999n, 0, Buffer.alloc(0)), /TMSL_NOT_FOUND/);

        ds.close();
      });
    });

    it("supports zero-width index data as a present empty value", () => {
      withStore((store) => {
        store.createDataset("zero", "data");
        const ds = store.openDataset("zero", "data");
        ds.write(7n, Buffer.from("body"));

        const exact = ds.readIndexData(7n);
        assert(exact !== null);
        assert.equal(exact[0], 7n);
        assert.equal(exact[1].length, 0);
        const latest = ds.readLatestIndexData();
        assert(latest !== null);
        assert.equal(latest[0], 7n);
        assert.equal(latest[1].length, 0);

        ds.writeIndexData(7n, 0, Buffer.alloc(0));
        assert.throws(() => ds.writeIndexData(7n, 1, Buffer.alloc(0)), /TMSL_INVALID_DATA/);
        assert.throws(() => ds.writeIndexData(7n, 0, Buffer.from([1])), /TMSL_INVALID_DATA/);
        ds.close();
      });
    });

    it("rejects invalid and wrapping offsets without mutating index data", () => {
      withStore((store) => {
        store.createDataset("indexed", "data", { indexDataSize: 4 });
        const ds = store.openDataset("indexed", "data");
        ds.writeWithIndexData(100n, Buffer.from("body"), Buffer.from([1, 2, 3, 4]));

        const invalidOffsets: Array<number | bigint> = [
          -1,
          -2147483648,
          -2147483649,
          1.5,
          Number.NaN,
          Number.POSITIVE_INFINITY,
          4294967295,
          4294967296,
          2147483648,
          2 ** 53,
          4294967296n,
          -2147483649n,
        ];
        for (const offset of invalidOffsets) {
          assert.throws(
            () => ds.writeIndexData(100n, offset, Buffer.from([9])),
            /TMSL_INVALID_DATA/,
            `offset ${String(offset)}`,
          );
        }

        assert.throws(() => ds.writeIndexData(100n, 3, Buffer.from([9, 8])), /TMSL_INVALID_DATA/);
        assert.throws(() => ds.writeIndexData(100n, 5, Buffer.alloc(0)), /TMSL_INVALID_DATA/);

        const unchanged = ds.readIndexData(100n);
        assert(unchanged !== null);
        assert.deepEqual(Buffer.from(unchanged[1]), Buffer.from([1, 2, 3, 4]));
        const body = ds.read(100n);
        assert(body !== null);
        assert.deepEqual(Buffer.from(body[1]), Buffer.from("body"));
        ds.close();
      });
    });

    it("read-only datasets allow index reads and reject patches", () => {
      const dir = makeTmpDir();
      try {
        const store = Store.open(dir, { enableBackgroundThread: false });
        store.createDataset("indexed", "data", { indexDataSize: 4 });
        const writable = store.openDataset("indexed", "data");
        writable.writeWithIndexData(100n, Buffer.from("body"), Buffer.from([1, 2, 3, 4]));
        writable.close();
        store.close();

        const readOnly = Store.open(dir, {
          enableBackgroundThread: false,
          readOnly: true,
        });
        const ds = readOnly.openDataset("indexed", "data");
        const read = ds.readIndexData(100n);
        assert(read !== null);
        assert.deepEqual(Buffer.from(read[1]), Buffer.from([1, 2, 3, 4]));
        const latest = ds.readLatestIndexData();
        assert(latest !== null);
        assert.deepEqual(Buffer.from(latest[1]), Buffer.from([1, 2, 3, 4]));
        assert.throws(() => ds.writeIndexData(100n, 1, Buffer.from([9, 8])), /TMSL_INVALID_DATA/);
        ds.close();
        readOnly.close();
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });

    it("closed datasets reject index-only operations", () => {
      withStore((store) => {
        store.createDataset("indexed", "data", { indexDataSize: 2 });
        const ds = store.openDataset("indexed", "data");
        ds.close();
        assert.throws(() => ds.readIndexData(1n));
        assert.throws(() => ds.readLatestIndexData());
        assert.throws(() => ds.writeIndexData(1n, 0, Buffer.from([1])));
      });
    });
  });

  describe("closed dataset operations", () => {
    it("operations on closed dataset throw", () => {
      withStore((store) => {
        store.createDataset("test", "data");
        const ds = store.openDataset("test", "data");
        ds.close();
        assert.throws(() => ds.write(1n, Buffer.from("data")));
        assert.throws(() => ds.read(1n));
        assert.throws(() => ds.readLatest());
        assert.throws(() => ds.append(1n, Buffer.from("data")));
        assert.throws(() => ds.delete(1n));
        assert.throws(() => ds.flush());
        assert.throws(() => ds.inspect());
      });
    });
  });
});
