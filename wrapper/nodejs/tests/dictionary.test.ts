import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { DatasetDictionary, Store } from "../index";

function makeTmpDir(): string {
  return mkdtempSync(join(tmpdir(), "timslite-dictionary-test-"));
}

function withStore(fn: (store: Store, dir: string) => void): void {
  const dir = makeTmpDir();
  try {
    const store = Store.open(dir, { enableBackgroundThread: false });
    fn(store, dir);
    store.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

describe("dataset dictionary", () => {
  it("assigns stable numeric IDs and lists keys in ID order", () => {
    withStore((store) => {
      store.createDataset("metrics", "raw");
      const ds = store.openDataset("metrics", "raw");
      const dict = ds.openDictionary("station");

      assert(dict instanceof DatasetDictionary);

      const zeta = dict.keyIdentifier("zeta");
      assert.equal(typeof zeta, "number");
      assert.equal(zeta, 1);
      assert.equal(dict.keyIdentifier("alpha"), 2);
      assert.equal(dict.keyIdentifier("mike"), 3);

      // Existing keys never allocate a new ID.
      assert.equal(dict.keyIdentifier("zeta"), 1);

      // Sorted by numeric ID, not lexicographically.
      assert.deepEqual(dict.listKeys(), ["zeta", "alpha", "mike"]);

      ds.close();
    });
  });

  it("persists IDs across dataset and store reopen", () => {
    const dir = makeTmpDir();
    try {
      {
        const store = Store.open(dir, { enableBackgroundThread: false });
        store.createDataset("metrics", "raw");
        const ds = store.openDataset("metrics", "raw");
        const dict = ds.openDictionary("station");
        assert.equal(dict.keyIdentifier("north"), 1);
        assert.equal(dict.keyIdentifier("south"), 2);
        ds.close();
        store.close();
      }

      {
        const store = Store.open(dir, { enableBackgroundThread: false });
        const ds = store.openDataset("metrics", "raw");
        const dict = ds.openDictionary("station");
        assert.equal(dict.keyIdentifier("south"), 2);
        assert.deepEqual(dict.listKeys(), ["north", "south"]);
        ds.close();
        store.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("preserves UTF-8 keys including embedded NUL across reopen", () => {
    const dir = makeTmpDir();
    try {
      const keys = ["北京北站", "Shanghai West", "a\u0000b"];

      {
        const store = Store.open(dir, { enableBackgroundThread: false });
        store.createDataset("metrics", "raw");
        const ds = store.openDataset("metrics", "raw");
        const dict = ds.openDictionary("station");
        keys.forEach((key, index) => {
          assert.equal(dict.keyIdentifier(key), index + 1);
        });
        assert.deepEqual(dict.listKeys(), keys);
        ds.close();
        store.close();
      }

      {
        const store = Store.open(dir, { enableBackgroundThread: false });
        const ds = store.openDataset("metrics", "raw");
        const dict = ds.openDictionary("station");
        assert.deepEqual(dict.listKeys(), keys);
        keys.forEach((key, index) => {
          assert.equal(dict.keyIdentifier(key), index + 1);
        });
        ds.close();
        store.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("read-only datasets resolve known keys and reject unknown keys", () => {
    const dir = makeTmpDir();
    try {
      {
        const store = Store.open(dir, { enableBackgroundThread: false });
        store.createDataset("metrics", "raw");
        const ds = store.openDataset("metrics", "raw");
        ds.openDictionary("station").keyIdentifier("north");
        ds.close();
        store.close();
      }

      const readOnly = Store.open(dir, {
        enableBackgroundThread: false,
        readOnly: true,
      });
      const ds = readOnly.openDataset("metrics", "raw");
      const dict = ds.openDictionary("station");
      assert.equal(dict.keyIdentifier("north"), 1);
      assert.deepEqual(dict.listKeys(), ["north"]);

      assert.throws(() => dict.keyIdentifier("south"), /TMSL_NOT_FOUND/);
      assert.deepEqual(dict.listKeys(), ["north"]);

      // A missing dictionary is a not-found error and is never created.
      assert.throws(() => ds.openDictionary("absent"), /TMSL_NOT_FOUND/);
      assert.equal(
        existsSync(join(dir, "metrics", "raw", "dictionary", "absent")),
        false,
      );

      ds.close();
      readOnly.close();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("invalidates dictionary handles when the dataset closes", () => {
    withStore((store) => {
      store.createDataset("metrics", "raw");
      const ds = store.openDataset("metrics", "raw");
      const dict = ds.openDictionary("station");
      assert.equal(dict.keyIdentifier("north"), 1);

      ds.close();

      assert.throws(() => dict.keyIdentifier("north"), /TMSL_INVALID_DATA/);
      assert.throws(() => dict.listKeys(), /TMSL_INVALID_DATA/);
    });
  });

  it("rejects invalid dictionary names and keys", () => {
    withStore((store) => {
      store.createDataset("metrics", "raw");
      const ds = store.openDataset("metrics", "raw");

      assert.throws(() => ds.openDictionary("bad/name"), /TMSL_INVALID_DATA/);
      assert.throws(() => ds.openDictionary("bad name"), /TMSL_INVALID_DATA/);
      assert.throws(() => ds.openDictionary(""), /TMSL_INVALID_DATA/);

      const dict = ds.openDictionary("station");
      assert.throws(() => dict.keyIdentifier(""), /TMSL_INVALID_DATA/);
      assert.throws(() => dict.keyIdentifier("a,b"), /TMSL_INVALID_DATA/);
      assert.throws(() => dict.keyIdentifier("line\nbreak"), /TMSL_INVALID_DATA/);
      assert.deepEqual(dict.listKeys(), []);

      ds.close();
    });
  });

  it("shares one dictionary mapping across handles", () => {
    withStore((store) => {
      store.createDataset("metrics", "raw");
      const ds = store.openDataset("metrics", "raw");
      const first = ds.openDictionary("station");
      const second = ds.openDictionary("station");

      assert.equal(first.keyIdentifier("north"), 1);
      assert.equal(second.keyIdentifier("north"), 1);
      assert.equal(second.keyIdentifier("south"), 2);
      assert.deepEqual(first.listKeys(), ["north", "south"]);

      ds.close();
    });
  });
});