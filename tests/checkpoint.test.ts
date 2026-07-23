import { test } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { Checkpoint } from "../src/checkpoint.js";

const tmpFile = (): string =>
  path.join(fs.mkdtempSync(path.join(os.tmpdir(), "ckpt-test-")), "c.checkpoint");

test("resume skips exactly the completed batches", async () => {
  const p = tmpFile();
  const first = await Checkpoint.open(p, "in.csv", 1000);
  first.markDone(0);
  first.markDone(2);
  first.close();

  const resumed = await Checkpoint.open(p, "in.csv", 1000);
  assert.equal(resumed.count, 2);
  assert.ok(resumed.has(0));
  assert.ok(resumed.has(2));
  assert.ok(!resumed.has(1));
  resumed.close();
});

test("torn trailing line is dropped; intact lines survive", async () => {
  const p = tmpFile();
  const first = await Checkpoint.open(p, "in.csv", 1000);
  first.markDone(4);
  first.markDone(9);
  first.close();

  // Simulate a crash mid-append: trailing bytes that are not a complete
  // integer line (no newline, non-numeric garbage).
  fs.appendFileSync(p, "1x@");

  const resumed = await Checkpoint.open(p, "in.csv", 1000);
  assert.equal(resumed.count, 2, "torn line must not be counted");
  assert.ok(resumed.has(4));
  assert.ok(resumed.has(9));

  // And the file must still be appendable after a torn tail.
  resumed.markDone(11);
  resumed.close();
  const again = await Checkpoint.open(p, "in.csv", 1000);
  assert.ok(again.has(11));
  again.close();
});

test("refuses to resume with a different batch size", async () => {
  const p = tmpFile();
  (await Checkpoint.open(p, "in.csv", 1000)).close();
  await assert.rejects(() => Checkpoint.open(p, "in.csv", 500), /different parameters/);
});

test("refuses to resume with a different input file", async () => {
  const p = tmpFile();
  (await Checkpoint.open(p, "in.csv", 1000)).close();
  await assert.rejects(() => Checkpoint.open(p, "other.csv", 1000), /different parameters/);
});

test("a fresh checkpoint reports nothing completed", async () => {
  const p = tmpFile();
  const cp = await Checkpoint.open(p, "in.csv", 1000);
  assert.equal(cp.count, 0);
  assert.ok(!cp.has(0));
  cp.close();
});
