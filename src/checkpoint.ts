import * as fs from "node:fs";
import * as fsp from "node:fs/promises";

/**
 * Crash-safe progress log, so a restart never re-sends what already went out.
 *
 * Design notes:
 * - Append-only, one line per completed batch. Appends of a single short line
 *   are effectively atomic on POSIX; a torn final line (crash mid-write) is
 *   detected and discarded on load. We never rewrite the file.
 * - The unit of record is the *batch index*, which is deterministic for a
 *   given (input file, batchSize). That's why the header pins both: resuming
 *   with a different batch size or input would silently mis-align batches,
 *   so we refuse instead.
 * - fsync on every append would cost ~1 write per batch (cheap at 1000
 *   batches). We use it: the whole point of this file is surviving a crash,
 *   so trading a few ms for durability is the right side of the trade.
 */
export class Checkpoint {
  private fd: number | null = null;
  private done = new Set<number>();

  private constructor(
    private readonly path: string,
    readonly completedBatches: ReadonlySet<number>,
  ) {
    this.done = completedBatches as Set<number>;
  }

  static async open(path: string, inputFile: string, batchSize: number): Promise<Checkpoint> {
    const header = `# campaign-checkpoint v1 input=${inputFile} batchSize=${batchSize}`;
    const done = new Set<number>();

    let existing: string | null = null;
    try {
      existing = await fsp.readFile(path, "utf8");
    } catch {
      /* no checkpoint yet — fresh run */
    }

    if (existing !== null && existing.length > 0) {
      const lines = existing.split("\n");
      if (lines[0] !== header) {
        throw new Error(
          `Checkpoint at ${path} was written for different parameters.\n` +
            `  found:    ${lines[0]}\n  expected: ${header}\n` +
            `Delete it to start over, or rerun with the original input/batch size.`,
        );
      }
      // If the process died mid-append, the last line may be torn. A valid
      // line is exactly an integer; anything else (including "") is dropped.
      for (const line of lines.slice(1)) {
        if (/^\d+$/.test(line)) done.add(Number(line));
      }
    }

    const cp = new Checkpoint(path, done);
    cp.fd = fs.openSync(path, "a");
    if (existing === null || existing.length === 0) {
      fs.writeSync(cp.fd, header + "\n");
      fs.fsyncSync(cp.fd);
    } else if (!existing.endsWith("\n")) {
      // A torn tail (crash mid-append) must be SEALED, not just ignored:
      // appending directly after it would fuse the next batch index onto the
      // garbage ("1x@" + "11\n" → "1x@11\n") and silently lose that record
      // on the following load. A lone newline turns the torn bytes into
      // their own discardable line. (Caught by tests/checkpoint.test.ts.)
      fs.writeSync(cp.fd, "\n");
      fs.fsyncSync(cp.fd);
    }
    return cp;
  }

  has(batchIndex: number): boolean {
    return this.done.has(batchIndex);
  }

  get count(): number {
    return this.done.size;
  }

  /** Record a batch as durably completed. Called only after the transport succeeded. */
  markDone(batchIndex: number): void {
    if (this.fd === null) throw new Error("checkpoint is closed");
    this.done.add(batchIndex);
    fs.writeSync(this.fd, `${batchIndex}\n`);
    fs.fsyncSync(this.fd);
  }

  close(): void {
    if (this.fd !== null) {
      fs.closeSync(this.fd);
      this.fd = null;
    }
  }
}
