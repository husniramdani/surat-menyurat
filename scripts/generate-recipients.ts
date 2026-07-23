/**
 * Generate a synthetic recipient list: `pnpm generate [count] [outfile]`
 * Defaults: 1,000,000 rows → recipients.csv (~35 MB).
 * Streams in chunks so generation is memory-flat too.
 */
import * as fs from "node:fs";

const count = Number(process.argv[2] ?? 1_000_000);
const outfile = process.argv[3] ?? "recipients.csv";

const FIRST = ["Aiko", "Budi", "Chen", "Dewi", "Emma", "Farid", "Grace", "Hana", "Iman", "Joko",
  "Kenji", "Lina", "Maya", "Nadia", "Omar", "Putri", "Quinn", "Rizky", "Sari", "Tono",
  "Uma", "Vina", "Wati", "Xiao", "Yuki", "Zainal"];
const LAST = ["Aditya", "Brown", "Chandra", "Dharma", "Endo", "Fujimoto", "Garcia", "Hartono",
  "Ishii", "Jones", "Kim", "Lestari", "Miller", "Nguyen", "Okada", "Pratama", "Quddus",
  "Rahman", "Santoso", "Tanaka", "Utama", "Verma", "Wijaya", "Xu", "Yamada", "Zhou"];

const out = fs.createWriteStream(outfile);
out.write("email,name\n");

let buf: string[] = [];
for (let i = 0; i < count; i++) {
  const first = FIRST[i % FIRST.length]!;
  const last = LAST[Math.floor(i / FIRST.length) % LAST.length]!;
  buf.push(`${first.toLowerCase()}.${last.toLowerCase()}.${i}@example.com,${first} ${last}`);
  if (buf.length === 10_000) {
    out.write(buf.join("\n") + "\n");
    buf = [];
  }
}
if (buf.length) out.write(buf.join("\n") + "\n");
out.end(() => console.log(`Wrote ${count.toLocaleString()} recipients to ${outfile}`));
