// Standalone operator tool. Never loaded by the API or given the coordinator's DB credentials.
import { S3Client } from "bun";
import { createCipheriv, createDecipheriv, randomBytes, randomUUID } from "node:crypto";
import { open, link, unlink } from "node:fs/promises";
import { storxEndpoint } from "./knowledge-base-connector-storx";

const BLOCK = 4 * 1024 * 1024;
const MAX_PARTS = 4096;
const format = "dico-storx/v1";
type Archive = Pick<S3Client, "write" | "presign">;

// Archive only an explicitly supplied export. Bind every block to its snapshot and position.
// Publish the encrypted manifest last. Interrupted uploads are never valid restore points.
export async function snapshot(client: Archive, key: Buffer, path: string): Promise<string> {
  const id = randomUUID();
  const file = await open(path, "r");
  try {
    const before = await file.stat();
    if (!before.isFile() || !before.size || before.size > MAX_PARTS * BLOCK) throw new Error("Invalid export size");
    const put = async (part: string, data: Buffer): Promise<void> => {
      const name = `${format}/${id}/${part}`;
      const iv = randomBytes(12);
      const cipher = createCipheriv("aes-256-gcm", key, iv);
      cipher.setAAD(Buffer.from(name));
      const encrypted = Buffer.concat([iv, cipher.update(data), cipher.final(), cipher.getAuthTag()]);
      await client.write(name, encrypted);
    };
    const buffer = Buffer.alloc(BLOCK);
    for (let pos = 0; pos < before.size; pos += BLOCK) {
      const length = Math.min(BLOCK, before.size - pos);
      const { bytesRead } = await file.read(buffer, 0, length, pos);
      if (bytesRead !== length) throw new Error("Short export read");
      await put(String(pos / BLOCK), buffer.subarray(0, length));
    }
    const after = await file.stat();
    if (before.size !== after.size || before.ctimeMs !== after.ctimeMs) throw new Error("Export changed");
    await put("manifest", Buffer.from(String(before.size)));
    return id;
  } finally {
    await file.close();
  }
}

export async function restore(client: Archive, key: Buffer, id: string, path: string): Promise<void> {
  if (!/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(id)) throw new Error("Invalid snapshot ID");
  const get = async (part: string, limit: number): Promise<Buffer> => {
    const name = `${format}/${id}/${part}`;
    const res = await fetch(client.presign(name, { expiresIn: 90 }), { redirect: "error", signal: AbortSignal.timeout(60_000) });
    if (res.status !== 200 || !res.body) throw new Error("Missing archive block");
    const bytes = Buffer.alloc(limit + 28);
    let used = 0;
    for await (const chunk of res.body) {
      if (used + chunk.length > bytes.length) throw new Error("Oversized archive block");
      bytes.set(chunk, used);
      used += chunk.length;
    }
    if (used < 29) throw new Error("Incomplete archive block");
    const decipher = createDecipheriv("aes-256-gcm", key, bytes.subarray(0, 12));
    decipher.setAAD(Buffer.from(name));
    decipher.setAuthTag(bytes.subarray(used - 16, used));
    return Buffer.concat([decipher.update(bytes.subarray(12, used - 16)), decipher.final()]);
  };
  const size = Number((await get("manifest", 16)).toString());
  if (!Number.isSafeInteger(size) || size < 1 || size > BLOCK * MAX_PARTS) throw new Error("Invalid archive size");
  // Write beside the destination and link only once every part authenticates. Never overwrite.
  const temp = path + "." + randomUUID() + ".partial";
  const file = await open(temp, "wx", 0o600);
  try {
    for (let pos = 0; pos < size; pos += BLOCK) {
      const length = Math.min(BLOCK, size - pos);
      const block = await get(String(pos / BLOCK), length);
      if (block.length !== length) throw new Error("Short archive block");
      await file.writeFile(block);
    }
    await file.sync();
    await link(temp, path);
  } finally {
    await file.close();
    await unlink(temp);
  }
}

if (import.meta.main) {
  try {
    const [mode, path, id] = process.argv.slice(2);
    const { STORX_ARCHIVE_BUCKET: bucket, STORX_ARCHIVE_ACCESS_ID: accessKeyId,
      STORX_ARCHIVE_SECRET: secretAccessKey, STORX_ARCHIVE_KEY_HEX: hex, STORX_ARCHIVE_REGION: region = "us-east-1" } = process.env;
    if (!path || !bucket || !/^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/.test(bucket) ||
        !accessKeyId || !secretAccessKey || !hex || !/^[a-f0-9]{64}$/i.test(hex)) throw new Error("Missing archive settings");
    const client = new S3Client({ endpoint: storxEndpoint, region, bucket, accessKeyId, secretAccessKey });
    const key = Buffer.from(hex, "hex");
    if (mode === "backup" && !id) console.log(await snapshot(client, key, path));
    else if (mode === "restore" && id) await restore(client, key, id, path);
    else throw new Error("Invalid arguments");
  } catch {
    console.error("StorX archive operation failed. Check arguments, settings, permissions and archive integrity.");
    process.exitCode = 1;
  }
}
