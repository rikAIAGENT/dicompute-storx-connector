import { expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { getConnectorAdapter, runConnectorSync } from "./knowledge-base-connectors";
import { KnowledgeBaseStore } from "./knowledge-base-store";
import { makeStorxAdapter, storxAdapter } from "./knowledge-base-connector-storx";
import { withConnectorSyncSignal } from "./knowledge-base-connector-http";
import { snapshot, restore } from "./knowledge-base-connector-storx-snapshot";

const config = { bucket: "test-vault", prefix: "docs/" };
const credentials = { access_key_id: "fixture", secret_access_key: "fixture-only" };
const input = { config, credentials, cursor: null };
function listing(keys: string[], next?: string): Bun.S3ListObjectsResponse {
  return { name: config.bucket, prefix: config.prefix, keyCount: keys.length,
    contents: keys.map(key => ({ key, size: 4 })), isTruncated: Boolean(next), nextContinuationToken: next };
}

test("registered, fixed endpoint, no credentials in public settings or anonymous reads", async () => {
  expect(getConnectorAdapter("storx")).toBe(storxAdapter);
  expect(storxAdapter.validateConfig(config).ok).toBe(true);
  for (const invalid of [{ prefix: "" }, { prefix: "docs" }, { prefix: "../" }, { prefix: "docs/%2e%2e/" },
    { bucket: "a/b" }, { endpoint: "https://example.org" }, credentials]) {
    expect(storxAdapter.validateConfig({ ...config, ...invalid }).ok).toBe(false);
  }
  await expect(storxAdapter.fetch({ ...input, credentials: null })).rejects.toThrow("Missing StorX");
});

test("1,000 documents: only changed text is embedded again, incomplete sync preserves the index", async () => {
  const store = new KnowledgeBaseStore(":memory:");
  const kb = store.createKnowledgeBase("owner", { name: "pilot", embeddingModel: "fixture", chunkSize: 1000, chunkOverlap: 100 });
  const connector = store.createConnector("owner", kb.id, { name: "fixture", type: "storx", config })!;
  let changed = false;
  let interrupt = false;
  let calls = 0;
  const adapter = makeStorxAdapter(options => {
    expect(options.endpoint).toBe("https://gateway.storx.io");
    return {
      list({ continuationToken }) {
        const page = Number(continuationToken ?? 0);
        if (interrupt && page === 1) return Promise.reject(new Error(credentials.secret_access_key));
        return Promise.resolve(listing(Array.from({ length: 100 }, (_, i) => "docs/" + (page * 100 + i) + ".md"),
          page < 9 ? String(page + 1) : undefined));
      },
      read(key) { return Promise.resolve(Buffer.from(changed && /^docs\/\d\.md$/.test(key) ? "edit" : "text")); },
    };
  });
  const sync = () => runConnectorSync({
    store, accountId: "owner", kb: store.getKnowledgeBase("owner", kb.id)!, connector, adapter, credentials,
    limits: { maxDocumentsPerKb: 1000, maxChunksPerKb: 50000 },
    embed(texts) { calls += texts.length; return Promise.resolve(texts.map(() => [1, 2])); },
  });
  expect((await sync()).added).toBe(1000);
  expect(calls).toBe(1000);
  changed = true;
  expect((await sync()).updated).toBe(10);
  expect((await sync()).skipped).toBe(1000);
  expect(calls).toBe(1010);
  interrupt = true;
  await expect(sync()).rejects.toThrow(/^StorX request failed; check access and gateway$/);
  expect(store.getKnowledgeBase("owner", kb.id)?.documentCount).toBe(1000);
  expect(store.getKnowledgeBase("other", kb.id)).toBeUndefined();
  store.close();
}, 15000);

test("reject foreign paths, malformed listings and infinite pagination before returning any documents", async () => {
  for (const page of [listing(["private/a.txt"]), listing(["docs/../a.txt"]), listing(["docs/%2F.txt"]),
    listing(["docs/a.txt", "docs/a.txt"]), listing([], "loop"), { ...listing([]), keyCount: 1 },
    { ...listing([]), isTruncated: true }, { ...listing([]), name: "other" }]) {
    const adapter = makeStorxAdapter(() => ({ list: () => Promise.resolve(page), read: () => Promise.resolve(Buffer.from("text")) }));
    await expect(adapter.fetch(input)).rejects.toThrow();
  }
});

test("reject oversized listings, short reads, binary and malformed text", async () => {
  for (const data of [Buffer.from("txt"), Buffer.alloc(4), Buffer.alloc(4, 255), Buffer.from("    "), Buffer.alloc(1_000_001)]) {
    const page = listing(["docs/file.txt"]);
    if (data.length > 4) page.contents![0]!.size = data.length;
    const adapter = makeStorxAdapter(() => ({ list: () => Promise.resolve(page), read: () => Promise.resolve(data) }));
    await expect(adapter.fetch(input)).rejects.toThrow();
  }
});

test("cancel an outstanding native list request", async () => {
  const cancel = new AbortController();
  const adapter = makeStorxAdapter(() => ({ list: () => new Promise<never>(() => {}), read: () => Promise.resolve(Buffer.alloc(0)) }));
  const pass = withConnectorSyncSignal(cancel.signal, () => adapter.fetch(input));
  cancel.abort(new Error("cancelled"));
  await expect(pass).rejects.toThrow("cancelled");
});

test("encrypted snapshot recovery verifies every part and refuses overwrites", async () => {
  const dir = await mkdtemp(join(tmpdir(), "storx-"));
  const key = randomBytes(32);
  const objects = new Map<string, Buffer>();
  const archive = {
    write(name: string, data: Buffer) { objects.set(name, data); return Promise.resolve(data.length); },
    presign(name: string) { return "data:application/octet-stream;base64," + objects.get(name)!.toString("base64"); },
  };
  try {
    const file = join(dir, "source");
    const out = join(dir, "restored");
    await Bun.write(file, "first export");
    const id = await snapshot(archive, key, file);
    await Bun.write(file, "later export");
    const next = await snapshot(archive, key, file);
    await restore(archive, key, id, out);
    expect(await Bun.file(out).text()).toBe("first export");
    await expect(restore(archive, key, next, out)).rejects.toThrow();
    await expect(restore(archive, randomBytes(32), next, out + "2")).rejects.toThrow();
    objects.set("dico-storx/v1/" + next + "/0", objects.get("dico-storx/v1/" + id + "/0")!);
    await expect(restore(archive, key, next, out + "2")).rejects.toThrow();
    expect(await Bun.file(out + "2").exists()).toBe(false);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
