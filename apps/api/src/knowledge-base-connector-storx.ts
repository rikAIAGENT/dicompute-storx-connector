import { S3Client } from "bun";
import { z } from "zod";
import type { ConnectorAdapter, ConnectorFetchedDocument } from "./knowledge-base-connectors";
import { connectorRequestTimeoutMs, connectorSyncSignal } from "./knowledge-base-connector-http";

const bucket = z.string().regex(/^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/);
const safePath = (path: string): boolean => path.split("/").every(part =>
  part.length > 0 && part !== "." && part !== ".." && /^[\p{L}\p{N} _.,()@+-]+$/u.test(part));
const config = z.strictObject({
  bucket,
  prefix: z.string().max(200).refine(p => p.endsWith("/") && safePath(p.slice(0, -1))),
  region: z.string().regex(/^[a-z0-9-]{1,32}$/).default("us-east-1"),
});
const MAX_BYTES = 1_000_000;
const MAX_TOTAL = 32 * 1024 * 1024;
const MAX_FILES = 1000;
export const storxEndpoint = "https://gateway.storx.io";

// No endpoint, session or key material in the public connector config.
type Reader = {
  list: (options: Bun.S3ListObjectsOptions) => Promise<Bun.S3ListObjectsResponse>;
  read: (key: string, signal: AbortSignal) => Promise<Uint8Array>;
};

export function storxReader(client: S3Client): Reader {
  return {
    list: options => client.list(options),
    async read(key, signal) {
      // A file can grow after listing. Enforce the limit on the response too.
      const url = client.presign(key, { expiresIn: 90, method: "GET" });
      const response = await fetch(url, { signal, redirect: "error" });
      if (response.status !== 200 || !response.body) throw new Error("StorX download failed");
      const parts: Uint8Array[] = [];
      let bytes = 0;
      for await (const part of response.body) {
        bytes += part.byteLength;
        if (bytes > MAX_BYTES) throw new Error("StorX object too large");
        parts.push(part);
      }
      return Buffer.concat(parts);
    },
  };
}

// Do not propagate SDK errors, which may contain a presigned URL or object name.
async function request<T>(operation: (_signal: AbortSignal) => Promise<T>): Promise<T> {
  const cancel = connectorSyncSignal();
  const timeout = AbortSignal.timeout(connectorRequestTimeoutMs());
  const signal = cancel ? AbortSignal.any([cancel, timeout]) : timeout;
  signal.throwIfAborted();
  let rejectAbort: () => void = () => {};
  const aborted = new Promise<never>((_, reject) => { rejectAbort = () => reject(new Error("aborted")); });
  signal.addEventListener("abort", rejectAbort, { once: true });
  try {
    // Bun.list does not take a signal. Stop the pass even if its socket is still draining.
    return await Promise.race([operation(signal), aborted]);
  } catch {
    cancel?.throwIfAborted();
    throw new Error(timeout.aborted ? "StorX request timed out" : "StorX request failed; check access and gateway");
  } finally {
    signal.removeEventListener("abort", rejectAbort);
  }
}

export function makeStorxAdapter(open: (_options: Bun.S3Options) => Reader): ConnectorAdapter {
  return {
    type: "storx",
    validateConfig(input) {
      return config.safeParse(input).success ? { ok: true } : { ok: false, message: "Expected StorX bucket, folder prefix ending in / and optional region" };
    },
    async fetch({ config: raw, credentials, excludeDocument }) {
      const parsed = config.safeParse(raw);
      if (!parsed.success) throw new Error("Invalid StorX configuration");
      const { bucket, prefix, region } = parsed.data;
      const accessKeyId = credentials?.access_key_id;
      const secretAccessKey = credentials?.secret_access_key;
      if (!accessKeyId?.trim() || !secretAccessKey?.trim()) throw new Error("Missing StorX read credentials");
      let source: Reader;
      try {
        source = open({ bucket, region, accessKeyId, secretAccessKey, endpoint: storxEndpoint });
      } catch {
        throw new Error("Invalid StorX client settings");
      }
      const documents: ConnectorFetchedDocument[] = [];
      const seen = new Set<string>();
      const tokens = new Set<string>();
      let continuationToken: string | undefined;
      let total = 0;
      // Only return a complete listing. A partial pass must never tombstone unseen files.
      do {
        const page = await request(() => source.list({ prefix, maxKeys: 100, continuationToken }));
        const items = page.contents ?? [];
        if (page.name !== bucket || page.prefix !== prefix || typeof page.isTruncated !== "boolean" ||
            page.keyCount !== items.length || items.length > 100 || page.commonPrefixes?.length) {
          throw new Error("Incomplete StorX listing");
        }
        for (const { key, size } of items) {
          if (!key.startsWith(prefix) || seen.has(key)) throw new Error("Invalid StorX listing");
          seen.add(key);
          if (key.endsWith("/")) continue;
          if (!safePath(key) || key.length > 240) throw new Error("Unsupported StorX object path");
          if (!/\.(md|markdown|txt)$/i.test(key)) continue;
          const externalId = `s3://${bucket}/${key}`;
          const doc = { externalId, filename: key.slice(prefix.length), metadata: { source_url: externalId } };
          if (excludeDocument?.(doc)) continue;
          if (size === undefined || !Number.isSafeInteger(size) || size < 1 || size > MAX_BYTES ||
              (total += size) > MAX_TOTAL || documents.length >= MAX_FILES) throw new Error("StorX import exceeds limits or has an empty file");
          const bytes = await request(signal => source.read(key, signal));
          if (bytes.length !== size) throw new Error("StorX object changed during sync");
          const text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
          if (!text.trim() || text.includes("\0") || text.length > 500_000) throw new Error("Invalid StorX text");
          documents.push({ ...doc, text, contentType: /\.txt$/i.test(key) ? "text/plain" : "text/markdown" });
        }
        if (!page.isTruncated) break;
        continuationToken = page.nextContinuationToken;
        if (!continuationToken || tokens.has(continuationToken) || tokens.size >= 99) throw new Error("Invalid StorX pagination");
        tokens.add(continuationToken);
      } while (true);
      return { documents, nextCursor: null, done: true };
    },
  };
}

export const storxAdapter = makeStorxAdapter(options => storxReader(new S3Client(options)));
