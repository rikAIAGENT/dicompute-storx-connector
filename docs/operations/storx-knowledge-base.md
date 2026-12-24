# StorX knowledge source and recovery drill

## Prerequisites

Use a dedicated, private knowledge base and a read-only StorX grant scoped to the approved vault and folder. Everyone with retrieval access to the KB can see imported content. The connector does not mirror per-object permissions. Check the deployment's credential encryption configuration in the [connector guide](../architecture/adding-a-kb-connector.md). See [StorX credentials](https://doc.storx.io/website.html) and [gateway setup](https://integrations.storx.io/integrations/aws.html).

For recovery, use a separate archive vault and write grant. The operator tool takes one completed export up to 16 GiB per snapshot. Use an approved dedicated KB database for the PostgreSQL example. Never send a shared or multi-tenant database to a project vault. Back up original files, external indexes and operator-managed keys separately. Keep the snapshot key outside StorX.

## Steps

1. In the knowledge base connector picker choose StorX Network. Enter the vault, folder ending in a slash, signing region and read credentials. The API equivalent uses the existing connector creation route with type `storx`, config `{"bucket":"pilot-vault","prefix":"docs/","region":"us-east-1"}` and a separate credentials object with `access_key_id` and `secret_access_key`. Run a manual sync before enabling a schedule.
2. Start with approved UTF-8 .txt, .md or .markdown files. [makeStorxAdapter](../../apps/api/src/knowledge-base-connector-storx.ts) uses ListObjectsV2 and signed GETs at gateway.storx.io. It reads up to 100 pages, 1,000 documents and 32 MiB total, with 1,000,000 bytes and 500,000 characters per document. It rereads files each pass. The [sync engine](../../apps/api/src/knowledge-base-connectors.ts) skips unchanged embeddings. A complete listing removes absent documents from search, including when the folder becomes empty.
3. Supply STORX_ARCHIVE_BUCKET, STORX_ARCHIVE_ACCESS_ID, STORX_ARCHIVE_SECRET, STORX_ARCHIVE_REGION and STORX_ARCHIVE_KEY_HEX (32 random bytes in hex) via a secret manager on the operator host. Use a private working directory. For a dedicated PostgreSQL database, select an approved connection through a libpq service. Run this with a unique output name for each backup.

   ```sh
   umask 077
   tool=apps/api/src/knowledge-base-connector-storx-snapshot.ts
   pg_dump --format=custom --dbname=service=kb_source --file=kb.dump &&
     bun "$tool" backup kb.dump
   ```

4. Record the returned UUID and key reference in the recovery inventory. Each run creates an independent encrypted version. Schedule the export and backup together if required. For recovery, switch to a read grant and a clean, isolated database with compatible roles and extensions. Use a previously unused output path.

   ```sh
   bun "$tool" restore recovered.dump "$SNAPSHOT_ID" &&
     pg_restore --single-transaction --exit-on-error --dbname=service=kb_recovery recovered.dump
   ```

## Verification

[Snapshot and restore](../../apps/api/src/knowledge-base-connector-storx-snapshot.ts) authenticate each block and its position before publishing the recovered file. Compare the restored export with the original when available. Compare document counts, known search answers, vectors and access restrictions before switching traffic. Reauthorize source credentials before resuming sync. See [regression tests](../../apps/api/src/knowledge-base-connector-storx.test.ts).

## Rollback

Pause sync and keep the original database active. Discard the isolated restore if verification fails. Retry with the previous recorded UUID. Interrupted backups can leave unpublished blocks. Review orphaned objects under the archive retention policy. The connector never deletes archive objects. A lost archive key cannot be recovered by this tool.
