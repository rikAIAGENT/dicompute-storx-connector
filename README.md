# DiCompute StorX connector

Private contribution archive for [DiCompute PR #28875](https://github.com/DICOMPUTE/AI/pull/28875) and [feature request #3937](https://github.com/DICOMPUTE/Open/issues/3937). This requires an authorized DiCompute AI checkout. It is not a standalone application.

## Contents

Four new files preserve the connector, encrypted snapshot tool, regression tests and [operator guide](docs/operations/storx-knowledge-base.md). The patch contains the other five integration changes for the API registry, cancellation handling and localized console form. No upstream checkout or credentials are included.

## Reproduce the contribution

Prefer the [original branch](https://github.com/DICOMPUTE/AI/tree/a45424783fe9a691bc98b9c5fd124e4a83e0280e) if available. To reconstruct it, start in a clean DiCompute AI checkout at the exact base below. Set ARCHIVE to this directory's absolute path. The patch uses zero context and depends on that exact base.

```sh
set -eu
test "$(git rev-parse HEAD)" = "af65b118804e7d13f9b9b32e11f25982056b5030"
test -z "$(git status --porcelain)"
git apply --check --unidiff-zero "$ARCHIVE/integration.patch"
git apply --unidiff-zero "$ARCHIVE/integration.patch"
for file in apps/api/src/knowledge-base-connector-storx.ts apps/api/src/knowledge-base-connector-storx-snapshot.ts apps/api/src/knowledge-base-connector-storx.test.ts docs/operations/storx-knowledge-base.md; do
  mkdir -p "$(dirname "$file")"
  cp "$ARCHIVE/$file" "$file"
done
```

In a configured workspace run `scripts/capped-bun.sh test apps/api/src/knowledge-base-connector-storx.test.ts apps/api/src/knowledge-base-connectors.test.ts`. Follow the operator guide inside the reconstructed checkout for working links to upstream modules.

## Validation scope

The original PR used isolated development tests and a local S3 emulator. Live StorX, real embeddings and full application CI remain unverified. The backup utility encrypts an operator-prepared export. It does not automatically export a running knowledge base.
