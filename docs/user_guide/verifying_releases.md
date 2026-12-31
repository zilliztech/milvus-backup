# Verifying release artifacts

Official GitHub Release checksum files and Docker Hub images are signed keyless with [Sigstore Cosign](https://docs.sigstore.dev/cosign/verifying/verify/) using GitHub Actions OIDC. Verification requires [Cosign](https://docs.sigstore.dev/cosign/system_config/installation/) v2.4+ (v3+ recommended) and needs no public key download: Cosign checks the short-lived Fulcio certificate and Rekor transparency log entry against the repository's release workflow identity.

## GitHub Release archives

Download the target `.tar.gz` archive together with `milvus-backup_<version>_checksums.txt` and `milvus-backup_<version>_checksums.txt.sigstore.json` from the [releases page](https://github.com/zilliztech/milvus-backup/releases) (replace `<version>` with the release version without the leading `v`, for example `0.6.5`).

1. Verify the signature bundle on `checksums.txt`:

   ```shell
   cosign verify-blob milvus-backup_<version>_checksums.txt \
     --bundle milvus-backup_<version>_checksums.txt.sigstore.json \
     --certificate-oidc-issuer "https://token.actions.githubusercontent.com" \
     --certificate-identity-regexp "^https://github\.com/zilliztech/milvus-backup/\.github/workflows/release\.yaml@refs/tags/v.+$"
   ```

2. Verify the downloaded archive against the verified `checksums.txt`:

   ```shell
   # Linux
   sha256sum --check --ignore-missing milvus-backup_<version>_checksums.txt

   # macOS
   shasum -a 256 --check --ignore-missing milvus-backup_<version>_checksums.txt
   ```

## Docker images

Verify a published `milvusdb/milvus-backup` image tag or digest (replace `<tag>` with a release tag such as `v0.6.5`):

```shell
cosign verify milvusdb/milvus-backup:<tag> \
  --certificate-oidc-issuer "https://token.actions.githubusercontent.com" \
  --certificate-identity-regexp "^https://github\.com/zilliztech/milvus-backup/\.github/workflows/release\.yaml@refs/tags/v.+$"
```
