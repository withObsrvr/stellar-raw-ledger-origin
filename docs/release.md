# Release and packaging

## Published release

`v0.2.4` and `source/v0.2.4` point at `9e35130`. The Linux/amd64 image
`docker.io/withobsrvr/raw-ledger-source:0.2.4` is published at
`docker.io/withobsrvr/raw-ledger-source@sha256:16828cdbd3c612b0c0528862375c690407f516c6f640b6bd737301b6834f67f0`.
It was not signed. Deploy by digest, not `latest`. Do not treat a locally built
image for the next version as an update to that immutable release.

## Next release (prepared, not tagged)

Component version `0.2.6` updates both Go modules to Stellar SDK `v0.9.0` and
uses the new millisecond-aware ledger close-time accessors while preserving the
`closed_at` Unix-seconds contract. The source module pins root `v0.2.3` for the
shared `rawledger/` and `gen/` packages. Base images remain pinned by index
digest in `Dockerfile.flowctl`; refresh them only with explicit security review
and a new version.

Keep `description.yml` (`processor.version` and `repo.ref`), `metadata.json`,
`Dockerfile.flowctl`, `flake.nix`, and the binary version in sync. Run:

```bash
go test ./... && go vet ./...
(cd source && go test ./... && go vet ./... && go build ./...)
make packaging-check
nix build .#raw-ledger-origin --no-link
nix build .#raw-ledger-source --no-link
```

After merge, configure repository secrets `DOCKERHUB_USERNAME` and
`DOCKERHUB_TOKEN` for `.github/workflows/publish-source.yml`. Create the root
tag `v0.2.6` and nested Go-module tag `source/v0.2.6` on the same commit (if
unused). The root tag triggers the workflow to publish an amd64 image under
`docker.io/withobsrvr/raw-ledger-source:0.2.6`, produce an SPDX SBOM, and
keylessly sign/attest the digest. Verify the workflow, record the **remote**
manifest digest, and test the image by digest before deployment. Never modify
or push an existing release tag again.

Roll back to the previously deployed image digest; consumers resume from their
own durable checkpoint. The source does not own a checkpoint and does not
replay automatically. The current flowctl supervisor does not yet mark a
pipeline failed on source stream errors; deploy the separate flowctl fix before
relying on pipeline-level failure status. No flow-proto change is needed.
