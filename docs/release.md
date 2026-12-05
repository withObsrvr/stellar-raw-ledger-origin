# Release and packaging

## Published release

`v0.2.6` and `source/v0.2.6` point at `482cb5b`. The Linux/amd64 image
`docker.io/withobsrvr/raw-ledger-source:0.2.6` is published at
`docker.io/withobsrvr/raw-ledger-source@sha256:46fb6523141b73fff9a2b63ea534a25ed54697cb8e313f2fae8f145bd7994a69`.
The image was signed and its SBOM attested. Deploy by digest, not `latest`.
Do not treat a locally built image for the next version as an update to that
immutable release.

## Next release (prepared, not tagged)

Component version `0.2.7` retries the specific RPC JSON-RPC range error when an
unbounded stream asks for the next ledger before the node has published it. It
waits two seconds and opens a fresh stream at the expected sequence. Bounded
reads and other errors still fail. The source module pins root `v0.2.3` for the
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
tag `v0.2.7` and nested Go-module tag `source/v0.2.7` on the same commit (if
unused). The root tag triggers the workflow to publish an amd64 image under
`docker.io/withobsrvr/raw-ledger-source:0.2.7`, produce an SPDX SBOM, and
keylessly sign/attest the digest. Verify the workflow, record the **remote**
manifest digest, and test the image by digest before deployment. Never modify
or push an existing release tag again.

Roll back to the previously deployed image digest; consumers resume from their
own durable checkpoint. The source does not own a checkpoint and does not
replay automatically. The current flowctl supervisor does not yet mark a
pipeline failed on source stream errors; deploy the separate flowctl fix before
relying on pipeline-level failure status. No flow-proto change is needed.
