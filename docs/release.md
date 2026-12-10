# Releasing

This repository contains multiple Go modules. The `collector` module set in
[`versions.yaml`](../versions.yaml) gives the collector components, shared
packages, and `cmd/jetstream-collector` one coordinated release version. The
standalone `cmd/proxy-meter` utility and build-only modules are excluded.

## Release

Run the complete release with one command from a clean branch:

```sh
make release VERSION=v0.7.8
```

The target asks before preparation, updates and commits the version in
`versions.yaml` when needed, validates the module set and version, creates the
prerelease branch and commit, and pushes that branch. It then asks again before
pushing the Go module tags and top-level product tag. The product tag triggers
the existing release workflow. The version check requires the requested
version to be higher than the highest semver tag in the GitHub repository. Set
`REMOTE` to use a different Git remote.

This target publishes directly; it does not stop for branch review. It rejects
a dirty working tree or a detached HEAD. For validation without publishing,
run `make multimod-verify` and `make versionscheck` separately.

The tags use Go's multi-module naming convention. For example, the receiver
module is tagged `receiver/jetstreamreceiver/<version>`. The module-prefixed
tags support Go module consumers. The top-level tag
triggers the existing GitHub workflow to verify, publish the image, and create
the GitHub release.

`make release` creates commits, branches, and remote tags; it is not a preview.

## Local distribution builds

The relative paths in `distributions/jetstream-collector/go.work`,
`builder.yaml`, and local `replace` directives are for building from a full
repository checkout. They remain local build configuration. The release
manifest governs versioned tags; it does not turn those relative paths into
published dependencies. External consumers should depend on tagged module
paths and versions.
