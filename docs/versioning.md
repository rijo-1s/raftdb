# Versioning and releases

## Version numbers

raftdb uses semantic versioning, `MAJOR.MINOR.PATCH` (https://semver.org). The project is below 1.0.0, so a minor release may
change behavior, flags or file formats, and the README states that there is no on-disk or wire compatibility guarantee between
versions. Every release says what changed in the Compatibility section of its notes.

- PATCH: fixes that do not require operator action.
- MINOR: new features, new or changed flags, changes to the Kubernetes manifests that need operator action, and any change to
  the on-disk or wire format.
- MAJOR: reserved for 1.0.0 and later.

One version names one set of artifacts built from one commit:

- the source, tagged `vX.Y.Z`
- the `raftdb` binary, whose version is the version of the workspace crates
- the container image `ghcr.io/rijo-1s/raftdb:vX.Y.Z`
- the Kubernetes manifests, scripts and documentation in the same tree

## Where the version is defined

| Place | Rule |
|---|---|
| `Cargo.toml` of every workspace crate and `Cargo.lock` | All equal, and equal to the tag without the `v` |
| Git tag | `vX.Y.Z`, annotated, never moved or reused |
| `deploy/overlays/production/kustomization.yaml` (`newTag`) | The tag of the image to deploy |
| `CHANGELOG.md` and `docs/releases/vX.Y.Z.md` | One entry and one file per release |

`python3 scripts/release_version.py check` verifies that all crate versions agree. `check --tag vX.Y.Z` also compares them with
a tag; the release workflow runs it. `set X.Y.Z` changes all of them together.

## Release documents

- `CHANGELOG.md` lists changes per version in the Keep a Changelog format, newest first, with an Unreleased section on top.
- `docs/releases/vX.Y.Z.md` holds the full notes for one version, written from `docs/releases/TEMPLATE.md`: summary,
  compatibility, upgrade notes, changes, known issues and verification. The GitHub Release shows the same text.
- Known issues found after a release are added to that release's notes, with the version that fixes them.

## Release procedure

1. Open a release pull request that:
   - runs `python3 scripts/release_version.py set X.Y.Z`
   - moves the Unreleased entries in `CHANGELOG.md` into a new dated section
   - adds `docs/releases/vX.Y.Z.md` from the template
   - sets `newTag: vX.Y.Z` in the production overlay
   - updates any documentation whose behavior changed
2. Merge it when `CI`, `k8s-smoke`, `k8s-authz` and `monitoring-check` pass.
3. On the merge commit, run the `robustness` workflow with `soak_minutes` of at least 60 and record the result in the
   Verification section of the notes. Fix problems before tagging; do not tag a commit with a failing soak.
4. Tag and push:
   ```
   git switch main && git pull
   git tag -a vX.Y.Z -m "raftdb vX.Y.Z"
   git push origin vX.Y.Z
   ```
5. The `release-image` workflow fails if the tag and crate versions differ the notes file is missing, or the notes still contain the text `TO BE ADDED`, or the notes have no `- Chaos soak` line with the action and write counts. Otherwise it publishes
   the image and creates the GitHub Release from the notes.
6. Check that the image can be pulled without logging in:
   ```
   docker logout ghcr.io
   docker pull ghcr.io/rijo-1s/raftdb:vX.Y.Z
   ```

If a published release is wrong, do not move the tag. Publish the next patch version and add the problem to the old release's
known issues.

## Documentation for a specific version

Documentation is versioned with the code. To read the documentation for a version, browse the repository at its tag, for
example `https://github.com/rijo-1s/raftdb/tree/v0.3.0/docs`, or run `git checkout vX.Y.Z`.

## Identifying the running version

- Image tag of a pod:
  `kubectl -n raftdb get pod raftdb-0 -o jsonpath='{.spec.containers[0].image}'`
- `raftdb --version` prints the crate version. It is available in releases after v0.3.0.

## Support

Fixes are made on `main` and shipped in the next release. Earlier versions are not patched.

## Releases

| Version | Date | Notes |
|---|---|---|
| v0.4.1 | 2026-12-23 | `docs/releases/v0.4.1.md` |
| v0.4.0 | 2026-12-19 | `docs/releases/v0.4.0.md` |
| v0.3.0 | 2026-12-12 | `docs/releases/v0.3.0.md` |
| v0.2.0 | 2026-12-09 | `docs/releases/v0.2.0.md` |
| v0.1.0 | 2026-11-08 | `docs/releases/v0.1.0.md` |
