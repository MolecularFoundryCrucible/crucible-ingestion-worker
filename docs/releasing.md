# Releasing the worker

A `vX.Y.Z` tag publishes `ghcr.io/molecularfoundrycrucible/crucible-worker-ingestion:X.Y.Z` and `crucible-worker-postprocessing:X.Y.Z` (and `:X.Y` for a final release) through `.github/workflows/release-image.yml`. The workflow checks that the tag equals the `version` in `pyproject.toml`, runs the tests, and builds both images from `uv.lock`. Run it by hand from the Actions tab for a build-only dry run; a manual run never publishes.

## Changelog

`CHANGELOG.md` follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), like crucible-api.

- Add an entry under `Unreleased` in the same change, for anything an operator notices: settings, image, job handling. Internal changes get no entry.
- Each entry is one short line stating what changed. No rationale, background or narration.
- Sections, in this order, only when used: `Breaking changes`, `Upgrade notes` (one imperative line per action an operator must take), `Added`, `Changed`, `Deprecated`, `Removed`, `Fixed`.
- At release, each version starts with a one-line summary of the release, ending with the bundled crucible-ingestion and crucible-postprocessing versions.

## Cutting a release

1. Pick `X.Y.Z` (semver, independent of crucible-ingestion's version).
2. Set `version = "X.Y.Z"` in `pyproject.toml` and run `uv lock`.
3. In `CHANGELOG.md`, add `## [X.Y.Z] - YYYY-MM-DD` under `Unreleased` with the summary line, and update the comparison links at the bottom.
4. On a branch `release/X.Y.Z`, commit as `release: X.Y.Z` and open a pull request; `main` accepts changes only through pull requests.
5. After it merges, tag the merge commit and push the tag:

   ```bash
   git fetch origin && git tag -a vX.Y.Z -m "X.Y.Z" origin/main
   git push origin vX.Y.Z
   ```

6. When the workflow finishes, create the GitHub release with the changelog section as its notes and the RabbitMQ definitions attached:

   ```bash
   awk '/^## \[X.Y.Z\]/{f=1;next} /^(## |\[)/{f=0} f' CHANGELOG.md > notes.md
   gh release create vX.Y.Z --verify-tag --title vX.Y.Z --notes-file notes.md rabbitmq/50-crucible-worker-*.json
   ```

7. Check each published digest (in the workflow summary) and its labels, `org.opencontainers.image.version` and `gov.lbl.crucible.<kind>.version`.

Deploying a release is the deployment's own step; the Molecular Foundry pins the digest in mf-crucible-deploy.
