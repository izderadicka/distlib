# Releasing

A tag `v*` on a commit of `master` makes a release, from
[`.github/workflows/release.yml`](../.github/workflows/release.yml).

## Cutting one

1. Set the workspace version in `Cargo.toml` (`version = "0.1.0"`, or `"0.1.0-rc.1"` for a
   release candidate), and merge it through a pull request like any change.
2. Tag that commit on `master` and push the tag:

   ```sh
   git tag -a v0.1.0 -m "distlib v0.1.0"
   git push origin v0.1.0
   ```

The tag must name the version `Cargo.toml` does, or nothing is built. A version with a suffix
(`v0.1.0-rc.1`) is a prerelease: the GitHub Release is marked so, and the image's `latest`
tag is not moved.

## What has to pass first

Nothing is published unless all of these pass, in the tag's own run, on the tagged commit:

- **The full CI** (`ci.yml`, called from the release run): fmt and clippy, every test on
  Linux, macOS and Windows, the UI's checks and its end-to-end test.
- **The binaries:** a release build for each platform, started on its own and checked to
  serve the embedded UI.
- **The image:** built, started, and checked the same way.
- **The advisories:** `cargo audit --deny warnings` less the exceptions in
  `.cargo/audit.toml`, none of them past the date it expires, and `npm audit --omit=dev` for
  what ships in the browser bundle. The dependency lists and the audit output are attached to
  the release.

## What is published, in order

1. The image, to `ghcr.io/izderadicka/distlib` as the version (`0.1.0`) and, for a release
   that is not a prerelease, `latest`.
2. The GitHub Release: the archives, `SHA256SUMS`, the dependency lists and the audit.

The package is linked to this repository and public like it: nothing to do by hand.

## When publishing fails

The image comes first, so a failure leaves either nothing, an image without a release, or a
release missing some of its files. Finishing is the same in each case:

1. If a GitHub Release (or a draft of one) exists for the tag, delete it and keep the tag:
   `gh release delete v0.1.0 --yes`.
2. Re-run the failed job: `gh run rerun <run-id> --failed`, or *Re-run failed jobs* on the
   run's page. Pushing the image again is harmless: the same image, under the same tags.

   The first release's push was refused (`denied`) with nothing wrong in the setup, and went
   through on the re-run unchanged; try the re-run before looking for a cause.

The image and the built UI are kept for a day. Past that, re-run the whole run
(`gh run rerun <run-id>`), which builds and checks everything again from the same commit.

Once an image or a release is out, ship a new version rather than move the tag.
