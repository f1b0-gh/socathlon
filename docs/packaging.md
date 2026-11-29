# Running CI without private source repositories

Build the aggregate runtime on a trusted Linux x86-64 host that can read the pinned inputs. The hosted runner needs the public SOCathlon checkout, its locked controller environment and read access to one immutable package. The benchmark's query engines and Iceberg helpers are separate digest-pinned container images. A live smoke still needs to pull those images or already have them in Docker. Package installation needs neither the images nor a database.

## Build and check the package locally

The [preparation command](running.md#prepare-an-aggregate-run) builds the converter. For local-only checkouts, add `--source /path/to/rsigma-antalya --sigma-source /path/to/upstream-rsigma`. Both must contain their pinned Git objects. The preparer constructs a fresh tree and verifies the upstream patch.

```sh
uv run --locked python scripts/bench.py pack --work-dir "$run_dir/prepared" --output "$run_dir/bundle"
uv run --locked python scripts/bench.py install --bundle "$run_dir/bundle" --work-dir "$run_dir/restored"
```

The bundle contains the optimized converter, an explicit inventory of the Python harness files and its small rule/config inputs, upstream licence notices, and hash-locked Linux wheels. It omits Git history, developer checkouts, Cargo targets and credentials. The manifest records the source revision, converter hash, compiler and Python versions and SHA-256 for each payload file. Restoration checks the inventory, installs wheels through uv with network indexes disabled, loads the harness, and checks shared libraries and the package receipt. The engine venv stays separate from the controller's Pydantic environment.

## Distribute through a private GHCR package

Use `$run_dir/bundle` as the Docker build context. The scratch image is a transport envelope. CI copies its contents from a stopped container and installs them into a fresh directory on the host. Build on Ubuntu 24.04 x86-64 or a compatible Linux system so the converter can load on the GitHub runner.

```sh
image=ghcr.io/f1b0-gh/socathlon-runtime
docker build --file .github/runtime.Dockerfile --tag "$image:aggregate-v1" "$run_dir/bundle"
docker push "$image:aggregate-v1"
```

To transfer an already built image between machines, use `docker image save IMAGE | gzip > socathlon-runtime-linux-amd64.tar.gz`. Record the archive SHA-256 and verify it before `docker load --input socathlon-runtime-linux-amd64.tar.gz`. Tag the loaded image for the destination registry. The registry manifest digest printed on push identifies the image used by CI.

These are publisher commands for a later distribution. Authenticate with a package publisher, keep the package private and record the digest from the push. Tags are for human lookup; the workflow accepts only `ghcr.io/f1b0-gh/socathlon-runtime@sha256:<64 lowercase hex digits>`.

In the public SOCathlon repository, configure a GitHub environment named `benchmark-runtime` restricted to the selected branch `main`. Store the full digest reference in the environment variable `SOCATHLON_BUNDLE_REF`. Set `SOCATHLON_PACKAGE_USER` to a dedicated reader identity and the environment secret `SOCATHLON_PACKAGE_TOKEN` to its classic token scoped to `read:packages`. Give that identity read access to this package only. Keep the package's **Manage Actions access** list free of the public repository: GitHub documents that forks may gain access when a public repository is granted package access directly. [GitHub package access and forks](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility) · [Container registry authentication](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry) · [Environment branch restrictions](https://docs.github.com/en/actions/reference/workflows-and-actions/deployments-and-environments)

Start with the manual `package-check` mode to verify the digest, registry access, unpacking and runtime on the target VM. Select `smoke-package` for one small cohort or `campaign-package` for the million-event comparison. Both require explicit dispatch. PR validation uses the public fixtures and never fetches the package. The benchmark job exports only the public summary. Detailed logs, queries and bundled source files remain on the ephemeral VM.
