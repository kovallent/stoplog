# Releasing Stoplog

Stoplog is published to PyPI as [`stoplog`](https://pypi.org/p/stoplog) by `.github/workflows/release.yml`, using [trusted publishing](https://docs.pypi.org/trusted-publishers/). No PyPI token is stored in GitHub or anywhere else, and PyPI generates attestations for each file by default.

## How the workflow runs

| Trigger | Jobs |
|---|---|
| Push a tag `vX.Y.Z` (or a pre-release such as `v0.1.0a1`) | `build` → `testpypi` → `pypi` (waits for approval) |
| Run the workflow by hand (Actions → Release → Run workflow) | `build` → `testpypi` only, as a rehearsal |

- `build` checks that the tag matches `version` in `pyproject.toml`, runs the full test suite with every extra (no skips), runs `stoplog bench`, builds the wheel and sdist, checks them with `twine check --strict`, and runs `stoplog demo` from the wheel in a clean virtualenv. It has only `contents: read`.
- `testpypi` and `pypi` only download the built files and upload them. They are the only jobs with `id-token: write`, and each runs in its own GitHub environment.
- Every action is pinned to a commit SHA.

## One-time setup (owner)

A pending publisher does not reserve the name: the name is only taken when the first file is uploaded.

1. **PyPI account.** Sign in at <https://pypi.org> (create an account if needed) and turn on two-factor authentication, which PyPI requires to publish.
2. **Pending publisher on PyPI.** Go to <https://pypi.org/manage/account/publishing/> and add a GitHub publisher:
   - PyPI project name: `stoplog`
   - Owner: `kovallent`
   - Repository name: `stoplog`
   - Workflow name: `release.yml`
   - Environment name: `pypi`
3. **TestPyPI.** TestPyPI is a separate site with separate accounts. Create an account at <https://test.pypi.org>, turn on two-factor authentication, and add the same pending publisher at <https://test.pypi.org/manage/account/publishing/> with environment name `testpypi`.
4. **GitHub environments.** In the repository, Settings → Environments:
   - Create `testpypi`. No reviewer is needed.
   - Create `pypi`. Add yourself under *Required reviewers*, and under *Deployment branches and tags* allow only tags matching `v*`.

## Cutting a release

1. Set `version` in `pyproject.toml` (the only place it lives; `stoplog --version` reads it from the installed metadata).
2. Move the `Unreleased` notes in `CHANGELOG.md` under the new version with today's date. Merge to `main`.
3. Optional rehearsal: run the workflow by hand and check <https://test.pypi.org/p/stoplog>.
4. Tag and push from `main`:

   ```bash
   git tag v0.1.0a4        # the version in pyproject.toml, with a leading v
   git push origin v0.1.0a4
   ```

5. Watch the run. When `testpypi` passes, approve the `pypi` job. Check <https://pypi.org/p/stoplog>, then in a clean virtualenv run `pip install "stoplog[postgres]==<version>"`, `stoplog --version` and `stoplog demo`. (Until a final release exists, a plain `pip install stoplog` picks the latest pre-release; after one exists, pre-releases need `--pre` or an exact version.)

A version can never be uploaded twice to PyPI, even after it is deleted. If a release is broken, yank it on PyPI and release the next version.
