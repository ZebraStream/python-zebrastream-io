# Contributing

## Setup

The development environment is defined with [devbox](https://www.jetify.com/devbox)
(Poetry and Python 3.12) and Poetry:

```bash
devbox shell            # or prefix commands with `devbox run --`
poetry install --extras cli
```

Python 3.12 is the interpreter pinned for development. The package supports
Python 3.10 and newer, and `mypy` checks against 3.10 so that the lowest
supported version stays type-correct.

`devbox.lock` is committed. Run `devbox install` after changing `devbox.json`
and commit the resulting lock file; avoid `devbox update` unless you intend to
bump the toolchain.

## Tasks

Tasks are defined with [poethepoet](https://poethepoet.natn.io/) in
`pyproject.toml`. Run them with `poetry run poe <task>`, or through devbox,
which relays all arguments: `devbox run poe <task>`.

| Task | What it does | Credentials |
|---|---|---|
| `poe lint` | `ruff check` | no |
| `poe format` | apply `ruff format` | no |
| `poe format-check` | `ruff format --check` | no |
| `poe typecheck` | strict `mypy` | no |
| `poe test` | offline tests only | no |
| `poe check` | `lint`, `format-check`, `typecheck` and `test` | no |
| `poe test-live-fast` | live tests against the real relay, without the slow ones | yes |
| `poe test-live` | all live tests, including the slow keepalive long-wait test (about 10 minutes) | yes |

Extra arguments go to pytest, for example `poe test-live-fast -k access_token`.
A plain `pytest` runs the offline tests only. Run `poe check` before sending a
change.

## Offline tests

The offline suite talks to an in-process Connect API stub
([`tests/connect_stub.py`](tests/connect_stub.py)) and needs no network or
credentials. In its tests, `T1` is the first peer to wait on a stream and `T2`
the second.

## Live tests

The live tasks read these variables from the environment, falling back to a
`.env` file in the project root (gitignored). Without them the live tests skip:

- `_ZEBRASTREAM_TEST_STREAM_PATH_PREFIX`: base stream path including the
  userspace, for example `/myuserspace/tests`. Each test appends a UUID.
- `_ZEBRASTREAM_TEST_WRITE_TOKEN` and `_ZEBRASTREAM_TEST_READ_TOKEN`:
  write- and read-scope access tokens.
- Optional: `_ZEBRASTREAM_TEST_CONNECT_URL` (opaque Connect endpoint prefix,
  including `/v0` if the deployment uses one), `_ZEBRASTREAM_TEST_CONNECT_TIMEOUT`,
  and `_ZEBRASTREAM_TEST_E2E_WAIT_SECONDS` (reader wait of the long-wait test,
  default `600`; set a small value for a quick smoke run).

The live tasks also set `_ZEBRASTREAM_TEST_E2E=1`, which the keepalive tests
against the real service require. Details on those tests are in
[`tests/test_e2e_keepalive.py`](tests/test_e2e_keepalive.py).

Never commit access tokens, passphrases or `.env` files.
