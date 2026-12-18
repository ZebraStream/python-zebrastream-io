# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.4] - 2026-05-28

### Added

- Standard age v1 support for encrypting and decrypting streams. The writer
  selects the format with `encryption_mode` (`"age-rt"` or `"age"`; CLI:
  `--encryption-mode`), and readers detect it automatically. Standard age works
  in fixed 64 KiB blocks and is not suited to real-time streaming.

### Changed

- **Breaking:** the Python API now requires `encryption_mode` whenever
  `passphrase` is set. The CLI keeps `age-rt` as its default.

## [0.5.3] - 2026-05-22

### Changed

- Age-like end-to-end encryption now uses the external `age-rt` package
  instead of a bundled implementation.

### Fixed

- Long-running uploads and downloads are no longer aborted by aiohttp's default
  300 s timeout.

## [0.5.2] - 2026-05-05

### Added

- `zebrastream write --unbuffered-input` (`-u`) for real-time streaming use
  cases.
- `auto_flush_delay=0` flushes on every write for the lowest latency.

## [0.5.1] - 2026-04-02

### Added

- `auto_flush_delay` for writers (API and CLI `-d/--auto-flush-delay`) to flush
  buffered data automatically after N seconds.
- `zebrastream read --unbuffered-output` (`-u`).
- The command to run can be set in the CLI config file.
- Short options for the common CLI arguments.

## [0.5.0] - 2026-04-01

### Added

- `zebrastream` command-line tool (optional extra: `zebrastream-io[cli]`) with
  `read` and `write` subcommands, optional producer/consumer commands after
  `--`, YAML config files and `ZEBRASTREAM_*` environment variables.

### Changed

- **Breaking:** `encryption_passphrase` and `decryption_passphrase` are merged
  into a single `passphrase` parameter.
- **Breaking:** `typer` is no longer a core dependency; it is installed with the
  `cli` extra.
- The connection loop retries transient errors with increasing backoff and
  fails immediately on configuration and authentication errors.

### Fixed

- A failed write (an exception inside `with`/`async with`) now aborts the stream
  without sending EOF, so consumers see incomplete data instead of a seemingly
  complete stream.

## [0.4.0] - 2026-02-26

### Added

- Experimental transparent end-to-end encryption using an age-like scheme,
  enabled by `encryption_passphrase` (writer) and `decryption_passphrase`
  (reader).
- New `EncryptionError`, `DecryptionError` and `DataAuthenticationError`
  exceptions.

## [0.3.1] - 2026-02-23

### Added

- Complete `io.BufferedIOBase` implementation for the file-like interface,
  including optional methods for best compatibility.

### Fixed

- Binary `readline()` in the file-like wrapper now includes the newline
  character, as the standard requires.

## [0.3.0] - 2026-01-20

### Added

- Random access option for the file-like wrapper in read mode
  (`random_read=True`).
- Structured exception hierarchy rooted at `ZebraStreamError`.
- Connect API URL can be overridden again (`connect_api_url`).

### Fixed

- Improved authentication error handling and cancellation of blocking calls.

## [0.2.0] - 2025-08-27

### Added

- Text mode support (`encoding` argument of `open()`).
- Line-oriented methods (`readline`, `readlines`, `writelines`) on the file-like
  wrappers.

### Changed

- **Breaking:** the async reader's `read_exactly` is replaced by
  `read_fixed_block`, `read_variable_block` and `read_all`.

## [0.1.1] - 2025-08-07

### Added

- Python package for data streaming with ZebraStream, with an `open()` wrapper
  function.
- Capability indicator methods as defined by Python IO.
- Explicit timeout support when connecting (`connect_timeout`).

### Changed

- **Breaking:** streams are addressed by `stream_path`; the Connect API URL is
  no longer a parameter.

[Unreleased]: https://github.com/ZebraStream/python-zebrastream-io/compare/v0.5.4...HEAD
[0.5.4]: https://github.com/ZebraStream/python-zebrastream-io/compare/v0.5.3...v0.5.4
[0.5.3]: https://github.com/ZebraStream/python-zebrastream-io/compare/v0.5.2...v0.5.3
[0.5.2]: https://github.com/ZebraStream/python-zebrastream-io/compare/v0.5.1...v0.5.2
[0.5.1]: https://github.com/ZebraStream/python-zebrastream-io/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/ZebraStream/python-zebrastream-io/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/ZebraStream/python-zebrastream-io/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/ZebraStream/python-zebrastream-io/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/ZebraStream/python-zebrastream-io/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/ZebraStream/python-zebrastream-io/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/ZebraStream/python-zebrastream-io/releases/tag/v0.1.1
