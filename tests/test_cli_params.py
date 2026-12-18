# SPDX-License-Identifier: MIT
"""CLI support for peer params and replies.

All end-to-end tests are offline and run the real CLI in a subprocess against
the in-process :class:`ConnectStub`.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import shlex
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

import zebrastream.io.cli as cli
import zebrastream.io.file as zfile
from tests._common import StubThread, wait_until
from tests.connect_stub import ConnectStub
from zebrastream.io._core import Accept

PATH = "/cli/params"
API_KEY = "stub-api-key"
HOSTILE = "\x1b[31mHOSTILE\x1b[0m\r\n\x1b]0;TITLE\x07\u202e"

# Test-only launcher: removes the rejection/reconnect pauses, as the in-process
# sync tests do with monkeypatch, while still exercising the real CLI main().
_LAUNCHER = (
    "from zebrastream.io import _core;"
    "_core.REJECT_REWAIT_DELAY = 0.0;"
    "_core.MIN_RECONNECT_INTERVAL = 0.0;"
    "_core.RETRY_BACKOFF_STEP = 0.0;"
    "_core._repeat_delay = lambda: 0.0;"
    "_core._jitter = lambda: 0.0;"
    "from zebrastream.io.cli import main;"
    "main()"
)


def _clean_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {key: value for key, value in os.environ.items() if not key.startswith("ZEBRASTREAM_")}
    src = str(Path(cli.__file__).resolve().parents[2])
    existing = env.get("PYTHONPATH")
    env["PYTHONPATH"] = src if not existing else f"{src}{os.pathsep}{existing}"
    if extra:
        env.update(extra)
    return env


def _cli_process(args: list[str], *, env: dict[str, str] | None = None) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        [sys.executable, "-c", _LAUNCHER, *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=_clean_env(env),
    )


def _run_in_process(argv: list[str]) -> int:
    """Run ``cli.main()`` in-process, returning its exit code."""
    original_argv = sys.argv
    try:
        sys.argv = ["zebrastream", *argv]
        try:
            cli.main()
        except SystemExit as exc:
            return exc.code if isinstance(exc.code, int) else 1
        return 0
    finally:
        sys.argv = original_argv


def _stream_args(stub: ConnectStub, *extra: str) -> list[str]:
    return ["-s", PATH, "-U", stub.connect_api_url, "-a", API_KEY, *extra]


def _global_args() -> list[str]:
    return ["-l", "info"]


def _start_writer(
    stub: ConnectStub,
    *,
    params: dict[str, str] | None = None,
    payload: bytes = b"",
    reply: dict[str, str] | None = None,
) -> tuple[threading.Thread, dict[str, Any]]:
    result: dict[str, Any] = {}

    def run() -> None:
        offers: list[dict[str, str]] = []

        def decide(offer: Any) -> Accept:
            offers.append(dict(offer.peer_params))
            return Accept(reply=reply)

        try:
            with zfile.Writer(
                stream_path=PATH,
                access_token=API_KEY,
                connect_api_url=stub.connect_api_url,
                connect_timeout=10,
                params=params,
                decide=decide,
            ) as writer:
                if payload:
                    writer.write(payload)
            result.update(status="ok", peer_params=writer.peer_params, peer_reply=writer.peer_reply, offers=offers)
        except BaseException as exc:
            result.update(status="error", error=exc, offers=offers)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, result


def _start_reader(
    stub: ConnectStub,
    *,
    params: dict[str, str] | None = None,
    reply: dict[str, str] | None = None,
) -> tuple[threading.Thread, dict[str, Any]]:
    result: dict[str, Any] = {}

    def run() -> None:
        offers: list[dict[str, str]] = []

        def decide(offer: Any) -> Accept:
            offers.append(dict(offer.peer_params))
            return Accept(reply=reply)

        try:
            with zfile.Reader(
                stream_path=PATH,
                access_token=API_KEY,
                connect_api_url=stub.connect_api_url,
                connect_timeout=10,
                params=params,
                decide=decide,
            ) as reader:
                data = reader.read()
            result.update(
                status="ok", data=data, peer_params=reader.peer_params, peer_reply=reader.peer_reply, offers=offers
            )
        except BaseException as exc:
            result.update(status="error", error=exc, offers=offers)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, result


_CONSUMER = "import json,sys;print(json.dumps(sys.argv[1:]))"


@pytest.mark.parametrize("mode", ["read", "write"])
def test_help_lists_param_options_and_warning(mode: str) -> None:
    from typer.testing import CliRunner

    result = CliRunner().invoke(cli.app, [mode, "--help"])
    assert result.exit_code == 0
    output = " ".join(result.output.replace("│", " ").split())
    for option in ("--param", "--accept-param", "--reply", "--reject-unknown-params", "--auto-confirm"):
        assert option in output
    assert "sh -c" in output
    assert "regex alone" in output
    assert "KEY=VALUE" in output
    assert "KEY=REGEX" in output
    assert "KEY=TEMPLATE" in output
    assert "manual round trip" in output
    assert "cat -- '${table}.csv'" in output
    assert "-- -- cat" not in output


def test_read_rejects_invalid_writer_accepts_valid_and_renders_argument() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        proc = _cli_process(
            [
                *_global_args(),
                "read",
                *_stream_args(stub),
                "--accept-param",
                r"table=^[a-z_]{1,32}$",
                "--reply",
                "status=ok",
                "--",
                sys.executable,
                "-c",
                _CONSUMER,
                "${table}",
            ]
        )
        try:
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0), "CLI never waited"

            first_thread, first = _start_writer(stub, params={"table": "Bad-Table!"})
            first_thread.join(20)
            assert first["status"] == "error"
            assert "reject" in str(first["error"]).lower()

            assert wait_until(lambda: len(stub.wait_requests) >= 2, timeout=20.0), "CLI did not wait again"
            second_thread, second = _start_writer(
                stub,
                params={"table": "good_table", "note": HOSTILE},
                payload=b"payload",
                reply={"writer": "2"},
            )
            stdout, stderr = proc.communicate(timeout=30)
            second_thread.join(20)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == 0, stderr.decode()
        assert stdout.decode() == '["good_table"]\n'
        assert second["status"] == "ok", second
        assert second["peer_reply"] == {"status": "ok"}
        # The policy rejected the first writer's undeclared/invalid value.
        assert "params not accepted" in [record.message for record in stub.reject_requests]
        # The second writer saw the CLI's wait params and the CLI logged the
        # accepted peer's sanitized maps to stderr, not stdout.
        assert second["offers"] == [{}]
        text = stderr.decode()
        assert "peer param table=good_table" in text
        assert "peer param note=HOSTILE" in text
        assert "peer reply writer=2" in text
        assert "Rejected a peer offer: param 'table' not accepted" in text
        assert "Bad-Table!" not in text
        for forbidden in ("\x1b", "\r", "\u202e", "TITLE", "[31m"):
            assert forbidden not in text
        assert "peer param" not in stdout.decode()


def test_read_renders_leading_dash_value_when_regex_allows_it() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        proc = _cli_process(
            [
                *_global_args(),
                "read",
                *_stream_args(stub),
                "--accept-param",
                r"table=^[A-Za-z_-]{1,32}$",
                "--",
                sys.executable,
                "-c",
                _CONSUMER,
                "${table}",
            ]
        )
        try:
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)
            writer_thread, writer = _start_writer(stub, params={"table": "-rf"})
            stdout, stderr = proc.communicate(timeout=30)
            writer_thread.join(20)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == 0, stderr.decode()
        assert stdout.decode() == '["-rf"]\n'
        assert writer["status"] == "ok", writer
        assert stub.reject_requests == []


def test_write_rejects_invalid_reader_accepts_valid_and_renders_producer() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        proc = _cli_process(
            [
                *_global_args(),
                "write",
                *_stream_args(stub),
                "--accept-param",
                r"table=^[a-z_]{1,32}$",
                "--reply",
                "writer=ok",
                "--",
                sys.executable,
                "-c",
                _CONSUMER,
                "${table}",
            ]
        )
        try:
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)

            first_thread, first = _start_reader(stub, params={"table": "Bad-Table!"})
            first_thread.join(20)
            assert first["status"] == "error"

            assert wait_until(lambda: len(stub.wait_requests) >= 2, timeout=20.0)
            second_thread, second = _start_reader(
                stub,
                params={"table": "good_table", "note": HOSTILE},
                reply={"reader": "2"},
            )
            stdout, stderr = proc.communicate(timeout=30)
            second_thread.join(20)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == 0, stderr.decode()
        assert second["status"] == "ok", second
        assert second["data"] == b'["good_table"]\n'
        assert second["peer_reply"] == {"writer": "ok"}
        assert "params not accepted" in [record.message for record in stub.reject_requests]
        assert stdout == b""
        text = stderr.decode()
        assert "peer param table=good_table" in text
        assert "peer param note=HOSTILE" in text
        assert "peer reply reader=2" in text
        for forbidden in ("\x1b", "\r", "\u202e", "TITLE", "[31m"):
            assert forbidden not in text


def test_command_escape_and_literals_without_accept_param() -> None:
    """Without --accept-param only escaped '$${' and other '$' are literal."""
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        proc = _cli_process(
            [
                *_global_args(),
                "read",
                *_stream_args(stub),
                "--reply",
                "status=ok",
                "--",
                sys.executable,
                "-c",
                _CONSUMER,
                "$${HOME}",
                "$1",
                "a$b",
            ]
        )
        try:
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)
            writer_thread, writer = _start_writer(stub, params={"anything": "value"})
            stdout, stderr = proc.communicate(timeout=30)
            writer_thread.join(20)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == 0, stderr.decode()
        assert stdout.decode() == '["${HOME}", "$1", "a$b"]\n'
        assert writer["status"] == "ok", writer
        assert writer["peer_reply"] == {"status": "ok"}


def test_placeholder_in_argv0_renders() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        proc = _cli_process(
            [
                *_global_args(),
                "read",
                *_stream_args(stub),
                "--accept-param",
                "prog=.+",
                "--",
                "${prog}",
                "-c",
                _CONSUMER,
                "ok",
            ]
        )
        try:
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)
            writer_thread, writer = _start_writer(stub, params={"prog": sys.executable})
            stdout, stderr = proc.communicate(timeout=30)
            writer_thread.join(20)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == 0, stderr.decode()
        assert stdout.decode() == '["ok"]\n'
        assert writer["status"] == "ok", writer


def test_timeout_message_reports_policy_rejections() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        proc = _cli_process(
            [
                *_global_args(),
                "read",
                *_stream_args(stub, "-t", "1"),
                "--accept-param",
                r"table=^[a-z]+$",
                "--reply",
                "status=ok",
            ]
        )
        try:
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)
            writer_thread, writer = _start_writer(stub, params={"table": "BAD"})
            stdout, stderr = proc.communicate(timeout=30)
            writer_thread.join(20)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == cli.EXIT_CONNECT_TIMEOUT, stderr.decode()
        assert writer["status"] == "error"
        text = stderr.decode()
        assert "Read failed:" in text
        assert "Policy rejected 1 peer offer(s)." in text
        assert stdout == b""


@pytest.mark.parametrize(
    ("extra_args", "expected"),
    [
        (["--param", "table"], "KEY=VALUE"),
        (["--accept-param", "table"], "KEY=REGEX"),
        (["--reply", "status"], "KEY=TEMPLATE"),
        (["--param", "Bad=x"], "invalid"),
        (["--accept-param", "zs.table=x"], "reserved"),
        (["--reply", "Bad=x"], "invalid"),
        (["--param", "table=a", "--param", "table=b"], "Duplicate"),
        (["--accept-param", "table=a", "--accept-param", "table=b"], "Duplicate"),
        (["--reply", "status=a", "--reply", "status=b"], "Duplicate"),
        (["--accept-param", "table=["], "invalid"),
        (["--accept-param", "table=a{99999999999}"], "invalid"),
        (["--accept-param", "table=^[a-z]+$", "--reply", "status=${table"], "malformed"),
        (["--accept-param", "table=^[a-z]+$", "--reply", "status=${missing}"], "undeclared"),
        (["--param", "big=" + "x" * 5000], "cap"),
        (["--reply", "status=" + "x" * 5000], "cap"),
        (["--accept-param", "table=^[a-z]+$", "--", "cat", "${missing}"], "undeclared"),
        (["--accept-param", "table=^[a-z]+$", "--", "cat", "${table"], "malformed"),
        (["--", "cat", "${table}"], "$${"),
    ],
    ids=[
        "param-missing-eq",
        "accept-missing-eq",
        "reply-missing-eq",
        "param-invalid-key",
        "accept-reserved-key",
        "reply-invalid-key",
        "param-duplicate",
        "accept-duplicate",
        "reply-duplicate",
        "invalid-regex",
        "regex-overflow",
        "malformed-template",
        "undeclared-reply-key",
        "wait-body-cap",
        "static-reply-over-cap",
        "undeclared-command-key",
        "malformed-command-template",
        "undeclared-command-key-without-accept",
    ],
)
def test_param_validation_errors_exit_2_before_any_wait(
    extra_args: list[str], expected: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with StubThread(timeout=20.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        code = _run_in_process(["read", *_stream_args(stub), *extra_args])
        captured = capsys.readouterr()
        assert code == cli.EXIT_USAGE_ERROR
        combined = captured.out + captured.err
        assert expected.lower() in combined.lower(), combined
        assert stub.wait_requests == []


def test_cli_param_key_error_uses_option_label(caplog: pytest.LogCaptureFixture) -> None:
    with pytest.raises(SystemExit) as invalid:
        cli._parse_kv_cli_option(["Bad=v"], "--accept-param")
    assert invalid.value.code == cli.EXIT_USAGE_ERROR
    assert "--accept-param key 'Bad' is invalid; expected [a-z0-9._-]{1,64}" in caplog.text
    with pytest.raises(SystemExit) as reserved:
        cli._parse_kv_cli_option(["zs.table=x"], "--reply")
    assert reserved.value.code == cli.EXIT_USAGE_ERROR
    assert "--reply key 'zs.table' uses the reserved 'zs.' prefix" in caplog.text


@pytest.mark.parametrize(
    ("table", "raw_value"),
    [
        ("params", "0123"),
        ("accept_params", "yes"),
        ("reply", "0123"),
    ],
)
def test_non_string_config_table_value_exits_2_with_quote_hint(
    table: str, raw_value: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with StubThread(timeout=20.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write("mode: read\n")
            f.write(f"stream_path: {PATH}\n")
            f.write(f"access_token: {API_KEY}\n")
            f.write(f"connect_url: {stub.connect_api_url}\n")
            f.write(f"{table}:\n")
            f.write(f"  key: {raw_value}\n")
            config_file = f.name
        try:
            code = _run_in_process(["--config-file", config_file, "read"])
        finally:
            Path(config_file).unlink(missing_ok=True)
        captured = capsys.readouterr()

        assert code == cli.EXIT_USAGE_ERROR
        stderr = captured.err
        assert "must be a string" in stderr
        assert "quote" in stderr.lower()
        assert "YAML-converted" in stderr
        assert "quotes stay part of the value" in stderr
        assert {"params": "--param", "accept_params": "--accept-param", "reply": "--reply"}[table] in stderr
        assert table in stderr
        assert stub.wait_requests == []


def test_non_string_env_table_value_exits_2_with_quote_hint(capsys: pytest.CaptureFixture[str]) -> None:
    with StubThread(timeout=20.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        with patch.dict(os.environ, {"ZEBRASTREAM_PARAMS__COUNT": "0123"}):
            code = _run_in_process(["read", *_stream_args(stub)])
        captured = capsys.readouterr()
        assert code == cli.EXIT_USAGE_ERROR
        stderr = captured.err
        assert "params.count" in stderr
        assert "must be a string" in stderr
        assert "quote" in stderr.lower()
        assert "YAML-converted" in stderr
        assert "quotes stay part of the value" in stderr
        assert "pass this one with --param instead" in stderr
        assert stub.wait_requests == []


def test_invalid_config_param_key_exits_2_before_any_wait(capsys: pytest.CaptureFixture[str]) -> None:
    with StubThread(timeout=20.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write("mode: read\n")
            f.write(f"stream_path: {PATH}\n")
            f.write(f"access_token: {API_KEY}\n")
            f.write(f"connect_url: {stub.connect_api_url}\n")
            f.write("params:\n")
            f.write("  zs.reserved: value\n")
            config_file = f.name
        try:
            code = _run_in_process(["--config-file", config_file, "read"])
        finally:
            Path(config_file).unlink(missing_ok=True)
        captured = capsys.readouterr()

        assert code == cli.EXIT_USAGE_ERROR
        combined = captured.out + captured.err
        assert "reserved" in combined
        assert stub.wait_requests == []


def test_config_env_cli_param_precedence_merged_per_key() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write("mode: read\n")
            f.write(f"stream_path: {PATH}\n")
            f.write(f"access_token: {API_KEY}\n")
            f.write(f"connect_url: {stub.connect_api_url}\n")
            f.write("params:\n")
            f.write("  table: cfg\n")
            f.write("  shared: cfg\n")
            f.write("accept_params:\n")
            f.write("  table: '^[a-z_]+$'\n")
            f.write("  extra: '^cfg$'\n")
            f.write("reply:\n")
            f.write("  status: cfg\n")
            f.write("  file_only: '1'\n")
            config_file = f.name
        env = {
            "ZEBRASTREAM_PARAMS__TABLE": "env",
            "ZEBRASTREAM_PARAMS__EXTRA": "envonly",
            "ZEBRASTREAM_ACCEPT_PARAMS__EXTRA": "^env$",
            "ZEBRASTREAM_ACCEPT_PARAMS__EONLY": "^envok$",
            "ZEBRASTREAM_REPLY__STATUS": "env",
        }
        try:
            proc = _cli_process(
                [
                    *_global_args(),
                    "--config-file",
                    config_file,
                    "read",
                    "--param",
                    "table=cli",
                    "--param",
                    "cli_only=1",
                    "--accept-param",
                    "extra=^cli$",
                    "--reply",
                    "status=cli",
                    "--reply",
                    "cli_only=yes",
                ],
                env=env,
            )
            try:
                assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)
                writer_thread, writer = _start_writer(
                    stub,
                    params={"table": "good", "extra": "cli", "eonly": "envok"},
                    payload=b"data",
                )
                stdout, stderr = proc.communicate(timeout=30)
                writer_thread.join(20)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
        finally:
            Path(config_file).unlink(missing_ok=True)

        assert proc.returncode == 0, stderr.decode()
        assert stdout == b"data"
        assert writer["status"] == "ok", writer
        assert writer["offers"] == [
            {
                "table": "cli",
                "shared": "cfg",
                "extra": "envonly",
                "cli_only": "1",
            }
        ]
        assert writer["peer_reply"] == {
            "status": "cli",
            "file_only": "1",
            "cli_only": "yes",
        }


@pytest.mark.parametrize(
    ("options", "expect_params", "expect_decide"),
    [
        ([], False, False),
        (["--param", "a=1"], True, False),
        (["--accept-param", r"a=^[a-z]+$"], False, True),
        (["--reply", "status=ok"], False, True),
        (["--param", "a=1", "--reply", "status=ok"], True, True),
    ],
    ids=["none", "only-param", "only-accept", "only-reply", "param-and-reply"],
)
def test_zsfile_open_gets_only_the_requested_param_arguments(
    options: list[str], expect_params: bool, expect_decide: bool
) -> None:
    original_argv = sys.argv
    try:
        sys.argv = ["zebrastream", "read", "-s", PATH, "-a", API_KEY, *options]
        with patch_open_reader() as mock_open:
            try:
                cli.main()
            except SystemExit as exc:
                assert exc.code == 0
    finally:
        sys.argv = original_argv

    kwargs = mock_open.call_args.kwargs
    assert ("params" in kwargs) is expect_params
    assert ("decide" in kwargs) is expect_decide
    if expect_params:
        assert kwargs["params"] == {"a": "1"}
    if expect_decide:
        assert callable(kwargs["decide"])


def patch_open_reader() -> Any:
    from contextlib import contextmanager
    from unittest.mock import MagicMock, patch

    @contextmanager
    def _manager() -> Any:
        reader = MagicMock()
        reader.read.side_effect = [b""]
        with patch("zebrastream.io.cli.zsfile.open") as mock_open:
            mock_open.return_value.__enter__.return_value = reader
            yield mock_open

    return _manager()


def test_peer_map_logging_is_sanitized_and_capped() -> None:
    from io import StringIO

    stream = StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(cli.StderrFormatter())
    cli.logger.addHandler(handler)
    cli.logger.setLevel(logging.INFO)
    try:
        entries: dict[str, str] = {"bad\x1b[31mkey": "val\x1b[0m\r\nue"}
        entries.update({f"k{i:02d}": f"v{i}" for i in range(40)})
        cli._log_peer_map("param", entries)
    finally:
        cli.logger.removeHandler(handler)

    output = stream.getvalue()
    assert "peer param badkey=value" in output
    assert "peer param k00=v0" in output
    assert "peer param k30=v30" in output
    assert "peer param k31=" not in output
    assert "peer param: 41 entries total, 9 not shown" in output
    assert "\x1b" not in output
    assert "\r" not in output


def test_strict_rejects_unknown_params_end_to_end() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        proc = _cli_process(
            [
                *_global_args(),
                "read",
                *_stream_args(stub),
                "--reject-unknown-params",
                "--accept-param",
                r"table=^[a-z]+$",
            ]
        )
        try:
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)
            bad_thread, bad = _start_writer(stub, params={"table": "good", "extra": "SECRET-VALUE"})
            bad_thread.join(20)
            assert bad["status"] == "error"

            assert wait_until(lambda: len(stub.wait_requests) >= 2, timeout=20.0)
            good_thread, good = _start_writer(stub, params={"table": "good"}, payload=b"strict-payload")
            stdout, stderr = proc.communicate(timeout=30)
            good_thread.join(20)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == 0, stderr.decode()
        assert stdout == b"strict-payload"
        assert good["status"] == "ok", good
        assert "params not accepted" in [record.message for record in stub.reject_requests]
        text = stderr.decode()
        assert "Rejected a peer offer: undeclared param 'extra' not accepted" in text
        assert "SECRET-VALUE" not in text


def test_strict_with_no_accept_rejects_any_peer_key_end_to_end() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        proc = _cli_process(
            [
                *_global_args(),
                "read",
                *_stream_args(stub),
                "--reject-unknown-params",
            ]
        )
        try:
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)
            bad_thread, bad = _start_writer(stub, params={"anything": "x"})
            bad_thread.join(20)
            assert bad["status"] == "error"

            assert wait_until(lambda: len(stub.wait_requests) >= 2, timeout=20.0)
            good_thread, good = _start_writer(stub, params=None, payload=b"bare-payload")
            stdout, stderr = proc.communicate(timeout=30)
            good_thread.join(20)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == 0, stderr.decode()
        assert stdout == b"bare-payload"
        assert good["status"] == "ok", good
        assert "params not accepted" in [record.message for record in stub.reject_requests]
        assert "Rejected a peer offer: undeclared param 'anything' not accepted" in stderr.decode()


def _read_open_kwargs(
    cli_args: list[str],
    *,
    env: dict[str, str] | None = None,
    config_text: str | None = None,
) -> dict[str, Any]:
    """Run ``read`` in-process with a patched open and return open kwargs."""
    original_argv = sys.argv
    config_path: str | None = None
    try:
        if config_text is not None:
            with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
                f.write(config_text)
                config_path = f.name
            cli_args = ["--config-file", config_path, *cli_args]
        sys.argv = ["zebrastream", *cli_args]
        context = patch.dict(os.environ, env or {})
        with context, patch_open_reader() as mock_open:
            try:
                cli.main()
            except SystemExit as exc:
                assert exc.code == 0
        return dict(mock_open.call_args.kwargs)
    finally:
        sys.argv = original_argv
        if config_path is not None:
            Path(config_path).unlink(missing_ok=True)


def _yaml_bool(value: bool | int) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _config_text(*, auto_confirm: bool | int | None = None, reject_unknown: bool | int | None = None) -> str:
    lines = [
        "mode: read",
        f"stream_path: {PATH}",
        f"access_token: {API_KEY}",
    ]
    if auto_confirm is not None:
        lines.append(f"auto_confirm: {_yaml_bool(auto_confirm)}")
    if reject_unknown is not None:
        lines.append(f"reject_unknown_params: {_yaml_bool(reject_unknown)}")
    return "\n".join(lines) + "\n"


def test_boolean_flags_support_cli_env_and_config_precedence() -> None:
    base = ["read", "-s", PATH, "-a", API_KEY]

    # auto_confirm: config file, env, and CLI; env overrides config.
    kwargs = _read_open_kwargs(base, config_text=_config_text(auto_confirm=True))
    assert kwargs.get("auto_confirm") is True and "decide" not in kwargs
    kwargs = _read_open_kwargs(base, config_text=_config_text(auto_confirm=False))
    assert "auto_confirm" not in kwargs
    kwargs = _read_open_kwargs(base, env={"ZEBRASTREAM_AUTO_CONFIRM": "true"})
    assert kwargs.get("auto_confirm") is True
    kwargs = _read_open_kwargs(
        base, config_text=_config_text(auto_confirm=True), env={"ZEBRASTREAM_AUTO_CONFIRM": "false"}
    )
    assert "auto_confirm" not in kwargs
    kwargs = _read_open_kwargs([*base, "--auto-confirm"], config_text=_config_text(auto_confirm=False))
    assert kwargs.get("auto_confirm") is True

    # reject_unknown_params: config file, env, and CLI; env overrides config.
    kwargs = _read_open_kwargs(base, config_text=_config_text(reject_unknown=True))
    assert callable(kwargs["decide"])
    kwargs = _read_open_kwargs(base, config_text=_config_text(reject_unknown=False))
    assert "decide" not in kwargs
    kwargs = _read_open_kwargs(base, env={"ZEBRASTREAM_REJECT_UNKNOWN_PARAMS": "true"})
    assert callable(kwargs["decide"])
    kwargs = _read_open_kwargs(
        base,
        config_text=_config_text(reject_unknown=True),
        env={"ZEBRASTREAM_REJECT_UNKNOWN_PARAMS": "false"},
    )
    assert "decide" not in kwargs
    kwargs = _read_open_kwargs([*base, "--reject-unknown-params"], config_text=_config_text(reject_unknown=False))
    assert callable(kwargs["decide"])

    # int 1/0 from env and config are accepted for both flags.
    kwargs = _read_open_kwargs(base, env={"ZEBRASTREAM_AUTO_CONFIRM": "1"})
    assert kwargs.get("auto_confirm") is True
    kwargs = _read_open_kwargs(base, env={"ZEBRASTREAM_AUTO_CONFIRM": "0"})
    assert "auto_confirm" not in kwargs
    kwargs = _read_open_kwargs(base, config_text=_config_text(auto_confirm=1))
    assert kwargs.get("auto_confirm") is True
    kwargs = _read_open_kwargs(base, env={"ZEBRASTREAM_REJECT_UNKNOWN_PARAMS": "1"})
    assert callable(kwargs["decide"])
    kwargs = _read_open_kwargs(base, env={"ZEBRASTREAM_REJECT_UNKNOWN_PARAMS": "0"})
    assert "decide" not in kwargs
    kwargs = _read_open_kwargs(base, config_text=_config_text(reject_unknown=1))
    assert callable(kwargs["decide"])
    kwargs = _read_open_kwargs(base, config_text=_config_text(auto_confirm=1), env={"ZEBRASTREAM_AUTO_CONFIRM": "0"})
    assert "auto_confirm" not in kwargs


def test_non_boolean_flag_config_value_exits_2(capsys: pytest.CaptureFixture[str]) -> None:
    with StubThread(timeout=20.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write("mode: read\n")
            f.write(f"stream_path: {PATH}\n")
            f.write(f"access_token: {API_KEY}\n")
            f.write(f"connect_url: {stub.connect_api_url}\n")
            f.write("auto_confirm: maybe\n")
            config_file = f.name
        try:
            code = _run_in_process(["--config-file", config_file, "read"])
        finally:
            Path(config_file).unlink(missing_ok=True)
        captured = capsys.readouterr()
        assert code == cli.EXIT_USAGE_ERROR
        assert "must be a boolean" in captured.err
        assert "true/false, yes/no, on/off, 1/0" in captured.err
        assert stub.wait_requests == []


def test_other_int_flag_config_value_exits_2(capsys: pytest.CaptureFixture[str]) -> None:
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: read\n")
        f.write(f"stream_path: {PATH}\n")
        f.write(f"access_token: {API_KEY}\n")
        f.write("auto_confirm: 2\n")
        config_file = f.name
    try:
        code = _run_in_process(["--config-file", config_file, "read"])
    finally:
        Path(config_file).unlink(missing_ok=True)
    captured = capsys.readouterr()
    assert code == cli.EXIT_USAGE_ERROR
    assert "must be a boolean" in captured.err
    assert "true/false, yes/no, on/off, 1/0" in captured.err


@pytest.mark.parametrize(
    ("mode", "args", "env", "config_table"),
    [
        ("read", ["--auto-confirm", "--accept-param", "table=^[a-z]+$"], {}, None),
        ("write", ["--auto-confirm", "--reply", "status=ok"], {}, None),
        ("read", ["--auto-confirm"], {"ZEBRASTREAM_ACCEPT_PARAMS__TABLE": "^[a-z]+$"}, None),
        ("write", ["--auto-confirm"], {"ZEBRASTREAM_REPLY__STATUS": "ok"}, None),
        ("read", ["--auto-confirm"], {}, "accept_params:\n  table: '^[a-z]+$'\n"),
        ("write", ["--auto-confirm"], {}, "reply:\n  status: ok\n"),
        ("read", ["--auto-confirm", "--reject-unknown-params"], {}, None),
        ("read", ["--auto-confirm"], {}, "reject_unknown_params: true\n"),
        ("read", ["--auto-confirm"], {"ZEBRASTREAM_REJECT_UNKNOWN_PARAMS": "true"}, None),
        ("read", ["--accept-param", "table=^[a-z]+$"], {"ZEBRASTREAM_AUTO_CONFIRM": "true"}, None),
        ("write", ["--reply", "status=ok"], {"ZEBRASTREAM_AUTO_CONFIRM": "true"}, None),
    ],
    ids=[
        "cli-accept-param",
        "cli-reply",
        "env-accept-param",
        "env-reply",
        "config-accept-param",
        "config-reply",
        "strict-conflict",
        "config-strict-conflict",
        "env-strict-conflict",
        "env-auto-with-cli-accept",
        "env-auto-with-cli-reply",
    ],
)
def test_auto_confirm_conflicts_exit_2_before_any_wait(
    mode: str,
    args: list[str],
    env: dict[str, str],
    config_table: str | None,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with StubThread(timeout=20.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        config_file: str | None = None
        try:
            if config_table is not None:
                with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
                    f.write(f"mode: {mode}\n")
                    f.write(f"stream_path: {PATH}\n")
                    f.write(f"access_token: {API_KEY}\n")
                    f.write(f"connect_url: {stub.connect_api_url}\n")
                    f.write(config_table)
                    config_file = f.name
                argv = ["--config-file", config_file, mode, *args]
            else:
                argv = [mode, *_stream_args(stub), *args]
            with patch.dict(os.environ, env):
                code = _run_in_process(argv)
            captured = capsys.readouterr()
            assert code == cli.EXIT_USAGE_ERROR
            combined = captured.out + captured.err
            assert "manual round trip" in combined
            assert "command line, environment or config file" in combined
            assert stub.wait_requests == []
        finally:
            if config_file is not None:
                Path(config_file).unlink(missing_ok=True)


def test_auto_read_end_to_end_with_params() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        proc = _cli_process(
            [
                *_global_args(),
                "read",
                *_stream_args(stub),
                "--auto-confirm",
                "--param",
                "who=reader",
            ]
        )
        try:
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)
            writer_thread, writer = _start_writer(stub, params={"who": "writer"}, payload=b"auto-data")
            stdout, stderr = proc.communicate(timeout=30)
            writer_thread.join(20)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == 0, stderr.decode()
        assert stdout == b"auto-data"
        assert writer["status"] == "ok", writer
        assert writer["offers"] == [{"who": "reader"}]
        cli_waits = [r for r in stub.wait_requests if r.role == "reader"]
        assert cli_waits and all(r.confirm == "auto" for r in cli_waits)
        assert [r for r in stub.decision_requests if r.role == "reader"] == []
        text = stderr.decode()
        assert "peer param who=writer" in text


def test_auto_write_end_to_end_with_params() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        proc = _cli_process(
            [
                *_global_args(),
                "write",
                *_stream_args(stub),
                "--auto-confirm",
                "--param",
                "who=writer",
                "--",
                sys.executable,
                "-c",
                "import sys;sys.stdout.write('auto-write-data')",
            ]
        )
        try:
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)
            reader_thread, reader = _start_reader(stub, params={"who": "reader"})
            stdout, stderr = proc.communicate(timeout=30)
            reader_thread.join(20)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == 0, stderr.decode()
        assert stdout == b""
        assert reader["status"] == "ok", reader
        assert reader["data"] == b"auto-write-data"
        assert reader["offers"] == [{"who": "writer"}]
        cli_waits = [r for r in stub.wait_requests if r.role == "writer"]
        assert cli_waits and all(r.confirm == "auto" for r in cli_waits)
        assert [r for r in stub.decision_requests if r.role == "writer"] == []
        assert "peer param who=reader" in stderr.decode()


def test_auto_veto_maps_to_generic_exit_code() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        proc = _cli_process(
            [
                *_global_args(),
                "read",
                *_stream_args(stub),
                "--auto-confirm",
                "--param",
                "who=reader",
            ]
        )
        try:
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)
            assert stub_thread.loop is not None

            async def veto() -> None:
                peer = stub.peer("writer", PATH, params={"who": "manual"})
                offer = await peer.wait()
                await peer.accept(offer, reply={"veto": "yes"}, transfer=False)

            future = asyncio.run_coroutine_threadsafe(veto(), stub_thread.loop)
            future.result(20)
            stdout, stderr = proc.communicate(timeout=30)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == cli.EXIT_GENERIC_ERROR, stderr.decode()
        assert stdout == b""
        assert "The peer declined the data transfer" in stderr.decode()


def test_plain_read_logs_accepted_peer_maps_at_info() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        proc = _cli_process([*_global_args(), "read", *_stream_args(stub)])
        try:
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)
            writer_thread, writer = _start_writer(
                stub, params={"who": "writer"}, payload=b"plain", reply={"writer": "1"}
            )
            stdout, stderr = proc.communicate(timeout=30)
            writer_thread.join(20)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == 0, stderr.decode()
        assert stdout == b"plain"
        assert writer["status"] == "ok", writer
        text = stderr.decode()
        assert "peer param who=writer" in text
        assert "peer reply writer=1" in text


def test_cli_command_argument_with_surrogate_escaped_bytes() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        arg = os.fsdecode(b"caf\xe9.txt")
        consumer = "import os,sys;sys.stdin.buffer.read();sys.stdout.write(os.fsencode(sys.argv[1]).hex())"
        proc = _cli_process(
            [
                *_global_args(),
                "read",
                *_stream_args(stub),
                "--",
                sys.executable,
                "-c",
                consumer,
                arg,
            ]
        )
        try:
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)
            writer_thread, writer = _start_writer(stub, payload=b"data")
            stdout, stderr = proc.communicate(timeout=30)
            writer_thread.join(20)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == 0, stderr.decode()
        assert stdout == b"636166e92e747874"
        assert writer["status"] == "ok", writer


def test_config_command_with_undeclared_placeholder_exits_2_before_any_wait(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with StubThread(timeout=20.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write("mode: read\n")
            f.write(f"stream_path: {PATH}\n")
            f.write(f"access_token: {API_KEY}\n")
            f.write(f"connect_url: {stub.connect_api_url}\n")
            f.write('command: "cat ${HOME}"\n')
            config_file = f.name
        try:
            code = _run_in_process(["--config-file", config_file, "read"])
        finally:
            Path(config_file).unlink(missing_ok=True)
        captured = capsys.readouterr()

        assert code == cli.EXIT_USAGE_ERROR
        assert "undeclared" in (captured.out + captured.err).lower()
        assert stub.wait_requests == []


def test_config_command_escape_renders_literal_dollars_brace() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        command = shlex.join([sys.executable, "-c", _CONSUMER, "$${HOME}"])
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write("mode: read\n")
            f.write(f"stream_path: {PATH}\n")
            f.write(f"access_token: {API_KEY}\n")
            f.write(f"connect_url: {stub.connect_api_url}\n")
            f.write(f"command: {json.dumps(command)}\n")
            config_file = f.name
        try:
            proc = _cli_process([*_global_args(), "--config-file", config_file, "read"])
            try:
                assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=20.0)
                writer_thread, writer = _start_writer(stub, payload=b"data")
                stdout, stderr = proc.communicate(timeout=30)
                writer_thread.join(20)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
        finally:
            Path(config_file).unlink(missing_ok=True)

        assert proc.returncode == 0, stderr.decode()
        assert stdout == b'["${HOME}"]\n'
        assert writer["status"] == "ok", writer


def test_auto_confirm_with_undeclared_placeholder_in_command_exits_2_before_any_wait(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with StubThread(timeout=20.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        code = _run_in_process(["read", *_stream_args(stub), "--auto-confirm", "--", "cat", "${HOME}"])
        captured = capsys.readouterr()

        assert code == cli.EXIT_USAGE_ERROR
        assert "undeclared" in (captured.out + captured.err).lower()
        assert stub.wait_requests == []


def test_auto_confirm_timeout_without_peer_exits_4() -> None:
    with StubThread(timeout=20.0, accept_window=5.0) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        proc = _cli_process([*_global_args(), "read", *_stream_args(stub, "-t", "1"), "--auto-confirm"])
        try:
            stdout, stderr = proc.communicate(timeout=30)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        assert proc.returncode == cli.EXIT_CONNECT_TIMEOUT, stderr.decode()
        assert stdout == b""
        assert "Read failed:" in stderr.decode()
        cli_waits = [r for r in stub.wait_requests if r.role == "reader"]
        assert cli_waits and all(r.confirm == "auto" for r in cli_waits)
        assert [r for r in stub.decision_requests if r.role == "reader"] == []


def test_command_only_run_has_no_decide_and_expands_escape() -> None:
    original_argv = sys.argv
    try:
        sys.argv = ["zebrastream", "read", "-s", PATH, "-a", API_KEY, "--", "cat", "$${HOME}"]
        with patch_open_reader() as mock_open:
            with patch("zebrastream.io.cli.stream_reader_to_subprocess", return_value=0) as mock_stream:
                try:
                    cli.main()
                except SystemExit as exc:
                    assert exc.code == 0
    finally:
        sys.argv = original_argv

    kwargs = mock_open.call_args.kwargs
    assert "params" not in kwargs
    assert "decide" not in kwargs
    assert mock_stream.call_args.args[1] == ["cat", "${HOME}"]
