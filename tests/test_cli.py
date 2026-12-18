# SPDX-License-Identifier: MIT
"""Tests for the ZebraStream CLI.

Covers config and argument handling, producer/consumer subprocess piping,
output buffering, error mapping through the sync file facade, Ctrl-C
cancellation and peer-text sanitization, all without network access.
"""

from __future__ import annotations

import contextlib
import sys
import threading
import time
from collections.abc import Callable
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

import zebrastream.io.file as zfile
from tests._common import StubThread, sigint_when, wait_until
from zebrastream.io import _core as core
from zebrastream.io import cli
from zebrastream.io._core import _problem_from_payload
from zebrastream.io._exceptions import (
    AuthenticationError,
    ConnectionTimeoutError,
    PeerDeclinedTransferError,
    PeerDisconnectedError,
    PeerRejectedError,
)


def test_cli_module_imports():
    """Test that CLI module can be imported."""
    from zebrastream.io import cli

    assert cli.app is not None
    assert cli.CHUNK_SIZE == 65536


def test_exit_codes_defined():
    """Test that all exit codes are defined."""
    from zebrastream.io import cli

    assert cli.EXIT_SUCCESS == 0
    assert cli.EXIT_GENERIC_ERROR == 1
    assert cli.EXIT_USAGE_ERROR == 2
    assert cli.EXIT_AUTH_ERROR == 3
    assert cli.EXIT_CONNECT_TIMEOUT == 4
    assert cli.EXIT_PEER_DISCONNECTED == 5
    assert cli.EXIT_PRODUCER_FAILED == 6
    assert cli.EXIT_CONSUMER_FAILED == 7


def test_peer_not_arrived_maps_like_peer_disconnected():
    """PeerNotArrivedError uses the peer-never-arrived exit branch."""
    from zebrastream.io import cli
    from zebrastream.io._exceptions import PeerNotArrivedError

    exc = PeerNotArrivedError(peer_role="reader", phase="upload")
    assert cli.map_exception_to_exit_code(exc) == cli.EXIT_PEER_DISCONNECTED
    assert str(exc) == "Peer reader did not arrive for upload"


def test_exception_mapping():
    """Test that exceptions map to correct exit codes."""
    from zebrastream.io import cli
    from zebrastream.io._exceptions import (
        AuthenticationError,
        ConnectionTimeoutError,
        PeerDisconnectedError,
        UploadError,
    )

    # Test specific mappings
    assert cli.map_exception_to_exit_code(AuthenticationError(status_code=401)) == cli.EXIT_AUTH_ERROR

    assert cli.map_exception_to_exit_code(ConnectionTimeoutError(timeout_seconds=10)) == cli.EXIT_CONNECT_TIMEOUT

    assert (
        cli.map_exception_to_exit_code(PeerDisconnectedError(peer_role="reader", phase="upload"))
        == cli.EXIT_PEER_DISCONNECTED
    )

    assert cli.map_exception_to_exit_code(UploadError("test error")) == cli.EXIT_GENERIC_ERROR


def test_peer_rejected_maps_to_generic_error():
    """PeerRejectedError uses the ConnectionFailedError exit branch."""
    from zebrastream.io import PeerRejectedError, cli

    exc = PeerRejectedError(peer_message="not a suitable peer", status=404)
    assert cli.map_exception_to_exit_code(exc) == cli.EXIT_GENERIC_ERROR
    message = str(exc)
    assert "peer rejected the connection" in message
    assert "not a suitable peer" in message


def test_resolve_access_token_precedence():
    """Test access token resolution follows correct precedence.

    Note: Environment variables are now handled by load_config() via confuse.set_env(),
    not by _resolve_with_warning(). This test verifies CLI vs config precedence.
    """
    from zebrastream.io import cli

    # CLI token takes precedence over config
    config = {"access_token": "config_token"}
    result = cli._resolve_with_warning(
        "cli_token", config, "access_token", "--access-token", "ZEBRASTREAM_ACCESS_TOKEN"
    )
    assert result == "cli_token"

    # Config token used when no CLI token provided
    config = {"access_token": "config_token"}
    result = cli._resolve_with_warning(None, config, "access_token", "--access-token", "ZEBRASTREAM_ACCESS_TOKEN")
    assert result == "config_token"

    # None when nothing provided
    result = cli._resolve_with_warning(None, {}, "access_token", "--access-token", "ZEBRASTREAM_ACCESS_TOKEN")
    assert result is None


def test_resolve_passphrase_precedence():
    """Test passphrase resolution follows correct precedence.

    Note: Environment variables are now handled by load_config() via confuse.set_env(),
    not by _resolve_with_warning(). This test verifies CLI vs config precedence.
    """
    from zebrastream.io import cli

    # CLI passphrase takes precedence over config
    config = {"passphrase": "config_pass"}
    result = cli._resolve_with_warning("cli_pass", config, "passphrase", "--passphrase", "ZEBRASTREAM_PASSPHRASE")
    assert result == "cli_pass"

    # Config passphrase used when no CLI passphrase provided
    config = {"passphrase": "config_pass"}
    result = cli._resolve_with_warning(None, config, "passphrase", "--passphrase", "ZEBRASTREAM_PASSPHRASE")
    assert result == "config_pass"

    # None when nothing provided (encryption is optional)
    result = cli._resolve_with_warning(None, {}, "passphrase", "--passphrase", "ZEBRASTREAM_PASSPHRASE")
    assert result is None


def test_setup_logging():
    """Test logging configuration."""
    from zebrastream.io import cli

    # Test different log levels
    cli.setup_logging("error")
    assert cli.logger.level == 40  # ERROR

    cli.setup_logging("warn")
    assert cli.logger.level == 30  # WARNING

    cli.setup_logging("info")
    assert cli.logger.level == 20  # INFO

    cli.setup_logging("debug")
    assert cli.logger.level == 10  # DEBUG


def test_load_config_missing_file():
    """Test config loading with non-existent file."""
    import logging
    from io import StringIO

    from zebrastream.io import cli

    # Capture log output
    log_capture = StringIO()
    handler = logging.StreamHandler(log_capture)
    handler.setLevel(logging.WARNING)
    cli.logger.addHandler(handler)
    cli.logger.setLevel(logging.WARNING)

    try:
        # Should return empty dict for missing config
        config = cli.load_config("this_config_does_not_exist_12345", None)
        assert config == {}

        # Check that warning message is user-friendly
        log_output = log_capture.getvalue()
        assert "this_config_does_not_exist_12345" in log_output
        assert "Expected location:" in log_output
        assert "~/.config/zebrastream/streams/" in log_output or ".config/zebrastream/streams/" in log_output
    finally:
        cli.logger.removeHandler(handler)


def test_load_config_none():
    """Test that load_config returns empty dict for None."""
    from zebrastream.io import cli

    # Should return empty dict when no config name provided
    config = cli.load_config(None, None)
    assert config == {}


def test_config_file_precedence():
    """Test that config_file takes precedence over config_name."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    # Create a temporary config file
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("access_token: from_file\n")
        f.write("stream_path: /file-stream\n")
        temp_file = f.name

    try:
        # Load from explicit file path
        config = cli.load_config(None, temp_file)
        assert config.get("access_token") == "from_file"
        assert config.get("stream_path") == "/file-stream"
    finally:
        # Clean up
        Path(temp_file).unlink(missing_ok=True)


def test_config_with_mode():
    """Test that config mode must match the subcommand."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    # Matching mode passes validation
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: read\n")
        f.write("stream_path: /my-stream\n")
        f.write("access_token: test_token\n")
        temp_file = f.name

    try:
        config = cli.load_config(None, temp_file)
        assert config.get("mode") == "read"
        assert config.get("stream_path") == "/my-stream"

        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")

        # Matching mode should succeed
        path, kwargs, _ = cli.prepare_stream_kwargs(cli.StreamArgs(), global_opts, cli.StreamMode.READ)
        assert path == "/my-stream"

        # Mismatched mode should exit with usage error
        with pytest.raises(SystemExit) as exc_info:
            cli.prepare_stream_kwargs(cli.StreamArgs(), global_opts, cli.StreamMode.WRITE)
        assert exc_info.value.code == cli.EXIT_USAGE_ERROR
    finally:
        Path(temp_file).unlink(missing_ok=True)

    # Missing mode in config should also exit with usage error
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("stream_path: /my-stream\n")
        f.write("access_token: test_token\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        with pytest.raises(SystemExit) as exc_info:
            cli.prepare_stream_kwargs(cli.StreamArgs(), global_opts, cli.StreamMode.READ)
        assert exc_info.value.code == cli.EXIT_USAGE_ERROR
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_prepare_stream_kwargs_from_config():
    """Test that prepare_stream_kwargs resolves stream_path from config."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    # Create a config with stream_path
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: read\n")
        f.write("stream_path: /config-stream\n")
        f.write("access_token: test_token\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(
            config_name=None,
            config_file=temp_file,
            log_level="error",
        )

        # Call without stream_path - should get it from config
        resolved_path, kwargs, _ = cli.prepare_stream_kwargs(cli.StreamArgs(), global_opts, cli.StreamMode.READ)
        assert resolved_path == "/config-stream"
        assert kwargs["stream_path"] == "/config-stream"
        assert kwargs["access_token"] == "test_token"

        # Call with stream_path - should override config
        resolved_path, kwargs, _ = cli.prepare_stream_kwargs(
            cli.StreamArgs(stream_path="/cli-stream"), global_opts, cli.StreamMode.READ
        )
        assert resolved_path == "/cli-stream"
        assert kwargs["stream_path"] == "/cli-stream"
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_passphrase_encryption_support():
    """Test that passphrase is correctly passed to SDK for encryption."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    # Test 1: Passphrase from config
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: read\n")
        f.write("stream_path: /encrypted-stream\n")
        f.write("access_token: test_token\n")
        f.write("passphrase: config_passphrase\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(
            config_name=None,
            config_file=temp_file,
            log_level="error",
        )

        # Should use passphrase parameter (works for both read and write)
        resolved_path, kwargs, _ = cli.prepare_stream_kwargs(cli.StreamArgs(), global_opts, cli.StreamMode.READ)
        assert kwargs["passphrase"] == "config_passphrase"

        # Test 2: Passphrase from CLI argument
        resolved_path, kwargs, _ = cli.prepare_stream_kwargs(
            cli.StreamArgs(passphrase="cli_passphrase"), global_opts, cli.StreamMode.READ
        )
        assert kwargs["passphrase"] == "cli_passphrase"

        # Test 3: Passphrase from environment variable
        with patch.dict("os.environ", {"ZEBRASTREAM_PASSPHRASE": "env_passphrase"}):
            resolved_path, kwargs, _ = cli.prepare_stream_kwargs(cli.StreamArgs(), global_opts, cli.StreamMode.READ)
            assert kwargs["passphrase"] == "env_passphrase"
    finally:
        Path(temp_file).unlink(missing_ok=True)

    # Test 4: No passphrase - should not be in kwargs
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: read\n")
        f.write("stream_path: /plain-stream\n")
        f.write("access_token: test_token\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(
            config_name=None,
            config_file=temp_file,
            log_level="error",
        )

        with patch.dict("os.environ", {}, clear=True):
            resolved_path, kwargs, _ = cli.prepare_stream_kwargs(cli.StreamArgs(), global_opts, cli.StreamMode.READ)
            assert "passphrase" not in kwargs
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_write_producer_command_parsing():
    """Test that write command correctly parses producer commands after --."""
    import sys
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    # Create a config with mode, stream_path and access_token
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: write\n")
        f.write("stream_path: /test-stream\n")
        f.write("access_token: test_token\n")
        f.write("connect_url: http://fake-url\n")
        temp_file = f.name

    try:
        # Mock zsfile.open to avoid actual network calls
        with patch("zebrastream.io.cli.zsfile.open") as mock_open:
            mock_writer = MagicMock()
            mock_open.return_value.__enter__.return_value = mock_writer

            # Mock subprocess.Popen
            with patch("zebrastream.io.cli.subprocess.Popen") as mock_popen:
                mock_process = MagicMock()
                mock_process.stdout.read.side_effect = [b"test data", b""]
                mock_process.wait.return_value = 0
                mock_popen.return_value = mock_process

                # Mock sys.argv to test: zebrastream --config-file FILE write -- seq 10
                original_argv = sys.argv
                try:
                    sys.argv = ["zebrastream", "--config-file", temp_file, "write", "--", "seq", "10"]

                    # Call main() which will preprocess sys.argv and run the command
                    try:
                        cli.main()
                    except SystemExit as e:
                        assert e.code == 0, f"Command failed with exit code {e.code}"
                finally:
                    sys.argv = original_argv

                # Verify subprocess was called with correct command
                mock_popen.assert_called_once()
                call_args = mock_popen.call_args[0][0]
                assert call_args == ["seq", "10"]

                # Verify zsfile.open was called with correct stream path from config
                mock_open.assert_called_once()
                kwargs = mock_open.call_args[1]
                assert kwargs["stream_path"] == "/test-stream"
                assert kwargs["access_token"] == "test_token"
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_read_consumer_command_parsing():
    """Test that read command correctly pipes stream data into consumer subprocess after --."""
    import sys
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: read\n")
        f.write("stream_path: /test-stream\n")
        f.write("access_token: test_token\n")
        f.write("connect_url: http://fake-url\n")
        temp_file = f.name

    try:
        with patch("zebrastream.io.cli.zsfile.open") as mock_open:
            mock_reader = MagicMock()
            mock_reader.read.side_effect = [b"test data", b""]
            mock_open.return_value.__enter__.return_value = mock_reader

            with patch("zebrastream.io.cli.subprocess.Popen") as mock_popen:
                mock_process = MagicMock()
                mock_process.stdin.write.return_value = None
                mock_process.wait.return_value = 0
                mock_popen.return_value = mock_process

                original_argv = sys.argv
                try:
                    sys.argv = ["zebrastream", "--config-file", temp_file, "read", "--", "cat"]
                    try:
                        cli.main()
                    except SystemExit as e:
                        assert e.code == 0, f"Command failed with exit code {e.code}"
                finally:
                    sys.argv = original_argv

                mock_popen.assert_called_once()
                call_args = mock_popen.call_args[0][0]
                assert call_args == ["cat"]

                # stdin must be PIPE so we can write stream data into it
                assert mock_popen.call_args[1]["stdin"] == __import__("subprocess").PIPE

                mock_open.assert_called_once()
                kwargs = mock_open.call_args[1]
                assert kwargs["stream_path"] == "/test-stream"
                assert kwargs["access_token"] == "test_token"
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_write_producer_command_without_explicit_subcommand():
    """Test that mode in config must match the explicit subcommand."""
    import sys
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    # Config with mode: write
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: write\n")
        f.write("stream_path: /test-stream\n")
        f.write("access_token: test_token\n")
        f.write("connect_url: http://fake-url\n")
        temp_file = f.name

    try:
        original_argv = sys.argv
        try:
            # Using 'read' with a write config should fail
            sys.argv = ["zebrastream", "--config-file", temp_file, "read"]
            with pytest.raises(SystemExit) as exc_info:
                cli.main()
            assert exc_info.value.code == cli.EXIT_USAGE_ERROR
        finally:
            sys.argv = original_argv
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_command_in_config():
    """Test that command can be specified in config and CLI command takes precedence."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    # Test 1: Config with producer command for write mode
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: write\n")
        f.write("stream_path: /test-stream\n")
        f.write("access_token: test_token\n")
        f.write("command: pg_dump mydb\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(
            config_name=None,
            config_file=temp_file,
            log_level="error",
        )

        # Config command should be parsed from string
        resolved_path, kwargs, config_command = cli.prepare_stream_kwargs(
            cli.StreamArgs(), global_opts, cli.StreamMode.WRITE
        )
        assert config_command == ["pg_dump", "mydb"]

        # resolve_command should use config command when no CLI command provided
        final_command = cli.resolve_command([], config_command, "producer")
        assert final_command == ["pg_dump", "mydb"]

        # CLI command should take precedence over config command
        cli_command = ["gzip"]
        final_command = cli.resolve_command(cli_command, config_command, "producer")
        assert final_command == ["gzip"]

    finally:
        Path(temp_file).unlink(missing_ok=True)

    # Test 2: Config with consumer command for read mode
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: read\n")
        f.write("stream_path: /test-stream\n")
        f.write("access_token: test_token\n")
        f.write("command: tar -xz -C /output\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(
            config_name=None,
            config_file=temp_file,
            log_level="error",
        )

        # Config command should be parsed with shell quoting
        resolved_path, kwargs, config_command = cli.prepare_stream_kwargs(
            cli.StreamArgs(), global_opts, cli.StreamMode.READ
        )
        assert config_command == ["tar", "-xz", "-C", "/output"]

        # resolve_command should use config command when no CLI command provided
        final_command = cli.resolve_command([], config_command, "consumer")
        assert final_command == ["tar", "-xz", "-C", "/output"]

    finally:
        Path(temp_file).unlink(missing_ok=True)

    # Test 3: Config without command should return None
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: read\n")
        f.write("stream_path: /test-stream\n")
        f.write("access_token: test_token\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(
            config_name=None,
            config_file=temp_file,
            log_level="error",
        )

        resolved_path, kwargs, config_command = cli.prepare_stream_kwargs(
            cli.StreamArgs(), global_opts, cli.StreamMode.READ
        )
        assert config_command is None

        # resolve_command should return empty list for stdin/stdout mode
        final_command = cli.resolve_command([], config_command, "consumer")
        assert final_command == []

    finally:
        Path(temp_file).unlink(missing_ok=True)

    # Test 4: Invalid command type should exit with usage error
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: read\n")
        f.write("stream_path: /test-stream\n")
        f.write("access_token: test_token\n")
        f.write("command: 123\n")  # Invalid: should be string
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(
            config_name=None,
            config_file=temp_file,
            log_level="error",
        )

        with pytest.raises(SystemExit) as exc_info:
            cli.prepare_stream_kwargs(cli.StreamArgs(), global_opts, cli.StreamMode.READ)
        assert exc_info.value.code == cli.EXIT_USAGE_ERROR

    finally:
        Path(temp_file).unlink(missing_ok=True)


# ---------------------------------------------------------------------------
# Unbuffered input / output tests
# ---------------------------------------------------------------------------


def test_stream_stdin_to_writer_buffered():
    """stream_stdin_to_writer uses sys.stdin.buffer by default."""
    from zebrastream.io import cli

    mock_writer = MagicMock()
    mock_buffer = MagicMock()
    mock_buffer.read.side_effect = [b"hello", b"world", b""]

    with patch.object(sys, "stdin") as mock_stdin:
        mock_stdin.buffer = mock_buffer
        cli.stream_stdin_to_writer(mock_writer, unbuffered_input=False)

    assert mock_writer.write.call_count == 2
    mock_writer.write.assert_any_call(b"hello")
    mock_writer.write.assert_any_call(b"world")


def test_stream_stdin_to_writer_unbuffered():
    """stream_stdin_to_writer opens a raw (buffering=0) fd when unbuffered_input=True."""
    from zebrastream.io import cli

    mock_writer = MagicMock()
    mock_raw = MagicMock()
    mock_raw.read.side_effect = [b"line1", b"line2", b""]

    with patch("builtins.open", return_value=mock_raw) as mock_open:
        with patch.object(sys.stdin, "fileno", return_value=0):
            cli.stream_stdin_to_writer(mock_writer, unbuffered_input=True)

    mock_open.assert_called_once_with(0, mode="rb", buffering=0, closefd=False)
    assert mock_writer.write.call_count == 2


def test_stream_stdin_to_writer_unbuffered_from_config():
    """unbuffered_input: true in config file is honoured by the write subcommand."""
    import sys
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: write\n")
        f.write("stream_path: /test-stream\n")
        f.write("access_token: test_token\n")
        f.write("unbuffered_input: true\n")
        temp_file = f.name

    try:
        with patch("zebrastream.io.cli.zsfile.open") as mock_zsfile_open:
            mock_writer = MagicMock()
            mock_zsfile_open.return_value.__enter__.return_value = mock_writer

            mock_raw = MagicMock()
            mock_raw.read.side_effect = [b"data", b""]

            # Only intercept integer fd calls; pass string paths to the real open
            # so that config file loading inside load_config() is not affected.
            _real_open = open

            def _selective_open(file, *args, **kwargs):
                if isinstance(file, int):
                    return mock_raw
                return _real_open(file, *args, **kwargs)

            original_argv = sys.argv
            try:
                sys.argv = ["zebrastream", "--config-file", temp_file, "write"]
                with patch("builtins.open", side_effect=_selective_open) as mock_open:
                    with patch.object(sys.stdin, "fileno", return_value=0):
                        try:
                            cli.main()
                        except SystemExit as e:
                            assert e.code == 0, f"Unexpected exit code {e.code}"
            finally:
                sys.argv = original_argv

        # Verify open() was called with buffering=0 for the stdin fd
        mock_open.assert_any_call(0, mode="rb", buffering=0, closefd=False)
        mock_raw.read.assert_called()
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_read_unbuffered_output_uses_raw_fd():
    """--unbuffered-output opens stdout with buffering=0."""
    import sys
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: read\n")
        f.write("stream_path: /test-stream\n")
        f.write("access_token: test_token\n")
        temp_file = f.name

    try:
        with patch("zebrastream.io.cli.zsfile.open") as mock_zsfile_open:
            mock_reader = MagicMock()
            mock_reader.read.side_effect = [b"data", b""]
            mock_zsfile_open.return_value.__enter__.return_value = mock_reader

            mock_raw = MagicMock()

            _real_open = open

            def _selective_open(file, *args, **kwargs):
                if isinstance(file, int):
                    return mock_raw
                return _real_open(file, *args, **kwargs)

            original_argv = sys.argv
            try:
                sys.argv = [
                    "zebrastream",
                    "--config-file",
                    temp_file,
                    "read",
                    "--unbuffered-output",
                ]
                with patch("builtins.open", side_effect=_selective_open) as mock_open:
                    with patch.object(sys.stdout, "fileno", return_value=1):
                        try:
                            cli.main()
                        except SystemExit as e:
                            assert e.code == 0, f"Unexpected exit code {e.code}"
            finally:
                sys.argv = original_argv

        mock_open.assert_any_call(1, mode="wb", buffering=0, closefd=False)
        mock_raw.write.assert_called_once_with(b"data")
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_read_buffered_output_uses_stdout_buffer():
    """Without --unbuffered-output, read writes to sys.stdout.buffer."""
    import sys
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: read\n")
        f.write("stream_path: /test-stream\n")
        f.write("access_token: test_token\n")
        temp_file = f.name

    try:
        with patch("zebrastream.io.cli.zsfile.open") as mock_zsfile_open:
            mock_reader = MagicMock()
            mock_reader.read.side_effect = [b"chunk", b""]
            mock_zsfile_open.return_value.__enter__.return_value = mock_reader

            mock_buffer = MagicMock()
            mock_stdout = MagicMock()
            mock_stdout.buffer = mock_buffer

            original_argv = sys.argv
            try:
                sys.argv = ["zebrastream", "--config-file", temp_file, "read"]
                with patch("sys.stdout", mock_stdout):
                    try:
                        cli.main()
                    except SystemExit as e:
                        assert e.code == 0, f"Unexpected exit code {e.code}"
            finally:
                sys.argv = original_argv

        mock_buffer.write.assert_called_once_with(b"chunk")
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_read_unbuffered_output_from_config():
    """unbuffered_output: true in config file enables unbuffered stdout."""
    import sys
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: read\n")
        f.write("stream_path: /test-stream\n")
        f.write("access_token: test_token\n")
        f.write("unbuffered_output: true\n")
        temp_file = f.name

    try:
        with patch("zebrastream.io.cli.zsfile.open") as mock_zsfile_open:
            mock_reader = MagicMock()
            mock_reader.read.side_effect = [b"data", b""]
            mock_zsfile_open.return_value.__enter__.return_value = mock_reader

            mock_raw = MagicMock()

            _real_open = open

            def _selective_open(file, *args, **kwargs):
                if isinstance(file, int):
                    return mock_raw
                return _real_open(file, *args, **kwargs)

            original_argv = sys.argv
            try:
                sys.argv = ["zebrastream", "--config-file", temp_file, "read"]
                with patch("builtins.open", side_effect=_selective_open) as mock_open:
                    with patch.object(sys.stdout, "fileno", return_value=1):
                        try:
                            cli.main()
                        except SystemExit as e:
                            assert e.code == 0, f"Unexpected exit code {e.code}"
            finally:
                sys.argv = original_argv

        mock_open.assert_any_call(1, mode="wb", buffering=0, closefd=False)
        mock_raw.write.assert_called()
    finally:
        Path(temp_file).unlink(missing_ok=True)


# ---------------------------------------------------------------------------
# encryption_mode tests
# ---------------------------------------------------------------------------


def _write_config_file(f, extra_lines=""):
    f.write("mode: write\n")
    f.write("stream_path: /enc-stream\n")
    f.write("access_token: test_token\n")
    if extra_lines:
        f.write(extra_lines)


def test_encryption_mode_write_flag():
    """--encryption-mode age with passphrase passes encryption_mode='age' to SDK kwargs."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f)
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        _, kwargs, _ = cli.prepare_stream_kwargs(
            cli.StreamArgs(passphrase="secret", encryption_mode="age"),
            global_opts,
            cli.StreamMode.WRITE,
        )
        assert kwargs["encryption_mode"] == "age"
        assert kwargs["passphrase"] == "secret"
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_passphrase_without_encryption_mode_defaults_to_agert():
    """passphrase set but no encryption_mode flag or config key defaults to 'age-rt'."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f)
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        _, kwargs, _ = cli.prepare_stream_kwargs(
            cli.StreamArgs(passphrase="secret"),
            global_opts,
            cli.StreamMode.WRITE,
        )
        assert kwargs["encryption_mode"] == "age-rt"
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_encryption_mode_from_config():
    """encryption_mode: age in config file with passphrase → kwargs['encryption_mode'] == 'age'."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f, "passphrase: config_secret\nencryption_mode: age\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        _, kwargs, _ = cli.prepare_stream_kwargs(
            cli.StreamArgs(),
            global_opts,
            cli.StreamMode.WRITE,
        )
        assert kwargs["encryption_mode"] == "age"
        assert kwargs["passphrase"] == "config_secret"
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_encryption_mode_invalid_exits():
    """Invalid encryption_mode value causes sys.exit(EXIT_USAGE_ERROR)."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f)
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        with pytest.raises(SystemExit) as exc_info:
            cli.prepare_stream_kwargs(
                cli.StreamArgs(passphrase="secret", encryption_mode="pgp"),
                global_opts,
                cli.StreamMode.WRITE,
            )
        assert exc_info.value.code == cli.EXIT_USAGE_ERROR
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_no_passphrase_no_encryption_mode_not_in_kwargs():
    """Without passphrase and encryption_mode, encryption_mode is absent from kwargs."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f)
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        _, kwargs, _ = cli.prepare_stream_kwargs(
            cli.StreamArgs(),
            global_opts,
            cli.StreamMode.WRITE,
        )
        assert "encryption_mode" not in kwargs
        assert "passphrase" not in kwargs
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_keepalive_interval_flag_forwarded():
    """keepalive_interval from the CLI flag is forwarded to SDK kwargs."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f)
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        _, kwargs, _ = cli.prepare_stream_kwargs(
            cli.StreamArgs(keepalive_interval=15),
            global_opts,
            cli.StreamMode.WRITE,
        )
        assert kwargs["keepalive_interval"] == 15
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_keepalive_interval_zero_forwarded():
    """keepalive_interval=0 disables keepalive and must still be forwarded (not dropped as falsy)."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f)
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        _, kwargs, _ = cli.prepare_stream_kwargs(
            cli.StreamArgs(keepalive_interval=0),
            global_opts,
            cli.StreamMode.WRITE,
        )
        assert kwargs["keepalive_interval"] == 0
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_keepalive_interval_unset_absent():
    """Without a CLI flag or config key, keepalive_interval is absent so the SDK default applies."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f)
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        with patch.dict("os.environ", {}, clear=True):
            _, kwargs, _ = cli.prepare_stream_kwargs(
                cli.StreamArgs(),
                global_opts,
                cli.StreamMode.WRITE,
            )
        assert "keepalive_interval" not in kwargs
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_keepalive_interval_from_config():
    """keepalive_interval config key is forwarded when the CLI flag is absent."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f, "keepalive_interval: 60\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        _, kwargs, _ = cli.prepare_stream_kwargs(
            cli.StreamArgs(),
            global_opts,
            cli.StreamMode.WRITE,
        )
        assert kwargs["keepalive_interval"] == 60
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_keepalive_interval_cli_overrides_config():
    """--keepalive-interval takes precedence over the config file value."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f, "keepalive_interval: 60\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        _, kwargs, _ = cli.prepare_stream_kwargs(
            cli.StreamArgs(keepalive_interval=5),
            global_opts,
            cli.StreamMode.WRITE,
        )
        assert kwargs["keepalive_interval"] == 5
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_keepalive_interval_cli_zero_overrides_config():
    """--keepalive-interval 0 disables keepalive even when config sets an interval."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f, "keepalive_interval: 60\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        _, kwargs, _ = cli.prepare_stream_kwargs(
            cli.StreamArgs(keepalive_interval=0),
            global_opts,
            cli.StreamMode.WRITE,
        )
        assert kwargs["keepalive_interval"] == 0
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_keepalive_interval_env_overrides_config():
    """ZEBRASTREAM_KEEPALIVE_INTERVAL overrides the config file value."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f, "keepalive_interval: 60\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        with patch.dict("os.environ", {"ZEBRASTREAM_KEEPALIVE_INTERVAL": "45"}):
            _, kwargs, _ = cli.prepare_stream_kwargs(
                cli.StreamArgs(),
                global_opts,
                cli.StreamMode.WRITE,
            )
        assert kwargs["keepalive_interval"] == 45
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_keepalive_interval_negative_cli_exits():
    """A negative keepalive_interval from the CLI causes EXIT_USAGE_ERROR."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f)
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        with pytest.raises(SystemExit) as exc_info:
            cli.prepare_stream_kwargs(
                cli.StreamArgs(keepalive_interval=-1),
                global_opts,
                cli.StreamMode.WRITE,
            )
        assert exc_info.value.code == cli.EXIT_USAGE_ERROR
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_keepalive_interval_negative_config_exits():
    """A negative keepalive_interval in the config file causes EXIT_USAGE_ERROR."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f, "keepalive_interval: -5\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        with pytest.raises(SystemExit) as exc_info:
            cli.prepare_stream_kwargs(
                cli.StreamArgs(),
                global_opts,
                cli.StreamMode.WRITE,
            )
        assert exc_info.value.code == cli.EXIT_USAGE_ERROR
    finally:
        Path(temp_file).unlink(missing_ok=True)


@pytest.mark.parametrize("mode", ["read", "write"])
def test_keepalive_interval_applies_to_read_and_write(mode):
    """keepalive_interval is forwarded for both read and write modes."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write(f"mode: {mode}\nstream_path: /test\naccess_token: config-token\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        stream_mode = cli.StreamMode.WRITE if mode == "write" else cli.StreamMode.READ
        _, kwargs, _ = cli.prepare_stream_kwargs(
            cli.StreamArgs(keepalive_interval=20),
            global_opts,
            stream_mode,
        )
        assert kwargs["keepalive_interval"] == 20
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_keepalive_interval_write_flag_end_to_end():
    """--keepalive-interval on the write command reaches zsfile.open()."""
    import sys
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: write\nstream_path: /test-stream\naccess_token: test_token\n")
        temp_file = f.name

    try:
        with (
            patch("zebrastream.io.cli.zsfile.open") as mock_open,
            patch("zebrastream.io.cli.subprocess.Popen") as mock_popen,
        ):
            mock_open.return_value.__enter__.return_value = MagicMock()
            mock_process = MagicMock()
            mock_process.stdout.read.side_effect = [b"data", b""]
            mock_process.wait.return_value = 0
            mock_popen.return_value = mock_process

            original_argv = sys.argv
            try:
                sys.argv = [
                    "zebrastream",
                    "--config-file",
                    temp_file,
                    "write",
                    "--keepalive-interval",
                    "12",
                    "--",
                    "true",
                ]
                try:
                    cli.main()
                except SystemExit as e:
                    assert e.code == 0, f"Command failed with exit code {e.code}"
            finally:
                sys.argv = original_argv

            assert mock_open.call_args[1]["keepalive_interval"] == 12
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_keepalive_interval_read_flag_end_to_end():
    """--keepalive-interval on the read command reaches zsfile.open()."""
    import sys
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write("mode: read\nstream_path: /test-stream\naccess_token: test_token\n")
        temp_file = f.name

    try:
        with (
            patch("zebrastream.io.cli.zsfile.open") as mock_open,
            patch("zebrastream.io.cli.subprocess.Popen") as mock_popen,
        ):
            mock_reader = MagicMock()
            mock_reader.read.side_effect = [b"data", b""]
            mock_open.return_value.__enter__.return_value = mock_reader
            mock_process = MagicMock()
            mock_process.wait.return_value = 0
            mock_popen.return_value = mock_process

            original_argv = sys.argv
            try:
                sys.argv = [
                    "zebrastream",
                    "--config-file",
                    temp_file,
                    "read",
                    "--keepalive-interval",
                    "0",
                    "--",
                    "cat",
                ]
                try:
                    cli.main()
                except SystemExit as e:
                    assert e.code == 0, f"Command failed with exit code {e.code}"
            finally:
                sys.argv = original_argv

            assert mock_open.call_args[1]["keepalive_interval"] == 0
    finally:
        Path(temp_file).unlink(missing_ok=True)


@pytest.mark.parametrize(
    "raw_value",
    ["'not-a-number'", "1.5", "true"],
    ids=["string", "float", "bool"],
)
def test_keepalive_interval_invalid_config_type_is_usage_error(raw_value):
    """A non-integer keepalive_interval from config is a usage error, not a traceback."""
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f, f"keepalive_interval: {raw_value}\n")
        temp_file = f.name

    try:
        global_opts = cli.GlobalOptions(config_name=None, config_file=temp_file, log_level="error")
        with pytest.raises(SystemExit) as exc_info:
            cli.prepare_stream_kwargs(cli.StreamArgs(), global_opts, cli.StreamMode.WRITE)
        assert exc_info.value.code == cli.EXIT_USAGE_ERROR
    finally:
        Path(temp_file).unlink(missing_ok=True)


def test_cli_error_output_scrubs_access_token(capsys):
    """An error message containing a token is redacted in CLI stderr output."""
    import sys
    import tempfile
    from pathlib import Path

    from zebrastream.io import cli
    from zebrastream.io._exceptions import UploadError

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        _write_config_file(f)
        temp_file = f.name

    try:
        original_argv = sys.argv
        try:
            sys.argv = ["zebrastream", "--config-file", temp_file, "write"]
            with (
                patch(
                    "zebrastream.io.cli.zsfile.open",
                    side_effect=UploadError("Upload failed: https://data.example/upload?accesstoken=SECRET_CLI_TOKEN"),
                ),
                pytest.raises(SystemExit) as exc_info,
            ):
                cli.main()
            assert exc_info.value.code == cli.EXIT_GENERIC_ERROR
        finally:
            sys.argv = original_argv
    finally:
        Path(temp_file).unlink(missing_ok=True)

    captured = capsys.readouterr()
    combined = captured.out + captured.err
    assert "SECRET_CLI_TOKEN" not in combined
    # URLs are redacted as a whole (they may carry a token in their query).
    assert "<url>" in combined
    assert "https://" not in combined


# ---------------------------------------------------------------------------
# Characterization of the shared write/read setup
# ---------------------------------------------------------------------------


def _invoke_cli(argv: list[str]) -> int:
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


def _write_mode_config(path: Any, mode: str, extra: str = "") -> str:
    path.write_text(f"mode: {mode}\nstream_path: /test-stream\naccess_token: test_token\n{extra}")
    return str(path)


@pytest.mark.parametrize(
    ("mode", "noun", "stream_name", "verb"),
    [
        ("write", "producer", "stdin", "writing"),
        ("read", "consumer", "stdout", "reading"),
    ],
)
def test_write_and_read_emit_the_same_setup_log_lines(
    mode: str,
    noun: str,
    stream_name: str,
    verb: str,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Any,
) -> None:
    """Both commands log the same setup lines, only direction words differ."""
    config_file = _write_mode_config(tmp_path / f"{mode}.yaml", mode)
    stream = MagicMock()
    stream.peer_params = {"p": "1"}
    stream.peer_reply = {"r": "2"}
    if mode == "read":
        stream.read.side_effect = [b""]

    with patch("zebrastream.io.cli.zsfile.open") as mock_open:
        mock_open.return_value.__enter__.return_value = stream
        if mode == "write":
            with patch("zebrastream.io.cli.stream_stdin_to_writer"):
                code = _invoke_cli(["-l", "debug", "--config-file", config_file, mode])
        else:
            code = _invoke_cli(["-l", "debug", "--config-file", config_file, mode])
    captured = capsys.readouterr()

    assert code == 0
    assert captured.out == ""
    assert captured.err.splitlines() == [
        f"[DEBUG] No {noun} command, using {stream_name}",
        "[DEBUG] Stream path: /test-stream",
        f"[INFO] Opening stream for {verb}: /test-stream",
        "[INFO] Stream connected successfully",
        "[INFO] peer param p=1",
        "[INFO] peer reply r=2",
        "[INFO] Data transfer completed successfully",
    ]


@pytest.mark.parametrize("mode", ["write", "read"])
def test_config_boolean_error_precedes_param_validation(
    mode: str, capsys: pytest.CaptureFixture[str], tmp_path: Any
) -> None:
    config_file = _write_mode_config(tmp_path / f"{mode}.yaml", mode, "auto_confirm: maybe\n")
    code = _invoke_cli(["--config-file", config_file, mode, "--param", "table"])
    captured = capsys.readouterr()

    assert code == cli.EXIT_USAGE_ERROR
    assert "must be a boolean" in captured.err
    assert "KEY=VALUE" not in captured.err


@pytest.mark.parametrize("mode", ["write", "read"])
def test_auth_error_precedes_param_validation(
    mode: str, capsys: pytest.CaptureFixture[str], tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ZEBRASTREAM_ACCESS_TOKEN", raising=False)
    path = tmp_path / f"{mode}.yaml"
    path.write_text(f"mode: {mode}\nstream_path: /test-stream\n")
    code = _invoke_cli(["--config-file", str(path), mode, "--param", "table"])
    captured = capsys.readouterr()

    assert code == cli.EXIT_AUTH_ERROR
    assert "No access token" in captured.err
    assert "KEY=VALUE" not in captured.err


@pytest.mark.parametrize(("mode", "config_mode"), [("write", "read"), ("read", "write")])
def test_config_mode_error_precedes_param_validation(
    mode: str, config_mode: str, capsys: pytest.CaptureFixture[str], tmp_path: Any
) -> None:
    config_file = _write_mode_config(tmp_path / f"{mode}.yaml", config_mode)
    code = _invoke_cli(["--config-file", config_file, mode, "--accept-param", "table"])
    captured = capsys.readouterr()

    assert code == cli.EXIT_USAGE_ERROR
    assert "conflicts with config mode" in captured.err
    assert "KEY=REGEX" not in captured.err


@pytest.mark.parametrize("mode", ["write", "read"])
def test_param_validation_exits_before_stream_open(
    mode: str, capsys: pytest.CaptureFixture[str], tmp_path: Any
) -> None:
    config_file = _write_mode_config(tmp_path / f"{mode}.yaml", mode)
    with patch("zebrastream.io.cli.zsfile.open") as mock_open:
        code = _invoke_cli(["--config-file", config_file, mode, "--accept-param", "Bad=x"])
    captured = capsys.readouterr()

    assert code == cli.EXIT_USAGE_ERROR
    assert "--accept-param key 'Bad' is invalid" in captured.err
    mock_open.assert_not_called()


def test_unbuffered_config_fallback_is_mode_specific(tmp_path: Any) -> None:
    """write reads unbuffered_input and read unbuffered_output, never each other's key."""
    write_config = _write_mode_config(tmp_path / "write.yaml", "write", "unbuffered_output: true\n")
    write_stream = MagicMock()
    write_stream.peer_params = {}
    write_stream.peer_reply = {}
    with (
        patch("zebrastream.io.cli.zsfile.open") as mock_open,
        patch("zebrastream.io.cli.stream_stdin_to_writer") as pump,
    ):
        mock_open.return_value.__enter__.return_value = write_stream
        assert _invoke_cli(["--config-file", write_config, "write"]) == 0
        pump.assert_called_once_with(write_stream, False)

    read_config = _write_mode_config(tmp_path / "read.yaml", "read", "unbuffered_input: true\n")
    read_stream = MagicMock()
    read_stream.peer_params = {}
    read_stream.peer_reply = {}
    read_stream.read.side_effect = [b"x", b""]
    mock_stdout = MagicMock()
    real_open = open
    int_opens: list[Any] = []

    def _selective_open(file: Any, *args: Any, **kwargs: Any) -> Any:
        if isinstance(file, int):
            int_opens.append((file, args, kwargs))
            return MagicMock()
        return real_open(file, *args, **kwargs)

    with (
        patch("zebrastream.io.cli.zsfile.open") as mock_open,
        patch("builtins.open", side_effect=_selective_open),
        patch("sys.stdout", mock_stdout),
    ):
        mock_open.return_value.__enter__.return_value = read_stream
        assert _invoke_cli(["--config-file", read_config, "read"]) == 0
    assert int_opens == []
    mock_stdout.buffer.write.assert_called_once_with(b"x")


# ---------------------------------------------------------------------------
# Shared write/read helpers
# ---------------------------------------------------------------------------


def _run_stream_error_handler(exc, label, policy):
    import logging
    from io import StringIO

    from zebrastream.io import cli

    stream = StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(cli.StderrFormatter())
    previous_level = cli.logger.level
    cli.logger.addHandler(handler)
    cli.logger.setLevel(logging.DEBUG)
    try:
        with pytest.raises(SystemExit) as exc_info:
            cli._handle_stream_error(exc, label, policy)
    finally:
        cli.logger.removeHandler(handler)
        cli.logger.setLevel(previous_level)
    return exc_info.value.code, stream.getvalue()


def test_open_kwargs_adds_params_decide_and_auto_confirm():
    """_open_kwargs adds only the requested param arguments and copies kwargs."""
    from zebrastream.io import cli

    base = {"stream_path": "/s", "access_token": "tok"}
    policy = cli.ParamPolicy(accept={"v": r"[a-z]+"})

    plain = cli._open_kwargs(base, None, False)
    assert plain == base
    assert plain is not base

    params_only = cli._open_kwargs(base, cli._ParamSetup(params={"v": "x"}, policy=None, use_decide=False), False)
    assert params_only == {**base, "params": {"v": "x"}}

    no_decide = cli._open_kwargs(base, cli._ParamSetup(params={}, policy=policy, use_decide=False), False)
    assert no_decide == base

    decided = cli._open_kwargs(base, cli._ParamSetup(params={}, policy=policy, use_decide=True), False)
    assert decided.keys() == {*base, "decide"}
    assert callable(decided["decide"])
    assert "params" not in decided
    assert "auto_confirm" not in decided

    auto = cli._open_kwargs(base, None, True)
    assert auto == {**base, "auto_confirm": True}

    combined = cli._open_kwargs(base, cli._ParamSetup(params={"v": "x"}, policy=policy, use_decide=True), True)
    assert combined["params"] == {"v": "x"}
    assert callable(combined["decide"])
    assert combined["auto_confirm"] is True


def test_subprocess_failed_carries_exit_code_and_message():
    from zebrastream.io import cli

    producer = cli._SubprocessFailed("Producer subprocess failed with exit code 3", cli.EXIT_PRODUCER_FAILED)
    assert isinstance(producer, RuntimeError)
    assert str(producer) == "Producer subprocess failed with exit code 3"
    assert producer.exit_code == cli.EXIT_PRODUCER_FAILED

    consumer = cli._SubprocessFailed("Consumer subprocess failed with exit code 4", cli.EXIT_CONSUMER_FAILED)
    assert isinstance(consumer, RuntimeError)
    assert str(consumer) == "Consumer subprocess failed with exit code 4"
    assert consumer.exit_code == cli.EXIT_CONSUMER_FAILED


def test_producer_nonzero_exit_raises_subprocess_failed():
    from zebrastream.io import cli

    process = MagicMock()
    process.stdout.read.side_effect = [b"data", b""]
    process.wait.return_value = 3
    with patch("zebrastream.io.cli.subprocess.Popen", return_value=process):
        with pytest.raises(cli._SubprocessFailed) as exc_info:
            cli.stream_subprocess_to_writer(MagicMock(), ["false"])

    assert exc_info.value.exit_code == cli.EXIT_PRODUCER_FAILED
    assert str(exc_info.value) == "Producer subprocess failed with exit code 3"


def test_consumer_nonzero_exit_raises_subprocess_failed():
    from zebrastream.io import cli

    reader = MagicMock()
    reader.read.side_effect = [b"data", b""]
    process = MagicMock()
    process.wait.return_value = 4
    with patch("zebrastream.io.cli.subprocess.Popen", return_value=process):
        with pytest.raises(cli._SubprocessFailed) as exc_info:
            cli.stream_reader_to_subprocess(reader, ["false"])

    assert exc_info.value.exit_code == cli.EXIT_CONSUMER_FAILED
    assert str(exc_info.value) == "Consumer subprocess failed with exit code 4"


def test_handle_stream_error_runtime_error_exits_generic():
    from zebrastream.io import cli

    code, output = _run_stream_error_handler(RuntimeError("boom"), "Write", None)
    assert code == cli.EXIT_GENERIC_ERROR
    assert "[ERROR] Write failed: boom" in output


@pytest.mark.parametrize(
    ("message", "exit_code", "label"),
    [
        ("Producer subprocess failed with exit code 3", cli.EXIT_PRODUCER_FAILED, "Write"),
        ("Consumer subprocess failed with exit code 4", cli.EXIT_CONSUMER_FAILED, "Read"),
    ],
)
def test_handle_stream_error_subprocess_failure_uses_exit_code(message, exit_code, label):
    from zebrastream.io import cli

    code, output = _run_stream_error_handler(cli._SubprocessFailed(message, exit_code), label, None)
    assert code == exit_code
    assert output.strip() == f"[ERROR] {message}"


def test_handle_stream_error_keyboard_interrupt_exits_generic():
    from zebrastream.io import cli

    code, output = _run_stream_error_handler(KeyboardInterrupt(), "Read", None)
    assert code == cli.EXIT_GENERIC_ERROR
    assert "[INFO] Interrupted by user" in output


def test_handle_stream_error_sdk_exception_uses_mapped_code_and_policy_description():
    from zebrastream.io import cli
    from zebrastream.io._exceptions import ConnectionTimeoutError

    policy = cli.ParamPolicy(accept={"v": r"[a-z]+"})
    policy.rejected = 2
    code, output = _run_stream_error_handler(ConnectionTimeoutError(timeout_seconds=10), "Read", policy)
    assert code == cli.EXIT_CONNECT_TIMEOUT
    assert "[ERROR] Read failed:" in output
    assert "Policy rejected 2 peer offer(s)." in output


# ---------------------------------------------------------------------------
# Error mapping through the sync file facade
# ---------------------------------------------------------------------------

STREAM_PATH = "/cli/facade"
API_KEY = "stub-api-key"
HOSTILE = "\x1b[31mHOSTILE\x1b[0m\x1b]0;WINDOW-TITLE\x07\r\nTOKENLESS\x07\x1b[1;32mGREEN\x1b[0m\u202egnp"


def _patch_open_failure(exc: Exception) -> Any:
    """Make the staged open (below the facade) fail with *exc* when entered."""

    @contextlib.asynccontextmanager
    async def _failing_open_staged(*args: Any, **kwargs: Any) -> Any:
        raise exc
        yield  # pragma: no cover

    return patch.object(core, "_open_staged", _failing_open_staged)


def _invoke(mode: str, exc: Exception) -> Any:
    runner = CliRunner()
    with _patch_open_failure(exc):
        return runner.invoke(
            cli.app,
            [mode, "--stream-path", STREAM_PATH, "--access-token", API_KEY],
        )


def _peer_disconnect(mode: str) -> PeerDisconnectedError:
    return PeerDisconnectedError(peer_role="reader", phase="upload" if mode == "write" else "download")


@pytest.mark.parametrize("mode", ["write", "read"])
@pytest.mark.parametrize(
    ("factory", "expected_code", "expected_text"),
    [
        (lambda _mode: AuthenticationError(status_code=401), cli.EXIT_AUTH_ERROR, None),
        (lambda _mode: ConnectionTimeoutError(10), cli.EXIT_CONNECT_TIMEOUT, None),
        (_peer_disconnect, cli.EXIT_PEER_DISCONNECTED, None),
        (
            lambda _mode: PeerDeclinedTransferError(session_id="cli-session"),
            cli.EXIT_GENERIC_ERROR,
            "The peer declined the data transfer; nothing was transferred.",
        ),
        (
            lambda _mode: PeerRejectedError(peer_message=HOSTILE, retry_after=12),
            cli.EXIT_GENERIC_ERROR,
            "The peer rejected the connection.",
        ),
    ],
    ids=["auth", "timeout", "peer-disconnect", "declined", "rejected"],
)
def test_cli_maps_sdk_errors_through_the_real_file_facade(
    mode: str, factory: Callable[[str], Exception], expected_code: int, expected_text: str | None
) -> None:
    """The SDK exception originates below ``zsfile.open``, as in production."""
    exc = factory(mode)
    result = _invoke(mode, exc)

    assert result.exit_code == expected_code
    assert API_KEY not in result.output
    assert "https://" not in result.output
    if expected_text is not None:
        assert expected_text in result.output
    if isinstance(exc, PeerDeclinedTransferError):
        assert "cli-session" not in result.output
    if isinstance(exc, PeerRejectedError):
        assert "Retry after 12 s." in result.output
        assert "Peer message:" in result.output
        assert "[31m" not in result.output
        assert "\x1b" not in result.output


def test_describe_error_and_mapping_unwrap_a_facade_oserror() -> None:
    """A raw facade OSError keeps its SDK cause for wording and exit codes."""
    cause = PeerRejectedError(peer_message="not suitable", retry_after=3)
    facade = ConnectionRefusedError("open failed: peer rejected the connection")
    facade.__cause__ = cause

    assert cli.map_exception_to_exit_code(facade) == cli.EXIT_GENERIC_ERROR
    rendered = cli.describe_error(facade)
    assert rendered.startswith("The peer rejected the connection.")
    assert "Retry after 3 s." in rendered


def test_describe_error_logs_peer_reply_maps_at_info_sanitized() -> None:
    """Peer reply maps on rejection/veto are logged at INFO, sanitized."""
    import logging
    from io import StringIO

    stream = StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(cli.StderrFormatter())
    previous_level = cli.logger.level
    cli.logger.addHandler(handler)
    cli.logger.setLevel(logging.INFO)
    try:
        cli.describe_error(PeerRejectedError(peer_message="no", peer_reply={"queue": HOSTILE}))
        cli.describe_error(PeerDeclinedTransferError(session_id="veto", peer_reply={"why": HOSTILE}))
    finally:
        cli.logger.removeHandler(handler)
        cli.logger.setLevel(previous_level)

    output = stream.getvalue()
    assert "peer reply queue=HOSTILE" in output
    assert "peer reply why=HOSTILE" in output
    assert "\x1b" not in output
    assert "\u202e" not in output


def _construct(kind: str, **kwargs: Any) -> Any:
    if kind == "reader":
        return zfile.Reader(**kwargs)
    if kind == "writer":
        return zfile.Writer(**kwargs)
    return zfile.open("rb" if kind == "open-read" else "wb", **kwargs)


@pytest.mark.parametrize("kind", ["reader", "writer", "open-read", "open-write"])
@pytest.mark.parametrize(
    ("factory", "expected"),
    [
        (lambda: PeerDeclinedTransferError(session_id="veto"), ConnectionAbortedError),
        (lambda: AuthenticationError(status_code=401), PermissionError),
        (lambda: ConnectionTimeoutError(10), TimeoutError),
    ],
    ids=["veto", "auth", "timeout"],
)
def test_constructors_map_sdk_errors_to_oserror_subclasses(
    kind: str, factory: Callable[[], Exception], expected: type[OSError]
) -> None:
    cause = factory()
    kwargs = dict(stream_path=STREAM_PATH, access_token=API_KEY, connect_timeout=None)

    with _patch_open_failure(cause):
        with pytest.raises(expected) as excinfo:
            _construct(kind, **kwargs)

    error = excinfo.value
    assert type(error) is expected
    assert isinstance(error, OSError)
    assert str(error).startswith("open failed: ")
    assert error.__cause__ is cause


# ---------------------------------------------------------------------------
# Ctrl-C cancels the wait instead of blocking until the peer arrives
# ---------------------------------------------------------------------------


def _wait_factory(kind: str, connect_api_url: str) -> Callable[[], Any]:
    kwargs = dict(
        stream_path=STREAM_PATH,
        access_token=API_KEY,
        connect_api_url=connect_api_url,
        connect_timeout=None,
        keepalive_interval=1,
    )
    if kind == "writer":
        return lambda: zfile.Writer(**kwargs)
    if kind == "reader":
        return lambda: zfile.Reader(**kwargs)
    return lambda: zfile.open("rb" if kind == "open-read" else "wb", **kwargs)


@pytest.mark.parametrize("kind", ["writer", "reader", "open-read", "open-write"])
def test_ctrl_c_cancels_waiting_for_a_peer(kind: str) -> None:
    with StubThread(accept_window=10.0, keepalive_min=0.2) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None

        sigint_when(lambda: len(stub.wait_requests) >= 1)
        start = time.monotonic()
        with pytest.raises(KeyboardInterrupt):
            _wait_factory(kind, stub.connect_api_url)()
        elapsed = time.monotonic() - start

        assert elapsed < 2.0, f"Ctrl-C took {elapsed:.1f}s to propagate"

        # The streamed wait's heartbeat write fails once the client is gone,
        # so the stub leaves the waiting room instead of holding it forever.
        assert wait_until(lambda: not stub._waiting), "stub still holds the wait"
        assert stub.decision_requests == []


def test_ctrl_c_withdraws_a_held_decision_without_repeating() -> None:
    with StubThread(accept_window=10.0, keepalive_min=0.2) as stub_thread:
        stub = stub_thread.stub
        assert stub is not None
        peer = stub.peer("reader", STREAM_PATH, keepalive=0, confirm="manual")
        peer_future: list[Any] = []

        def start_peer_when_client_waits() -> None:
            # The client must be T1 (older wait) so its accept is held; start the
            # peer only after the client's wait was registered.
            assert wait_until(lambda: len(stub.wait_requests) >= 1, timeout=5)
            peer_future.append(stub_thread.submit(peer.wait()))

        peer_thread = threading.Thread(target=start_peer_when_client_waits, daemon=True)
        peer_thread.start()
        sigint_when(
            lambda: bool(stub.accept_requests)
            and bool(stub.decision_requests)
            and stub.decision_requests[-1].outcome == "pending"
        )

        start = time.monotonic()
        with pytest.raises(KeyboardInterrupt):
            zfile.Writer(
                stream_path=STREAM_PATH,
                access_token=API_KEY,
                connect_api_url=stub.connect_api_url,
                connect_timeout=None,
                keepalive_interval=1,
            )
        elapsed = time.monotonic() - start

        assert elapsed < 2.0, f"Ctrl-C took {elapsed:.1f}s to propagate"
        # An explicit Ctrl-C is an application cancel: a reject withdraws the
        # held accept, not merely detaching it.  The start task may
        # already have been cancelled by the interrupt, so the held accept itself
        # can be gone; the session result is on the reject request.
        assert wait_until(lambda: bool(stub.reject_requests) and stub.reject_requests[-1].status == 204), (
            "the held accept was not withdrawn"
        )
        assert len(stub.accept_requests) == 1, "the old accept was repeated"

        count = len(stub.decision_requests)
        time.sleep(0.6)
        assert len(stub.decision_requests) == count, "the cancelled decision was repeated"

        peer_thread.join(5)
        assert peer_future, "the peer never received the offer"
        with contextlib.suppress(Exception):
            peer_future[0].result(timeout=1)


# ---------------------------------------------------------------------------
# Hostile peer text reaches the CLI as plain text only
# ---------------------------------------------------------------------------


def test_hostile_peer_message_is_sanitized_before_the_cli_prints_it() -> None:
    problem = _problem_from_payload(
        {
            "type": "urn:zebrastream:problem:rejected",
            "status": 404,
            "detail": "the peer rejected the connection",
            "message": HOSTILE,
        },
        404,
        streamed=False,
        headers={"retry-after": "12"},
    )

    assert problem.peer_message is not None
    for forbidden in ("\x1b", "\x07", "\r", "\n", "\u202e", "[31m", "WINDOW-TITLE"):
        assert forbidden not in problem.peer_message
    assert "HOSTILE" in problem.peer_message
    assert "TOKENLESS" in problem.peer_message

    rendered = cli.describe_error(PeerRejectedError(peer_message=problem.peer_message, retry_after=12))
    assert "HOSTILE" in rendered
    assert "Retry after 12 s." in rendered
    for forbidden in ("\x1b", "\x07", "\r", "\n", "\u202e", "[31m", "WINDOW-TITLE"):
        assert forbidden not in rendered


def test_sanitizer_drops_lone_escapes_and_osc_without_terminator() -> None:
    from zebrastream.io._core import _sanitize_peer_text

    cleaned = _sanitize_peer_text("a\x1b[31mb\x1b]0;title\x07c\x1bd")
    assert cleaned == "abcd"
