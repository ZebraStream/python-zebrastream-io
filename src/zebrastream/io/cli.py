# SPDX-License-Identifier: MIT
"""
ZebraStream CLI - Command-line interface for ZebraStream streaming.

This module provides a thin wrapper around the zebrastream-io SDK for streaming
binary data between Unix pipelines and ZebraStream streams.
"""

import logging
import shlex
import subprocess
import sys
from dataclasses import dataclass
from enum import Enum
from typing import IO, Annotated, Any, NoReturn, Protocol

import typer

# Import SDK components
import zebrastream.io.file as zsfile
from zebrastream.io._core import (
    _sanitize_peer_text,
    _TokenScrubbingFilter,
)
from zebrastream.io._exceptions import (
    AuthenticationError,
    ConnectionFailedError,
    ConnectionTimeoutError,
    DownloadError,
    PeerDeclinedTransferError,
    PeerDisconnectedError,
    PeerNotArrivedError,
    PeerRejectedError,
    ProtocolError,
    UploadError,
    ZebraStreamError,
)

# Exit codes
EXIT_SUCCESS = 0
EXIT_GENERIC_ERROR = 1
EXIT_USAGE_ERROR = 2
EXIT_AUTH_ERROR = 3
EXIT_CONNECT_TIMEOUT = 4
EXIT_PEER_DISCONNECTED = 5
EXIT_PRODUCER_FAILED = 6
EXIT_CONSUMER_FAILED = 7

# Chunk size for streaming (64KB, matches SDK AGE_CHUNK_SIZE)
CHUNK_SIZE = 65536


class _BinaryWriter(Protocol):
    def write(self, data: bytes, /) -> int: ...


class _BinaryReader(Protocol):
    def read(self, size: int = -1, /) -> bytes: ...


class StreamMode(str, Enum):
    READ = "read"
    WRITE = "write"


# Initialize Typer app
app = typer.Typer(
    name="zebrastream",
    help="Stream data between Unix pipelines and ZebraStream streams",
    add_completion=False,
    invoke_without_command=True,
)

# Global logger
logger = logging.getLogger("zebrastream")


@dataclass
class GlobalOptions:
    """Container for global CLI options."""

    config_name: str | None
    config_file: str | None
    log_level: str


# Shared option definitions to avoid duplication between read/write commands
StreamPathOption = Annotated[
    str | None,
    typer.Option("-s", "--stream-path", help="Stream path (e.g., /org/team/feed). Optional if specified in config."),
]

ConnectUrlOption = Annotated[
    str | None,
    typer.Option("-U", "--connect-url", help="Override Connect API URL"),
]

ConnectTimeoutOption = Annotated[
    int | None,
    typer.Option(
        "-t",
        "--connect-timeout",
        help=(
            "Deadline in seconds for waiting for a peer. A held decision can take about "
            "the decision window plus server grace (about 35 s by default); connect_timeout "
            "does not cancel it."
        ),
    ),
]

KeepaliveIntervalOption = Annotated[
    int | None,
    typer.Option(
        "--keepalive-interval",
        help=(
            "Interval in seconds at which the server sends heartbeats while waiting for a peer, "
            "so a dead connection is noticed and re-established automatically (default: 30). "
            "0 disables keepalive: no dead-connection detection and no reconnect after a dropped connection. "
            "The server clamps the interval to 10-300 s."
        ),
    ),
]

AccessTokenOption = Annotated[
    str | None,
    typer.Option("-a", "--access-token", help="Access token for authentication"),
]

PassphraseOption = Annotated[
    str | None,
    typer.Option("-p", "--passphrase", help="Passphrase for symmetric encryption"),
]

AutoFlushDelayOption = Annotated[
    int | None,
    typer.Option(
        "-d", "--auto-flush-delay", help="Automatic flush delay in seconds (0=instant, 1+=timer, omit to disable)"
    ),
]

EncryptionModeOption = Annotated[
    str | None,
    typer.Option(
        "--encryption-mode",
        help="Encryption mode when using --passphrase: 'age-rt' (default, variable chunks) or 'age' (standard, fixed 64 KiB blocks)",
    ),
]


@dataclass
class StreamArgs:
    """CLI arguments that configure a stream connection."""

    stream_path: str | None = None
    connect_url: str | None = None
    connect_timeout: int | None = None
    access_token: str | None = None
    passphrase: str | None = None
    content_type: str | None = None  # write-only
    auto_flush_delay: int | None = None  # write-only
    encryption_mode: str | None = None  # write-only
    keepalive_interval: int | None = None


class StderrFormatter(logging.Formatter):
    """Simple formatter for CLI stderr output."""

    def format(self, record: logging.LogRecord) -> str:
        """Format log record as [LEVEL] message."""
        return f"[{record.levelname}] {record.getMessage()}"


def setup_logging(log_level: str) -> None:
    """Configure logging to stderr with the specified level."""
    level_map = {
        "error": logging.ERROR,
        "warn": logging.WARNING,
        "info": logging.INFO,
        "debug": logging.DEBUG,
    }

    level = level_map.get(log_level.lower(), logging.ERROR)

    # Configure the zebrastream logger
    logger.setLevel(level)

    # Remove any existing handlers
    logger.handlers.clear()

    # Add stderr handler with custom formatter
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(StderrFormatter())
    handler.addFilter(_TokenScrubbingFilter())
    logger.addHandler(handler)

    # Don't propagate to root logger
    logger.propagate = False


def load_config(config_name: str | None, config_file: str | None) -> dict[str, Any]:
    """Load configuration from named config or explicit file using confuse.

    Automatically maps ZEBRASTREAM_* environment variables to config keys.
    Environment variables take precedence over config file values.
    For example, ZEBRASTREAM_ACCESS_TOKEN maps to config['access_token'].

    Args:
        config_name: Name of the config file (without extension) in ~/.config/zebrastream/streams/
        config_file: Explicit path to a config file (takes precedence over config_name)

    Returns:
        Dictionary of configuration values (includes environment variables)
    """
    try:
        from pathlib import Path

        import confuse

        # Create configuration with XDG support
        config = confuse.Configuration("zebrastream", modname=__name__)

        # Load from file first if specified
        if config_file:
            # Explicit file path
            config_path = Path(config_file)
            if not config_path.exists():
                logger.error(f"Config file not found: {config_file}")
                sys.exit(EXIT_GENERIC_ERROR)
            config.set_file(str(config_path))
        elif config_name:
            # Named config from standard location
            stream_config_path = Path(config.config_dir()) / "streams" / f"{config_name}.yaml"
            if stream_config_path.exists():
                config.set_file(str(stream_config_path))
            else:
                # Show user-friendly message with ~ instead of absolute path
                home = str(Path.home())
                display_path = str(stream_config_path).replace(home, "~", 1)
                logger.warning(f"Config '{config_name}' not found. Expected location: {display_path}")

        # Enable automatic environment variable mapping AFTER loading file
        # This ensures env vars override config file values (correct precedence)
        # ZEBRASTREAM_ACCESS_TOKEN -> access_token, ZEBRASTREAM_PASSPHRASE -> passphrase, etc.
        config.set_env()

        return config.flatten()

    except ImportError:
        logger.error("confuse library not installed. Install with: pip install zebrastream-io[cli]")
        sys.exit(EXIT_GENERIC_ERROR)
    except Exception as e:
        source = config_file if config_file else config_name
        logger.error(f"Failed to load config '{source}': {e}")
        sys.exit(EXIT_GENERIC_ERROR)


def _resolve_with_warning(
    cli_value: str | None,
    config: dict[str, Any],
    config_key: str,
    cli_flag: str,
    env_var: str,
) -> str | None:
    """Resolve a parameter from CLI or config, with security warning for CLI usage.

    Args:
        cli_value: Value from CLI flag (if provided)
        config: Configuration dictionary (includes environment variables)
        config_key: Key to look up in config
        cli_flag: Name of CLI flag (for warning message)
        env_var: Name of environment variable (for warning message)

    Returns:
        Resolved value or None
    """
    if cli_value:
        logger.warning(
            f"Using {cli_flag} is insecure on shared systems. "
            f"Use {env_var} environment variable or config file instead."
        )
    return cli_value or config.get(config_key)


def _sdk_exception(exc: Exception) -> Exception:
    """Return the SDK exception hidden behind a facade ``OSError``, if any.

    The sync file facade re-raises SDK failures as stdlib ``OSError``
    subclasses with ``__cause__`` set to the original exception.  The CLI must
    inspect that cause, otherwise every facade failure would look like a
    generic ``OSError`` and lose its exit code and dedicated wording.
    """
    cause = exc.__cause__
    if isinstance(exc, OSError) and isinstance(cause, ZebraStreamError):
        return cause
    return exc


def map_exception_to_exit_code(exc: Exception) -> int:
    """Map an SDK exception or a facade ``OSError`` to a CLI exit code.

    Args:
        exc: Exception from the SDK or from the sync file facade

    Returns:
        Exit code integer
    """
    exc = _sdk_exception(exc)
    if isinstance(exc, AuthenticationError):
        return EXIT_AUTH_ERROR
    if isinstance(exc, ConnectionTimeoutError):
        return EXIT_CONNECT_TIMEOUT
    if isinstance(exc, (PeerDisconnectedError, PeerNotArrivedError)):
        return EXIT_PEER_DISCONNECTED
    # Both still use the generic class, but name them before their
    # ConnectionFailedError base so a future distinct code stays correct.
    if isinstance(exc, (PeerDeclinedTransferError, PeerRejectedError)):
        return EXIT_GENERIC_ERROR
    if isinstance(exc, (ConnectionFailedError, UploadError, DownloadError, ProtocolError, ZebraStreamError)):
        return EXIT_GENERIC_ERROR
    return EXIT_GENERIC_ERROR


def describe_error(exc: Exception) -> str:
    """Render an SDK exception or facade ``OSError`` for the CLI.

    The peer declined the data phase and a peer rejection have dedicated,
    non-alarming wording; a rejected peer's untrusted message is escaped and
    bounded, and its ``retry-after`` hint is shown when present.  Everything
    else falls back to the exception's own (already scrubbed) text.
    """
    exc = _sdk_exception(exc)
    if isinstance(exc, PeerDeclinedTransferError):
        return "The peer declined the data transfer; nothing was transferred."
    if isinstance(exc, PeerRejectedError):
        message = "The peer rejected the connection."
        if exc.peer_message:
            message += f" Peer message: {_sanitize_peer_text(exc.peer_message)}"
        if exc.retry_after is not None:
            message += f". Retry after {exc.retry_after:g} s."
        return message
    return str(exc)


class _SubprocessFailed(RuntimeError):
    """A producer or consumer subprocess exited non-zero."""

    def __init__(self, message: str, exit_code: int) -> None:
        super().__init__(message)
        self.exit_code = exit_code


def _handle_stream_error(
    exc: Exception | KeyboardInterrupt,
    label: str,
) -> NoReturn:
    """Log one stream error and exit with its CLI exit code."""
    if isinstance(exc, _SubprocessFailed):
        logger.error(str(exc))
        sys.exit(exc.exit_code)
    if isinstance(exc, KeyboardInterrupt):
        logger.info("Interrupted by user")
        sys.exit(EXIT_GENERIC_ERROR)
    if isinstance(exc, RuntimeError):
        logger.error(f"{label} failed: {exc}")
        sys.exit(EXIT_GENERIC_ERROR)
    exit_code = map_exception_to_exit_code(exc)
    logger.error(f"{label} failed: {describe_error(exc)}")
    sys.exit(exit_code)


@app.callback()
def global_options(
    ctx: typer.Context,
    config_name: Annotated[
        str | None,
        typer.Option("-n", "--config-name", help="Named configuration from ~/.config/zebrastream/streams/NAME.yaml"),
    ] = None,
    config_file: Annotated[
        str | None,
        typer.Option(
            "-f", "--config-file", help="Explicit path to a config file (takes precedence over --config-name)"
        ),
    ] = None,
    log_level: Annotated[
        str | None,
        typer.Option("-l", "--log-level", help="Log level: error, warn, info, debug"),
    ] = None,
) -> None:
    """Global options for all zebrastream commands."""
    # Resolve log_level: CLI > config > default
    resolved_log_level = log_level
    if resolved_log_level is None and (config_name or config_file):
        # Load config early to get log_level setting
        config = load_config(config_name, config_file)
        resolved_log_level = config.get("log_level")
    if resolved_log_level is None:
        resolved_log_level = "error"

    setup_logging(resolved_log_level)
    ctx.obj = GlobalOptions(
        config_name=config_name,
        config_file=config_file,
        log_level=resolved_log_level,
    )
    # Show help if invoked without a subcommand
    if ctx.invoked_subcommand is None:
        typer.echo(ctx.get_help())
        raise typer.Exit()


def prepare_stream_kwargs(
    args: StreamArgs,
    global_opts: GlobalOptions,
    mode: StreamMode,
    config: dict[str, Any] | None = None,
) -> tuple[str, dict[str, Any], list[str] | None]:
    """Prepare kwargs for SDK stream open call.

    Args:
        args: Stream connection arguments from CLI
        global_opts: Global CLI options (config name/file, log level)
        mode: The subcommand being run (read or write)
        config: Optional pre-loaded config dict (if None, will load internally)

    Returns:
        Tuple of (resolved_stream_path, kwargs_dict, command_from_config) for zsfile.open()
    """
    # Load configuration if not provided (config_file takes precedence over config_name)
    if config is None:
        config = load_config(global_opts.config_name, global_opts.config_file)

    # If a config is in use, its mode must be present and match the subcommand.
    # This prevents accidentally using a write config with 'read' or vice versa.
    if global_opts.config_name or global_opts.config_file:
        config_mode = config.get("mode")
        if not config_mode:
            source = (
                f"--config-file {global_opts.config_file}"
                if global_opts.config_file
                else f"--config-name {global_opts.config_name}"
            )
            logger.error(f"Config ({source}) is missing required 'mode' field. Add 'mode: {mode}' to the config file.")
            sys.exit(EXIT_USAGE_ERROR)
        if config_mode != mode:
            logger.error(
                f"Subcommand '{mode}' conflicts with config mode '{config_mode}'. "
                f"Use 'zebrastream {config_mode}' to match the config."
            )
            sys.exit(EXIT_USAGE_ERROR)

    # Resolve stream path: CLI argument takes precedence over config
    resolved_stream_path = args.stream_path or config.get("stream_path")
    if not resolved_stream_path:
        logger.error("No stream path provided. Specify as argument or in config file with 'stream_path' field.")
        sys.exit(EXIT_USAGE_ERROR)

    # Resolve access token (with security warning if provided via CLI)
    resolved_token = _resolve_with_warning(
        args.access_token, config, "access_token", "--access-token", "ZEBRASTREAM_ACCESS_TOKEN"
    )
    if not resolved_token:
        logger.error(
            "No access token provided. Set ZEBRASTREAM_ACCESS_TOKEN environment variable "
            "or use --config-name/--config-file with a config file containing access_token."
        )
        sys.exit(EXIT_AUTH_ERROR)

    # Build SDK kwargs with CLI args taking precedence over config
    kwargs = {
        "stream_path": resolved_stream_path,
        "access_token": resolved_token,
    }

    # Optional parameters: CLI arg > config > omit
    # Only add to kwargs if there's an actual value (don't pass None to SDK)

    if value := (args.connect_url or config.get("connect_url")):
        kwargs["connect_api_url"] = value

    # connect_timeout=0 is falsy but valid, so use explicit None check
    timeout = args.connect_timeout if args.connect_timeout is not None else config.get("connect_timeout")
    if timeout is not None:
        kwargs["connect_timeout"] = timeout

    # keepalive_interval=0 disables keepalive but is valid, so use explicit None check.
    # Only forward when explicitly set, so the SDK default (30) applies otherwise.
    keepalive = args.keepalive_interval if args.keepalive_interval is not None else config.get("keepalive_interval")
    if keepalive is not None:
        if isinstance(keepalive, bool) or not isinstance(keepalive, int):
            logger.error(f"keepalive_interval must be an integer number of seconds, got {keepalive!r}")
            sys.exit(EXIT_USAGE_ERROR)
        if keepalive < 0:
            logger.error(f"keepalive_interval must be >= 0 (0 disables keepalive), got {keepalive}")
            sys.exit(EXIT_USAGE_ERROR)
        kwargs["keepalive_interval"] = keepalive

    if resolved_passphrase := _resolve_with_warning(
        args.passphrase, config, "passphrase", "--passphrase", "ZEBRASTREAM_PASSPHRASE"
    ):
        kwargs["passphrase"] = resolved_passphrase

    if value := (args.content_type or config.get("content_type")):
        kwargs["content_type"] = value

    # auto_flush_delay (write mode only, similar to content_type)
    # auto_flush_delay=0 is invalid but would be falsy, so use explicit None check
    delay = args.auto_flush_delay if args.auto_flush_delay is not None else config.get("auto_flush_delay")
    if delay is not None:
        kwargs["auto_flush_delay"] = delay

    # encryption_mode (write mode only): CLI arg > config > "age-rt" default (when passphrase set)
    if mode == "write":
        enc_mode = args.encryption_mode or config.get("encryption_mode")
        if enc_mode is None and kwargs.get("passphrase"):
            enc_mode = "age-rt"  # CLI default: backward-compatible with existing passphrase users
        if enc_mode is not None:
            if enc_mode not in {"age-rt", "age"}:
                logger.error(f"Invalid encryption_mode '{enc_mode}'. Must be 'age-rt' or 'age'.")
                sys.exit(EXIT_USAGE_ERROR)
            kwargs["encryption_mode"] = enc_mode

    # Extract command from config if present (string format only)
    config_command = None
    if "command" in config:
        cmd_value = config["command"]
        if isinstance(cmd_value, str):
            # Parse as shell command
            config_command = shlex.split(cmd_value)
        else:
            logger.error(f"Config 'command' must be a string, got {type(cmd_value).__name__}")
            sys.exit(EXIT_USAGE_ERROR)

    return resolved_stream_path, kwargs, config_command


def resolve_command(
    cli_cmd: list[str],
    config_cmd: list[str] | None,
    mode: str,
) -> list[str]:
    """Resolve final command from CLI and config, with precedence.

    Args:
        cli_cmd: Command from CLI arguments (empty list if not provided)
        config_cmd: Command from config file (None if not provided)
        mode: "producer" or "consumer" (for logging)

    Returns:
        Final command to execute (empty list means stdin/stdout mode)
    """
    if cli_cmd:
        logger.debug(f"Using CLI {mode} command: {cli_cmd}")
        return cli_cmd
    elif config_cmd:
        logger.debug(f"Using config {mode} command: {config_cmd}")
        return config_cmd
    else:
        logger.debug(f"No {mode} command, using {'stdin' if mode == 'producer' else 'stdout'}")
        return []


def _prepare_stream(
    mode: StreamMode,
    global_opts: GlobalOptions,
    args: StreamArgs,
    cli_command: list[str] | None,
    unbuffered: bool,
) -> tuple[list[str], dict[str, Any], bool]:
    """Load config and resolve every stream option before any network use."""
    if mode is StreamMode.WRITE:
        noun, verb, unbuffered_key = "producer", "writing", "unbuffered_input"
    else:
        noun, verb, unbuffered_key = "consumer", "reading", "unbuffered_output"

    config = load_config(global_opts.config_name, global_opts.config_file)
    unbuffered = unbuffered or bool(config.get(unbuffered_key))

    resolved_stream_path, kwargs, config_command = prepare_stream_kwargs(args, global_opts, mode, config)
    final_command = resolve_command(cli_command or [], config_command, noun)

    logger.debug(f"Stream path: {resolved_stream_path}")
    logger.info(f"Opening stream for {verb}: {resolved_stream_path}")

    return final_command, kwargs, unbuffered


def stream_stdin_to_writer(writer: _BinaryWriter, unbuffered_input: bool = False) -> None:
    """Stream data from stdin to the writer.

    Args:
        writer: ZebraStream writer object (binary mode)
        unbuffered_input: If True, use unbuffered stdin for real-time streaming
    """
    stdin_binary: IO[bytes]
    if unbuffered_input:
        stdin_binary = open(sys.stdin.fileno(), mode="rb", buffering=0, closefd=False)
        logger.debug("Using unbuffered stdin for real-time input")
    else:
        stdin_binary = sys.stdin.buffer

    try:
        while chunk := stdin_binary.read(CHUNK_SIZE):
            writer.write(chunk)
    except BrokenPipeError:
        # Consumer disconnected - let SDK handle it
        logger.debug("stdin pipe broken")
        raise
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
        raise


def stream_subprocess_to_writer(writer: _BinaryWriter, command: list[str]) -> int:
    """Stream data from subprocess stdout to the writer.

    Args:
        writer: ZebraStream writer object (binary mode)
        command: Command and arguments to execute

    Returns:
        Exit code of subprocess

    Raises:
        Exception: If subprocess fails or stream fails
    """
    logger.debug(f"Starting producer subprocess: {command}")

    process = subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        stderr=None,  # Inherit stderr from CLI
        stdin=None,  # Inherit stdin from CLI
        shell=False,
        bufsize=0,  # Unbuffered for binary streams
    )

    try:
        # Stream subprocess stdout to writer
        stdout = process.stdout
        assert stdout is not None
        while chunk := stdout.read(CHUNK_SIZE):
            writer.write(chunk)

        # Wait for subprocess to complete
        returncode = process.wait()

        if returncode != 0:
            logger.error(f"Producer subprocess exited with code {returncode}")
            raise _SubprocessFailed(
                f"Producer subprocess failed with exit code {returncode}",
                EXIT_PRODUCER_FAILED,
            )

        return returncode

    except Exception as e:
        # Kill subprocess if stream fails
        logger.debug(f"Terminating subprocess due to error: {e}")
        process.terminate()
        try:
            process.wait(timeout=1)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
        raise


@app.command()
def write(
    ctx: typer.Context,
    stream_path: StreamPathOption = None,
    connect_url: ConnectUrlOption = None,
    connect_timeout: ConnectTimeoutOption = None,
    keepalive_interval: KeepaliveIntervalOption = None,
    access_token: AccessTokenOption = None,
    passphrase: PassphraseOption = None,
    content_type: Annotated[
        str | None,
        typer.Option("-c", "--content-type", help="Content-Type HTTP header for the stream"),
    ] = None,
    auto_flush_delay: AutoFlushDelayOption = None,
    encryption_mode: EncryptionModeOption = None,
    unbuffered_input: Annotated[
        bool,
        typer.Option(
            "-u",
            "--unbuffered-input",
            help="Disable input buffering for real-time streaming (reads stdin immediately)",
        ),
    ] = False,
    producer_cmd: Annotated[
        list[str] | None,
        typer.Argument(help="Producer command and arguments (use -- before command)"),
    ] = None,
) -> None:
    """Send data to a ZebraStream stream.

    Reads from stdin by default, or from a producer command if specified after '--'.

    \b
    Examples:
        zebrastream write -s /my-stream < data.txt
        zebrastream write -s /my-stream -d 0 -- tail -f app.log  # instant flush
        zebrastream write -s /my-stream --auto-flush-delay 5 -- tail -f app.log
        zebrastream write -- sh -c "cat file.txt | gzip"  # stream_path from config
        zebrastream --config-name myconfig write  # if config has stream_path
    """
    global_opts: GlobalOptions = ctx.obj

    final_command, open_kwargs, unbuffered_input = _prepare_stream(
        StreamMode.WRITE,
        global_opts,
        StreamArgs(
            stream_path=stream_path,
            connect_url=connect_url,
            connect_timeout=connect_timeout,
            keepalive_interval=keepalive_interval,
            access_token=access_token,
            passphrase=passphrase,
            content_type=content_type,
            auto_flush_delay=auto_flush_delay,
            encryption_mode=encryption_mode,
        ),
        producer_cmd,
        unbuffered_input,
    )

    try:
        # Open stream for writing (binary mode)
        with zsfile.open(mode="wb", **open_kwargs) as writer:
            logger.info("Stream connected successfully")

            if final_command:
                # Stream from subprocess
                stream_subprocess_to_writer(writer, final_command)
            else:
                # Stream from stdin
                stream_stdin_to_writer(writer, unbuffered_input)

            # Implicit flush on context exit
            logger.info("Data transfer completed successfully")

    except (Exception, KeyboardInterrupt) as e:
        _handle_stream_error(e, "Write")


def stream_reader_to_subprocess(reader: _BinaryReader, command: list[str]) -> int:
    """Stream data from reader to subprocess stdin.

    Args:
        reader: ZebraStream reader object (binary mode)
        command: Command and arguments to execute

    Returns:
        Exit code of subprocess

    Raises:
        Exception: If subprocess fails or stream fails
    """
    logger.debug(f"Starting consumer subprocess: {command}")

    process = subprocess.Popen(
        command,
        stdin=subprocess.PIPE,
        stdout=None,  # Inherit stdout from CLI
        stderr=None,  # Inherit stderr from CLI
        shell=False,
        bufsize=0,  # Unbuffered for binary streams
    )

    stdin = process.stdin
    assert stdin is not None

    try:
        while chunk := reader.read(CHUNK_SIZE):
            try:
                stdin.write(chunk)
            except BrokenPipeError:
                logger.debug("Consumer subprocess stdin pipe broken")
                break

        stdin.close()
        returncode = process.wait()

        if returncode != 0:
            logger.error(f"Consumer subprocess exited with code {returncode}")
            raise _SubprocessFailed(
                f"Consumer subprocess failed with exit code {returncode}",
                EXIT_CONSUMER_FAILED,
            )

        return returncode

    except Exception as e:
        logger.debug(f"Terminating consumer subprocess due to error: {e}")
        process.terminate()
        try:
            process.wait(timeout=1)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
        raise


@app.command()
def read(
    ctx: typer.Context,
    stream_path: StreamPathOption = None,
    connect_url: ConnectUrlOption = None,
    connect_timeout: ConnectTimeoutOption = None,
    keepalive_interval: KeepaliveIntervalOption = None,
    access_token: AccessTokenOption = None,
    passphrase: PassphraseOption = None,
    unbuffered_output: Annotated[
        bool,
        typer.Option(
            "-u",
            "--unbuffered-output",
            help="Disable output buffering for real-time streaming (flushes immediately)",
        ),
    ] = False,
    consumer_cmd: Annotated[
        list[str] | None,
        typer.Argument(help="Consumer command and arguments (use -- before command)"),
    ] = None,
) -> None:
    """Receive data from a ZebraStream stream.

    Writes to stdout by default, or pipes into a consumer command if specified after '--'.

    \b
    Examples:
        zebrastream read --stream-path /my-stream > output.txt
        zebrastream read --stream-path /my-stream --unbuffered-output | grep ERROR
        zebrastream read --stream-path /my-stream -- tar -xz
        zebrastream --config-name myconfig read -- python process.py
    """
    global_opts: GlobalOptions = ctx.obj

    final_command, open_kwargs, unbuffered_output = _prepare_stream(
        StreamMode.READ,
        global_opts,
        StreamArgs(
            stream_path=stream_path,
            connect_url=connect_url,
            connect_timeout=connect_timeout,
            keepalive_interval=keepalive_interval,
            access_token=access_token,
            passphrase=passphrase,
        ),
        consumer_cmd,
        unbuffered_output,
    )

    try:
        # Open stream for reading (binary mode)
        with zsfile.open(mode="rb", **open_kwargs) as reader:
            logger.info("Stream connected successfully")

            if final_command:
                # Pipe stream data into subprocess stdin
                stream_reader_to_subprocess(reader, final_command)
            else:
                # Configure stdout for unbuffered output if requested (real-time streaming)
                # Create the appropriate binary stream object once
                stdout_binary: IO[bytes]
                if unbuffered_output:
                    # Unbuffered binary stream (buffering=0) - flushes immediately after each write
                    # closefd=False prevents closing the underlying file descriptor
                    stdout_binary = open(sys.stdout.fileno(), mode="wb", buffering=0, closefd=False)
                    logger.debug("Using unbuffered stdout for real-time output")
                else:
                    # Default: use buffered binary stream (sys.stdout.buffer)
                    stdout_binary = sys.stdout.buffer

                # Stream data to stdout
                while chunk := reader.read(CHUNK_SIZE):
                    try:
                        stdout_binary.write(chunk)
                    except BrokenPipeError:
                        logger.debug("stdout pipe broken, stopping read")
                        break

            logger.info("Data transfer completed successfully")

    except (Exception, KeyboardInterrupt) as e:
        _handle_stream_error(e, "Read")


def main() -> None:
    """Main entry point for the CLI."""
    try:
        app()
    except SystemExit:
        raise
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        sys.exit(EXIT_GENERIC_ERROR)


if __name__ == "__main__":
    main()
