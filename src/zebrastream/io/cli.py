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
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import Enum
from typing import IO, Annotated, Any, NoReturn, Protocol

import typer

# Import SDK components
import zebrastream.io.file as zsfile
from zebrastream.io._core import (
    Accept,
    Offer,
    Reject,
    _build_wait_body,
    _check_param_key,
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
from zebrastream.io._policy import ParamPolicy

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

ParamOption = Annotated[
    list[str] | None,
    typer.Option(
        "--param",
        metavar="KEY=VALUE",
        help=(
            "Send KEY=VALUE with each Connect wait (repeatable; split at the first '='). "
            "Merged per key with the 'params' config table and ZEBRASTREAM_PARAMS__KEY; the CLI wins."
        ),
    ),
]

AcceptParamOption = Annotated[
    list[str] | None,
    typer.Option(
        "--accept-param",
        metavar="KEY=REGEX",
        help=(
            "Accept a peer only when its param KEY matches REGEX in full (repeatable, ASCII). "
            "Enables '${key}' substitution in --reply and command arguments (any position, including argv[0]). "
            "For positional argument values, start REGEX with a letter, digit or '/'. "
            "Merged per key with the 'accept_params' config table and ZEBRASTREAM_ACCEPT_PARAMS__KEY; "
            "the CLI wins. "
            "Warning: sh -c-style commands (and ssh/su/python -c, xargs, awk) re-parse their input "
            "and rely on the regex alone; bound repetition and avoid nested quantifiers."
        ),
    ),
]

ReplyOption = Annotated[
    list[str] | None,
    typer.Option(
        "--reply",
        metavar="KEY=TEMPLATE",
        help=(
            "Send KEY=TEMPLATE in the accept reply (repeatable; split at the first '='). "
            "TEMPLATE may use '${key}' for keys declared with --accept-param; write '$${' for a literal '${'. "
            "Merged per key with the 'reply' config table and ZEBRASTREAM_REPLY__KEY; the CLI wins."
        ),
    ),
]

RejectUnknownParamsOption = Annotated[
    bool,
    typer.Option(
        "--reject-unknown-params",
        help=(
            "Reject a peer that sends any parameter key not declared with --accept-param "
            "(keys with the reserved 'zs.' prefix are ignored; with no --accept-param every "
            "non-'zs.' key is rejected). Peer values are never echoed. Can also be set with "
            "'reject_unknown_params: true' in the config file or ZEBRASTREAM_REJECT_UNKNOWN_PARAMS=true. "
            "Cannot be combined with --auto-confirm."
        ),
    ),
]

AutoConfirmOption = Annotated[
    bool,
    typer.Option(
        "--auto-confirm",
        help=(
            "Let the server skip the decision round trip (auto_confirm=True). Cannot be combined "
            "with --accept-param/--reply, the accept_params/reply config tables, or "
            "--reject-unknown-params: decisions need the manual round trip. --param is allowed. "
            "Can also be set with 'auto_confirm: true' in the config file or ZEBRASTREAM_AUTO_CONFIRM=true."
        ),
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
        _log_peer_map("reply", getattr(exc, "peer_reply", None))
        return "The peer declined the data transfer; nothing was transferred."
    if isinstance(exc, PeerRejectedError):
        _log_peer_map("reply", getattr(exc, "peer_reply", None))
        message = "The peer rejected the connection."
        if exc.peer_message:
            message += f" Peer message: {_sanitize_peer_text(exc.peer_message)}"
        if exc.retry_after is not None:
            message += f". Retry after {exc.retry_after:g} s."
        return message
    return str(exc)


# At most this many entries of each accepted peer map are logged at INFO.
_MAX_PEER_LOG_ENTRIES = 32


@dataclass
class _ParamSetup:
    """Resolved Connect params/reply policy for one CLI invocation."""

    params: dict[str, str]
    policy: ParamPolicy | None
    use_decide: bool


class _SubprocessFailed(RuntimeError):
    """A producer or consumer subprocess exited non-zero."""

    def __init__(self, message: str, exit_code: int) -> None:
        super().__init__(message)
        self.exit_code = exit_code


_KV_OPTION_FORMS = {
    "--param": "KEY=VALUE",
    "--accept-param": "KEY=REGEX",
    "--reply": "KEY=TEMPLATE",
}

_CONFIG_TABLE_OPTIONS = {
    "params": "--param",
    "accept_params": "--accept-param",
    "reply": "--reply",
}


def _parse_kv_cli_option(values: list[str] | None, option: str) -> dict[str, str]:
    """Parse repeatable KEY=VALUE CLI options, splitting at the first '='.

    A missing '=', an invalid/reserved key or a duplicate key is a usage error
    (exit 2) before any network use.
    """
    parsed: dict[str, str] = {}
    form = _KV_OPTION_FORMS[option]
    for item in values or []:
        if "=" not in item:
            logger.error(f"{option} expects {form}, got {item!r}")
            sys.exit(EXIT_USAGE_ERROR)
        key, value = item.split("=", 1)
        try:
            _check_param_key(key, option)
        except ValueError as exc:
            logger.error(str(exc))
            sys.exit(EXIT_USAGE_ERROR)
        if key in parsed:
            logger.error(f"Duplicate {option} key {key!r}")
            sys.exit(EXIT_USAGE_ERROR)
        parsed[key] = value
    return parsed


def _config_param_table(config: dict[str, Any], table_name: str) -> dict[str, str]:
    """Read one str->str config/env table, exiting with a usage error otherwise."""
    raw = config.get(table_name)
    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        logger.error(f"Config '{table_name}' must be a mapping of strings")
        sys.exit(EXIT_USAGE_ERROR)
    table: dict[str, str] = {}
    option = _CONFIG_TABLE_OPTIONS[table_name]
    for key, value in raw.items():
        if not isinstance(key, str):
            logger.error(f"Config '{table_name}' key {key!r} must be a string")
            sys.exit(EXIT_USAGE_ERROR)
        if not isinstance(value, str):
            logger.error(
                f"Config '{table_name}.{key}' must be a string, got {type(value).__name__} ({value!r}); "
                f'quote it in the config file (for example "0123"). Environment values are YAML-converted '
                f"and quotes stay part of the value, so pass this one with {option} instead."
            )
            sys.exit(EXIT_USAGE_ERROR)
        table[key] = value
    return table


def _resolve_bool_option(cli_value: bool, config: dict[str, Any], key: str) -> bool:
    """Resolve a boolean option as CLI > environment > config file.

    The config dictionary already has environment variables merged over file
    values by :func:`load_config`.  Accepted values are booleans and the ints
    ``0`` and ``1`` (YAML/confuse converts ``1``/``0`` to ints); a CLI flag can
    only switch the option on.  Any other value is a usage error (exit 2)
    before any network use.
    """
    if cli_value:
        return True
    value = config.get(key)
    if value is None:
        return False
    if isinstance(value, bool):
        return value
    if type(value) is int and value in (0, 1):
        return bool(value)
    logger.error(f"Config '{key}' must be a boolean (true/false, yes/no, on/off, 1/0), got {value!r}")
    sys.exit(EXIT_USAGE_ERROR)


def resolve_param_options(
    cli_params: list[str] | None,
    cli_accept_params: list[str] | None,
    cli_reply: list[str] | None,
    config: dict[str, Any],
    command: list[str],
    *,
    auto_confirm: bool = False,
    reject_unknown_params: bool = False,
) -> _ParamSetup | None:
    """Resolve and validate params/accept_params/reply before any network use.

    Precedence is per key: CLI > environment (already merged into config by
    confuse's ``set_env``) > config file.  All validation failures exit with
    ``EXIT_USAGE_ERROR`` (2) before ``zsfile.open`` is called.  Command
    templates are validated in every mode: an undeclared or malformed
    placeholder is an error even when no accept rule is declared.
    ``auto_confirm`` cannot be combined with accept rules, reply templates or
    ``reject_unknown_params`` because decisions need the manual round trip.
    """
    cli_params_map = _parse_kv_cli_option(cli_params, "--param")
    cli_accept_map = _parse_kv_cli_option(cli_accept_params, "--accept-param")
    cli_reply_map = _parse_kv_cli_option(cli_reply, "--reply")

    config_params = _config_param_table(config, "params")
    config_accept = _config_param_table(config, "accept_params")
    config_reply = _config_param_table(config, "reply")

    params = {**config_params, **cli_params_map}
    accept = {**config_accept, **cli_accept_map}
    reply = {**config_reply, **cli_reply_map}

    if auto_confirm and (accept or reply):
        logger.error(
            "auto_confirm cannot be combined with accept rules or reply templates "
            "(set on the command line, environment or config file): "
            "decisions need the manual round trip"
        )
        sys.exit(EXIT_USAGE_ERROR)
    if auto_confirm and reject_unknown_params:
        logger.error(
            "auto_confirm cannot be combined with reject_unknown_params "
            "(set on the command line, environment or config file): "
            "decisions need the manual round trip"
        )
        sys.exit(EXIT_USAGE_ERROR)

    # Validate the outbound wait body (keys, encodability and the 4096-byte
    # server cap) before any network call, matching the Connector's startup.
    if params:
        try:
            _build_wait_body(params)
        except ValueError as exc:
            logger.error(f"Invalid params: {exc}")
            sys.exit(EXIT_USAGE_ERROR)

    needs_policy = bool(accept or reply or reject_unknown_params)
    policy: ParamPolicy | None = None
    if needs_policy or command:
        try:
            policy = ParamPolicy(
                accept=accept or None,
                reply=reply or None,
                command=command or None,
                strict=reject_unknown_params,
            )
        except ValueError as exc:
            logger.error(f"Invalid parameter policy: {exc}")
            sys.exit(EXIT_USAGE_ERROR)

    if not params and not needs_policy and not command:
        return None

    return _ParamSetup(
        params=params,
        policy=policy,
        use_decide=needs_policy,
    )


def _log_peer_map(label: str, mapping: object) -> None:
    """Log one accepted peer map at INFO, sanitized and capped at 32 entries."""
    if not isinstance(mapping, Mapping):
        return
    entries = list(mapping.items())
    for key, value in entries[:_MAX_PEER_LOG_ENTRIES]:
        safe_key = _sanitize_peer_text(str(key))
        safe_value = _sanitize_peer_text(str(value))
        logger.info(f"peer {label} {safe_key}={safe_value}")
    if len(entries) > _MAX_PEER_LOG_ENTRIES:
        logger.info(f"peer {label}: {len(entries)} entries total, {len(entries) - _MAX_PEER_LOG_ENTRIES} not shown")


def _log_peer_maps(stream: Any) -> None:
    """Log the accepted peer's params and reply maps at INFO."""
    _log_peer_map("param", getattr(stream, "peer_params", None))
    _log_peer_map("reply", getattr(stream, "peer_reply", None))


def _logged_decide(policy: ParamPolicy) -> Callable[[Offer], Accept | Reject]:
    """Wrap ``policy.decide`` so each rejected peer logs its fixed reason.

    The reason names only operator-declared keys and fixed text, never a peer
    value.
    """

    def decide(offer: Offer) -> Accept | Reject:
        decision = policy.decide(offer)
        if isinstance(decision, Reject):
            logger.warning(f"Rejected a peer offer: {policy.last_rejection}")
        return decision

    return decide


def _render_command(setup: _ParamSetup | None, command: list[str]) -> list[str]:
    """Render the command template from the decision-time validated map."""
    if setup is None or setup.policy is None or not command:
        return command
    try:
        return setup.policy.render_command()
    except (RuntimeError, ValueError) as exc:
        logger.error(f"Failed to render command: {exc}")
        sys.exit(EXIT_USAGE_ERROR)


def _describe_error_for_policy(exc: Exception, policy: ParamPolicy | None) -> str:
    """Format an error; on a connect timeout mention how many peers were rejected."""
    message = describe_error(exc)
    if policy is not None and policy.rejected and isinstance(_sdk_exception(exc), ConnectionTimeoutError):
        message += f" Policy rejected {policy.rejected} peer offer(s)."
    return message


def _open_kwargs(
    kwargs: dict[str, Any],
    param_setup: _ParamSetup | None,
    auto_confirm: bool,
) -> dict[str, Any]:
    """Build the ``zsfile.open`` keyword arguments for one stream open."""
    open_kwargs = dict(kwargs)
    if param_setup is not None:
        if param_setup.params:
            open_kwargs["params"] = param_setup.params
        policy = param_setup.policy
        if policy is not None and param_setup.use_decide:
            open_kwargs["decide"] = _logged_decide(policy)
    if auto_confirm:
        open_kwargs["auto_confirm"] = True
    return open_kwargs


def _handle_stream_error(
    exc: Exception | KeyboardInterrupt,
    label: str,
    policy: ParamPolicy | None,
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
    logger.error(f"{label} failed: {_describe_error_for_policy(exc, policy)}")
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


@dataclass(frozen=True)
class _StreamOptions:
    """Raw CLI options shared by the write and read commands."""

    params: list[str] | None
    accept_params: list[str] | None
    reply: list[str] | None
    reject_unknown_params: bool
    auto_confirm: bool
    unbuffered: bool


def _prepare_stream(
    mode: StreamMode,
    global_opts: GlobalOptions,
    args: StreamArgs,
    cli_command: list[str] | None,
    options: _StreamOptions,
) -> tuple[_ParamSetup | None, ParamPolicy | None, list[str], dict[str, Any], bool]:
    """Load config and resolve/validate every stream option before any network use."""
    if mode is StreamMode.WRITE:
        noun, verb, unbuffered_key = "producer", "writing", "unbuffered_input"
    else:
        noun, verb, unbuffered_key = "consumer", "reading", "unbuffered_output"

    config = load_config(global_opts.config_name, global_opts.config_file)
    reject_unknown_params = _resolve_bool_option(options.reject_unknown_params, config, "reject_unknown_params")
    auto_confirm = _resolve_bool_option(options.auto_confirm, config, "auto_confirm")
    unbuffered = options.unbuffered or bool(config.get(unbuffered_key))

    resolved_stream_path, kwargs, config_command = prepare_stream_kwargs(args, global_opts, mode, config)
    final_command = resolve_command(cli_command or [], config_command, noun)
    param_setup = resolve_param_options(
        options.params,
        options.accept_params,
        options.reply,
        config,
        final_command,
        auto_confirm=auto_confirm,
        reject_unknown_params=reject_unknown_params,
    )
    policy = param_setup.policy if param_setup is not None else None
    open_kwargs = _open_kwargs(kwargs, param_setup, auto_confirm)

    logger.debug(f"Stream path: {resolved_stream_path}")
    logger.info(f"Opening stream for {verb}: {resolved_stream_path}")

    return param_setup, policy, final_command, open_kwargs, unbuffered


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
    params: ParamOption = None,
    accept_params: AcceptParamOption = None,
    reply: ReplyOption = None,
    reject_unknown_params: RejectUnknownParamsOption = False,
    auto_confirm: AutoConfirmOption = False,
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
        zebrastream write -s /my-stream --accept-param 'table=^[a-z_]+$' \\
            --reply status=ok -- cat -- '${table}.csv'
    """
    global_opts: GlobalOptions = ctx.obj

    param_setup, policy, final_command, open_kwargs, unbuffered_input = _prepare_stream(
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
        _StreamOptions(
            params=params,
            accept_params=accept_params,
            reply=reply,
            reject_unknown_params=reject_unknown_params,
            auto_confirm=auto_confirm,
            unbuffered=unbuffered_input,
        ),
    )

    try:
        # Open stream for writing (binary mode)
        with zsfile.open(mode="wb", **open_kwargs) as writer:
            logger.info("Stream connected successfully")
            _log_peer_maps(writer)

            stream_command = _render_command(param_setup, final_command)
            if stream_command:
                # Stream from subprocess
                stream_subprocess_to_writer(writer, stream_command)
            else:
                # Stream from stdin
                stream_stdin_to_writer(writer, unbuffered_input)

            # Implicit flush on context exit
            logger.info("Data transfer completed successfully")

    except (Exception, KeyboardInterrupt) as e:
        _handle_stream_error(e, "Write", policy)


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
    params: ParamOption = None,
    accept_params: AcceptParamOption = None,
    reply: ReplyOption = None,
    reject_unknown_params: RejectUnknownParamsOption = False,
    auto_confirm: AutoConfirmOption = False,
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
        zebrastream read -s /my-stream --accept-param 'table=^[a-z_]+$' --reply status=ok \\
            -- cat -- '${table}.csv'
    """
    global_opts: GlobalOptions = ctx.obj

    param_setup, policy, final_command, open_kwargs, unbuffered_output = _prepare_stream(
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
        _StreamOptions(
            params=params,
            accept_params=accept_params,
            reply=reply,
            reject_unknown_params=reject_unknown_params,
            auto_confirm=auto_confirm,
            unbuffered=unbuffered_output,
        ),
    )

    try:
        # Open stream for reading (binary mode)
        with zsfile.open(mode="rb", **open_kwargs) as reader:
            logger.info("Stream connected successfully")
            _log_peer_maps(reader)

            stream_command = _render_command(param_setup, final_command)
            if stream_command:
                # Pipe stream data into subprocess stdin
                stream_reader_to_subprocess(reader, stream_command)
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
        _handle_stream_error(e, "Read", policy)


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
