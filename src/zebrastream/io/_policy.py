# SPDX-License-Identifier: MIT
"""Declarative parameter acceptance policy for Connect offers.

:class:`ParamPolicy` validates a peer's wait ``params`` against configured
regexes and renders a reply and/or command template from the validated map.
It is a pure, synchronous, network-free module and can be passed directly as ``decide=policy.decide``.

Security caveats
----------------
This policy is a parameter syntax filter, not a sandbox.  It only checks the
declared keys' values against your regexes and the built-in value rules; it
cannot make an arbitrary value safe for a program that re-parses it.  Programs
such as ``sh -c``, ``ssh host CMD``, ``su -c``, ``xargs``, ``find -exec sh
-c``, ``python -c`` and awk program text interpret their input again, and path
traversal (``../``, absolute paths) relies on the regex alone to prevent it.
Options that accept peer values must be written so that the value never becomes
program text of a re-parsing interpreter.

Bound repetition and avoid nested quantifiers in regexes: a catastrophic regex
blocks the whole process, network loop included, until it finishes; Ctrl-C
interrupts it only on the main thread.  Even with :data:`re.ASCII`, ``.`` and
negated character classes match non-ASCII characters.  A missing declared key
is validated as the empty string, so a ``*`` or ``?`` regex also accepts an
empty argument; prefer ``+`` or bounded repetition such as ``{1,N}``.

Placeholders are allowed in every command argument, including ``argv[0]``
and inside strings passed to re-parsing programs (for example an ``sh -c``
script).  The regex is the only gate on values.  For values that become
positional command arguments, a regex should start with a letter, digit or
``/``; the policy does not enforce this, so an option-like value is rendered
as-is.  Launchers and interpreters run a later argument as a program
(``env``, ``sudo``, ``nice``, ``timeout``, ``nohup``, ``python ${script}``,
``sh ${script}``); values starting with ``+`` or ``@`` are special to some
programs (``date +FMT``, ``tail +N``, ``@file``).  Put ``--`` before
positional placeholders so a rendered argument cannot be mistaken for an
option.  Use one policy instance per open: :attr:`ParamPolicy.validated`
keeps only the last accepted map (last-writer-wins).
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Mapping, Sequence

from ._core import (
    _DROPPED_TEXT_CATEGORIES,
    Accept,
    Offer,
    Reject,
    _build_decision_body,
    _check_param_key,
    _is_param_key,
)

# The fixed, secret-free rejection text.  Peer values are never echoed.
_REJECT_MESSAGE = "params not accepted"

# Maximum UTF-8 length of one declared peer parameter value, matching the
# server's default per-round body cap (a single value cannot usefully exceed
# it).
_MAX_PARAM_VALUE_BYTES = 4096

# A parsed template is a sequence of (is_placeholder, text) parts.  Literal
# parts carry their text verbatim; placeholder parts carry the declared key.
_TemplatePart = tuple[bool, str]
_TemplateParts = list[_TemplatePart]


def _validate_config_key(key: object, *, section: str) -> str:
    """Validate one configured parameter-map key."""
    if not isinstance(key, str):
        raise ValueError(f"{section} keys must be strings")
    _check_param_key(key, section)
    return key


def _parse_template(template: str, declared: frozenset[str], *, what: str) -> _TemplateParts:
    """Parse a template into literal and placeholder parts.

    ``${key}`` is a placeholder and must name a key declared in ``accept``.
    ``$${`` is a literal ``${``.  Any other ``$`` is literal.  A malformed
    ``${`` (no closing brace) or an undeclared key raises :class:`ValueError`.
    A literal ``$`` directly before a value cannot be written:
    ``$$${a}`` renders ``$${a}`` (literal ``$`` followed by the escaped
    ``${``).
    """
    parts: _TemplateParts = []
    literal: list[str] = []
    index = 0
    length = len(template)
    while index < length:
        ch = template[index]
        if ch != "$":
            literal.append(ch)
            index += 1
            continue
        if template.startswith("$${", index):
            literal.append("${")
            index += 3
            continue
        if template.startswith("${", index):
            end = template.find("}", index + 2)
            if end < 0:
                raise ValueError(f"{what} has a malformed '${{' placeholder")
            key = template[index + 2 : end]
            if key not in declared:
                raise ValueError(
                    f"{what} references undeclared parameter {key!r} "
                    "(declare it in accept or write '$${' for a literal '${')"
                )
            if literal:
                parts.append((False, "".join(literal)))
                literal.clear()
            parts.append((True, key))
            index = end + 1
            continue
        literal.append("$")
        index += 1
    if literal:
        parts.append((False, "".join(literal)))
    return parts


def _render_parts(parts: _TemplateParts, values: Mapping[str, str]) -> str:
    """Render parsed template *parts* using the validated *values* map."""
    return "".join(values.get(text, "") if is_placeholder else text for is_placeholder, text in parts)


def _valid_peer_value(value: str) -> bool:
    """Apply the built-in per-value rules (size and dropped text categories).

    The value must be at most 4096 UTF-8 bytes and contain no character from
    the core's dropped text categories (controls such as NUL, CR, LF and ESC,
    bidi/format characters, line/paragraph separators, private use, lone
    surrogates and unassigned code points).
    """
    # Every code point encodes to at least one UTF-8 byte, so this fast check
    # also bounds the loop below for hostile multi-megabyte values.
    if len(value) > _MAX_PARAM_VALUE_BYTES:
        return False
    for ch in value:
        if unicodedata.category(ch) in _DROPPED_TEXT_CATEGORIES:
            return False
    if len(value.encode("utf-8")) > _MAX_PARAM_VALUE_BYTES:
        return False
    return True


def _compile_accept(accept: Mapping[str, str] | None) -> dict[str, re.Pattern[str]]:
    """Validate and compile the accepted-key regex map."""
    if accept is None:
        return {}
    if not isinstance(accept, Mapping):
        raise ValueError("accept must be a mapping of parameter keys to regex strings")
    compiled: dict[str, re.Pattern[str]] = {}
    for raw_key, raw_pattern in accept.items():
        key = _validate_config_key(raw_key, section="accept")
        if not isinstance(raw_pattern, str):
            raise ValueError(f"accept regex for key {key!r} must be a string")
        try:
            compiled[key] = re.compile(raw_pattern, re.ASCII)
        except (re.error, OverflowError, RecursionError) as exc:
            raise ValueError(f"accept regex for key {key!r} is invalid: {exc}") from exc
    return compiled


def _compile_reply(
    reply: Mapping[str, str] | None,
    declared: frozenset[str],
) -> dict[str, _TemplateParts]:
    """Validate and parse the reply template map."""
    if reply is None:
        return {}
    if not isinstance(reply, Mapping):
        raise ValueError("reply must be a mapping of parameter keys to template strings")
    compiled: dict[str, _TemplateParts] = {}
    for raw_key, raw_template in reply.items():
        key = _validate_config_key(raw_key, section="reply")
        if not isinstance(raw_template, str):
            raise ValueError(f"reply template for key {key!r} must be a string")
        try:
            raw_template.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ValueError(f"reply template for key {key!r} is not UTF-8 encodable") from exc
        compiled[key] = _parse_template(
            raw_template,
            declared,
            what=f"reply template for key {key!r}",
        )
    return compiled


class ParamPolicy:
    """Declarative ``params`` acceptance policy, usable as ``decide``.

    Declared keys (``accept``) follow the protocol key grammar
    ``[a-z0-9._-]{1,64}`` without the reserved ``zs.`` prefix and map to regex
    strings compiled with :data:`re.ASCII` and matched with ``fullmatch``.
    Undeclared peer keys (including ``zs.*``) are ignored unless ``strict`` is
    true: with ``strict=True`` any peer key that is not declared in ``accept``
    and does not use the reserved ``zs.`` prefix rejects the peer (so with no
    accept rules every non-``zs.`` peer key is rejected).  A missing declared
    key is validated as the empty string.  Before the regex runs, every
    declared value must satisfy the built-in rules: at most 4096 UTF-8 bytes
    and no character from the core's dropped text categories (NUL, CR/LF, ESC,
    bidi/format characters, lone surrogates and other invisible/unassigned
    characters).  ``accept=None`` or empty accepts every offer unless
    ``strict`` is true; ``strict`` affects acceptance only, never templating
    (``$${`` escapes are still expanded in commands).

    Templates (reply values and command arguments) support ``${key}`` for a key
    declared in ``accept``, ``$${`` as a literal ``${``, and treat any other
    ``$`` literally (so ``awk '{print $1}'`` works).  A literal ``$`` directly
    before a value cannot be written: ``$$${a}`` renders ``$${a}``.  A malformed
    ``${`` or an undeclared key is a construction/validation error.
    Placeholders are allowed in every command argument, including ``argv[0]``
    and inside strings passed to re-parsing programs (such as ``sh -c``
    scripts); the regex is the only gate on values.

    Any per-peer rule failure returns :data:`Reject("params not accepted")`
    with fixed text (peer values are never echoed) and no ``retry_after``;
    :attr:`last_rejection` records the reason using only declared key names
    (or, in strict mode, the first undeclared key name, sanitized) and fixed
    text.  :meth:`decide` never raises for per-peer problems.  The validated
    map of the last :class:`Accept` is recorded on :attr:`validated`, and
    command rendering uses only that map, never the live ``Reader``/``Writer``
    peer maps.  Use one policy per open: :attr:`validated` is
    last-writer-wins.  :attr:`rejected` counts policy rejections.

    See the module docstring for the security caveats (re-parsing programs,
    path traversal, launchers, regex limits and option-like rendered values).
    """

    def __init__(
        self,
        accept: Mapping[str, str] | None = None,
        reply: Mapping[str, str] | None = None,
        command: Sequence[str] | None = None,
        *,
        strict: bool = False,
    ) -> None:
        """Build and validate a policy.

        ``strict=True`` rejects a peer that sends any key not declared in
        ``accept`` (keys with the reserved ``zs.`` prefix are ignored).

        Raises:
            ValueError: An invalid key, reserved ``zs.`` key, non-string
                value, invalid regex, malformed/undeclared template placeholder,
                non-boolean ``strict``, invalid ``command``, or a static
                ``reply`` that is over the request body cap even with empty
                placeholder values.
        """
        if not isinstance(strict, bool):
            raise ValueError("strict must be a boolean")
        self._strict = strict
        self._accept = _compile_accept(accept)
        self._reply = _compile_reply(reply, frozenset(self._accept))
        if self._reply:
            # Placeholders render to at least "", so a reply over the cap with
            # empty values can never be sent: fail at startup, not per peer.
            minimal = {key: _render_parts(parts, {}) for key, parts in self._reply.items()}
            try:
                _build_decision_body("accept", reply=minimal)
            except ValueError as exc:
                raise ValueError(f"reply is over the request body cap even with empty values: {exc}") from None
        self._command: tuple[_TemplateParts, ...] | None = None
        if command is not None:
            self._command = tuple(self._validate_command(command))
        self.validated: dict[str, str] | None = None
        self.last_rejection: str | None = None
        self.rejected: int = 0

    def _validate_command(self, argv: Sequence[str]) -> list[_TemplateParts]:
        """Validate a command template list and return its parsed parts."""
        if isinstance(argv, (str, bytes)):
            raise ValueError("command must be a sequence of strings, not a single string")
        try:
            args = list(argv)
        except TypeError as exc:
            raise ValueError("command must be a sequence of strings") from exc
        declared = frozenset(self._accept)
        parsed: list[_TemplateParts] = []
        for index, arg in enumerate(args):
            if not isinstance(arg, str):
                raise ValueError(f"command argument {index} must be a string")
            parts = _parse_template(arg, declared, what=f"command argument {index}")
            parsed.append(parts)
        return parsed

    def _validate_peer_params(self, offer: Offer) -> dict[str, str] | None:
        """Return the validated declared-key map, or ``None`` on a rule failure."""
        raw = offer.peer_params
        if self._strict:
            if not isinstance(raw, Mapping):
                self.last_rejection = "peer params are not a map"
                return None
            for raw_key in raw:
                if isinstance(raw_key, str) and (raw_key.startswith("zs.") or raw_key in self._accept):
                    continue
                if isinstance(raw_key, str) and _is_param_key(raw_key):
                    self.last_rejection = f"undeclared param {raw_key!r} not accepted"
                else:
                    self.last_rejection = "undeclared param with an invalid key not accepted"
                return None
        if not self._accept:
            return {}
        if not isinstance(raw, Mapping):
            self.last_rejection = "peer params are not a map"
            return None
        values: dict[str, str] = {}
        for key, pattern in self._accept.items():
            value = raw[key] if key in raw else ""
            if not isinstance(value, str) or not _valid_peer_value(value) or pattern.fullmatch(value) is None:
                self.last_rejection = f"param {key!r} not accepted"
                return None
            values[key] = value
        return values

    def _evaluate(self, offer: Offer) -> Accept | None:
        """Return an :class:`Accept` when the offer passes, else ``None``."""
        values = self._validate_peer_params(offer)
        if values is None:
            return None

        rendered_reply: dict[str, str] | None = None
        if self._reply:
            rendered = {key: _render_parts(parts, values) for key, parts in self._reply.items()}
            try:
                _build_decision_body("accept", reply=rendered)
            except ValueError:
                self.last_rejection = "rendered reply is over the body cap"
                return None
            rendered_reply = rendered

        self.validated = values
        return Accept(reply=rendered_reply)

    def decide(self, offer: Offer) -> Accept | Reject:
        """Decide *offer* from its ``peer_params``; never raises per peer.

        Returns :class:`Accept` (without a reply map when none is configured)
        on success, recording the validated map on :attr:`validated`, or
        :class:`Reject` with the fixed message and no ``retry_after``,
        incrementing :attr:`rejected` and recording the reason (fixed text
        naming only declared keys, never peer values) on
        :attr:`last_rejection`.  Unexpected shapes or exceptions while reading
        the untrusted peer map fail closed as a rejection.
        """
        try:
            decision = self._evaluate(offer)
        except Exception:
            self.last_rejection = "peer params could not be read"
            decision = None
        if decision is not None:
            return decision
        self.rejected += 1
        return Reject(_REJECT_MESSAGE)

    def render_command(self) -> list[str]:
        """Render the policy's command template from :attr:`validated` only.

        The template validated at construction is always the one rendered.
        Escapes ``$${`` are expanded even when no accept rules are declared.

        Raises:
            RuntimeError: No accepted decision has been recorded yet and the
                policy has accept rules (without accept rules rendering only
                expands ``$${`` escapes).
            ValueError: No command was configured on this policy.
        """
        if self.validated is None and self._accept:
            raise RuntimeError("no accepted decision is available to render the command")
        if self._command is None:
            raise ValueError("no command is configured on this policy")
        # With no declared keys there are no placeholders (construction already
        # rejected any), so only the literal '$${' escapes are expanded.
        values = self.validated if self.validated is not None else {}
        return [_render_parts(parts, values) for parts in self._command]
