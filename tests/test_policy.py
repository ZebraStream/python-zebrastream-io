# SPDX-License-Identifier: MIT
"""Offline tests for the declarative :class:`ParamPolicy`."""

from __future__ import annotations

import os
import time
from collections.abc import Mapping
from typing import Any

import pytest

from zebrastream.io._core import Accept, Reject
from zebrastream.io._policy import ParamPolicy


class _FakeOffer:
    """Minimal offer stand-in exposing only ``peer_params``."""

    def __init__(self, peer_params: object = None) -> None:
        self._peer_params: object = {} if peer_params is None else peer_params

    @property
    def peer_params(self) -> object:
        return self._peer_params


class _RaisingOffer:
    """An offer whose ``peer_params`` access raises."""

    @property
    def peer_params(self) -> object:
        raise RuntimeError("peer_params failed")


def _offer(params: object = None) -> Any:
    return _FakeOffer(params)


def test_config_key_error_uses_section_label() -> None:
    with pytest.raises(ValueError, match=r"accept key 'Bad' is invalid"):
        ParamPolicy(accept={"Bad": "x"})
    with pytest.raises(ValueError, match=r"reply key 'Bad' is invalid"):
        ParamPolicy(reply={"Bad": "x"})
    with pytest.raises(ValueError, match=r"accept key 'zs\.x' uses the reserved 'zs\.' prefix"):
        ParamPolicy(accept={"zs.x": "x"})


def test_accept_reject_matrix() -> None:
    policy = ParamPolicy(accept={"proto": r"job/\d+"})
    assert policy.decide(_offer({"proto": "job/1"})) == Accept()
    assert policy.decide(_offer({"proto": "job/x"})) == Reject("params not accepted")
    assert policy.decide(_offer({})) == Reject("params not accepted")

    both = ParamPolicy(accept={"a": "x", "b": "y"})
    assert both.decide(_offer({"a": "x", "b": "y"})) == Accept()
    assert both.decide(_offer({"a": "x", "b": "z"})) == Reject("params not accepted")
    assert both.decide(_offer({"a": "x"})) == Reject("params not accepted")


@pytest.mark.parametrize("accept", [None, {}])
def test_empty_accept_accepts_anything(accept: Mapping[str, str] | None) -> None:
    policy = ParamPolicy(accept=accept)
    assert policy.decide(_offer({"anything": "x" * 5000})) == Accept()
    assert policy.validated == {}
    assert policy.rejected == 0


def test_missing_key_is_empty_string() -> None:
    policy = ParamPolicy(accept={"opt": "^(|x)$"}, reply={"was": "${opt}"})
    decision = policy.decide(_offer({}))
    assert decision == Accept(reply={"was": ""})
    assert policy.validated == {"opt": ""}
    assert policy.decide(_offer({"opt": "x"})) == Accept(reply={"was": "x"})
    assert policy.decide(_offer({"opt": "y"})) == Reject("params not accepted")


def test_undeclared_and_reserved_keys_are_ignored() -> None:
    policy = ParamPolicy(accept={"proto": "job/1"})
    peer = {"proto": "job/1", "zs.host": "evil", "zs.proto": "other", "extra": "y" * 5000}
    assert policy.decide(_offer(peer)) == Accept()
    assert policy.validated == {"proto": "job/1"}


def test_ascii_regex_does_not_match_arabic_indic_digits() -> None:
    policy = ParamPolicy(accept={"n": r"\d+"})
    assert policy.decide(_offer({"n": "123"})) == Accept()
    assert policy.decide(_offer({"n": "\u0661\u0662\u0663"})) == Reject("params not accepted")


def test_value_size_limit_is_utf8_bytes() -> None:
    policy = ParamPolicy(accept={"v": r".*"})
    assert policy.decide(_offer({"v": "x" * 4096})) == Accept()
    assert policy.decide(_offer({"v": "x" * 4097})) == Reject("params not accepted")
    assert policy.decide(_offer({"v": "\u00e9" * 2048})) == Accept()
    assert policy.decide(_offer({"v": "\u00e9" * 2049})) == Reject("params not accepted")


@pytest.mark.parametrize(
    "bad_char",
    [
        "\x00",  # NUL
        "\r",  # CR
        "\n",  # LF
        "\x1b",  # ESC
        "\u202e",  # right-to-left override (bidi)
        "\u2066",  # left-to-right isolate (bidi)
        "\ud800",  # lone high surrogate
        "\udfff",  # lone low surrogate
        "\u0085",  # NEL control
        "\u2028",  # line separator
        "\ue000",  # private use
    ],
)
def test_dropped_text_categories_rejected(bad_char: str) -> None:
    policy = ParamPolicy(accept={"v": r".*"})
    decision = policy.decide(_offer({"v": "a" + bad_char + "b"}))
    assert decision == Reject("params not accepted")
    assert decision.retry_after is None
    assert policy.rejected == 1
    assert policy.validated is None


def test_lone_surrogates_are_rejected_as_dropped_categories() -> None:
    """Lone surrogates (category Cs) are rejected before UTF-8 encoding."""
    policy = ParamPolicy(accept={"v": r".*"})
    for value in ("a\ud800b", "\udfff"):
        assert policy.decide(_offer({"v": value})) == Reject("params not accepted")
        assert policy.last_rejection == "param 'v' not accepted"


def test_hostile_maps_are_fast_and_never_raise() -> None:
    policy = ParamPolicy(accept={"x": r"a+"})
    big = {f"k{i}": "v" for i in range(10_000)}
    big["x"] = "a" * (1 << 20)  # 1 MiB declared value
    start = time.monotonic()
    decision = policy.decide(_offer(big))
    elapsed = time.monotonic() - start
    assert decision == Reject("params not accepted")
    assert elapsed < 2.0

    crowd = {f"k{i}": "v" for i in range(10_000)}
    crowd["huge"] = "z" * (1 << 20)  # 1 MiB undeclared value, ignored
    policy2 = ParamPolicy(accept={"x": "^(|a)$"})
    start = time.monotonic()
    decision2 = policy2.decide(_offer(crowd))
    elapsed2 = time.monotonic() - start
    assert decision2 == Accept()
    assert elapsed2 < 2.0


def test_command_template_rendering() -> None:
    argv = ["cmd", "/d/${name}", "$${name}", "awk", "{print $1}", "n=${n}", "a$b", "end$"]
    policy = ParamPolicy(
        accept={"name": "[a-z]+", "n": r"\d+"},
        command=argv,
    )
    assert policy.decide(_offer({"name": "abc", "n": "7"})) == Accept()
    assert policy.render_command() == [
        "cmd",
        "/d/abc",
        "${name}",
        "awk",
        "{print $1}",
        "n=7",
        "a$b",
        "end$",
    ]


def test_command_argument_with_surrogate_escaped_bytes_allowed() -> None:
    arg = os.fsdecode(b"caf\xe9.txt")
    argv = ["cat", arg]
    policy = ParamPolicy(command=argv)
    assert policy.render_command() == argv


def test_reply_template_must_still_be_utf8_encodable() -> None:
    with pytest.raises(ValueError, match="UTF-8"):
        ParamPolicy(reply={"r": os.fsdecode(b"caf\xe9")})


@pytest.mark.parametrize("bad_arg", ["${name", "${", "pre${name and more"])
def test_command_malformed_placeholder_rejected(bad_arg: str) -> None:
    with pytest.raises(ValueError):
        ParamPolicy(accept={"name": "[a-z]+"}, command=["cmd", bad_arg])


def test_command_undeclared_placeholder_rejected() -> None:
    with pytest.raises(ValueError, match=r"\$\$\{"):
        ParamPolicy(accept={"name": "[a-z]+"}, command=["cmd", "${other}"])
    with pytest.raises(ValueError, match=r"\$\$\{"):
        ParamPolicy(accept={"name": "[a-z]+"}, command=["${other}", "arg"])


def test_no_accept_still_validates_templates() -> None:
    policy = ParamPolicy(command=["cmd", "{print $1}", "a$b", "$${x}"])
    assert policy.decide(_offer({"anything": "v"})) == Accept()
    assert policy.render_command() == ["cmd", "{print $1}", "a$b", "${x}"]
    with pytest.raises(ValueError, match=r"\$\$\{"):
        ParamPolicy(command=["cmd", "${x}"])
    with pytest.raises(ValueError):
        ParamPolicy(command=["cmd", "${"])


def test_placeholder_in_program_allowed_and_rendered() -> None:
    policy = ParamPolicy(accept={"name": "[a-z]+"}, command=["${name}", "arg"])
    assert policy.decide(_offer({"name": "prog"})) == Accept()
    assert policy.render_command() == ["prog", "arg"]

    # Placeholders are also allowed in a later argument and inside a path.
    for argv in (["${name}", "arg"], ["/bin/${name}", "arg"], ["cmd", "${name}"]):
        check = ParamPolicy(accept={"name": "[a-z]+"}, command=argv)
        assert check.decide(_offer({"name": "prog"})) == Accept()
        assert check.render_command() == [arg.replace("${name}", "prog") for arg in argv]

    # Escaped ``$${`` is a literal, not a placeholder.
    escaped = ParamPolicy(accept={"name": "[a-z]+"}, command=["$${name}", "arg"])
    assert escaped.decide(_offer({"name": "prog"})) == Accept()
    assert escaped.render_command() == ["${name}", "arg"]


def test_constructor_validates_command() -> None:
    with pytest.raises(ValueError):
        ParamPolicy(accept={"v": ".*"}, command=["cmd", "${"])
    with pytest.raises(ValueError):
        ParamPolicy(accept={"v": ".*"}, command=["cmd", "${missing}"])
    policy = ParamPolicy(accept={"v": ".*"}, command=["${v}"])
    assert policy.decide(_offer({"v": "prog"})) == Accept()
    assert policy.render_command() == ["prog"]


def test_constructor_rejects_non_string_or_single_string_command() -> None:
    with pytest.raises(ValueError):
        ParamPolicy(accept={"v": ".*"}, command=["cmd", 1])  # type: ignore[list-item]
    with pytest.raises(ValueError, match="not a single string"):
        ParamPolicy(accept={"v": ".*"}, command="cmd ${v}")  # type: ignore[arg-type]


def test_reply_templates_and_escapes() -> None:
    policy = ParamPolicy(
        accept={"name": "[a-z]+", "opt": "^(|x)$"},
        reply={
            "greeting": "hi ${name}",
            "escaped": "$${name}",
            "dollar": "$1 a$b",
            "empty": "${opt}",
        },
    )
    decision = policy.decide(_offer({"name": "ada"}))
    assert decision == Accept(
        reply={
            "greeting": "hi ada",
            "escaped": "${name}",
            "dollar": "$1 a$b",
            "empty": "",
        }
    )
    assert policy.validated == {"name": "ada", "opt": ""}


def test_reply_literal_template_without_accept() -> None:
    policy = ParamPolicy(reply={"r": "$${x}"})
    assert policy.decide(_offer({"peer": "v"})) == Accept(reply={"r": "${x}"})


@pytest.mark.parametrize("template", ["${name", "x${"])
def test_reply_malformed_template_rejected(template: str) -> None:
    with pytest.raises(ValueError):
        ParamPolicy(accept={"name": "[a-z]+"}, reply={"r": template})


def test_reply_undeclared_placeholder_rejected() -> None:
    with pytest.raises(ValueError):
        ParamPolicy(accept={"name": "[a-z]+"}, reply={"r": "${other}"})
    with pytest.raises(ValueError):
        ParamPolicy(reply={"r": "${x}"})


def test_over_cap_reply_rejected() -> None:
    policy = ParamPolicy(accept={"v": r"x+"}, reply={"r": "${v}"})
    # 4090 bytes is within the per-value limit, but the reply body exceeds 4096.
    decision = policy.decide(_offer({"v": "x" * 4090}))
    assert decision == Reject("params not accepted")
    assert decision.retry_after is None
    assert policy.rejected == 1
    assert policy.validated is None
    assert policy.last_rejection == "rendered reply is over the body cap"


def test_over_cap_static_reply_rejected_at_construction() -> None:
    # Placeholders render to at least "", so this can never fit the body cap.
    with pytest.raises(ValueError, match="even with empty values"):
        ParamPolicy(reply={"r": "x" * 4096})
    # A templated reply that fits with empty values is accepted.
    policy = ParamPolicy(accept={"v": r"x+"}, reply={"r": "${v}"})
    assert policy.decide(_offer({"v": "x"})) == Accept(reply={"r": "x"})


def test_reply_at_body_cap_is_accepted() -> None:
    # ``{"reply":{"r":"<4090 x>"}}`` is 4108 bytes, over cap; 4078 bytes fits.
    policy = ParamPolicy(accept={"v": r"x+"}, reply={"r": "${v}"})
    decision = policy.decide(_offer({"v": "x" * 4078}))
    assert isinstance(decision, Accept)


@pytest.mark.parametrize(
    ("template", "expected"),
    [
        ("${v}", "-rf"),
        ("${v}/tail", "-rf/tail"),
        ("--x=${v}", "--x=-rf"),
        ("/d/${v}", "/d/-rf"),
        ("prefix${v}", "prefix-rf"),
    ],
)
def test_leading_dash_value_renders_when_regex_allows_it(template: str, expected: str) -> None:
    policy = ParamPolicy(accept={"v": ".*"}, command=["cmd", template])
    assert policy.decide(_offer({"v": "-rf"})) == Accept()
    assert policy.render_command() == ["cmd", expected]
    # The regex is the only gate: a restricting regex still rejects it.
    restricted = ParamPolicy(accept={"v": "[a-z]+"}, command=["cmd", template])
    assert restricted.decide(_offer({"v": "-rf"})) == Reject("params not accepted")


def test_leading_dash_allowed_without_command_templates() -> None:
    policy = ParamPolicy(accept={"v": ".*"})
    assert policy.decide(_offer({"v": "-rf"})) == Accept()


def test_render_command_before_accept_raises() -> None:
    policy = ParamPolicy(accept={"v": ".*"}, command=["cmd", "${v}"])
    with pytest.raises(RuntimeError):
        policy.render_command()


def test_render_command_without_accept_expands_escapes_only() -> None:
    argv = ["cmd", "$${v}", "awk", "{print $1}"]
    policy = ParamPolicy(command=argv)
    expected = ["cmd", "${v}", "awk", "{print $1}"]
    assert policy.render_command() == expected
    assert policy.decide(_offer({"anything": "v"})) == Accept()
    assert policy.validated == {}
    assert policy.render_command() == expected


def test_render_command_uses_last_accepted_map() -> None:
    argv = ["cmd", "${v}"]
    policy = ParamPolicy(accept={"v": ".*"}, command=argv)
    assert policy.decide(_offer({"v": "first"})) == Accept()
    assert policy.render_command() == ["cmd", "first"]
    assert policy.decide(_offer({"v": "second"})) == Accept()
    assert policy.render_command() == ["cmd", "second"]


def test_render_command_renders_configured_command_only() -> None:
    argv = ["cmd", "${v}", "/d/${v}"]
    policy = ParamPolicy(accept={"v": ".*"}, command=argv)
    assert policy.decide(_offer({"v": "ok"})) == Accept()
    assert policy.render_command() == ["cmd", "ok", "/d/ok"]

    # The last accepted map is used even after a later rejection.
    restricted = ParamPolicy(accept={"v": "[a-z]+"}, command=["cmd", "${v}"])
    assert restricted.decide(_offer({"v": "first"})) == Accept()
    assert restricted.decide(_offer({"v": "BAD"})) == Reject("params not accepted")
    assert restricted.render_command() == ["cmd", "first"]

    # Leading placeholders render as-is when the regex allows it.
    safe = ParamPolicy(accept={"v": ".*"}, command=["cmd", "x${v}"])
    assert safe.decide(_offer({"v": "-rf"})) == Accept()
    assert safe.render_command() == ["cmd", "x-rf"]

    no_command = ParamPolicy(accept={"v": ".*"})
    assert no_command.decide(_offer({"v": "ok"})) == Accept()
    with pytest.raises(ValueError, match="no command is configured"):
        no_command.render_command()


def test_validated_and_rejected_bookkeeping() -> None:
    policy = ParamPolicy(accept={"v": r"[a-z]+"})
    assert policy.validated is None
    assert policy.rejected == 0
    assert policy.decide(_offer({"v": "ok"})) == Accept()
    assert policy.validated == {"v": "ok"}
    assert policy.rejected == 0
    assert policy.decide(_offer({"v": "NO"})) == Reject("params not accepted")
    assert policy.rejected == 1
    assert policy.validated == {"v": "ok"}
    assert policy.decide(_offer({"v": "yes"})) == Accept()
    assert policy.validated == {"v": "yes"}
    assert policy.rejected == 1


@pytest.mark.parametrize(
    "offer",
    [
        _RaisingOffer(),
        _FakeOffer("not a mapping"),
        _FakeOffer([("v", "x")]),
        _FakeOffer({"v": 123}),
        _FakeOffer({"v": None}),
    ],
)
def test_decide_never_raises_for_peer_problems(offer: object) -> None:
    policy = ParamPolicy(accept={"v": r".*"})
    decision = policy.decide(offer)  # type: ignore[arg-type]
    assert decision == Reject("params not accepted")
    assert policy.rejected == 1
    assert policy.validated is None


def test_last_rejection_reasons_use_declared_keys_only() -> None:
    policy = ParamPolicy(accept={"v": r"[a-z]+"})
    assert policy.last_rejection is None

    assert policy.decide(_offer({"v": "BAD-VALUE"})) == Reject("params not accepted")
    assert policy.last_rejection == "param 'v' not accepted"
    assert "BAD-VALUE" not in (policy.last_rejection or "")

    assert policy.decide(_FakeOffer("not a mapping")) == Reject("params not accepted")
    assert policy.last_rejection == "peer params are not a map"

    assert policy.decide(_FakeOffer([("v", "x")])) == Reject("params not accepted")
    assert policy.last_rejection == "peer params are not a map"

    assert policy.decide(_FakeOffer({"v": 123})) == Reject("params not accepted")
    assert policy.last_rejection == "param 'v' not accepted"

    assert policy.decide(_FakeOffer({"v": "ok\x00"})) == Reject("params not accepted")
    assert policy.last_rejection == "param 'v' not accepted"

    assert policy.decide(_FakeOffer({"v": "x" * 5000})) == Reject("params not accepted")
    assert policy.last_rejection == "param 'v' not accepted"

    assert policy.decide(_RaisingOffer()) == Reject("params not accepted")  # type: ignore[arg-type]
    assert policy.last_rejection == "peer params could not be read"


@pytest.mark.parametrize(
    "key",
    ["", "Bad", "bad key", "a/b", "x" * 65, "zs.key", "zs.", 42, None],
)
def test_bad_accept_key_rejected(key: object) -> None:
    with pytest.raises(ValueError):
        ParamPolicy(accept={key: "x"})  # type: ignore[dict-item]


def test_max_length_key_allowed() -> None:
    key = "a" * 64
    policy = ParamPolicy(accept={key: "x"})
    assert policy.decide(_offer({key: "x"})) == Accept()


@pytest.mark.parametrize("pattern", ["[", "(unclosed", "*bad"])
def test_bad_accept_regex_rejected(pattern: str) -> None:
    with pytest.raises(ValueError):
        ParamPolicy(accept={"v": pattern})


def test_regex_compile_overflow_and_recursion_rejected() -> None:
    with pytest.raises(ValueError):
        ParamPolicy(accept={"v": "a{99999999999}"})
    with pytest.raises(ValueError):
        ParamPolicy(accept={"v": "(" * 1500 + "x" + ")" * 1500})


@pytest.mark.parametrize("value", [1, None, b"x", ["x"]])
def test_non_str_accept_regex_rejected(value: object) -> None:
    with pytest.raises(ValueError):
        ParamPolicy(accept={"v": value})  # type: ignore[dict-item]


@pytest.mark.parametrize("key", ["Bad", "zs.r", "", "x" * 65, "a/b", 5])
def test_bad_reply_key_rejected(key: object) -> None:
    with pytest.raises(ValueError):
        ParamPolicy(reply={key: "x"})  # type: ignore[dict-item]


@pytest.mark.parametrize("value", [1, None, b"x", ["x"]])
def test_non_str_reply_template_rejected(value: object) -> None:
    with pytest.raises(ValueError):
        ParamPolicy(reply={"r": value})  # type: ignore[dict-item]


def test_non_mapping_config_rejected() -> None:
    with pytest.raises(ValueError):
        ParamPolicy(accept=["v"])  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        ParamPolicy(reply=[("r", "x")])  # type: ignore[arg-type]


def test_strict_rejects_undeclared_keys_and_ignores_reserved() -> None:
    policy = ParamPolicy(accept={"proto": "job/1"}, strict=True)
    assert policy.decide(_offer({"proto": "job/1", "zs.host": "evil"})) == Accept()
    assert policy.decide(_offer({"proto": "job/1", "extra": "x"})) == Reject("params not accepted")
    assert policy.rejected == 1
    assert policy.last_rejection == "undeclared param 'extra' not accepted"


def test_strict_with_no_accept_rejects_every_non_reserved_key() -> None:
    policy = ParamPolicy(strict=True)
    assert policy.decide(_offer({})) == Accept()
    assert policy.decide(_offer({"zs.host": "server-owned"})) == Accept()
    assert policy.decide(_offer({"anything": "x"})) == Reject("params not accepted")
    assert policy.last_rejection == "undeclared param 'anything' not accepted"


def test_strict_last_rejection_names_valid_undeclared_key_only() -> None:
    policy = ParamPolicy(accept={"ok": "1"}, strict=True)
    decision = policy.decide(_offer({"ok": "1", "extra": "SECRET-VALUE", "second": "other-secret"}))
    assert decision == Reject("params not accepted")
    assert policy.last_rejection == "undeclared param 'extra' not accepted"
    assert "SECRET-VALUE" not in policy.last_rejection
    assert "second" not in policy.last_rejection


@pytest.mark.parametrize(
    "key",
    [
        "table\u200b",  # invisible character: not in the key grammar
        "a" * 65,  # over-long
        "bad\x1b[31mkey",
    ],
)
def test_strict_invalid_or_overlong_key_uses_fixed_text(key: str) -> None:
    policy = ParamPolicy(accept={"ok": "1"}, strict=True)
    decision = policy.decide(_offer({"ok": "1", key: "SECRET-VALUE"}))
    assert decision == Reject("params not accepted")
    assert policy.last_rejection == "undeclared param with an invalid key not accepted"
    assert "SECRET-VALUE" not in policy.last_rejection
    assert "\x1b" not in policy.last_rejection


def test_strict_requires_bool_and_is_keyword_only() -> None:
    with pytest.raises(ValueError):
        ParamPolicy(strict="yes")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        ParamPolicy({}, {}, None, True)  # type: ignore[misc]
