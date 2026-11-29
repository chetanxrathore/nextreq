"""The shape of the public API: what must stay in step with what.

These tests run no requests. They compare things that are written twice and
are easy to change in one place only: the two clients, the type stubs and the
compiled extension, the export lists and the modules behind them.
"""

from __future__ import annotations

import ast
import inspect
from pathlib import Path
from typing import Any

import pytest

import nextreq
from nextreq import AsyncClient, Client, _nextreq, exceptions, testing

PACKAGE = Path(nextreq.__file__).parent


def shape(function: Any) -> list[tuple[str, str, Any]]:
    """The parameters of a callable: name, kind, and the default if it is a plain value."""
    described = []
    for parameter in inspect.signature(function).parameters.values():
        default = parameter.default
        if default is not inspect.Parameter.empty and not isinstance(
            default, (int, float, str, bool, type(None))
        ):
            default = type(default).__name__  # an object: compare what kind it is
        described.append((parameter.name, parameter.kind.name, default))
    return described


def public(cls: type) -> dict[str, Any]:
    return {name: member for name, member in inspect.getmembers(cls) if not name.startswith("_")}


# -- the two clients -----------------------------------------------------------

#: What only one of the clients has, and why that is right.
ONLY_SYNC = {"close"}  # AsyncClient closes with `aclose`
ONLY_ASYNC = {"aclose", "gather"}  # `gather` needs an event loop


def test_the_clients_have_the_same_public_names() -> None:
    sync, awaited = public(Client), public(AsyncClient)
    assert set(sync) - set(awaited) == ONLY_SYNC
    assert set(awaited) - set(sync) == ONLY_ASYNC


def test_the_clients_take_the_same_options() -> None:
    assert shape(Client.__init__) == shape(AsyncClient.__init__)


@pytest.mark.parametrize("name", sorted(set(public(Client)) & set(public(AsyncClient))))
def test_a_method_has_the_same_parameters_on_both_clients(name: str) -> None:
    sync, awaited = getattr(Client, name), getattr(AsyncClient, name)
    if isinstance(sync, property):
        assert isinstance(awaited, property), f"{name} is a property on one client only"
        return
    assert shape(sync) == shape(awaited)


#: The pipeline, written once per client. A change to one copy that adds or
#: renames a parameter has to be made to the other.
PIPELINE = [
    "_exchange",
    "_deliver",
    "_join",
    "_refresh_later",
    "_refresh",
    "_exchange_authed",
    "_send_following",
    "_send_retrying",
    "_dispatch",
    "_request",
    "_authed_handshake",
]


@pytest.mark.parametrize("name", PIPELINE)
def test_a_pipeline_step_has_the_same_parameters_on_both_clients(name: str) -> None:
    assert [p[0] for p in shape(getattr(Client, name))] == [
        p[0] for p in shape(getattr(AsyncClient, name))
    ]


@pytest.mark.parametrize("name", PIPELINE)
def test_a_pipeline_step_is_a_coroutine_on_the_async_client_only(name: str) -> None:
    assert not inspect.iscoroutinefunction(getattr(Client, name))
    # `_refresh_later` only starts the background check; the check itself awaits.
    expected = name != "_refresh_later"
    assert inspect.iscoroutinefunction(getattr(AsyncClient, name)) is expected


def test_the_module_helpers_cover_every_request_method() -> None:
    for name in ("request", "get", "post", "put", "patch", "delete", "head", "options"):
        assert callable(getattr(nextreq, name)), name
        assert name in nextreq.__all__
    for name in ("stream", "download", "gather"):
        assert callable(getattr(nextreq, name)) and name in nextreq.__all__


# -- the export lists ----------------------------------------------------------


def test_everything_exported_exists_and_is_documented() -> None:
    assert len(set(nextreq.__all__)) == len(nextreq.__all__), "a name is listed twice"
    for name in nextreq.__all__:
        value = getattr(nextreq, name)  # raises if the list names something missing
        if isinstance(value, (str, bool, int)):
            continue  # a constant, such as __version__
        assert (value.__doc__ or "").strip(), f"nextreq.{name} has no docstring"


def test_every_exception_is_exported_and_belongs_to_the_hierarchy() -> None:
    for name in exceptions.__all__:
        error = getattr(exceptions, name)
        assert issubclass(error, nextreq.NextReqError), name
        assert getattr(nextreq, name) is error, f"{name} is not exported from nextreq"
        assert name in nextreq.__all__, name
    defined = {
        name
        for name, value in vars(exceptions).items()
        if inspect.isclass(value) and value.__module__ == exceptions.__name__
    }
    assert defined == set(exceptions.__all__), "an exception class is missing from __all__"


def test_the_testing_module_exports_what_it_lists() -> None:
    for name in testing.__all__:
        assert (getattr(testing, name).__doc__ or "").strip(), name


def test_public_methods_are_documented() -> None:
    missing = []
    for cls in (
        Client,
        AsyncClient,
        nextreq.Request,
        nextreq.Response,
        nextreq.URL,
        nextreq.Headers,
        nextreq.Cookies,
        nextreq.Cache,
        nextreq.Cassette,
        nextreq.CircuitBreaker,
        nextreq.RateLimit,
        nextreq.MockTransport,
        nextreq.OAuth2ClientCredentials,
        nextreq.WebSocket,
        nextreq.SyncWebSocket,
    ):
        for name, member in public(cls).items():
            target = member.fget if isinstance(member, property) else member
            if callable(target) and not (inspect.getdoc(target) or "").strip():
                missing.append(f"{cls.__name__}.{name}")
    assert missing == []


# -- the type stubs and the compiled extension ---------------------------------


def stub_names() -> dict[str, Any]:
    """Top-level names of ``_nextreq.pyi``: classes map to their members."""
    tree = ast.parse((PACKAGE / "_nextreq.pyi").read_text(encoding="utf-8"))
    names: dict[str, Any] = {}
    for node in tree.body:
        if isinstance(node, ast.ClassDef):
            members: dict[str, Any] = {}
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    members[item.name] = item
                elif isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name):
                    members[item.target.id] = None
            names[node.name] = members
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            names[node.name] = node
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names[node.target.id] = None
    return names


def declared(node: ast.FunctionDef | ast.AsyncFunctionDef) -> list[str]:
    arguments = node.args
    names = [a.arg for a in (*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs)]
    return [name for name in names if name not in ("self", "cls")]


def actual(function: Any) -> list[str] | None:
    try:
        signature = inspect.signature(function)
    except (TypeError, ValueError):
        return None  # the extension gave this one no signature to read
    return [name for name in signature.parameters if name not in ("self", "cls")]


def test_the_stubs_name_what_the_extension_has() -> None:
    stub = set(stub_names())
    extension = {name for name in dir(_nextreq) if not name.startswith("_")}
    assert extension - stub == set(), "the extension exports something the stubs do not declare"
    assert stub - extension - {"__version__"} == set(), "the stubs declare something that is gone"


def test_the_stubs_declare_the_members_of_each_class() -> None:
    problems = []
    for name, members in stub_names().items():
        if not isinstance(members, dict):
            continue
        cls = getattr(_nextreq, name)
        have = {member for member in dir(cls) if not member.startswith("_")}
        want = {member for member in members if not member.startswith("_")}
        if have != want:
            problems.append((name, sorted(have - want), sorted(want - have)))
    assert problems == []


def test_the_stubs_give_each_function_its_real_parameters() -> None:
    problems = []
    checked = 0
    for name, value in stub_names().items():
        target = getattr(_nextreq, name, None)
        if isinstance(value, dict):
            for member, node in value.items():
                if node is None:
                    continue
                if member == "__init__":
                    real = actual(target)  # a class shows its constructor's parameters
                elif member.startswith("__"):
                    continue
                else:
                    real = actual(getattr(target, member))
                if real is None or real == ["args", "kwargs"]:
                    continue  # no signature, or a constructor that sorts its arguments itself
                checked += 1
                if real != declared(node):
                    problems.append((f"{name}.{member}", real, declared(node)))
        elif value is not None:
            real = actual(target)
            if real is None:
                continue
            checked += 1
            if real != declared(value):
                problems.append((name, real, declared(value)))
    assert problems == []
    assert checked > 40  # the comparison found the functions; it did not pass by skipping them
