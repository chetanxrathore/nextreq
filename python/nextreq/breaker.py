"""Circuit breaking: ``CircuitBreaker`` and the ``circuit_breaker=`` client option."""

from __future__ import annotations

import math
import threading
import time
from collections.abc import Callable, Iterable
from typing import Final, Literal, Union

from .exceptions import (
    CircuitOpen,
    ConnectTimeout,
    NetworkError,
    ProxyError,
    ReadTimeout,
    RemoteProtocolError,
    TotalTimeout,
    WriteTimeout,
)
from .models import _DEFAULT_PORTS, URL, Request, URLTypes

__all__ = ["CircuitBreaker", "CircuitBreakerTypes", "CircuitState"]

CircuitState = Literal["closed", "open", "half-open"]
ChangeCallback = Callable[[str, CircuitState], object]

#: ``(scheme, host, port)``: each of them has a circuit of its own.
_Origin = tuple[str, str, Union[int, None]]

#: Failures that say the host is in trouble. A request that failed on this
#: side (a bad URL, no free connection slot) says nothing about the host.
FAILURES: Final = (
    NetworkError,
    ConnectTimeout,
    ReadTimeout,
    WriteTimeout,
    TotalTimeout,
    RemoteProtocolError,
    ProxyError,
)
DEFAULT_STATUSES: Final = frozenset({500, 502, 503, 504})


def _label(origin: _Origin) -> str:
    scheme, host, port = origin
    if ":" in host:
        host = f"[{host}]"  # an IPv6 address
    if port is None or _DEFAULT_PORTS.get(scheme) == port:
        return f"{scheme}://{host}"
    return f"{scheme}://{host}:{port}"


class _Circuit:
    """The failures of one origin. A closed circuit without failures has none."""

    __slots__ = ("announced", "failures", "opened_at", "trial")

    def __init__(self) -> None:
        self.failures = 0
        #: When the circuit opened; ``None`` while it is closed.
        self.opened_at: float | None = None
        #: When the request that tries the host again was let through.
        self.trial: float | None = None
        #: The last state that ``on_change`` was told about.
        self.announced: CircuitState = "closed"


class CircuitBreaker:
    """Stop sending requests to a host that keeps failing.

    ::

        breaker = nextreq.CircuitBreaker(failures=5, reset_after=30)
        client = nextreq.Client(circuit_breaker=breaker)

    Every host (scheme, name and port) has a circuit of its own:

    * **closed** - requests are sent. ``failures`` failures in a row open it.
    * **open** - requests raise :class:`CircuitOpen` at once, without using
      the network, for ``reset_after`` seconds.
    * **half-open** - one request is let through to try the host. If it
      succeeds the circuit closes; if it fails the circuit opens again.

    A failure is a connection that could not be made or broke, a timeout, or
    a response with one of ``statuses``. Any other response is a success and
    starts the count again. Each request sent counts, including every retry.

    One ``CircuitBreaker`` can be given to several clients, sync or async, in
    any number of threads; they then share what they learn about a host.

    Args:
        failures: failures in a row that open a circuit.
        reset_after: seconds a circuit stays open before the host is tried.
        statuses: response statuses that count as a failure. Pass ``()`` to
            count only requests that got no response.
        on_change: called with ``(origin, state)`` when a circuit changes,
            e.g. ``("https://api.example.com", "open")``.
    """

    __slots__ = (
        "_circuits",
        "_clock",
        "_lock",
        "_on_change",
        "failures",
        "reset_after",
        "statuses",
    )

    def __init__(
        self,
        failures: int = 5,
        *,
        reset_after: float = 30.0,
        statuses: Iterable[int] = DEFAULT_STATUSES,
        on_change: ChangeCallback | None = None,
    ) -> None:
        if isinstance(failures, bool) or not isinstance(failures, int) or failures < 1:
            raise ValueError("failures must be an integer >= 1")
        if isinstance(reset_after, bool) or not (math.isfinite(reset_after) and reset_after > 0):
            raise ValueError("reset_after must be a positive number of seconds")
        if isinstance(statuses, (str, bytes, int)):
            raise TypeError("statuses must be an iterable of status codes")
        self.failures: Final = failures
        self.reset_after: Final = float(reset_after)
        self.statuses: Final = frozenset(int(status) for status in statuses)
        self._on_change = on_change
        self._clock: Callable[[], float] = time.monotonic
        self._lock = threading.Lock()
        # Only origins that are failing are in here, so that a client which
        # talks to many hosts does not collect an entry for each of them.
        self._circuits: dict[_Origin, _Circuit] = {}

    # -- looking at it ----------------------------------------------------

    def state(self, url: URLTypes) -> CircuitState:
        """The state of the circuit that requests to ``url`` go through."""
        origin = URL(url).origin
        with self._lock:
            circuit = self._circuits.get(origin)
            if circuit is None or circuit.opened_at is None:
                return "closed"
            if self._clock() - circuit.opened_at < self.reset_after:
                return "open"
            return "half-open"

    def reset(self, url: URLTypes | None = None) -> None:
        """Close the circuit for ``url``, or every circuit, and forget the failures."""
        closed: list[_Origin] = []
        with self._lock:
            origins = list(self._circuits) if url is None else [URL(url).origin]
            for origin in origins:
                circuit = self._circuits.pop(origin, None)
                if circuit is not None and circuit.announced != "closed":
                    closed.append(origin)
        for origin in closed:
            self._announce(origin, "closed")

    def __repr__(self) -> str:
        return f"CircuitBreaker(failures={self.failures}, reset_after={self.reset_after:g})"

    # -- used by the clients ----------------------------------------------

    def _check(self, request: Request) -> None:
        """Raise :class:`CircuitOpen` if a request would be refused now."""
        if self._circuits:  # empty while no host is failing: the usual case
            self._admit(request, request.url.origin, False)

    def _enter(self, request: Request) -> bool:
        """Let a request through, or raise :class:`CircuitOpen`.

        Returns whether it is the one request that tries a host again after
        its circuit was open. That goes back to :meth:`_settle` when the
        request is over, however it ends.
        """
        if not self._circuits:
            return False  # the origin is not even worked out while all is well
        return self._admit(request, request.url.origin, True)

    def _admit(self, request: Request, origin: _Origin, claim: bool) -> bool:
        """Whether the request is the one that tries the host again."""
        half_open = False
        with self._lock:
            circuit = self._circuits.get(origin)
            if circuit is None or circuit.opened_at is None:
                return False
            now = self._clock()
            wait = circuit.opened_at + self.reset_after - now
            trying = False
            if wait <= 0:
                # Half-open. A trial that never reported back (it should not
                # happen) stops counting after another `reset_after`.
                trying = circuit.trial is not None and now - circuit.trial < self.reset_after
                if not trying:
                    if not claim:
                        return False
                    circuit.trial = now
                    half_open = circuit.announced != "half-open"
                    circuit.announced = "half-open"
            failures = circuit.failures
        if wait <= 0 and not trying:
            if half_open:
                self._announce(origin, "half-open")
            return True
        label = _label(origin)
        if trying:
            raise CircuitOpen(
                f"the circuit for {label} is half-open: another request is trying the host",
                request=request,
                origin=label,
                retry_after=0.0,
            )
        raise CircuitOpen(
            f"the circuit for {label} is open after {failures} failures in a row; "
            f"the host is tried again in {wait:.1f}s",
            request=request,
            origin=label,
            retry_after=wait,
        )

    def _settle(self, request: Request, trial: bool, failed: bool | None) -> None:
        """Take in how a request ended; ``None`` when that says nothing about the host."""
        if not failed and not trial and not self._circuits:
            return  # a success, and nothing is failing: nothing to update
        origin = request.url.origin
        change: CircuitState | None = None
        with self._lock:
            circuit = self._circuits.get(origin)
            on_trial = trial and circuit is not None and circuit.opened_at is not None
            if failed is None:
                if on_trial and circuit is not None:
                    circuit.trial = None  # the next request may try instead
            elif not failed:
                if circuit is None:
                    pass
                elif circuit.opened_at is None:
                    del self._circuits[origin]  # the count starts again
                elif on_trial:
                    del self._circuits[origin]
                    change = "closed"
                # Otherwise an answer to a request that was sent before the
                # circuit opened: the trial decides, not a late success.
            else:
                if circuit is None:
                    circuit = self._circuits[origin] = _Circuit()
                if on_trial:
                    circuit.opened_at = self._clock()
                    circuit.trial = None
                    circuit.announced = change = "open"
                elif circuit.opened_at is None:
                    circuit.failures += 1
                    if circuit.failures >= self.failures:
                        circuit.opened_at = self._clock()
                        circuit.announced = change = "open"
        if change is not None:
            self._announce(origin, change)

    def _announce(self, origin: _Origin, state: CircuitState) -> None:
        if self._on_change is not None:
            self._on_change(_label(origin), state)


CircuitBreakerTypes = Union[bool, CircuitBreaker, None]


def coerce_circuit_breaker(value: CircuitBreakerTypes) -> CircuitBreaker | None:
    """``True`` means the default breaker; ``None`` or ``False`` means none."""
    if value is None or value is False:
        return None
    if value is True:
        return CircuitBreaker()
    if isinstance(value, CircuitBreaker):
        return value
    raise TypeError("circuit_breaker must be True or a CircuitBreaker")
