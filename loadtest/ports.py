from __future__ import annotations

from dataclasses import dataclass, field
import errno
import socket


class PortReservationError(RuntimeError):
    """Raised when the harness cannot reserve the requested TCP ports."""


@dataclass(slots=True)
class ReservedPort:
    host: str
    port: int
    _socket: socket.socket = field(repr=False)

    def fileno(self) -> int:
        return self._socket.fileno()

    def close(self) -> None:
        if self._socket.fileno() == -1:
            return
        self._socket.close()

    def release(self) -> None:
        self.close()

    def to_dict(self) -> dict[str, object]:
        return {
            "host": self.host,
            "port": self.port,
        }

    def __enter__(self) -> "ReservedPort":
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        del exc_type
        del exc
        del tb
        self.release()


def reserve_tcp_port(*, host: str = "127.0.0.1", port: int | None = None) -> ReservedPort:
    bind_port = 0 if port is None else port
    listener = _bind_listener(host, bind_port)
    reserved_port = int(listener.getsockname()[1])
    return ReservedPort(host=host, port=reserved_port, _socket=listener)


def reserve_tcp_ports(
    count: int,
    *,
    host: str = "127.0.0.1",
    start_port: int | None = None,
) -> list[ReservedPort]:
    if count <= 0:
        raise ValueError("count must be >= 1")

    reservations: list[ReservedPort] = []
    if start_port is None:
        for _ in range(count):
            reservations.append(reserve_tcp_port(host=host))
        return reservations

    candidate = start_port
    while len(reservations) < count:
        if candidate > 65_535:
            release_port_reservations(reservations)
            raise PortReservationError(
                f"unable to reserve {count} TCP ports from {host}:{start_port}"
            )
        try:
            reservation = reserve_tcp_port(host=host, port=candidate)
        except OSError as exc:
            if _is_port_conflict(exc):
                candidate += 1
                continue
            release_port_reservations(reservations)
            raise
        reservations.append(reservation)
        candidate = reservation.port + 1
    return reservations


def release_port_reservations(reservations: list[ReservedPort]) -> None:
    for reservation in reversed(reservations):
        reservation.release()


def _bind_listener(host: str, port: int) -> socket.socket:
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        listener.bind((host, port))
        listener.listen()
    except Exception:
        listener.close()
        raise
    return listener


def _is_port_conflict(exc: OSError) -> bool:
    return exc.errno == errno.EADDRINUSE


__all__ = [
    "PortReservationError",
    "ReservedPort",
    "release_port_reservations",
    "reserve_tcp_port",
    "reserve_tcp_ports",
]
