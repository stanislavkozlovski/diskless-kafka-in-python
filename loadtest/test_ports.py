from __future__ import annotations

import unittest

from loadtest.ports import (
    release_port_reservations,
    reserve_tcp_port,
    reserve_tcp_ports,
)


class PortReservationTest(unittest.TestCase):
    def test_reserve_tcp_ports_returns_unique_ports(self) -> None:
        seed = reserve_tcp_port()
        start_port = seed.port
        seed.release()

        reservations = reserve_tcp_ports(3, start_port=start_port)
        try:
            ports = [reservation.port for reservation in reservations]
            self.assertEqual(3, len(ports))
            self.assertEqual(3, len(set(ports)))
            self.assertEqual(ports, sorted(ports))
            self.assertGreaterEqual(ports[0], start_port)
        finally:
            release_port_reservations(reservations)

    def test_reserve_tcp_ports_skips_occupied_ports(self) -> None:
        occupied = reserve_tcp_port()
        reservations: list = []
        try:
            reservations = reserve_tcp_ports(2, start_port=occupied.port)
            ports = [reservation.port for reservation in reservations]
            self.assertNotIn(occupied.port, ports)
            self.assertGreater(ports[0], occupied.port)
        finally:
            release_port_reservations(reservations)
            occupied.release()

    def test_released_port_can_be_reserved_again(self) -> None:
        reservation = reserve_tcp_port()
        port = reservation.port
        reservation.release()

        reused = reserve_tcp_port(port=port)
        try:
            self.assertEqual(port, reused.port)
        finally:
            reused.release()


if __name__ == "__main__":
    unittest.main()
