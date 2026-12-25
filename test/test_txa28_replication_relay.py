"""TXA-28, scenario O3: the relay that carries the standby's replication connection in
the laboratory.  These tests use loopback sockets only."""

import importlib.util
import pathlib
import socket
import threading
import time
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("replication_relay", ROOT / "lab" / "replication_relay.py")
relay_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(relay_module)
Relay = relay_module.Relay


class Upstream:
    """A loopback server that records what it receives and can send on demand."""

    def __init__(self):
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        self.connections = []
        self.received = bytearray()
        self.accepted = threading.Event()
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                connection, _ = self.listener.accept()
            except OSError:
                return
            self.connections.append(connection)
            self.accepted.set()
            threading.Thread(target=self._read, args=(connection,), daemon=True).start()

    def _read(self, connection):
        while True:
            try:
                data = connection.recv(65536)
            except OSError:
                return
            if not data:
                return
            self.received.extend(data)

    def close(self):
        self.listener.close()
        for connection in self.connections:
            connection.close()


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def receive(connection, size, timeout):
    connection.settimeout(timeout)
    data = bytearray()
    try:
        while len(data) < size:
            chunk = connection.recv(size - len(data))
            if not chunk:
                break
            data.extend(chunk)
    except socket.timeout:
        pass
    return bytes(data)


class RelayTests(unittest.TestCase):
    def setUp(self):
        self.upstream = Upstream()
        self.relay = Relay(free_port(), self.upstream.port)
        self.addCleanup(self.upstream.close)
        self.addCleanup(self.relay.close)

    def connect(self):
        client = socket.create_connection(("127.0.0.1", self.relay.port), timeout=5)
        self.addCleanup(client.close)
        self.assertTrue(self.upstream.accepted.wait(5))
        self.upstream.accepted.clear()
        return client, self.upstream.connections[-1]

    def test_passes_both_directions(self):
        client, server = self.connect()
        client.sendall(b"status")
        server.sendall(b"wal-1")
        self.assertEqual(b"wal-1", receive(client, 5, 5))
        deadline = time.monotonic() + 5
        while bytes(self.upstream.received) != b"status" and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(b"status", bytes(self.upstream.received))

    def test_hold_delays_only_the_writer_to_standby_direction(self):
        client, server = self.connect()
        self.relay.set_mode("hold")
        server.sendall(b"wal-2")
        self.assertEqual(b"", receive(client, 5, 0.3))
        client.sendall(b"reply")
        deadline = time.monotonic() + 5
        while bytes(self.upstream.received) != b"reply" and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(b"reply", bytes(self.upstream.received))
        self.relay.set_mode("pass")
        self.assertEqual(b"wal-2", receive(client, 5, 5))

    def test_cut_closes_connections_and_refuses_new_ones(self):
        client, _ = self.connect()
        self.relay.set_mode("cut")
        self.assertEqual(b"", receive(client, 1, 5))
        refused = socket.create_connection(("127.0.0.1", self.relay.port), timeout=5)
        self.addCleanup(refused.close)
        self.assertEqual(b"", receive(refused, 1, 5))
        self.assertFalse(self.upstream.accepted.wait(0.3))
        self.relay.set_mode("pass")
        self.connect()

    def test_modes_are_checked(self):
        with self.assertRaises(ValueError):
            self.relay.set_mode("drop")
        self.assertEqual("pass", self.relay.mode)


if __name__ == "__main__":
    unittest.main()
