"""TXA-61: the relay that exchanges the backends of two client connections.  Plain sockets stand in for
the clients and for the server; no PostgreSQL is needed."""

import socket
import struct
import sys
import unittest
from pathlib import Path
from threading import Thread

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lab"))
from statement_relay import Relay, frames, statement_of  # noqa: E402

READY = b"Z" + struct.pack("!I", 5) + b"I"


def message(kind, text):
    body = text.encode() + b"\0"
    return kind + struct.pack("!I", len(body) + 4) + body


class Server:
    """Answers every statement of a connection with the number of that connection and the statement."""

    def __init__(self, test):
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.port, self.received = self._listener.getsockname()[1], []
        test.addCleanup(self._listener.close)
        Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        number = 0
        while True:
            try:
                connection, _ = self._listener.accept()
            except OSError:
                return
            number += 1
            Thread(target=self._serve, args=(connection, number), daemon=True).start()

    def _serve(self, connection, number):
        with connection:
            connection.recv(8)  # The start-up message of the stand-in client.
            connection.sendall(READY)
            rest = b""
            while data := connection.recv(4096):
                found, rest = frames(rest + data)
                for frame in found:
                    self.received.append((number, statement_of(frame)))
                    connection.sendall(message(b"D", f"{number}:{statement_of(frame)}") + READY)
            self.received.append((number, None))


class Client:
    def __init__(self, test, port):
        self._socket = socket.create_connection(("127.0.0.1", port), timeout=10)
        test.addCleanup(self._socket.close)
        self.fileno, self._rest = self._socket.fileno, b""
        self._socket.sendall(struct.pack("!II", 8, 196608))
        self.answer()

    def answer(self):
        """The text of the data in the next answer, or None when the connection ended instead."""
        found = []
        while not any(frame[:1] == b"Z" for frame in found):
            data = self._socket.recv(4096)
            if not data:
                return None
            more, self._rest = frames(self._rest + data)
            found += more
        return "".join(frame[5:-1].decode() for frame in found if frame[:1] == b"D")

    def ask(self, text):
        self._socket.sendall(message(b"Q", text))
        return self.answer()


class RelayTests(unittest.TestCase):
    def setUp(self):
        self.server, self.relay = Server(self), Relay()
        self.addCleanup(self.relay.close)
        port = self.relay.listen(self.server.port)
        self.client, self.donor = Client(self, port), Client(self, port)
        self.own, self.other = self.relay.link(self.client), self.relay.link(self.donor)

    def exchange(self, _):
        self.relay.exchange(self.own, self.other)

    def test_every_statement_is_forwarded_unchanged(self):
        self.assertEqual(("1:SELECT 1", "2:SELECT 2", "1:SELECT 3"), (
            self.client.ask("SELECT 1"), self.donor.ask("SELECT 2"), self.client.ask("SELECT 3")))

    def test_an_exchange_happens_before_the_chosen_statement_and_holds(self):
        self.relay.before(self.own, "COMMIT", self.exchange)
        self.assertEqual("1:SELECT txanchor.arm('r')", self.client.ask("SELECT txanchor.arm('r')"))
        self.assertEqual("2:COMMIT", self.client.ask("COMMIT"))
        self.assertEqual("2:SELECT take", self.client.ask("SELECT take"))
        # The backend that the client had now belongs to the other connection.
        self.assertEqual("1:ROLLBACK", self.donor.ask("ROLLBACK"))

    def test_an_exchange_for_one_statement_is_taken_back_before_the_next(self):
        self.relay.before(self.own, "WAIT FOR LSN", self.exchange)
        self.relay.before(self.own, "", self.exchange)
        self.assertEqual("2:WAIT FOR LSN '0/1'", self.client.ask("WAIT FOR\n    LSN '0/1'"))
        self.assertEqual("1:SELECT validate", self.client.ask("SELECT validate"))

    def test_the_steps_are_taken_once_and_in_their_order_after_the_skipped_statements(self):
        taken = []
        self.relay.before(self.own, "SELECT observe", taken.append, skip=1)
        self.relay.before(self.own, "COMMIT", taken.append)
        for text in ("COMMIT", "SELECT observe 1", "SELECT observe 2", "SELECT observe 3", "COMMIT", "COMMIT"):
            self.client.ask(text)
        self.assertEqual(["SELECT observe 2", "COMMIT"], taken)

    def test_a_lost_answer_ends_the_client_and_not_the_statement(self):
        self.relay.before(self.own, "INSERT", lambda _: self.relay.lose_answer(self.own))
        self.assertIsNone(self.client.ask("INSERT INTO orders"))
        self.assertIn((1, "INSERT INTO orders"), self.server.received)

    def test_the_end_of_a_client_ends_the_backend_that_it_has_then(self):
        self.relay.before(self.own, "COMMIT", self.exchange)
        self.client.ask("COMMIT")
        self.client._socket.close()
        self.assertEqual("1:ROLLBACK", self.donor.ask("ROLLBACK"))
        while (2, None) not in self.server.received:
            pass
        self.assertNotIn((1, None), self.server.received)

    def test_a_failed_step_is_reported_when_the_relay_is_closed(self):
        relay = Relay()
        client = Client(self, relay.listen(self.server.port))

        def failing(_):
            raise ValueError("no such backend")

        relay.before(relay.link(client), "BEGIN", failing)
        self.assertIsNone(client.ask("BEGIN"))
        with self.assertRaisesRegex(RuntimeError, "the relay failed"):
            relay.close()


if __name__ == "__main__":
    unittest.main()
