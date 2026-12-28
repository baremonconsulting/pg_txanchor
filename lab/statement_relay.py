"""A TCP relay in front of PostgreSQL servers, for connections without TLS.

It forwards every byte unchanged.  Before it forwards a chosen statement of a client it can exchange
the server ends of two connections, as a connection pooler does: from then on the client talks to
another backend, and nothing on its connection tells it so.  It can also lose the answer to a
statement.  The direct transport excludes such an intermediary, because it authenticates the server at
the other end of its TLS session.  The suites use the relay to show what the protected cycle decides
from the answers alone."""

import selectors
import socket
import struct
from contextlib import suppress
from threading import Lock, Thread

READY_FOR_QUERY, QUERY = b"Z", b"Q"
CHUNK = 1 << 16
# The relay reaches the servers from an address of its own, so that they can accept connections
# without TLS from it and from nobody else.
SOURCE = "127.0.0.2"


def frames(data):
    """Split messages with a type byte.  Returns the complete ones and the rest."""
    found, start = [], 0
    while len(data) - start >= 5:
        length = struct.unpack_from("!I", data, start + 1)[0]
        if len(data) - start < length + 1:
            break
        found.append(data[start:start + length + 1])
        start += length + 1
    return found, data[start:]


def statement_of(frame):
    """The text of a simple query with single spaces, or None for any other message."""
    return " ".join(frame[5:-1].decode("utf-8", "replace").split()) if frame[:1] == QUERY else None


class Link:
    """One connection of a client, and the server connection in which it ends at this moment."""

    def __init__(self, client, server):
        self.client, self.server = client, server
        self.pending, self.started = b"", False
        self.steps, self.lost, self.answer = [], False, b""


class Relay:
    def __init__(self):
        self._selector, self._lock = selectors.DefaultSelector(), Lock()
        self._listeners, self._links, self._ends = {}, {}, {}
        self._wake, self._wakes = socket.socketpair()
        self._selector.register(self._wake, selectors.EVENT_READ)
        self._stopping, self.failure = False, None
        self._thread = Thread(target=self._run, name="statement-relay", daemon=True)
        self._thread.start()

    def listen(self, upstream):
        """A loopback port whose connections end at the server port `upstream`."""
        listener = socket.create_server(("127.0.0.1", 0))
        with self._lock:
            self._listeners[listener] = upstream
            self._selector.register(listener, selectors.EVENT_READ)
        self._wakes.send(b"+")
        return listener.getsockname()[1]

    def link(self, connection):
        """The link of a client's connection, found by the client's own port."""
        with socket.fromfd(connection.fileno(), socket.AF_INET, socket.SOCK_STREAM) as client:
            port = client.getsockname()[1]
        with self._lock:
            return self._links[port]

    def before(self, link, start, action, *, skip=0):
        """Run `action(statement)` once before a statement of the client that begins with `start` is
        forwarded.  Steps of one link are taken in the order in which they were registered.

        The action runs in the thread of the relay: it must not use a connection through it."""
        with self._lock:
            link.steps.append([start, skip, action])

    def exchange(self, first, second):
        """Exchange the backends of two idle links.  Only an action may call it."""
        first.server, second.server = second.server, first.server
        self._ends[first.server], self._ends[second.server] = (first, False), (second, False)

    @staticmethod
    def lose_answer(link):
        """Let the next statement run to its end and close the client's connection instead of the answer."""
        link.lost = True

    def close(self):
        self._stopping = True
        # A thread that has failed is gone already, with its end of the pair.
        with suppress(OSError):
            self._wakes.send(b"-")
        self._thread.join(10)
        self._wakes.close()
        if self.failure is not None:
            raise RuntimeError("the relay failed") from self.failure

    def _run(self):
        try:
            while not self._stopping:
                for key, _ in self._selector.select():
                    if key.fileobj is self._wake:
                        self._wake.recv(CHUNK)
                    elif key.fileobj in self._listeners:
                        self._accept(key.fileobj)
                    elif key.fileobj in self._ends:
                        self._forward(key.fileobj)
        except Exception as error:
            self.failure = error
        finally:
            for end in (*self._listeners, *self._ends, self._wake):
                end.close()
            self._selector.close()

    def _accept(self, listener):
        client, (_, port) = listener.accept()
        server = socket.create_connection(("127.0.0.1", self._listeners[listener]), source_address=(SOURCE, 0))
        link = Link(client, server)
        for end, own in ((client, True), (server, False)):
            end.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self._ends[end] = link, own
            self._selector.register(end, selectors.EVENT_READ)
        with self._lock:
            self._links[port] = link

    def _forward(self, end):
        link, from_client = self._ends[end]
        try:
            data = end.recv(CHUNK)
        except ConnectionError:
            data = b""
        try:
            if not data:
                self._end(link)
            elif from_client:
                self._to_server(link, data)
            else:
                self._to_client(link, data)
        except ConnectionError:
            self._end(link)

    def _end(self, link):
        for end in (link.client, link.server):
            if self._ends.pop(end, None) is not None:
                self._selector.unregister(end)
                end.close()

    def _to_server(self, link, data):
        link.pending += data
        if not link.started:
            # The start-up message has no type byte.
            if len(link.pending) < 4 or len(link.pending) < struct.unpack_from("!I", link.pending)[0]:
                return
            length = struct.unpack_from("!I", link.pending)[0]
            link.server.sendall(link.pending[:length])
            link.pending, link.started = link.pending[length:], True
        found, link.pending = frames(link.pending)
        for frame in found:
            self._take_step(link, statement_of(frame))
            link.server.sendall(frame)

    def _take_step(self, link, statement):
        with self._lock:
            step = link.steps[0] if link.steps else None
            if statement is None or step is None or not statement.startswith(step[0]):
                return
            if step[1]:
                step[1] -= 1
                return
            link.steps.pop(0)
        step[2](statement)

    def _to_client(self, link, data):
        if not link.lost:
            link.client.sendall(data)
            return
        found, link.answer = frames(link.answer + data)
        if any(frame[:1] == READY_FOR_QUERY for frame in found):
            self._end(link)
