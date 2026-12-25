"""A loopback TCP relay for a standby's replication connection in the TXA-28 laboratory.

The standby's primary_conninfo points at the relay, which forwards to the writer.  The
lab can hold the writer-to-standby direction, so that WAL the walsender has sent does
not reach the standby, or cut the connection, so that no walsender serves the standby.
Status messages from the standby to the writer always pass.  The relay forwards bytes
only; TLS and authentication are those of the replication connection.
"""

import socket
import threading

MODES = ("pass", "hold", "cut")


class Relay:
    def __init__(self, port, target_port, *, address="127.0.0.1"):
        self.port = port
        self.target = (address, target_port)
        self.mode = "pass"
        self._closed = False
        self._sockets = set()
        self._condition = threading.Condition()
        self._listener = socket.create_server((address, port))
        threading.Thread(target=self._accept, name="relay-accept", daemon=True).start()

    def set_mode(self, mode):
        if mode not in MODES:
            raise ValueError(f"unknown relay mode {mode!r}")
        with self._condition:
            self.mode = mode
            self._condition.notify_all()
            if mode == "cut":
                for peer in tuple(self._sockets):
                    _shutdown(peer)

    def close(self):
        with self._condition:
            self._closed = True
            self._condition.notify_all()
            for peer in tuple(self._sockets):
                _shutdown(peer)
        self._listener.close()

    def _accept(self):
        while True:
            try:
                downstream, _ = self._listener.accept()
            except OSError:
                return
            with self._condition:
                refuse = self._closed or self.mode == "cut"
            if refuse:
                downstream.close()
                continue
            try:
                upstream = socket.create_connection(self.target, timeout=5)
                upstream.settimeout(None)
            except OSError:
                downstream.close()
                continue
            with self._condition:
                self._sockets.update((downstream, upstream))
            threading.Thread(target=self._pump, args=(upstream, downstream, True), daemon=True).start()
            threading.Thread(target=self._pump, args=(downstream, upstream, False), daemon=True).start()

    def _pump(self, source, sink, to_standby):
        try:
            while True:
                data = source.recv(65536)
                if not data:
                    break
                if to_standby:
                    # Data read while held stays here, so it counts as sent but not received.
                    with self._condition:
                        self._condition.wait_for(lambda: self.mode != "hold" or self._closed)
                        if self.mode == "cut" or self._closed:
                            break
                sink.sendall(data)
        except OSError:
            pass
        finally:
            with self._condition:
                self._sockets.difference_update((source, sink))
            for peer in (source, sink):
                _shutdown(peer)
                peer.close()


def _shutdown(peer):
    try:
        peer.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
