import selectors
import socket
import threading

import pytest

from core.raw_socket_proxy import RawSocketProxy


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class EchoServer:


    def __init__(self, tag):
        self.tag = tag
        self.port = free_port()
        self.connections = 0
        self._srv = socket.socket()
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", self.port))
        self._srv.listen(16)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        while not self._stop.is_set():
            try:
                conn, _ = self._srv.accept()
            except OSError:
                return
            self.connections += 1
            threading.Thread(target=self._echo, args=(conn,), daemon=True).start()

    def _echo(self, conn):
        conn.settimeout(5)
        try:
            while True:
                data = conn.recv(4096)
                if not data:
                    break
                conn.sendall(f"[{self.tag}]".encode() + data)
        except OSError:
            pass
        finally:
            conn.close()

    def close(self):
        self._stop.set()
        self._srv.close()


@pytest.fixture
def servers():
    svrs = [EchoServer(f"b{i}") for i in range(2)]
    yield svrs
    for s in svrs:
        s.close()


@pytest.fixture
def proxy(servers):
    import time

    p = RawSocketProxy("127.0.0.1", free_port(),
                       [("127.0.0.1", s.port) for s in servers])
    threading.Thread(target=p.serve_forever, daemon=True).start()
    for _ in range(50):
        try:
            socket.create_connection(("127.0.0.1", p.listen_port), timeout=0.2).close()
            break
        except OSError:
            time.sleep(0.05)
    yield p


def _roundtrip(port, payload):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as c:
        c.sendall(payload)
        got = c.recv(4096)
    return got


def test_default_selector_is_real_epoll_on_linux():

    if not hasattr(selectors, "EpollSelector"):
        pytest.skip("epoll is Linux-only")
    p = RawSocketProxy("127.0.0.1", free_port(), [("127.0.0.1", 1)])
    assert isinstance(p.sel, selectors.EpollSelector)
    p.sel.close()


def test_bytes_are_proxied_round_trip(proxy):
    out = _roundtrip(proxy.listen_port, b"hello-l4")
    assert b"hello-l4" in out
    assert out.startswith(b"[b") and b"]" in out


def test_many_connections_all_succeed(proxy, servers):
    oks = 0
    for i in range(30):
        out = _roundtrip(proxy.listen_port, f"msg{i}".encode())
        if f"msg{i}".encode() in out:
            oks += 1
    assert oks == 30


def test_round_robin_spreads_across_backends(proxy, servers):
    import time
    for i in range(len(servers) * 6):
        _roundtrip(proxy.listen_port, f"x{i}".encode())
        time.sleep(0.01)
    counts = [s.connections for s in servers]
    assert sum(counts) >= len(servers) * 3
    assert min(counts) > 0, f"a backend received no connections: {counts}"
