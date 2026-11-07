"""Selector-driven TCP forwarding with blocking backend connection setup."""
import socket
import selectors
import itertools
import logging
import errno

log = logging.getLogger("raw_proxy")

BUF_SIZE = 65536


class Connection:
    """Pair client and backend sockets with a buffer for each direction."""

    __slots__ = ("client_sock", "backend_sock", "c2b_buf", "b2c_buf", "closed")

    def __init__(self, client_sock, backend_sock):
        self.client_sock = client_sock
        self.backend_sock = backend_sock
        self.c2b_buf = b""
        self.b2c_buf = b""
        self.closed = False


class RawSocketProxy:
    def __init__(self, listen_host, listen_port, backends, selector=None):
        """Initialize a TCP proxy for the supplied (host, port) backends."""
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.backends = backends
        self._cycle = itertools.cycle(backends)
        self.sel = selector or selectors.DefaultSelector()
        self.conns = {}  # sock fileno -> Connection

    def _next_backend(self):
        return next(self._cycle)

    def _close_pair(self, conn: Connection):
        if conn.closed:
            return
        conn.closed = True
        for s in (conn.client_sock, conn.backend_sock):
            try:
                self.sel.unregister(s)
            except (KeyError, ValueError):
                pass
            try:
                s.close()
            except OSError:
                pass

    def _register_read(self, sock, conn, is_client):
        self.sel.register(sock, selectors.EVENT_READ, (conn, is_client))

    def _modify(self, sock, events, data):
        try:
            self.sel.modify(sock, events, data)
        except KeyError:
            self.sel.register(sock, events, data)

    def _accept(self, listen_sock):
        while True:
            try:
                client_sock, addr = listen_sock.accept()
            except BlockingIOError:
                break
            client_sock.setblocking(False)

            backend_addr = self._next_backend()
            backend_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            # Backend connection setup blocks the selector loop for up to two seconds.
            backend_sock.settimeout(2)
            try:
                backend_sock.connect(backend_addr)
            except OSError:
                log.warning(f"cannot connect to backend {backend_addr}")
                client_sock.close()
                backend_sock.close()
                continue
            backend_sock.setblocking(False)

            conn = Connection(client_sock, backend_sock)
            self.conns[client_sock.fileno()] = conn
            self.conns[backend_sock.fileno()] = conn

            self._register_read(client_sock, conn, is_client=True)
            self._register_read(backend_sock, conn, is_client=False)
            log.info(f"accept {addr} -> backend {backend_addr}")

    def _handle_readable(self, sock, conn: Connection, is_client: bool):
        try:
            data = sock.recv(BUF_SIZE)
        except BlockingIOError:
            return
        except (ConnectionResetError, OSError):
            self._close_pair(conn)
            return

        if not data:
            self._close_pair(conn)
            return

        dest_sock = conn.backend_sock if is_client else conn.client_sock
        if is_client:
            conn.c2b_buf += data
        else:
            conn.b2c_buf += data
        self._try_write(dest_sock, conn, to_client=not is_client)

    def _try_write(self, sock, conn: Connection, to_client: bool):
        """Flush the selected direction's buffer and update write readiness."""
        buf = conn.b2c_buf if to_client else conn.c2b_buf
        if not buf:
            return
        # Selector metadata tracks socket identity, not the transfer direction.
        sock_is_client = (sock is conn.client_sock)
        try:
            n = sock.send(buf)
        except BlockingIOError:
            self._modify(sock, selectors.EVENT_READ | selectors.EVENT_WRITE, (conn, sock_is_client))
            return
        except (ConnectionResetError, OSError):
            self._close_pair(conn)
            return

        remaining = buf[n:]
        if to_client:
            conn.b2c_buf = remaining
        else:
            conn.c2b_buf = remaining

        if remaining:
            self._modify(sock, selectors.EVENT_READ | selectors.EVENT_WRITE, (conn, sock_is_client))
        else:
            self._modify(sock, selectors.EVENT_READ, (conn, sock_is_client))

    def _handle_writable(self, sock, conn: Connection, is_client: bool):
        self._try_write(sock, conn, to_client=is_client)

    def serve_forever(self):
        listen_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listen_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listen_sock.bind((self.listen_host, self.listen_port))
        listen_sock.listen(1024)
        listen_sock.setblocking(False)
        self.sel.register(listen_sock, selectors.EVENT_READ, None)
        log.info(f"RawSocketProxy (manual epoll) listening on {self.listen_host}:{self.listen_port}")

        try:
            while True:
                events = self.sel.select(timeout=1)
                for key, mask in events:
                    if key.data is None:
                        self._accept(listen_sock)
                        continue
                    conn, is_client = key.data
                    if conn.closed:
                        continue
                    if mask & selectors.EVENT_READ:
                        self._handle_readable(key.fileobj, conn, is_client)
                    if not conn.closed and mask & selectors.EVENT_WRITE:
                        self._handle_writable(key.fileobj, conn, is_client)
        finally:
            self.sel.close()
            listen_sock.close()


if __name__ == "__main__":
    import logging
    from config.settings import load_settings

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    s = load_settings([])
    proxy = RawSocketProxy(s.host, s.port, s.backends)
    log.info(f"backends={s.backends} -> {s.host}:{s.port}")
    proxy.serve_forever()
