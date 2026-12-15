"""Loopback-only mock exits. Never forward to a real external address."""

import base64
import hashlib
import pathlib
import secrets
import socketserver
import ssl
import subprocess
import tempfile
import threading


class Proxy(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, scheme, port, page):
        self.scheme = scheme
        self.origin_port = port
        self.page = page.replace(b"<title>fixture", b"<title>" + scheme.encode())
        self.user = secrets.token_hex(8)
        self.password = secrets.token_urlsafe(24)
        self.hits = []
        self.authorized = 0
        self.pin = None
        self.ctx = None
        if scheme == "https":
            self.ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            with tempfile.TemporaryDirectory() as d:
                key = d + "/key"
                cert = d + "/cert"
                subprocess.run(
                    [
                        "openssl",
                        "req",
                        "-x509",
                        "-newkey",
                        "rsa:2048",
                        "-nodes",
                        "-keyout",
                        key,
                        "-out",
                        cert,
                        "-days",
                        "1",
                        "-subj",
                        "/CN=fixture",
                        "-addext",
                        "subjectAltName=IP:127.0.0.1",
                        "-addext",
                        "basicConstraints=critical,CA:FALSE",
                    ],
                    check=True,
                    stderr=subprocess.DEVNULL,
                )
                self.ctx.load_cert_chain(cert, key)
                self.pin = hashlib.sha256(
                    ssl.PEM_cert_to_DER_cert(pathlib.Path(cert).read_text())
                ).hexdigest()
        super().__init__(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.serve_forever, daemon=True).start()

    def config(self):
        return dict(
            agent_id="agent_admin",
            endpoint=self.scheme + "://127.0.0.1:" + str(self.server_address[1]),
            username=self.user,
            password=self.password,
            sha256=self.pin,
        )


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            self.run()
        except (OSError, EOFError):
            pass

    def run(self):
        p = self.server
        s = self.request
        s.settimeout(4)
        if p.ctx:
            s = p.ctx.wrap_socket(s, server_side=True)
        with s, s.makefile("rb") as f:
            if p.scheme == "socks5":
                if f.read(3) != bytes([5, 1, 2]):
                    return
                s.sendall(bytes([5, 2]))
                if f.read(1) != bytes([1]):
                    return
                for value in [p.user, p.password]:
                    if f.read(int.from_bytes(f.read(1), "big")) != value.encode():
                        return
                s.sendall(bytes([1, 0]))
                if (
                    f.read(8) != bytes([5, 1, 0, 1, 127, 0, 0, 1])
                    or int.from_bytes(f.read(2), "big") != p.origin_port
                ):
                    return
                s.sendall(bytes([5, 0, 0, 1, 127, 0, 0, 1, 1, 1]))
            else:
                line = f.readline(4096)
                fields = []
                while v := f.readline(4096).strip():
                    fields.append(v)
                if (
                    b"Proxy-Authorization: Basic "
                    + base64.b64encode((p.user + ":" + p.password).encode())
                    not in fields
                ):
                    return
                p.authorized += 1
                if line.split()[
                    1
                ] != f"127.0.0.1:{p.origin_port}".encode() or not line.startswith(
                    b"CONNECT "
                ):
                    return
                s.sendall(b"HTTP/1.1 200 OK\r\n\r\n")
            line = f.readline(4096)
            if not line.startswith(b"GET "):
                return
            while v := f.readline(4096).strip():
                if v.lower().startswith(b"proxy-authorization:"):
                    return
            p.hits.append(line.split()[1])
            s.sendall(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: "
                + str(len(p.page)).encode()
                + b"\r\n\r\n"
                + p.page
            )
