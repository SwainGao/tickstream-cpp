"""Optional HTTP/3 integration test: synthetic quotes, disposable local CA, no API."""
import asyncio
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from aioquic.asyncio import QuicConnectionProtocol, serve
from aioquic.h3.connection import H3Connection
from aioquic.h3.events import HeadersReceived
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.events import ProtocolNegotiated


async def main(binary):
    seen = []

    class Quotes(QuicConnectionProtocol):
        http = None

        def quic_event_received(self, event):
            if isinstance(event, ProtocolNegotiated):
                self.http = H3Connection(self._quic)
            if self.http is None:
                return
            for request in self.http.handle_event(event):
                if not isinstance(request, HeadersReceived):
                    continue
                headers = dict(request.headers)
                seen.append((self, headers[b":method"], headers[b":path"]))
                data = (b'{"symbol":"SI","price":32.125,"bid":32.12,"ask":32.13,'
                        b'"ts":1797606000,"price_ts":1797605990,"quote_ts":1797606000,'
                        b'"delayed":false,"delay_secs":0}')
                self.http.send_headers(request.stream_id, [(b":status", b"200"),
                                       (b"content-length", str(len(data)).encode())])
                self.http.send_data(request.stream_id, data, end_stream=True)
                self.transmit()

    with tempfile.TemporaryDirectory() as tmp:
        env = {"PATH": os.defpath, "NO_PROXY": "127.0.0.1"}
        subprocess.run(["openssl", "req", "-newkey", "rsa:2048", "-x509", "-nodes", "-days", "1",
                        "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
                        "-keyout", "server.pem", "-out", "ca.pem"],
                       capture_output=True, check=True, timeout=10, cwd=tmp, env=env)
        cfg = QuicConfiguration(is_client=False, alpn_protocols=["h3"])
        cfg.load_cert_chain(Path(tmp) / "ca.pem", Path(tmp) / "server.pem")
        server = await serve("127.0.0.1", 0, configuration=cfg, create_protocol=Quotes)
        try:
            port = server._transport.get_extra_info("sockname")[1]
            result = await asyncio.to_thread(subprocess.run, [binary, str(port)], cwd=tmp,
                                             timeout=12, env=env)
            if result.returncode or len(seen) != 2 or seen[0] != seen[1] or (
                    seen[0][1:] != (b"GET", b"/v1/quote?symbol=SI")):
                sys.exit("FAIL: expected two strict SI quotes on one HTTP/3 connection")
            print("PASS: 2 HTTP/3 quotes, 1 QUIC connection, cold + reused timings")
        finally:
            server.close()


if __name__ == "__main__":
    asyncio.run(main(Path(sys.argv[1]).resolve()))
