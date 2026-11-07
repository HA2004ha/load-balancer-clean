import asyncio
import json
import os
import sys
import time

BODY_TMPL = {"backend": None, "ts": None, "delay_ms": None}


async def handle(reader, writer, tag, delay_ms):
    try:
        while True:
            try:
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=30)
            except (asyncio.IncompleteReadError, asyncio.TimeoutError, ConnectionError):
                return
            keep_alive = b"close" not in head.lower()
            await asyncio.sleep(delay_ms / 1000)
            body = json.dumps({
                "backend": tag, "delay_ms": delay_ms,
                "ts": time.time(),
                "identity": next((l.split(b":", 1)[1].strip().decode()
                                  for l in head.split(b"\r\n")
                                  if l.lower().startswith(b"authorization:")), "anonymous"),
            }).encode()
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                         b"Content-Length: " + str(len(body)).encode()
                         + (b"\r\nConnection: keep-alive\r\n\r\n" if keep_alive
                            else b"\r\nConnection: close\r\n\r\n") + body)
            await writer.drain()
            if not keep_alive:
                return
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def main(port, tag, delay_ms):
    server = await asyncio.start_server(
        lambda r, w: handle(r, w, tag, delay_ms), "0.0.0.0", port)
    print(f"fake HTTP backend {tag} on :{port} delay={delay_ms}ms", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main(
        int(sys.argv[1]) if len(sys.argv) > 1 else int(os.environ.get("PORT", "9001")),
        sys.argv[2] if len(sys.argv) > 2 else os.environ.get("TAG", "A"),
        float(sys.argv[3]) if len(sys.argv) > 3 else float(os.environ.get("DELAY_MS", "0")),
    ))
