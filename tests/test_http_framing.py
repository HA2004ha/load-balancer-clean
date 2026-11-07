"""In-memory HTTP framing regressions; no servers or Redis required."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from core import http_proxy as proxy

pytestmark = pytest.mark.asyncio


def stream(data, *, eof=True, limit=65536):
    reader = asyncio.StreamReader(limit=limit)
    reader.feed_data(data)
    if eof:
        reader.feed_eof()
    return reader


async def read(reader, *, response=False, **kwargs):
    parser = proxy.read_response if response else proxy.read_request
    return await asyncio.wait_for(parser(reader, **kwargs), timeout=0.2)


@pytest.mark.parametrize("body_header,body", [(b"", b""), (b"Content-Length: 3\r\n", b"abc")])
async def test_request_pipeline_preserves_next_request(body_header, body):
    first = b"POST /first HTTP/1.1\r\nHost: t\r\n" + body_header + b"\r\n" + body
    second = b"GET /second HTTP/1.1\r\nHost: t\r\n\r\n"
    reader = stream(first + second)
    request = await read(reader)
    assert len(request) == 7
    assert request[-1] == body
    assert (await read(reader))[2] == "/second"
    assert await read(reader) is None


async def test_response_pipeline_preserves_next_response():
    first = b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc"
    second = b"HTTP/1.1 204 No Content\r\n\r\n"
    reader = stream(first + second)
    assert await read(reader, response=True) == first
    assert await read(reader, response=True) == second


@pytest.mark.parametrize("response", [False, True])
@pytest.mark.parametrize("headers", [
    b"Content-Length: nope\r\n", b"Content-Length: -1\r\n",
    b"Content-Length: +1\r\n", b"Content-Length: 1, 1\r\n",
    b"Content-Length: \r\n", b"Content-Length: 0\r\ncontent-length: 0\r\n",
    b"Transfer-Encoding: chunked\r\nContent-Length: 0\r\n",
    b"Transfer-Encoding: gzip\r\n", b"Transfer-Encoding: gzip, chunked\r\n",
    b"Transfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n",
    b"Content-Length : 0\r\n",
])
async def test_rejects_ambiguous_or_invalid_framing(headers, response):
    start = b"HTTP/1.1 200 OK\r\n" if response else b"POST / HTTP/1.1\r\n"
    with pytest.raises(proxy.HttpError) as error:
        await read(stream(start + headers + b"\r\n0\r\n\r\n"), response=response)
    assert error.value.status == (502 if response else 400)


@pytest.mark.parametrize("response", [False, True])
async def test_rejects_truncated_fixed_body(response):
    start = b"HTTP/1.1 200 OK\r\n" if response else b"POST / HTTP/1.1\r\n"
    with pytest.raises(proxy.HttpError) as error:
        await read(stream(start + b"Content-Length: 4\r\n\r\nab"), response=response)
    assert error.value.status == (502 if response else 400)


@pytest.mark.parametrize("response", [False, True])
async def test_chunked_roundtrip_consumes_trailers_and_preserves_pipeline(response):
    start = b"HTTP/1.1 200 OK\r\n" if response else b"POST / HTTP/1.1\r\n"
    next_message = (b"HTTP/1.1 204 No Content\r\n\r\n" if response
                    else b"GET /next HTTP/1.1\r\n\r\n")
    reader = stream(start + b"Transfer-Encoding: chunked\r\nTrailer: X-Checksum\r\n\r\n"
                    b"2;foo=bar\r\nab\r\n1\r\nc\r\n0\r\nX-Checksum: yes\r\n\r\n" + next_message)
    result = await read(reader, response=response)
    if not response:
        _, method, path, _, headers, _, body = result
        result = proxy._rewrite_request(method, path, headers, body)
    head, _, body = result.partition(b"\r\n\r\n")
    assert body == b"abc"
    assert b"content-length: 3" in head.lower()
    assert b"transfer-encoding:" not in head.lower()
    assert b"trailer:" not in head.lower()
    assert b"x-checksum:" not in head.lower()
    parsed = await read(stream(result), response=response)
    assert (parsed if response else parsed[-1]).endswith(b"abc")
    following = await read(reader, response=response)
    if response:
        assert following == next_message
    else:
        assert following[2] == "/next"


@pytest.mark.parametrize("response", [False, True])
@pytest.mark.parametrize("body", [
    b"-1\r\n", b"+1\r\na\r\n0\r\n\r\n", b"xyz\r\n", b"\r\n",
    b"2\r\na", b"1\r\naXX0\r\n\r\n", b"0\r\n", b"1\r\na\r\n",
    b"0\r\nBad trailer\r\n\r\n",
])
async def test_rejects_malformed_or_truncated_chunks(body, response):
    start = b"HTTP/1.1 200 OK\r\n" if response else b"POST / HTTP/1.1\r\n"
    with pytest.raises(proxy.HttpError) as error:
        await read(stream(start + b"Transfer-Encoding: chunked\r\n\r\n" + body), response=response)
    assert error.value.status == (502 if response else 400)


@pytest.mark.parametrize("response", [False, True])
@pytest.mark.parametrize("headers,body", [
    (b"Content-Length: 5\r\n", b"abcde"),
    (b"Transfer-Encoding: chunked\r\n", b"5\r\nabcde\r\n0\r\n\r\n"),
    (b"Transfer-Encoding: chunked\r\n", b"3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n"),
])
async def test_body_size_bound(monkeypatch, response, headers, body):
    monkeypatch.setattr(proxy, "MAX_BODY_BYTES", 4)
    start = b"HTTP/1.1 200 OK\r\n" if response else b"POST / HTTP/1.1\r\n"
    with pytest.raises(proxy.HttpError) as error:
        await read(stream(start + headers + b"\r\n" + body), response=response)
    assert error.value.status == (502 if response else 413)


@pytest.mark.parametrize("response", [False, True])
async def test_header_limits_and_truncation(monkeypatch, response):
    monkeypatch.setattr(proxy, "MAX_HEADER_BYTES", 80)
    start = b"HTTP/1.1 200 OK\r\n" if response else b"GET / HTTP/1.1\r\n"
    for raw, limit, expected in [
        (start + b"X: " + b"a" * 80 + b"\r\n\r\n", 65536, 431),
        (start + b"X: " + b"a" * 80, 32, 431),
        (start + b"X: unfinished", 65536, 400),
    ]:
        with pytest.raises(proxy.HttpError) as error:
            await read(stream(raw, limit=limit), response=response)
        assert error.value.status == (502 if response else expected)


@pytest.mark.parametrize("suffix", [b"1;" + b"x" * 90 + b"\r\na\r\n0\r\n\r\n",
                                    b"0\r\n" + b"X: 1234567890\r\n" * 8 + b"\r\n"])
async def test_chunk_metadata_bound(monkeypatch, suffix):
    monkeypatch.setattr(proxy, "MAX_HEADER_BYTES", 80)
    with pytest.raises(proxy.HttpError) as error:
        await read(stream(b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n" + suffix))
    assert error.value.status == 431


async def test_head_does_not_wait_for_body_or_consume_following_response():
    head = b"HTTP/1.1 200 OK\r\nContent-Length: 12345678\r\n\r\n"
    reader = stream(head, eof=False)
    assert await read(reader, response=True, method="HEAD") == head
    next_response = b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx"
    reader.feed_data(head + next_response)
    assert await read(reader, response=True, method="HEAD") == head
    assert await read(reader, response=True) == next_response


@pytest.mark.parametrize("status", [204, 304])
async def test_bodyless_status_preserves_next_response(status):
    first = f"HTTP/1.1 {status} No Body\r\n\r\n".encode()
    final = b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx"
    reader = stream(first + final)
    assert await read(reader, response=True) == first
    assert await read(reader, response=True) == final


async def test_skips_interim_responses():
    final = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
    reader = stream(b"HTTP/1.1 100 Continue\r\n\r\n"
                    b"HTTP/1.1 103 Early Hints\r\nLink: </x>\r\n\r\n" + final)
    assert await read(reader, response=True) == final


@pytest.mark.parametrize("raw,response,status", [
    (b"GET / HTTP/2.0\r\n\r\n", False, 505),
    (b"CONNECT example:443 HTTP/1.1\r\n\r\n", False, 501),
    (b"GET / HTTP/1.1\r\nConnection: upgrade\r\nUpgrade: websocket\r\n\r\n", False, 400),
    (b"HTTP/2.0 200 OK\r\nContent-Length: 0\r\n\r\n", True, 502),
    (b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n", True, 502),
])
async def test_rejects_unsupported_protocols(raw, response, status):
    with pytest.raises(proxy.HttpError) as error:
        await read(stream(raw), response=response)
    assert error.value.status == status


async def test_rewrite_removes_hop_by_hop_headers():
    headers = {"connection": "keep-alive, X-Secret, X-Other", "x-secret": "hidden",
               "x-other": "hidden", "keep-alive": "timeout=5", "te": "trailers",
               "trailer": "X-Checksum", "transfer-encoding": "chunked",
               "proxy-connection": "keep-alive", "proxy-authorization": "secret",
               "host": "example", "x-end-to-end": "retained"}
    result = proxy._rewrite_request("POST", "/", headers, b"abc")
    head = result.split(b"\r\n\r\n")[0].lower()
    for name in (b"x-secret:", b"x-other:", b"keep-alive:", b"te:", b"trailer:",
                 b"transfer-encoding:", b"proxy-connection:", b"proxy-authorization:"):
        assert name not in head
    assert b"x-end-to-end: retained" in head
    assert b"content-length: 3" in head
    assert b"connection: keep-alive" in head


@pytest.mark.parametrize("response", [False, True])
async def test_fragmented_chunked_message(response):
    start = b"HTTP/1.1 200 OK\r\n" if response else b"POST / HTTP/1.1\r\n"
    raw = start + b"Transfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n"
    reader = stream(b"", eof=False)

    async def feed():
        for byte in raw:
            reader.feed_data(bytes([byte]))
            await asyncio.sleep(0)

    result, _ = await asyncio.gather(read(reader, response=response), feed())
    assert (result if response else result[-1]).endswith(b"abc")


@pytest.mark.parametrize("raw", [b"", b"HTTP/1.1 100 Continue\r\n\r\n",
                                 b"HTTP/1.1 103 Early Hints\r\n\r\n" * 17])
async def test_missing_final_response_is_bad_gateway(raw):
    with pytest.raises(proxy.HttpError) as error:
        await read(stream(raw), response=True)
    assert error.value.status == 502


async def test_http10_response_defaults_to_close():
    result = await read(stream(b"HTTP/1.0 200 OK\r\nContent-Length: 1\r\n\r\nx"), response=True)
    assert proxy._connection_close(result)
    assert result.endswith(b"\r\n\r\nx")


@pytest.mark.parametrize("name", ["host", "authorization", "cookie", "x-api-key",
                                 "accept-encoding", "accept-language", "x-client-id"])
async def test_connection_cannot_remove_identity_or_representation(name):
    raw = (f"GET / HTTP/1.1\r\nHost: tenant.example\r\n"
           f"Connection: {name}\r\n\r\n").encode()
    with pytest.raises(proxy.HttpError) as exc:
        await read(stream(raw))
    assert exc.value.status == 400


async def test_forward_passes_head_method_to_response_parser():
    head = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n"
    reader = stream(head, eof=False)
    writer = Mock(drain=AsyncMock())
    backend = SimpleNamespace(active_conns=0, observe=Mock())
    pool = SimpleNamespace(acquire=AsyncMock(return_value=(reader, writer)),
                           release=Mock(), drop=Mock())
    balancer = proxy.HttpBalancer.__new__(proxy.HttpBalancer)
    balancer.choose = Mock(return_value=backend)
    balancer.pool = pool
    result = await asyncio.wait_for(balancer._forward("HEAD", "/", {}, b""), 0.2)
    assert result == head
    pool.release.assert_called_once_with(backend, reader, writer)
    pool.drop.assert_not_called()
    assert backend.active_conns == 0


async def test_repeated_connection_headers_remove_all_named_fields():
    request = await read(stream(b"GET / HTTP/1.1\r\nConnection: X-One\r\n"
                                b"Connection: X-Two\r\nX-One: a\r\nX-Two: b\r\n\r\n"))
    result = proxy._rewrite_request(request[1], request[2], request[4], request[-1])
    assert b"x-one:" not in result.lower()
    assert b"x-two:" not in result.lower()


async def test_eof_response_has_explicit_downstream_length(monkeypatch):
    response = await read(stream(b"HTTP/1.1 200 OK\r\n\r\nabc"), response=True)
    assert b"content-length: 3" in response.lower()
    assert response.endswith(b"\r\n\r\nabc")
    monkeypatch.setattr(proxy, "MAX_BODY_BYTES", 2)
    with pytest.raises(proxy.HttpError) as error:
        await read(stream(b"HTTP/1.1 200 OK\r\n\r\nabc"), response=True)
    assert error.value.status == 502
