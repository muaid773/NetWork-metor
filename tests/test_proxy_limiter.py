import asyncio
import unittest

from proxy import AsyncProxyServer, GlobalRateLimiter


class RateLimiterTests(unittest.IsolatedAsyncioTestCase):
    async def test_single_connection_respects_rate(self):
        limiter = GlobalRateLimiter(8192, 4096)
        started = asyncio.get_running_loop().time()
        await limiter.consume(4096)
        await limiter.consume(4096)
        elapsed = asyncio.get_running_loop().time() - started
        self.assertGreaterEqual(elapsed, 0.45)

    async def test_shared_limit_and_fifo_multiple_connections(self):
        limiter = GlobalRateLimiter(8192, 4096)
        started = asyncio.get_running_loop().time()
        await asyncio.gather(*(limiter.consume(4096) for _ in range(8)))
        elapsed = asyncio.get_running_loop().time() - started
        self.assertGreaterEqual(elapsed, 3.4)

    async def test_upload_and_download_limiters_are_independent(self):
        server = AsyncProxyServer("127.0.0.1", 0, upload_limit=4096, download_limit=8192)
        self.assertIsNot(server.upload_limiter, server.download_limiter)
        self.assertEqual(server.upload_limiter.rate_bps, 4096)
        self.assertEqual(server.download_limiter.rate_bps, 8192)

    async def test_chunk_size_bounds_pipe_reads_and_preserves_opaque_bytes(self):
        server = AsyncProxyServer("127.0.0.1", 0, upload_limit=0, download_limit=0, chunk_size=4)

        class Reader:
            def __init__(self):
                self.data = [b"\x16\x03\x01\x00", b"\xffTLS", b""]
                self.max_read = 0

            async def read(self, size):
                self.max_read = max(self.max_read, size)
                chunk = self.data.pop(0)
                if len(chunk) > size:
                    self.data.insert(0, chunk[size:])
                    chunk = chunk[:size]
                return chunk

        class Writer:
            def __init__(self):
                self.data = bytearray()

            def write(self, data):
                self.data.extend(data)

            async def drain(self):
                pass

            def close(self):
                pass

        reader, writer = Reader(), Writer()
        await server._pipe(reader, writer, "example.test", "127.0.0.1", server.upload_limiter)
        self.assertEqual(writer.data, b"\x16\x03\x01\x00\xffTLS")
        self.assertEqual(reader.max_read, 4)

    async def test_cancelled_waiter_does_not_block_other_connections(self):
        limiter = GlobalRateLimiter(1, 1)
        await limiter.consume(1)
        blocked = asyncio.create_task(limiter.consume(1))
        await asyncio.sleep(0)
        blocked.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await blocked
        await asyncio.wait_for(limiter.consume(1), timeout=2)

    async def test_connect_tunnel_echoes_encrypted_bytes_unchanged(self):
        async def echo(reader, writer):
            try:
                data = await reader.read(128)
                writer.write(data)
                await writer.drain()
            finally:
                writer.close()

        upstream = await asyncio.start_server(echo, "127.0.0.1", 0)
        upstream_port = upstream.sockets[0].getsockname()[1]
        proxy = AsyncProxyServer("127.0.0.1", 0, upload_limit=0, download_limit=0)
        await proxy.start()
        proxy_port = proxy._server.sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection("127.0.0.1", proxy_port)
        try:
            writer.write(f"CONNECT 127.0.0.1:{upstream_port} HTTP/1.1\r\nHost: test\r\n\r\n".encode())
            await writer.drain()
            response = await reader.readuntil(b"\r\n\r\n")
            self.assertIn(b"200 Connection Established", response)
            tls_like = b"\x16\x03\x03\x00\x05hello"
            writer.write(tls_like)
            await writer.drain()
            self.assertEqual(await asyncio.wait_for(reader.readexactly(len(tls_like)), 2), tls_like)
        finally:
            writer.close()
            await writer.wait_closed()
            await proxy.stop()
            upstream.close()
            await upstream.wait_closed()


if __name__ == "__main__":
    unittest.main()
