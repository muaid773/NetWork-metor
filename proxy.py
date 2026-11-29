import asyncio
import time
from collections import defaultdict
from typing import Dict, Set, Tuple
from urllib.parse import urlsplit

from config import DOWNLOAD_LIMIT, PROXY_CHUNK_SIZE, UPLOAD_LIMIT
from db import flush_usage, get_today_date_str, list_blocked_domains


class GlobalRateLimiter:
    """Shared FIFO token bucket; one instance is shared by all pipes in a direction."""

    def __init__(self, rate_bps: int, chunk_size: int = PROXY_CHUNK_SIZE):
        if rate_bps < 0 or chunk_size <= 0:
            raise ValueError("rate_bps must be nonnegative and chunk_size positive")
        self.rate_bps = rate_bps
        self.capacity = float(chunk_size)
        self.tokens = float(chunk_size) if rate_bps else 0.0
        self.last_time = time.monotonic()
        self._lock = asyncio.Lock()
        self._waiters: list[asyncio.Future] = []

    async def consume(self, num_bytes: int) -> None:
        if self.rate_bps <= 0 or num_bytes <= 0:
            return
        if num_bytes > self.capacity:
            raise ValueError("consume size exceeds configured chunk size")

        loop = asyncio.get_running_loop()
        ticket = loop.create_future()
        async with self._lock:
            self._waiters.append(ticket)
            if len(self._waiters) == 1:
                ticket.set_result(None)

        try:
            while True:
                await ticket
                async with self._lock:
                    if not self._waiters or self._waiters[0] is not ticket:
                        continue
                    now = time.monotonic()
                    self.tokens = min(self.capacity, self.tokens + (now - self.last_time) * self.rate_bps)
                    self.last_time = now
                    if self.tokens >= num_bytes:
                        self.tokens -= num_bytes
                        self._waiters.pop(0)
                        self._wake_next()
                        return
                    delay = (num_bytes - self.tokens) / self.rate_bps
                # No polling: wake when enough tokens should have accumulated.
                await asyncio.sleep(delay)
                # The ticket's future has already completed; replace it for the next wait.
                async with self._lock:
                    if ticket.done():
                        ticket = loop.create_future()
                        self._waiters[0] = ticket
                        ticket.set_result(None)
        finally:
            if not ticket.cancelled():
                ticket.cancel()
            async with self._lock:
                if ticket in self._waiters:
                    was_head = self._waiters[0] is ticket
                    self._waiters.remove(ticket)
                    if was_head:
                        self._wake_next()

    def _wake_next(self) -> None:
        if self._waiters and not self._waiters[0].done():
            self._waiters[0].set_result(None)


class AsyncProxyServer:
    def __init__(self, host: str, port: int, tz_offset_hours: int = 3,
                 upload_limit: int = UPLOAD_LIMIT, download_limit: int = DOWNLOAD_LIMIT,
                 chunk_size: int = PROXY_CHUNK_SIZE, initial_mbps: float | None = None):
        self.host = host
        self.port = port
        self.tz_offset_hours = tz_offset_hours
        self.chunk_size = chunk_size
        self.upload_limiter = GlobalRateLimiter(upload_limit, chunk_size)
        self.download_limiter = GlobalRateLimiter(download_limit, chunk_size)
        # Retain compatibility with bot.py's existing Mbps setting/command.
        self.limiter = self.upload_limiter
        self._blocked: Set[str] = set()
        self._domain_bytes: Dict[str, int] = defaultdict(int)
        self._client_bytes: Dict[str, int] = defaultdict(int)
        self._server: asyncio.AbstractServer | None = None
        self._flush_task: asyncio.Task | None = None
        self.reload_blocked_domains()
        if initial_mbps is not None:
            self.set_legacy_limit_mbps(initial_mbps)

    def set_legacy_limit_mbps(self, mbps: float) -> None:
        """Apply the legacy bot setting to both directions; zero means unlimited."""
        rate = max(0, int(mbps * 1_000_000 / 8))
        for limiter in (self.upload_limiter, self.download_limiter):
            limiter.rate_bps = rate
            limiter.tokens = limiter.capacity if rate else 0.0
            limiter.last_time = time.monotonic()

    async def _consume(self, limiter: GlobalRateLimiter, num_bytes: int) -> None:
        remaining = num_bytes
        while remaining and limiter.rate_bps > 0:
            amount = min(remaining, self.chunk_size)
            await limiter.consume(amount)
            remaining -= amount

    def reload_blocked_domains(self) -> None:
        self._blocked = set(list_blocked_domains())

    def is_blocked(self, host: str) -> bool:
        host = host.lower().strip(".")
        if host in self._blocked:
            return True
        # حظر النطاقات الفرعية تلقائياً (مثل m.youtube.com عند حظر youtube.com)
        parts = host.split(".")
        for i in range(1, len(parts) - 1):
            parent = ".".join(parts[i:])
            if parent in self._blocked:
                return True
        return False

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle_client, self.host, self.port)
        self._flush_task = asyncio.create_task(self._flush_loop())

    async def stop(self) -> None:
        if self._flush_task:
            self._flush_task.cancel()
        if self._server:
            self._server.close()
            await self._server.wait_closed()
        self.flush_now()

    async def _flush_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(10)
                self.flush_now()
        except asyncio.CancelledError:
            pass

    def flush_now(self) -> None:
        if not self._domain_bytes and not self._client_bytes:
            return
        d_batch = dict(self._domain_bytes)
        c_batch = dict(self._client_bytes)
        self._domain_bytes.clear()
        self._client_bytes.clear()

        today = get_today_date_str(self.tz_offset_hours)
        flush_usage(today, d_batch, c_batch, int(time.time()))

    async def _pipe(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        domain: str,
        client_ip: str,
        limiter: GlobalRateLimiter,
    ) -> None:
        try:
            while True:
                data = await reader.read(self.chunk_size)
                if not data:
                    break
                await limiter.consume(len(data))
                writer.write(data)
                await writer.drain()
                self._domain_bytes[domain] += len(data)
                self._client_bytes[client_ip] += len(data)
        except Exception:
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass

    def _parse_target(self, method: str, target: str, headers: bytes) -> Tuple[str, int] | None:
        if method == "CONNECT":
            if ":" in target:
                host, port_s = target.rsplit(":", 1)
                return host.strip("[]"), int(port_s)
            return target, 443

        parsed = urlsplit(target)
        host = parsed.hostname
        port = parsed.port or 80

        if not host:
            for line in headers.decode("latin-1", errors="ignore").splitlines():
                if line.lower().startswith("host:"):
                    val = line.split(":", 1)[1].strip()
                    if ":" in val:
                        host, p = val.rsplit(":", 1)
                        port = int(p)
                    else:
                        host = val
                    break

        return (host, port) if host else None

    async def _handle_client(
        self,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
    ) -> None:
        peer = client_writer.get_extra_info("peername")
        client_ip = peer[0] if peer else "unknown"
        remote_writer: asyncio.StreamWriter | None = None

        try:
            header_data = await asyncio.wait_for(
                client_reader.readuntil(b"\r\n\r\n"), timeout=15
            )
            first_line, _, rest_headers = header_data.partition(b"\r\n")
            parts = first_line.decode("latin-1", errors="ignore").split()
            if len(parts) < 3:
                client_writer.close()
                return

            method, target, _ = parts[0].upper(), parts[1], parts[2]
            parsed = self._parse_target(method, target, rest_headers)
            if not parsed:
                client_writer.close()
                return

            host, port = parsed
            domain = host.lower()

            # 1) فحص قائمة الحظر
            if self.is_blocked(domain):
                client_writer.write(
                    b"HTTP/1.1 403 Forbidden\r\n"
                    b"Content-Type: text/plain; charset=utf-8\r\n"
                    b"Connection: close\r\n\r\n"
                    b"Blocked by NetGuard Proxy.\n"
                )
                await client_writer.drain()
                client_writer.close()
                return

            # 2) فتح الاتصال بالخادم المستهدف
            remote_reader, remote_writer = await asyncio.wait_for(
                asyncio.open_connection(host, port), timeout=15
            )

            if method == "CONNECT":
                client_writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                await client_writer.drain()
            else:
                # إعادة صياغة الطلب للخادم في حالة HTTP العادي
                parsed_url = urlsplit(target)
                path = parsed_url.path or "/"
                if parsed_url.query:
                    path += f"?{parsed_url.query}"
                new_first = f"{method} {path} HTTP/1.1\r\n".encode("latin-1")
                outgoing = new_first + rest_headers
                await self._consume(self.upload_limiter, len(outgoing))
                remote_writer.write(outgoing)
                await remote_writer.drain()
                self._domain_bytes[domain] += len(outgoing)
                self._client_bytes[client_ip] += len(outgoing)

            # 3) تمرير البيانات بالاتجاهين مع احتساب الحجم وتطبيق حد السرعة
            await asyncio.gather(
                self._pipe(client_reader, remote_writer, domain, client_ip, self.upload_limiter),
                self._pipe(remote_reader, client_writer, domain, client_ip, self.download_limiter),
            )

        except Exception:
            try:
                client_writer.close()
            except Exception:
                pass
            if remote_writer:
                try:
                    remote_writer.close()
                except Exception:
                    pass
