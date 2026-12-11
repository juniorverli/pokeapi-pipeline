"""A tiny local HTTP server that replays tests/fixtures/pokeapi.json.

It mimics the parts of PokeAPI the source uses: paginated list endpoints with
`count`/`next`/`previous`/`results`, and detail endpoints by id. It can fail a
given path once, to prove that the client retries.
"""

from __future__ import annotations

import json
import threading
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

FIXTURE = Path(__file__).parent / "fixtures" / "pokeapi.json"
API_PREFIX = "/api/v2"
ENDPOINTS = {"pokemon": "pokemon", "evolution-chain": "evolution_chain", "type": "type"}


class FakePokeAPI:
    def __init__(self) -> None:
        self.data = json.loads(FIXTURE.read_text())
        self.hits: Counter[str] = Counter()
        self.fail_once: set[str] = set()
        self._lock = threading.Lock()
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), self._handler())
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self._server.server_port}{API_PREFIX}"

    def start(self) -> FakePokeAPI:
        self._thread.start()
        return self

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()

    def _handler(self):
        api = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):  # silence request logging
                pass

            def _send(self, status: int, body: dict | None = None) -> None:
                payload = json.dumps(body or {}).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def do_GET(self) -> None:
                url = urlparse(self.path)
                with api._lock:
                    api.hits[url.path] += 1
                    if url.path in api.fail_once:
                        api.fail_once.discard(url.path)
                        return self._send(503, {"detail": "try again"})
                parts = url.path.removeprefix(API_PREFIX).strip("/").split("/")
                endpoint = parts[0]
                if endpoint not in ENDPOINTS:
                    return self._send(404)
                items = api.data[ENDPOINTS[endpoint]]
                if len(parts) == 1:
                    return self._send(200, api._list(endpoint, items, parse_qs(url.query)))
                for item in items:
                    if str(item["id"]) == parts[1]:
                        return self._send(200, item)
                return self._send(404)

        return Handler

    def _list(self, endpoint: str, items: list[dict], query: dict[str, list[str]]) -> dict:
        limit = int(query.get("limit", ["20"])[0])
        offset = int(query.get("offset", ["0"])[0])
        page = items[offset : offset + limit]
        results = [
            {"name": item.get("name"), "url": f"{self.base_url}/{endpoint}/{item['id']}/"}
            for item in page
        ]
        base = f"{self.base_url}/{endpoint}"
        has_next = offset + limit < len(items)
        return {
            "count": len(items),
            "next": f"{base}?offset={offset + limit}&limit={limit}" if has_next else None,
            "previous": f"{base}?offset={max(offset - limit, 0)}&limit={limit}" if offset else None,
            "results": results,
        }
