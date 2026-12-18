import json

import httpx
import pytest

from kick_live_chat.testing import FakePusherServer


@pytest.fixture
async def server():
    async with FakePusherServer() as s:
        yield s


class Recorder:
    """httpx MockTransport that records requests and answers from a routing function."""

    def __init__(self, handler=None):
        self.requests: list[httpx.Request] = []
        self.handler = handler or (lambda req: httpx.Response(200, json={"data": {}}))

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.handler(request)

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self))

    def body(self, i=-1):
        return json.loads(self.requests[i].content or b"{}")


@pytest.fixture
def recorder():
    return Recorder()
