import pytest
import json
import trio
from trio_websocket import open_websocket_url

pytestmark = pytest.mark.trio


async def test_bus_invalid_json():
    url = "ws://127.0.0.1:8080"

    async with open_websocket_url(url) as ws:
        await ws.send_message("Not a JSON at all")
        response = await ws.get_message()
        browser_event = json.loads(response)

        assert browser_event["msgType"] == "Errors"
        assert "Requires valid JSON" in browser_event["errors"]


async def test_bus_missing_id():
    url = "ws://127.0.0.1:8080"
    async with open_websocket_url(url) as ws:
        await ws.send_message(json.dumps({"lat": 55.7, "lng": 37.6}))

        response = await ws.get_message()
        browser_event = json.loads(response)

        assert browser_event["msgType"] == "Errors"
        assert "Requires busId specified" in browser_event["errors"]
