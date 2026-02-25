import json

import pytest
from trio_websocket import open_websocket_url

pytestmark = pytest.mark.trio


async def get_server_response(ws):

    while True:
        response = await ws.get_message()
        data = json.loads(response)
        if data.get('msgType') == 'Buses':
            continue
        return data


async def test_invalid_json():
    url = 'ws://127.0.0.1:8000'

    try:
        async with open_websocket_url(url) as ws:
            await ws.send_message('Это просто текст, а не JSON!')

            browser_event = await get_server_response(ws)

            assert browser_event['msgType'] == 'Errors'
            assert 'Requires valid JSON' in browser_event['errors']
    except ConnectionRefusedError:
        pytest.fail('Сервер не запущен! Сначала запусти server.py')


async def test_missing_msg_type():
    url = 'ws://127.0.0.1:8000'

    async with open_websocket_url(url) as ws:
        invalid_data = {'data': {'south_lat': 10}}

        await ws.send_message(json.dumps(invalid_data))

        browser_event = await get_server_response(ws)

        assert browser_event['msgType'] == 'Errors'
        assert 'Requires msgType specified' in browser_event['errors']


async def test_unknown_msg_type():
    url = 'ws://127.0.0.1:8000'
    async with open_websocket_url(url) as ws:
        await ws.send_message(json.dumps({'msgType': 'shazam'}))

        browser_event = await get_server_response(ws)

        assert browser_event['msgType'] == 'Errors'
        assert "Requires msgType to be 'newBounds'" in browser_event['errors']
