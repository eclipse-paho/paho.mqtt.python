import base64
import hashlib
import socket
from unittest.mock import Mock

import pytest

from paho.mqtt.client import WebsocketConnectionError, _WebsocketWrapper


class TestHeaders:
    """ Make sure headers are used correctly """

    @pytest.mark.parametrize("wargs,expected_sent", [
        (
            # HTTPS on non-default port
            {
                "host": "testhost.com",
                "port": 1234,
                "path": "/mqtt",
                "extra_headers": None,
                "is_ssl": True,
            },
            [
                "GET /mqtt HTTP/1.1",
                "Host: testhost.com:1234",
                "Upgrade: websocket",
                "Connection: Upgrade",
                "Sec-Websocket-Protocol: mqtt",
                "Sec-Websocket-Version: 13",
                "Origin: https://testhost.com:1234",
            ],
        ),
        (
            # HTTPS on default port
            {
                "host": "testhost.com",
                "port": 443,
                "path": "/mqtt",
                "extra_headers": None,
                "is_ssl": True,
            },
            [
                "GET /mqtt HTTP/1.1",
                "Host: testhost.com",
                "Upgrade: websocket",
                "Connection: Upgrade",
                "Sec-Websocket-Protocol: mqtt",
                "Sec-Websocket-Version: 13",
                "Origin: https://testhost.com",
            ],
        ),
        (
            # HTTP on default port
            {
                "host": "testhost.com",
                "port": 80,
                "path": "/mqtt",
                "extra_headers": None,
                "is_ssl": False,
            },
            [
                "GET /mqtt HTTP/1.1",
                "Host: testhost.com",
                "Upgrade: websocket",
                "Connection: Upgrade",
                "Sec-Websocket-Protocol: mqtt",
                "Sec-Websocket-Version: 13",
                "Origin: http://testhost.com",
            ],
        ),
        (
            # HTTP on non-default port
            {
                "host": "testhost.com",
                "port": 443,  # This isn't the default *HTTP* port. It's on purpose to use httpS port
                "path": "/mqtt",
                "extra_headers": None,
                "is_ssl": False,
            },
            [
                "GET /mqtt HTTP/1.1",
                "Host: testhost.com:443",
                "Upgrade: websocket",
                "Connection: Upgrade",
                "Sec-Websocket-Protocol: mqtt",
                "Sec-Websocket-Version: 13",
                "Origin: http://testhost.com:443",
            ],
        ),
    ])
    def test_normal_headers(self, wargs, expected_sent):
        """ Normal headers as specified in RFC 6455 """

        response = [
            "HTTP/1.1 101 Switching Protocols",
            "Upgrade: websocket",
            "Connection: Upgrade",
            "Sec-WebSocket-Accept: badreturnvalue=",
            "Sec-WebSocket-Protocol: chat",
            "\r\n",
        ]

        def iter_response():
            for i in "\r\n".join(response).encode("utf8"):
                yield i

            for i in b"\r\n":
                yield i

        it = iter_response()

        def fakerecv(*args):
            return bytes([next(it)])

        mocksock = Mock(
            spec_set=socket.socket,
            recv=fakerecv,
            send=Mock(),
        )

        # Do a copy to avoid modifying input
        wargs_with_socket = dict(wargs)
        wargs_with_socket["socket"] = mocksock

        with pytest.raises(WebsocketConnectionError) as exc:
            _WebsocketWrapper(**wargs_with_socket)

        # We're not creating the response hash properly so it should raise this
        # error
        assert str(exc.value) == "WebSocket handshake error, invalid secret key"

        # Only sends the header once
        assert mocksock.send.call_count == 1

        got_lines = mocksock.send.call_args[0][0].decode("utf8").splitlines()

        # First line must be the GET line
        # 2nd line is required to be Host (rfc9110 said that it SHOULD be first header)
        assert expected_sent[0] == got_lines[0]
        assert expected_sent[1] == got_lines[1]

        # Other line order don't matter
        for line in expected_sent:
            assert line in got_lines


class TestControlFrameMasking:
    """ Client-to-server frames must be masked (RFC 6455 section 5.1) """

    GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

    class FakeSocket:
        """ Perform the WebSocket handshake in memory and record frames sent by the client """

        def __init__(self, server_data):
            self.incoming = bytearray(server_data)
            self.sent = bytearray()

        def send(self, data):
            data = bytes(data)
            if data.startswith(b"GET "):
                headers = dict(
                    line.split(": ", 1)
                    for line in data.decode("utf8").split("\r\n")
                    if ": " in line
                )
                accept = base64.b64encode(hashlib.sha1(  # noqa: S324
                    (headers["Sec-WebSocket-Key"] + TestControlFrameMasking.GUID).encode("utf8")
                ).digest()).decode("utf8")
                self.incoming[:0] = (
                    "HTTP/1.1 101 Switching Protocols\r\n"
                    "Upgrade: websocket\r\n"
                    "Connection: Upgrade\r\n"
                    f"Sec-WebSocket-Accept: {accept}\r\n"
                    "\r\n"
                ).encode()
            else:
                self.sent.extend(data)
            return len(data)

        def recv(self, size):
            data = bytes(self.incoming[:size])
            del self.incoming[:size]
            return data

    @staticmethod
    def server_frame(opcode, payload):
        # Frames sent by the server are not masked
        return bytes([0x80 | opcode, len(payload)]) + payload

    @staticmethod
    def assert_client_frame_masked(frame, expected_opcode, expected_payload):
        assert frame[0] == 0x80 | expected_opcode
        assert frame[1] & 0x80 == 0x80, "client-to-server frame is not masked"
        length = frame[1] & 0x7F
        assert length == len(expected_payload)
        assert len(frame) == 6 + length
        mask_key = frame[2:6]
        masked_payload = frame[6:6 + length]
        payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(masked_payload))
        assert payload == expected_payload

    @pytest.mark.parametrize("server_opcode,response_opcode,payload", [
        (_WebsocketWrapper.OPCODE_PING, _WebsocketWrapper.OPCODE_PONG, b"ping-payload"),
        (_WebsocketWrapper.OPCODE_PING, _WebsocketWrapper.OPCODE_PONG, b""),
        (_WebsocketWrapper.OPCODE_CONNCLOSE, _WebsocketWrapper.OPCODE_CONNCLOSE, b""),
        (_WebsocketWrapper.OPCODE_CONNCLOSE, _WebsocketWrapper.OPCODE_CONNCLOSE, b"bye"),
    ])
    def test_control_frame_response_is_masked(self, server_opcode, response_opcode, payload):
        """ PONG and CLOSE frames sent by the client must be masked """

        sock = self.FakeSocket(self.server_frame(server_opcode, payload))
        wrapper = _WebsocketWrapper(sock, "testhost.com", 80, False, "/mqtt", None)
        assert sock.sent == b""

        with pytest.raises(BlockingIOError):
            wrapper.recv(max(len(payload), 1))

        self.assert_client_frame_masked(bytes(sock.sent), response_opcode, payload)
