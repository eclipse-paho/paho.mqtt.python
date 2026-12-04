# Copyright (c) 2026 Maxim Podstrechnyy
#
# All rights reserved. This program and the accompanying materials
# are made available under the terms of the Eclipse Public License v2.0
# and Eclipse Distribution License v1.0 which accompany this distribution.
#
# The Eclipse Public License is available at
#    http://www.eclipse.org/legal/epl-v20.html
# and the Eclipse Distribution License is available at
#   http://www.eclipse.org/org/documents/edl-v10.php.
#
# AI Disclosure: This file was largely AI-generated. The AI-generated
# portions are made available under CC0-1.0 and not subject to the
# project's licences. The human contributor has reviewed and verified
# that the code is correct.
#
# SPDX-License-Identifier: (EPL-2.0 OR BSD-3-Clause) AND CC0-1.0
# Assisted-by: Anthropic Claude Opus (claude-opus-5-5)

# Test whether a TLS client works when its socket descriptor is above the
# select() limit (FD_SETSIZE, 1024). The Windows select() limits the number of
# sockets, not their values, so the test does not apply there.
#
# The client occupies all descriptors below 1024, connects over TLS with
# keepalive=60 and client id 08-ssl-connect-high-fd, and runs loop_forever().
# The test sends a CONNACK with rc=0 and a PUBLISH in one TLS record. After the
# client reads the CONNACK, the PUBLISH stays decrypted in the TLS buffer,
# where the socket does not report it as readable. On the PUBLISH, the client
# disconnects.
import sys

import pytest

from tests import paho_test

connect_packet = paho_test.gen_connect("08-ssl-connect-high-fd", keepalive=60)
connack_packet = paho_test.gen_connack(rc=0)
publish_packet = paho_test.gen_publish("high-fd/test", qos=0, payload="message")
disconnect_packet = paho_test.gen_disconnect()


@pytest.mark.skipif(sys.platform == "win32", reason="select() on Windows has no descriptor value limit")
def test_08_ssl_connect_high_fd(ssl_server_socket, start_client):
    start_client("08-ssl-connect-high-fd.py")

    (conn, _address) = ssl_server_socket.accept()
    conn.settimeout(10)

    paho_test.expect_packet(conn, "connect", connect_packet)
    conn.send(connack_packet + publish_packet)

    paho_test.expect_packet(conn, "disconnect", disconnect_packet)

    conn.close()
