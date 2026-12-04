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

import threading

import paho.mqtt.client as mqtt
from tests.paho_test import FD_SETSIZE, get_test_server_port, occupy_descriptors_below_select_limit, wait_for_keyboard_interrupt

occupy_descriptors_below_select_limit()
connected = threading.Event()


def on_connect(mqttc, userdata, flags, reason_code, properties):
    assert not reason_code.is_failure, f"Connect failed ({reason_code})"
    connected.set()


mqttc = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, "01-connect-high-fd")
mqttc.on_connect = on_connect

with wait_for_keyboard_interrupt():
    mqttc.connect("localhost", get_test_server_port())
    assert mqttc.socket().fileno() >= FD_SETSIZE, "The client socket must be above the select() limit"
    mqttc.loop_start()
    assert connected.wait(5), "No CONNACK received"
    # Publish from this thread, so the loop thread must be woken up to send it.
    mqttc.publish("high-fd/test", "message").wait_for_publish(5)
    mqttc.disconnect()
    mqttc.loop_stop()
