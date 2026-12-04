"""Run real MQTT regression tests against an ephemeral loopback-only broker.

Install amqtt==0.12.2 in a dedicated Python environment, then run this script.
It never uses the application's MQTT/Govee settings or any household broker.
"""

import asyncio
import os
import sys
import tempfile

import psutil

from amqtt.broker import Broker


async def main():
    broker = Broker({
        "listeners": {"default": {"type": "tcp", "bind": "127.0.0.1:0"}},
        "plugins": {"amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True}},
        "sys_interval": 0,
    })
    await broker.start()
    port = broker._servers["default"].instance.sockets[0].getsockname()[1]
    command = sys.argv[1:] or ["cargo", "test", "--locked", "mqtt_", "--", "--ignored", "--test-threads=1", "--nocapture"]
    try:
        with tempfile.TemporaryDirectory(prefix="govee-mqtt-test-") as cache:
            env = {key: value for key, value in os.environ.items()
                   if not key.startswith(("GOVEE_", "MQTT_"))}
            env.update(GOVEE_TEST_MQTT_PORT=str(port), GOVEE_CACHE_DIR=cache)
            process = await asyncio.create_subprocess_exec(*command, env=env)
            try:
                result = await asyncio.wait_for(process.wait(), timeout=180)
            except BaseException:
                # Terminate only this test runner's process tree, including cargo's
                # native test child, so inherited pipes cannot keep cleanup waiting.
                try:
                    parent = psutil.Process(process.pid)
                    for child in reversed(parent.children(recursive=True)):
                        try:
                            child.kill()
                        except psutil.NoSuchProcess:
                            pass
                    parent.kill()
                except psutil.NoSuchProcess:
                    pass
                await asyncio.wait_for(process.wait(), timeout=10)
                raise
    finally:
        await broker.shutdown()
    return result


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
