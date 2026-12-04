"""Exercise the actual HA image using only an internal Docker test network."""

import asyncio
import gzip
import hashlib
import ipaddress
import json
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

from amqtt.broker import Broker
from amqtt.client import MQTTClient

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "dist-ha"


async def docker(*args, check=True):
    process = await asyncio.create_subprocess_exec("docker", *args,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=45)
    if check and process.returncode:
        raise RuntimeError(f"Docker {args[0]} failed: {stderr.decode()[-1500:]}")
    return (stdout + (stderr if args[0] == "logs" else b"")).decode().strip()


async def main():
    receipt = json.loads((OUT / "package.json").read_text())
    image = receipt["image"]
    suffix = uuid.uuid4().hex[:10]
    network, first, second = (f"gwi-ha-{kind}-{suffix}" for kind in ("network", "first", "second"))
    supervisor = f"gwi-ha-supervisor-{suffix}"
    clients = []
    broker = None
    checks = {}
    await docker("pull", "python:3.12-slim-bookworm")
    await docker("network", "create", "--internal", network)
    try:
        info = json.loads(await docker("network", "inspect", network))[0]
        assert info["Internal"] is True
        gateway = info["IPAM"]["Config"][0]["Gateway"]
        assert ipaddress.ip_address(gateway).is_private
        broker = Broker({
            "listeners": {"default": {"type": "tcp", "bind": f"{gateway}:0"}},
            "plugins": {"amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True}},
            "sys_interval": 0,
        })
        await broker.start()
        port = broker._servers["default"].instance.sockets[0].getsockname()[1]
        uri = f"mqtt://{gateway}:{port}/"

        async def snapshot():
            client = MQTTClient()
            clients.append(client)
            await client.connect(uri)
            await client.subscribe([("homeassistant/#", 1), ("gv2mqtt/#", 1)])
            result = {}
            while True:
                try:
                    message = await client.deliver_message(timeout_duration=0.3)
                except TimeoutError:
                    break
                if message:
                    result[message.topic] = {"data": bytes(message.data).decode(), "retain": message.retain}
            await client.disconnect()
            clients.remove(client)
            return result

        async def availability(value, seconds=35):
            async with asyncio.timeout(seconds):
                while True:
                    observed = await snapshot()
                    if observed.get("gv2mqtt/availability", {}).get("data") == value:
                        return observed
                    await asyncio.sleep(0.1)

        with tempfile.TemporaryDirectory(prefix="govee-ha-package-") as temporary:
            data = Path(temporary)
            options = {"temperature_scale": "C", "mqtt_host": gateway, "mqtt_port": port,
                       "no_multicast": True, "broadcast_all": False, "global_broadcast": False}
            (data / "options.json").write_text(json.dumps(options))
            await docker("run", "--detach", "--name", supervisor, "--network", network, "--network-alias", "supervisor",
                "--mount", f"type=bind,src={data},dst=/data,readonly",
                "--mount", f"type=bind,src={ROOT / 'scripts/mock-ha-supervisor.py'},dst=/mock.py,readonly",
                "python:3.12-slim-bookworm", "python", "/mock.py", "/data/options.json")
            common = ["--mount", f"type=bind,src={data},dst=/data", "--env", "SUPERVISOR_TOKEN=isolated-test-only",
                      "--memory", "512m", "--pids-limit", "128"]
            await docker("run", "--detach", "--name", first, "--network", network, *common, image)
            await availability("online")
            observed = await snapshot()
            version_topic = "gv2mqtt/sensor/global-version/state"
            assert receipt["version"] in observed[version_topic]["data"]
            for topic in ("gv2mqtt/availability", version_topic, "homeassistant/sensor/global-version/config"):
                assert observed[topic]["retain"] is True
            assert not any("/command" in topic or topic in {"gv2mqtt/oneclick", "gv2mqtt/purge-caches"} for topic in observed)
            checks["real_bashio_entrypoint_and_retained_late_subscription"] = True
            before = {key for key in broker._sessions if key.startswith("govee2mqtt/")}
            await docker("run", "--detach", "--name", second, "--network", f"container:{first}", *common, image)
            await docker("wait", second)
            duplicate = json.loads(await docker("inspect", second))[0]
            duplicate_logs = await docker("logs", second)
            assert duplicate["State"]["ExitCode"] != 0 and "Port 8056 is already in use" in duplicate_logs
            assert {key for key in broker._sessions if key.startswith("govee2mqtt/")} == before
            await availability("online")
            checks["duplicate_bridge_refused_before_mqtt_registration"] = True
            await docker("rm", second)
            started = time.monotonic()
            await docker("stop", "--time", "15", first)
            await availability("offline", seconds=10)
            stopped = json.loads(await docker("inspect", first))[0]
            assert stopped["State"]["ExitCode"] == 0
            checks["actual_container_graceful_stop_offline"] = True
            checks["stop_seconds"] = round(time.monotonic() - started, 3)
            ledger_before = sorted(data.glob("govee2mqtt-discovery-*.json"))
            assert len(ledger_before) == 1
            await docker("start", first)
            again = await availability("online")
            assert again["homeassistant/sensor/global-version/config"]["data"] == observed["homeassistant/sensor/global-version/config"]["data"]
            assert sorted(data.glob("govee2mqtt-discovery-*.json")) == ledger_before
            checks["persistent_restart_keeps_discovery_identity_and_ledger"] = True
            await docker("kill", "--signal", "KILL", first)
            await availability("offline", seconds=10)
            checks["actual_container_loss_retains_offline_will"] = True
            (OUT / "container-smoke.log").write_text(await docker("logs", first))
    except BaseException:
        diagnostic = {}
        for name in (first, second, supervisor):
            diagnostic[name] = {"inspect": await docker("inspect", name, check=False),
                                "logs": await docker("logs", name, check=False)}
        diagnostic["broker_client_ids"] = list(broker._sessions) if broker else []
        (OUT / "container-failure.json").write_text(json.dumps(diagnostic, indent=2) + "\n")
        print(json.dumps(diagnostic), flush=True)
        raise
    finally:
        for client in clients:
            await client.disconnect()
        await docker("rm", "--force", first, second, supervisor, check=False)
        if broker is not None:
            await broker.shutdown()
        await docker("network", "rm", network, check=False)
    image_archive = OUT / f"govee2mqtt-startup-{receipt['version']}-aarch64-image.tar.gz"
    process = subprocess.Popen(["docker", "save", image], stdout=subprocess.PIPE)
    with image_archive.open("wb") as destination, gzip.GzipFile(fileobj=destination, mode="wb", mtime=0) as compressed:
        while chunk := process.stdout.read(1024 * 1024):
            compressed.write(chunk)
    assert process.wait() == 0
    checks.update(revision=receipt["revision"], architecture="aarch64", image_id=receipt["image_id"],
        docker_network_internal=True, cloud_credentials_used=False, household_connections=False,
        image_archive=image_archive.name, image_archive_sha256=hashlib.sha256(image_archive.read_bytes()).hexdigest())
    (OUT / "smoke.json").write_text(json.dumps(checks, indent=2) + "\n")
    (OUT / "SHA256SUMS").write_text(
        f"{receipt['archive_sha256']}  {receipt['archive']}\n{checks['image_archive_sha256']}  {image_archive.name}\n")
    print(json.dumps(checks))


if __name__ == "__main__":
    asyncio.run(main())
