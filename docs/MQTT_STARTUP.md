# Retained MQTT discovery and startup

This development patch is based on upstream revision `ab9deb66`. It changes the
bridge's MQTT publication lifecycle, not device IDs, light command topics,
household automations, credentials or Govee control transports.

## Behavior

- Discovery configs, current state/attributes and bridge availability use retained
  QoS 1 messages. A later HA subscription can recover them without waiting for a
  complete registration pass. Commands and action triggers are never retained by
  these publication helpers; only the existing state-topic families are allowed.
- Publications bound in-flight acknowledgements and keep draining a late ACK
  after caller timeout/cancellation. This avoids an explicit mosquitto-rs
  disconnect caused by dropping its ACK receiver. This helper never sends or
  retries a device command.
- The offline last will is also retained. A fresh/reconnected bridge announces
  offline until registration and initial state publication complete. SIGTERM,
  Ctrl+C and HTTP-service exit attempt a final acknowledged offline publication.
  Shutdown is serialized with online announcements, so a finishing registration
  cannot restore online after shutdown. Unexpected process loss uses the broker's
  retained will. Broker failure is still governed by MQTT disconnect/keepalive.
- A cold bridge clears retained states for configured topics it cannot report in
  its current process, instead of reviving an old process's unverified light state.
  Per-topic synchronization preserves concurrent fresh reports without placing
  all devices behind one state-publication lock.
- HA's `offline` and unknown status payloads do not trigger rediscovery. `online`
  queues a bounded-retry registration without a fixed 15-second wait. Registrations
  serialize and coalesce by generation. Routing continues while discovery runs;
  the initial five-second LAN grace period runs outside the dispatch loop. The
  old 100 ms/config pacing and 10 ms/config settling delays are removed.

## Retained ownership and removal

The bridge stores `govee2mqtt-discovery-<scope>.json` in `GOVEE_CACHE_DIR` or its
ordinary cache directory. The scope depends on the broker host/port and discovery
prefix; it contains no credentials. Keep this file when upgrading or rolling back.
It records only exact configs and referenced state topics adopted by this bridge,
after validating the discovery origin and availability namespace. Ownership is
saved before publication, including newly adopted topics, so interrupted passes
can be recovered on the next pass.

After a complete enumeration, obsolete owned configs receive retained empty
payloads, and state topics no longer referenced by any current owned config are
cleared. Other integrations' configs, shared current state topics and command
topics are preserved. An incomplete scene enumeration suppresses pruning. LAN-only
discovery has no authoritative inventory of absent devices and also suppresses
pruning; missing LAN-only devices require explicit manual review/removal. A lost
manifest is not reconstructed by indiscriminately scanning/deleting the broker.

The existing fixed `gv2mqtt` namespace assumes one bridge instance per broker.
This patch does not add multi-instance isolation or TLS settings.

## Isolated tests

Run the ordinary suite with `cargo test --locked`. For real broker regressions,
install `amqtt==0.12.2` in a separate Python environment and run:

```text
python scripts/test-mqtt-lifecycle.py
```

The runner binds a temporary broker only to `127.0.0.1`, chooses a free port, uses
a temporary cache and terminates the broker afterwards. The Rust tests connect
only to that loopback endpoint. They exercise late/repeated HA subscriptions,
retained states/configs, non-retained commands, graceful/unclean offline,
ownership across process reconstruction, partial enumeration, cold unknown
states, delayed acknowledgements and a real TCP loss/reconnect. Linux also tests
the actual SIGTERM handler followed by acknowledged offline and successful exit.
The runner excludes inherited Govee/MQTT credentials from the child environment.
Tests do not use Govee credentials, LAN discovery or physical devices.

## Deployment boundary

This source patch must be built and packaged for the HA add-on's target Linux
architecture before activation. A Windows test binary is not an HA add-on image.
Replacing an active add-on executable or restarting the bridge interrupts control
and belongs in a separately authorized maintenance window. Isolated tests do not
measure a live HA boot or prove physical lamp response.
