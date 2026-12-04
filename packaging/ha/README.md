# Govee2MQTT Startup: local Home Assistant app

This ARM64 package contains a precompiled release binary and the exact runtime
files tested in CI. Installation only assembles a small container from a pinned
Home Assistant Debian Bookworm base; it does not compile Rust on the HA host.
The archive contains no user credentials or household configuration.

The Dockerfile pins its Debian `FROM` image directly. It does not depend on the
deprecated `build.yaml` format: Supervisor versions can reject digest references
there and inject an Alpine `BUILD_FROM` fallback. CI passes those same fallback
arguments and verifies that the installed runtime remains Debian and can execute
the glibc ARM64 binary before testing the full entrypoint.

The app is an alternative to the upstream bridge, with a separate slug and
**manual startup**. It preserves the `gv2mqtt` MQTT namespace, discovery IDs and
option schema. Keep the original app installed for rollback. Never run both
bridges against the same broker at once. The entrypoint refuses to start when
another process is already listening on the bridge HTTP port (8056).

## Prepare without activation

Keep the archive and SHA256SUMS in an inactive staging folder. Do not copy it into
the local app directory, install, start, reload MQTT or restart HA during staging.
Verify SHA256SUMS before a later installation. Confirm the HA architecture is
`aarch64` and preserve a recent full backup and its recovery key.

## Install during an authorized maintenance window

1. Copy the `govee2mqtt_startup` directory into HA's local app directory (`/addons`
   as seen by the Terminal/SSH app). Refresh the app store's local applications.
2. Install **Govee to MQTT Bridge (Startup)**. Leave Start on boot and watchdog off.
   Installation must finish before stopping the original bridge.
3. Copy the original app options directly inside HA. Keep credentials on HA;
   never add them to this package, Git or a support report. Use the same MQTT
   discovery prefix and network settings. Preserve any original app config files.
4. Record the original boot/watchdog settings, stop the original bridge, then
   start this alternative. Do not restart HA or reload MQTT just for the bridge.
5. Verify the bridge announces online, existing entity IDs remain, MQTT lights
   recover, and manual light controls work. Only then enable automatic recovery
   and Start on boot here, and disable them on the original app.

The bridge's service account may differ because this is another app instance;
HA supplies MQTT credentials through the normal `mqtt:need` service. Existing
explicit broker credentials can instead be copied inside HA if appropriate.

## Roll back

Stop this alternative first, then start the original app with its untouched
options/data. Restore its original boot/watchdog settings. Do not uninstall the
original, erase retained MQTT topics, change HA device IDs or rename entities.
The original bridge can republish its non-retained state; allow its normal
registration delay. The new ownership manifest stays in this app's private data.

## Validation

`BUILD.json` records the source commit, binary digest, pinned builder/base images
and package version. `SHA256SUMS` covers every package file. CI builds the same
Dockerfile, runs the actual Bashio entrypoint on an isolated internal network
with a fictional broker and no cloud credentials, and tests late subscriptions,
duplicate-start refusal, graceful stop, persistent restart and the offline will.
No physical devices or household HA are used for these tests.
