//! These tests require scripts/test-mqtt-lifecycle.py; all traffic is loopback-only.

use super::hass::*;
use super::retained::{Configs, RetainedDiscovery, RetainedPublisher};
use mosquitto_rs::{Client, Event, Message, QoS};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

// Keep native event-loop handles alive until the test process exits. Windows
// libmosquitto loop-thread teardown can block a test's Drop. The will test
// exercises a real disconnect by killing its own separate child process.
static CLIENTS: once_cell::sync::Lazy<parking_lot::Mutex<Vec<Client>>> =
    once_cell::sync::Lazy::new(|| parking_lot::Mutex::new(Vec::new()));

fn port() -> u16 {
    std::env::var("GOVEE_TEST_MQTT_PORT")
        .expect("Use the isolated broker test runner")
        .parse()
        .unwrap()
}

fn manifest() -> PathBuf {
    PathBuf::from(std::env::var_os("GOVEE_CACHE_DIR").expect("Use the isolated broker runner"))
        .join(format!("govee-mqtt-{}.json", uuid::Uuid::new_v4()))
}

async fn connected(will: bool) -> Client {
    let client = Client::with_auto_id().unwrap();
    CLIENTS.lock().push(client.clone());
    if will {
        configure_availability_will(&client).unwrap();
    }
    tokio::time::timeout(
        Duration::from_secs(5),
        client.connect("127.0.0.1", port().into(), Duration::from_secs(10), None),
    )
    .await
    .expect("Loopback MQTT connection timed out")
    .unwrap();
    client
}

async fn retained(pattern: &str) -> BTreeMap<String, Message> {
    let client = connected(false).await;
    let rx = client.subscriber().unwrap();
    client.subscribe(pattern, QoS::AtLeastOnce).await.unwrap();
    let mut result = BTreeMap::new();
    loop {
        match tokio::time::timeout(Duration::from_millis(300), rx.recv()).await {
            Ok(Ok(Event::Message(message))) => {
                result.insert(message.topic.clone(), message);
            }
            Ok(Ok(_)) => (),
            _ => break,
        }
    }
    result
}

fn configs(ids: &[&str]) -> Configs {
    ids.iter().map(|id| (format!("homeassistant/light/{id}/config"), json!({
        "origin":{"name":"gv2mqtt"}, "unique_id":id, "availability_topic":"gv2mqtt/availability",
        "state_topic":format!("gv2mqtt/light/{id}/state"), "command_topic":format!("gv2mqtt/light/{id}/command"),
    }))).collect()
}

#[tokio::test]
#[ignore = "requires the isolated loopback broker runner"]
async fn mqtt_late_ack_after_timeout_keeps_the_native_client_connected() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = listener.local_addr().unwrap().port();
    let proxy = tokio::spawn(async move {
        let (frontend, _) = listener.accept().await.unwrap();
        let backend = tokio::net::TcpStream::connect(("127.0.0.1", port()))
            .await
            .unwrap();
        let (mut front_read, mut front_write) = frontend.into_split();
        let (mut back_read, mut back_write) = backend.into_split();
        let upstream = tokio::io::copy(&mut front_read, &mut back_write);
        let downstream = async {
            let mut buffer = [0; 8192];
            loop {
                let count = back_read.read(&mut buffer).await.unwrap();
                if count == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
                if front_write.write_all(&buffer[..count]).await.is_err() {
                    break;
                }
            }
        };
        tokio::select! { _ = upstream => (), _ = downstream => () }
    });
    let client = Client::with_auto_id().unwrap();
    CLIENTS.lock().push(client.clone());
    client
        .connect(
            "127.0.0.1",
            proxy_port.into(),
            Duration::from_secs(10),
            None,
        )
        .await
        .unwrap();
    let publisher = RetainedPublisher::with_timeout(client.clone(), Duration::from_millis(50));
    assert!(publisher
        .publish("gv2mqtt/sensor/fixture-late-ack/state", "1")
        .await
        .is_err());
    tokio::time::sleep(Duration::from_millis(500)).await;
    // Dropping mosquitto-rs's ACK future would cause an explicit, permanent
    // disconnect when the delayed PUBACK arrives. A later real publish proves recovery.
    RetainedPublisher::new(client)
        .publish("gv2mqtt/sensor/fixture-late-ack/state", "2")
        .await
        .unwrap();
    assert_eq!(
        retained("gv2mqtt/sensor/fixture-late-ack/state").await
            ["gv2mqtt/sensor/fixture-late-ack/state"]
            .payload,
        b"2"
    );
    proxy.abort();
    let _ = proxy.await;
}

#[tokio::test]
#[ignore = "requires the isolated loopback broker runner"]
async fn mqtt_late_ha_subscriptions_recover_configs_states_and_availability() {
    let client = connected(true).await;
    let hass = test_hass_client(client.clone(), manifest());
    let mut discovery = RetainedDiscovery::open(manifest(), "homeassistant".into()).unwrap();
    discovery
        .publish(
            &RetainedPublisher::new(client.clone()),
            &configs(&["fixture-retained"]),
            true,
        )
        .await
        .unwrap();
    hass.publish_state_obj(
        "gv2mqtt/light/fixture-retained/state",
        json!({"state":"ON", "color_temp":370}),
    )
    .await
    .unwrap();
    test_announce_online(&hass).await.unwrap();
    // Both subscriptions occur after publication, just like HA's late/repeated startup.
    for _ in 0..2 {
        let messages = retained("#").await;
        assert!(messages["homeassistant/light/fixture-retained/config"].retain);
        assert_eq!(
            messages["gv2mqtt/light/fixture-retained/state"].payload,
            br#"{"color_temp":370,"state":"ON"}"#
        );
        assert_eq!(messages["gv2mqtt/availability"].payload, b"online");
        assert!(!messages.contains_key("gv2mqtt/light/fixture-retained/command"));
    }
    assert!(hass
        .publish_state("gv2mqtt/light/fixture-retained/command", "ON")
        .await
        .is_err());
    hass.shutdown().await.unwrap();
    // A racing registration must never overwrite final offline.
    test_announce_online(&hass).await.unwrap();
    assert_eq!(
        retained("gv2mqtt/availability").await["gv2mqtt/availability"].payload,
        b"offline"
    );
}

#[tokio::test]
#[ignore = "requires the isolated loopback broker runner"]
async fn mqtt_owned_cleanup_survives_restart_and_preserves_partial_and_foreign_configs() {
    let client = connected(false).await;
    let path = manifest();
    let publisher = RetainedPublisher::new(client.clone());
    let mut discovery = RetainedDiscovery::open(path.clone(), "homeassistant".into()).unwrap();
    let first = configs(&["fixture-old", "fixture-kept"]);
    client
        .publish(
            "homeassistant/light/foreign-fixture/config",
            "foreign",
            QoS::AtLeastOnce,
            true,
        )
        .await
        .unwrap();
    discovery.publish(&publisher, &first, true).await.unwrap();
    client
        .publish(
            "gv2mqtt/light/fixture-old/state",
            "ON",
            QoS::AtLeastOnce,
            true,
        )
        .await
        .unwrap();
    drop(discovery);
    let mut discovery = RetainedDiscovery::open(path, "homeassistant".into()).unwrap();
    discovery
        .publish(&publisher, &configs(&["fixture-kept"]), false)
        .await
        .unwrap();
    assert!(retained("homeassistant/light/fixture-old/config")
        .await
        .contains_key("homeassistant/light/fixture-old/config"));
    discovery
        .publish(&publisher, &configs(&["fixture-kept"]), true)
        .await
        .unwrap();
    let messages = retained("#").await;
    assert!(!messages.contains_key("homeassistant/light/fixture-old/config"));
    assert!(!messages.contains_key("gv2mqtt/light/fixture-old/state"));
    assert!(messages.contains_key("homeassistant/light/fixture-kept/config"));
    assert_eq!(
        messages["homeassistant/light/foreign-fixture/config"].payload,
        b"foreign"
    );
}

#[tokio::test]
#[ignore = "requires the isolated loopback broker runner"]
async fn mqtt_cold_start_clears_unreported_old_states_without_erasing_fresh_reports() {
    let client = connected(true).await;
    client
        .publish(
            "gv2mqtt/light/fixture-unknown/state",
            "ON",
            QoS::AtLeastOnce,
            true,
        )
        .await
        .unwrap();
    let hass = test_hass_client(client, manifest());
    hass.publish_state("gv2mqtt/light/fixture-current/state", "OFF")
        .await
        .unwrap();
    test_clear_unreported(&hass, &configs(&["fixture-unknown", "fixture-current"]))
        .await
        .unwrap();
    let messages = retained("gv2mqtt/light/+/state").await;
    assert!(!messages.contains_key("gv2mqtt/light/fixture-unknown/state"));
    assert_eq!(
        messages["gv2mqtt/light/fixture-current/state"].payload,
        b"OFF"
    );
    hass.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "requires the isolated loopback broker runner"]
async fn mqtt_ha_offline_is_ignored_and_discovery_does_not_block_message_dispatch() {
    let client = connected(true).await;
    let subscriber = client.subscriber().unwrap();
    let hass = test_hass_client(client.clone(), manifest());
    let state = super::state::StateHandle::default();
    state.set_hass_client(hass.clone()).await;
    state.set_hass_disco_prefix("homeassistant".into()).await;
    let lock = test_hold_registration(&hass).await;
    let handler = tokio::spawn(test_run_loop(state, subscriber, client));
    let sender = connected(false).await;
    // Give the real router time to subscribe before publishing status.
    tokio::time::sleep(Duration::from_millis(100)).await;
    sender
        .publish("homeassistant/status", "offline", QoS::AtLeastOnce, false)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(test_registration_requests(&hass), 0);
    sender
        .publish("homeassistant/status", "online", QoS::AtLeastOnce, false)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while test_registration_requests(&hass) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("Dispatch must continue while a registration is blocked");
    drop(lock);
    hass.shutdown().await.unwrap();
    handler.abort();
    let _ = handler.await;
}

struct Child(std::process::Child);

#[tokio::test]
#[ignore = "requires the isolated loopback broker runner"]
async fn mqtt_proxy_reconnection_resubscribes_and_republishes_before_online() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = listener.local_addr().unwrap().port();
    let (disconnect, receiver) = tokio::sync::oneshot::channel::<()>();
    let proxy = tokio::spawn(async move {
        let mut first = Some(receiver);
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let (mut front, _) = listener.accept().await.unwrap();
            let mut back = tokio::net::TcpStream::connect(("127.0.0.1", port()))
                .await
                .unwrap();
            let signal = first.take();
            connections.spawn(async move {
                if let Some(signal) = signal {
                    tokio::select! { _ = signal => (), _ = tokio::io::copy_bidirectional(&mut front, &mut back) => () }
                } else {
                    let _ = tokio::io::copy_bidirectional(&mut front, &mut back).await;
                }
            });
        }
    });
    let client = Client::with_auto_id().unwrap();
    CLIENTS.lock().push(client.clone());
    configure_availability_will(&client).unwrap();
    client
        .connect(
            "127.0.0.1",
            proxy_port.into(),
            Duration::from_secs(10),
            None,
        )
        .await
        .unwrap();
    let subscriber = client.subscriber().unwrap();
    let hass = test_hass_client(client.clone(), manifest());
    test_announce_starting(&hass).await.unwrap();
    let state = super::state::StateHandle::default();
    state.set_hass_client(hass.clone()).await;
    state.set_hass_disco_prefix("homeassistant".into()).await;
    let handler = tokio::spawn(test_run_loop(state, subscriber, client));
    let sender = connected(false).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    sender
        .publish("homeassistant/status", "online", QoS::AtLeastOnce, false)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if retained("gv2mqtt/availability")
                .await
                .get("gv2mqtt/availability")
                .is_some_and(|m| m.payload == b"online")
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    let first_requests = test_registration_requests(&hass);
    let observer = connected(false).await;
    let events = observer.subscriber().unwrap();
    observer
        .subscribe("gv2mqtt/availability", QoS::AtLeastOnce)
        .await
        .unwrap();
    disconnect.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        let mut offline = false;
        while let Ok(event) = events.recv().await {
            if let Event::Message(message) = event {
                if message.payload == b"offline" {
                    offline = true;
                }
                if offline && message.payload == b"online" {
                    return;
                }
            }
        }
        panic!("Availability observer stopped");
    })
    .await
    .expect("A real TCP loss must lead to offline, resubscription, state and online");
    assert!(test_registration_requests(&hass) > first_requests);
    assert!(retained("homeassistant/sensor/global-version/config")
        .await
        .contains_key("homeassistant/sensor/global-version/config"));
    hass.shutdown().await.unwrap();
    handler.abort();
    proxy.abort();
    let _ = handler.await;
    let _ = proxy.await;
}

impl Drop for Child {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn child_ready(child: &mut Child) -> tokio::task::JoinHandle<()> {
    use std::io::BufRead;
    let stdout = child.0.stdout.take().unwrap();
    let (signal, ready) = tokio::sync::oneshot::channel();
    let drain = tokio::task::spawn_blocking(move || {
        let mut signal = Some(signal);
        for line in std::io::BufReader::new(stdout)
            .lines()
            .map_while(Result::ok)
        {
            if line.contains("WILL_CHILD_READY") {
                if let Some(signal) = signal.take() {
                    let _ = signal.send(());
                }
            }
            // Keep draining after readiness: closing stdout here would make the
            // Linux child fail with SIGPIPE when its test harness prints success.
        }
    });
    tokio::time::timeout(Duration::from_secs(10), ready)
        .await
        .expect("Child MQTT readiness timed out")
        .expect("Child exited before MQTT readiness");
    drain
}

#[tokio::test]
#[ignore = "requires the isolated loopback broker runner"]
async fn mqtt_unexpected_process_loss_publishes_retained_offline_will() {
    use std::process::{Command, Stdio};
    let mut child = Child(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "service::mqtt_tests::mqtt_will_child",
                "--exact",
                "--ignored",
                "--nocapture",
            ])
            .env("GOVEE_TEST_WILL_CHILD", "1")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let drain = child_ready(&mut child).await;
    assert_eq!(
        retained("gv2mqtt/availability").await["gv2mqtt/availability"].payload,
        b"online"
    );
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    drain.await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if retained("gv2mqtt/availability")
                .await
                .get("gv2mqtt/availability")
                .is_some_and(|m| m.payload == b"offline")
            {
                break;
            }
        }
    })
    .await
    .expect("The broker must retain offline after an unclean bridge loss");
}

#[test]
#[ignore = "child process helper for the isolated will test"]
fn mqtt_will_child() {
    if std::env::var("GOVEE_TEST_WILL_CHILD").as_deref() != Ok("1") {
        return;
    }
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let hass = test_hass_client(connected(true).await, manifest());
        test_announce_online(&hass).await.unwrap();
        let graceful = std::env::var("GOVEE_TEST_GRACEFUL_CHILD").as_deref() == Ok("1");
        let mut signal = Box::pin(shutdown_signal());
        if graceful {
            // Poll the actual handler before publishing readiness; yielding to a
            // spawned task would not guarantee SIGTERM registration on another worker.
            tokio::select! {
                biased;
                result = signal.as_mut() => panic!("Signal handler ended before readiness: {result:?}"),
                _ = tokio::task::yield_now() => (),
            }
        }
        println!("WILL_CHILD_READY");
        use std::io::Write;
        std::io::stdout().flush().unwrap();
        if graceful {
            signal.await.unwrap();
            hass.shutdown().await.unwrap();
        } else {
            std::future::pending::<()>().await;
        }
    });
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires the isolated loopback broker runner"]
async fn mqtt_sigterm_graceful_shutdown_publishes_offline_before_exit() {
    use std::process::{Command, Stdio};
    let mut child = Child(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "service::mqtt_tests::mqtt_will_child",
                "--exact",
                "--ignored",
                "--nocapture",
            ])
            .env("GOVEE_TEST_WILL_CHILD", "1")
            .env("GOVEE_TEST_GRACEFUL_CHILD", "1")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let drain = child_ready(&mut child).await;
    assert!(Command::new("kill")
        .args(["-TERM", &child.0.id().to_string()])
        .status()
        .unwrap()
        .success());
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                assert!(status.success());
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("SIGTERM must finish graceful shutdown");
    drain.await.unwrap();
    assert_eq!(
        retained("gv2mqtt/availability").await["gv2mqtt/availability"].payload,
        b"offline"
    );
}
