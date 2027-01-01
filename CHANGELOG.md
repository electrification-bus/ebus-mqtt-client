# Changelog

All notable changes to `ebus-mqtt-client` are recorded here. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); the project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html). This file was backfilled from git history and the `v0.1.x` tags; consult `git log` and the tags for the underlying commits.

## [Unreleased]

## [0.10.2] - 2027-01-01

### Fixed

- Under MQTT v5, a non-retained QoS 2 event whose PUBREL had already been sent is no longer published a second time on reconnect ([#27](https://github.com/electrification-bus/ebus-mqtt-client/issues/27)). paho's reconnect reset marks such a message `mqtt_ms_resend_pubrel` and would resend only its PUBREL, but the leftover reclaim took it regardless of state and published it afresh under a new packet id. That is not a retransmission, so no broker can deduplicate it against the first, and a broker that releases a QoS 2 message at PUBREL (mosquitto does) delivered the event twice. The reclaim now drops a non-retained message in `mqtt_ms_resend_pubrel` or `mqtt_ms_wait_for_pubcomp` and reports it as `disposition=pubrelSent`. Dropping an event that cannot be retransmitted is what the protocol leaves available; duplicating it is not. A retained value is exempt and is still republished, because writing the same payload to the same topic again is idempotent while losing it is not. MQTT 3.1.1 was never affected: the wrapper uses a clean session there, so paho's own reset re-publishes these messages anyway.

## [0.10.1] - 2027-01-01

### Documentation

- README states what `is_running` and `is_connected()` each mean, and that a dropped link leaves the first True and the second False, which is the window the hold covers. Code that gates publishing should read `is_running`: gating on the link closes at the moment the hold exists to keep it open, turning a publish that would have landed on reconnect into one never offered. Neither accessor was documented, and the distinction is load-bearing for at least one downstream publish gate.
- README notes what the hold's bound costs a consumer that registers no `on_connect_callback`: an evicted retained publish is gone, with `reason=mqttPendingOverflow` as the only signal, so such a consumer should raise `pending_limit` or republish its tree on connect. A consumer whose connect handler already republishes the whole tree recovers from the eviction without noticing it.

## [0.10.0] - 2026-12-31

### Changed

- **`start(blocking=True)` no longer runs paho's loop on the calling thread, so callbacks in that mode now run on paho's network thread instead.** This is a breaking behavior change and it is silent: no signature changed and nothing raises, so a consumer whose subscription or connect callback mutated unguarded state, or relied on thread affinity for a file descriptor or UI handle, sees it only as a race. Blocking mode now starts the same background loop thread mode does and parks the calling thread until `stop()`. Non-blocking mode and the asyncio driver are unchanged, and were already the only modes the test suite covered.
- `start(blocking=True)` against a broker that is down no longer raises `ConnectionRefusedError` (or any `OSError`) out of `start()`; it retries, as thread mode always has. A caller that caught that exception to fail fast now blocks instead. Watch `is_connected()` or an `on_connect_callback` for the transition.
- `start()` gained a docstring, covering both modes, which thread callbacks run on, the retry behavior, and how blocking mode is released.
- In blocking mode, `stop()` should be called from another thread or a signal handler. From inside a paho callback it still works but costs the whole `stop` timeout and logs `reason=mqttStopTimeout`, because the shutdown waits on the thread running the callback.
- A `start()` that finds a loop already running now returns rather than parking the caller or starting a second loop. paho reports the same condition for a client's own healthy loop and for one a timed-out `stop()` left behind, so the two are told apart by whether this client was already running: a duplicate `start()` on a running client logs `reason=mqttAlreadyStarted` and changes nothing, while an orphaned loop logs `reason=mqttLoopAlreadyRunning` and stands the client down.
- `publish()` and `publish_and_flush()` annotate `data` as `str | bytes | bytearray | int | float | None`, which is what they have always accepted and validated, mirroring paho. The previous `str` understated it, and the package ships `py.typed`, so the annotation is a published contract.

### Fixed

- The release workflow's own test job now installs a broker. Without one every test in `tests/test_broker.py` skips, so the gate that guards a publish was passing without exercising any of the real-broker coverage.
- `build-system` now requires `setuptools>=77`. `project.license` is a PEP 639 SPDX string, which no earlier setuptools can read: a build with 61.0, 75.8.0 or 76.1.0 fails outright, so the declared floor admitted versions that cannot build the project.
- A publish from a thread other than the loop thread could deadlock against a callback in blocking mode. paho writes a publish inline on the publishing thread when it has no network thread of its own; if that write failed, paho ran `on_disconnect` on that thread, waiting for its callback mutex, while `publish()` held the wrapper's publish lock, and a callback on the loop thread that published then waited for that lock. Blocking mode now has a network thread, so paho's inline-write branch is unreachable and the lock-order inversion cannot form. paho's own comment in `loop_forever` states the mode assumes single-threaded use, which is why this is resolved by not running the loop there rather than by synchronizing around it.
- Blocking mode now gets paho's wake-up socket pair, which `loop_start()` creates and `loop_forever()` does not, so a publish breaks the network loop out of its select immediately instead of waiting out the poll interval.

## [0.9.0] - 2026-12-31

### Added

- `wait_until_drained(timeout=5.0)` on `MqttClient`, and an `async` companion on `AsyncioMqttDriver`, returning True once what was published before the call has gone out: the hold is empty, every QoS 1 or 2 message paho was holding has been acknowledged, and paho has no bytes left to write ([#29](https://github.com/electrification-bus/ebus-mqtt-client/issues/29)). Until now the only way to wait was `publish_and_flush()` on one last message, which waits on that message alone, so a caller landing a whole retained tree had to convert a guess about queue depth into a guess about time.

  It is a barrier, not a queue gauge. The wait is for the messages outstanding at entry, by message id, so a client that keeps publishing still finishes rather than chasing a queue length that never reaches zero; True does not mean the queue is empty now. A read-only depth accessor was considered and rejected: `_flush_pending` empties the hold in one assignment and only then sends its entries one at a time, so any accessor not holding the publish lock can report nothing outstanding while a whole tree is unsent, and under the traffic a device generates at shutdown a depth may never be observed at zero.

  Returns False, with what was outstanding logged as `reason=mqttDrainIncomplete`, if the deadline passes; and at once if there is no client, the link is not up, the link drops or is re-established during the wait, or this paho does not expose what it still holds. "Cannot see" is never reported as drained. QoS 0 is covered only as far as paho's socket, because paho records a QoS 0 publish nowhere else, so for those the most that can be said is that the bytes are in the kernel rather than at the broker.

  Call it from the publishing thread, never from a paho callback: those run on paho's network thread, which is the thread that delivers the acknowledgements being waited for. In asyncio mode use the driver's companion, which keeps the blocking wait off the event loop that reads them.

- `publish_and_flush()` logs `reason=mqttPublishFlushUnconfirmed` with the topic and QoS when it returns `False` because the message was not confirmed within `timeout` ([#29](https://github.com/electrification-bus/ebus-mqtt-client/issues/29)). This was the one of its five `False` paths that produced no record at all, and it is the ordinary outcome of flushing a large retained tree under a short bound: paho's `wait_for_publish()` returns rather than raises, and `is_published()` is still false. Under paho 2.x it is also the only arm a plain timeout takes, because that version re-checks the result code after the wait and raises on a failure set while waiting; the existing `reason=mqttPublishFlushTimeout` on the exception arm therefore reports a failed publish there, not an expiry, and keeps its name so that consumers parsing it are not broken.

### Changed

- Records from `client.py` now carry the logger name `ebus_mqtt_client.client` instead of going to the root logger, matching `asyncio_driver.py`. A consumer can re-level or filter the whole package through `logging.getLogger("ebus_mqtt_client")`, or either module on its own. Levels and `reason=` codes are unchanged.

## [0.8.0] - 2026-10-09

### Changed

- What paho keeps from a dropped link is no longer replayed by paho after `on_connect`, uncapped ([#21](https://github.com/electrification-bus/ebus-mqtt-client/issues/21)). These are the QoS 1 and 2 messages paho accepted on the live link and had not finished delivering, and any QoS 1 or 2 publish it refused between the drop and `on_disconnect`. paho's replay sent them after anything `on_connect_callback` published, so an older retained value overwrote the republished one, and in one burst that ignores `max_inflight_messages`, so at QoS 2 mosquitto discarded what exceeded its receive quota. On a connect without a session, `publish()`'s hold now takes them back from paho, in front of what it holds, under its existing rules (newest retained value per topic wins, QoS 1 and 2 events in order, non-retained QoS 0 dropped), and flushes them before `on_connect_callback` on a live link, where paho's inflight cap applies. What paho kept from before `stop()` is dropped. A message taken back has its `MQTTMessageInfo.rc` set to `MQTT_ERR_NO_CONN`, as a held publish has, and that info never completes. Each connect that takes messages back logs `reason=mqttLeftoversReclaimed` with the count and `disposition=held` or `dropped`. The wrapper uses paho's public `Client.drop_out_messages()` where present and otherwise paho's private `_out_messages` and `_out_message_mutex`; without either, paho's replay is left alone. On a connect with a session present, paho resumes its queue as before.
- The `paho-mqtt` requirement is now `paho-mqtt>=1.6.0,<3`. The cap below 3 is there because the fallback above relies on paho internals. The floor rises from 1.5.0 because 1.5.0's `MQTTMessageInfo.wait_for_publish()` takes no timeout, so `publish_and_flush()` raised `TypeError` there; CI's 1.x row already tested 1.6.1.
- Under MQTT v5, a non-retained QoS 2 message whose PUBREL was sent before the link dropped is now published again on reconnect, so subscribers can receive it twice; paho alone would resend only PUBREL ([#27](https://github.com/electrification-bus/ebus-mqtt-client/issues/27)). MQTT 3.1.1 is unaffected: paho's own reset already re-published these.

### Added

- `tests/test_broker.py`: real-mosquitto tests through a TCP proxy that withholds acks and cuts the link. They fail on 0.7.1: a leftover overwriting the `on_connect` republish (QoS 1 and 2, acks withheld or nothing delivered), QoS 2 leftover bursts past the broker quota (40 against the default 20, 250 against 200), a 250-topic tree republish over 250 leftovers, a leftover resurrected after an asyncio-driver stop and restart, and a canary that paho still hands its leftovers to `on_connect` and replays nothing after.

## [0.7.1] - 2026-10-08

### Fixed

- Resubscribing a filter with a different `with_retain` while messages are arriving no longer drops a message. The callback and the flag were stored and read separately, so a message delivered on paho's network thread mid-resubscribe could reach the new callback with the old arity (or the reverse), raise `TypeError`, and be logged as `onMessageClientCallbackException`. They are now stored together and read with one lookup.

## [0.7.0] - 2026-10-08

### Added

- `subscribe()` takes a keyword-only `with_retain` flag ([#24](https://github.com/electrification-bus/ebus-mqtt-client/issues/24)). With `with_retain=True` the subscription's callback receives `(topic, payload, retained)`, where `retained` is paho's `msg.retain` as a `bool`, and a constructor `callback` receives `(topic, payload, param, retained)`. Under MQTT 3.1.1 the broker sets the flag only when it replays a stored retained message to a new subscription, so a subscriber can tell that replay from a live message. The flag is per subscription and is kept by subscription recovery on reconnect. Subscriptions made without it are delivered as before. A delivery carries no record of which subscription caused it and is routed to one matching filter only, so with overlapping filters `retained=True` also marks a replay caused by subscribing any overlapping filter; `subscribe()` logs a warning when a `with_retain` filter overlaps another.

## [0.6.0] - 2026-10-03

### Fixed

- Retained state published while the link is down no longer ends on a stale or dropped value at QoS 1 and 2 ([#20](https://github.com/electrification-bus/ebus-mqtt-client/issues/20)). Such a publish was handed to paho, which stores it and on CONNACK replays its whole queue in one burst that ignores `max_inflight_messages` and lands after `on_connect`. At QoS 1 and 2 a value republished from `on_connect_callback` was then overwritten by paho's older copy. At QoS 2 the burst could also exceed mosquitto's per-client receive quota (`max_inflight_messages`, default 20), and for an MQTT 3.1.1 client mosquitto acknowledges the excess and discards it, so whichever value fell past the quota was lost without any error on either side. A device that builds its tree before the connection is up hit both: with ebus-sdk's `simple-device` and `simple-tree-device` examples the root's retained `$state` ended on `init` instead of `ready`.

  The wrapper now never hands paho a publish while the link is down. Retained publishes at every QoS are held newest-value-per-topic, as QoS 0 already was; non-retained QoS 1 and 2 publishes are held in order, one entry each; non-retained QoS 0 is still dropped. The link counts as down from the disconnect until the flush on the next connect takes the hold, so a publish issued between CONNACK and the flush joins the hold instead of overtaking it. The hold is flushed before `on_connect_callback`, on a live link where paho's inflight cap applies; a retained value the callback republishes wins over a flushed value for the same topic at the same or a higher QoS (a broker may apply QoS 2 only at PUBREL, as mosquitto does, so a lower-QoS republish can be overtaken). `pending_limit` now bounds every held entry, not only QoS 0 retained topics. Nothing is held between `stop()` (the client's or the asyncio driver's) and the next start. Arguments paho rejects (a non-`str` or wildcard topic, an empty topic under MQTT 3.1.1, an invalid QoS, an unencodable payload) still raise from `publish()` while the link is down, as they did when such a publish went to paho. A held publish still returns an `MQTTMessageInfo` with `rc == MQTT_ERR_NO_CONN`.

  Not covered: what paho had accepted on a live link and not finished delivering when the link dropped is still replayed by paho, after `on_connect` and uncapped ([#21](https://github.com/electrification-bus/ebus-mqtt-client/issues/21)).

- `publish_and_flush()` is serialized against the flush, so a final retained value (ebus-sdk publishes its graceful `$state` this way) can no longer land ahead of an older held value for the same topic and be overwritten by it. It returns `False` while the link is down, including between CONNACK and the flush.
- A publish from `on_disconnect_callback` can no longer deadlock against another thread's publish. paho can invoke the callback while holding its own out-queue mutex; such a call now reads the link as down without taking the lock a publishing thread holds across its call into paho.
- With `v5=True`, connecting no longer raises `TypeError`. paho passes MQTTv5 `on_connect` and `on_disconnect` callbacks a trailing `properties` argument that the internal handlers did not accept, so CONNACK raised in the network loop, `on_connect_callback` never ran, and subscriptions were not recovered.

### Changed

- A refused CONNACK (nonzero result code) no longer flushes the hold, recovers subscriptions, or invokes `on_connect_callback`; those now run only on a successful connect. Flushing on a refused connection would mark the link ready and send publishes to paho while it is down.

### Added

- `tests/test_broker.py`: tests against a real mosquitto, started per test on a free port and skipped when no `mosquitto` binary is found; CI installs mosquitto so they run there. These fail on 0.5.0: the pre-connect burst past the broker quota, the `on_connect` republish overwritten by an older value, a publish between CONNACK and the flush, MQTTv5 connect, and a publish after the asyncio driver stops. The file also runs mTLS handshakes against a broker that requires client certificates: certificate and key paths, in-memory certificate and key, a password-protected key, refusal of a client without a certificate, and refusal of a server certificate from an untrusted CA.

## [0.5.0] - 2026-08-21

### Fixed

- Publishing before the connection is up no longer logs a warning, and a QoS 0 retained message issued then is no longer lost. `__init__` registers the broker with `connect_async`, so CONNACK does not arrive until the network loop started by `start()` receives it, and paho refuses every publish issued in between with `MQTT_ERR_NO_CONN`; `publish()` treated that as a fault and warned on each one. For a caller that announces retained state at startup that is a warning per topic on every start, costing journald budget on embedded targets and reading as a broker or auth failure to anyone debugging one. Such a publish now logs a single debug line recording what became of the message, and every other publish failure still warns, now reporting the paho result code.

  What becomes of the message depends on its QoS, because paho only discards some of them. At QoS 1 and 2 (the `publish()` default is QoS 1) paho stores the message in its own out-queue before returning `MQTT_ERR_NO_CONN`, keeps it across reconnects, and re-sends it once CONNACK arrives, so it is left alone. At QoS 0 paho keeps nothing: a retained message is therefore held here and flushed on connect (before subscription recovery and before `on_connect_callback`, so anything the callback publishes is newer and lands after), and a non-retained one is dropped, because it is an event and delivering it after an arbitrary delay announces something that was true once.

  The hold keeps the newest value per topic rather than replaying every attempt in order: retained state is last-value-wins, so a plain queue could write a stale value on top of a newer one published after the connection came up, leaving a device permanently announcing a state it had already left. It is serialised against the flush with a lock, because the flush runs on paho's network thread and the same overwrite is otherwise reachable by a caller publishing concurrently with it. It is bounded by the new per-instance `pending_limit` (default 512 topics, evicting the oldest), with an overflow reported once and then sampled rather than once per drop. A publish refused again mid-flush (the link dropped partway through the drain) goes back into the hold rather than being lost. `stop()` discards anything still held.

  `publish()` still returns paho's `MQTTMessageInfo` unchanged, so a publish refused this way reports `rc == MQTT_ERR_NO_CONN` to the caller whichever branch it took. `publish_and_flush()` was never affected (it checks `is_connected()` and returns `False` early) and keeps its warning: unlike the startup transient, its callers use it to confirm a final message reached the broker, where not-connected genuinely means the message did not land.

## [0.4.0] - 2026-08-03

### Added

- Optional loop-native (asyncio) transport driver `AsyncioMqttDriver` (new `ebus_mqtt_client.asyncio_driver` module) plus a lazy `MqttClient.asyncio_driver()` factory. It pumps an `MqttClient`'s paho network loop on a caller-supplied asyncio event loop (paho socket hooks plus a periodic `loop_misc`) instead of paho's background thread, so a host that already owns an event loop (for example Home Assistant) can run all MQTT I/O on its own loop and inject the client into `ebus_sdk.Controller(mqttc=...)`. Purely additive: no change to `start()` / `stop()` / `from_config()` / `publish` / `subscribe` or the existing callbacks, and thread mode and the driver are mutually exclusive per instance (chosen by the caller). The driver module is not imported when the package is imported (it loads lazily via a module `__getattr__` and the factory), imports only the standard library plus paho, and works across `paho-mqtt>=1.5.0`, so a thread-only consumer (and a constrained/Yocto panel build) never loads it.

## [0.3.0] - 2026-08-02

### Added

- PEP 561 `py.typed` marker: the package now ships its inline type information, so downstream type checkers resolve `MqttClient` to the concrete class instead of `Any`. The marker is wired into both the modern build (`[tool.setuptools.package-data]`) and the legacy `setup.py` shim (`package_data`, for the Yocto/kirkstone path where a bare marker is otherwise dropped); the built wheel and sdist both contain it.

## [0.2.0] - 2026-08-02

### Added

- `on_disconnect_callback` constructor parameter (and matching `from_config` parameter) on `MqttClient`, mirroring the existing `on_connect_callback`. It is invoked from the internal disconnect handler and receives paho's reason code as its single argument, so a caller can react to a dropped or clean connection (for example to mirror connection state into a health readout) instead of polling `is_connected()`. Invoked best-effort: a consumer exception is logged (`reason=onDisconnectCallbackException`) and swallowed so it cannot disrupt paho's network loop. Backward compatible: omitting it preserves current behavior.
- Static type checking with mypy: a `[tool.mypy]` config, `mypy` in the `dev` extra, and a `mypy` job in the `lint.yml` CI workflow. The package now type-checks clean. paho-mqtt is treated as an opaque (untyped, `Any`) dependency via a `paho.*` override (`follow_imports = "skip"`), independent of the installed paho major: 1.x ships no type information, and 2.x ships types for a different callback-API surface than this v1-targeting wrapper uses. This keeps the mypy result stable across `paho-mqtt>=1.5.0`.

### Fixed

- mTLS client-certificate loading no longer raises during construction when a client key is supplied without a client certificate. Such a pair cannot form a certificate chain, so it is now logged (`reason=mqttClientTlsClientKeyWithoutCert`) and skipped, instead of calling `load_cert_chain` with a missing `certfile` (which raised `TypeError`). Server-only TLS and normal client cert + key mTLS are unaffected.

### Changed

- Internal type-annotation hygiene (no behavior change): explicit `Optional` on the `callback` parameters of `__init__` and `from_config`, a type annotation on the `sub_callbacks` dict, and `publish_and_flush` now coerces paho's `is_published()` result to `bool` so its declared `-> bool` return type holds.

## [0.1.8] - 2026-07-20

### Fixed

- Resilient broker connect: construction is no longer coupled to broker availability. `MqttClient.__init__` now calls paho's `connect_async()` (non-blocking, never raising on a down or unreachable broker) instead of the synchronous `connect()`. The real TCP/MQTT connect runs on the network thread started by `start()` -> `loop_start()`, which retries the first connection using the existing reconnect backoff until the broker becomes reachable. Previously a broker that was briefly unavailable at construction time (startup, restart, network blip) made the constructor raise `ConnectionRefusedError`, leaving callers with a silent, never-connecting "zombie" publisher whose every publish was a no-op (`reconnect_delay_set` only governs post-first-connect reconnects, so it never helped a never-connected client). The `connect_async()` call is additionally guarded so construction stays exception-free even on bad connection parameters. Behavioral note for callers: `is_connected()` returns `False` between construction and the first successful connect on the network loop; gate publishes on it (or use `publish_and_flush`, which already checks) if you must not publish before the link is up. A briefly-unavailable broker at startup, restart, or a transient network blip is a normal MQTT condition, so tolerating it at construction time benefits any consumer.

### Changed

- Adopted the eBus "version single source of truth" convention: `__version__` in `src/ebus_mqtt_client/__init__.py` is now the one place the version is written (and is importable at runtime). `pyproject.toml` resolves it dynamically (`dynamic = ["version"]` + `[tool.setuptools.dynamic]`), the `setup.py` legacy shim reads it by regex instead of a hardcoded literal, and the publish workflow gained a "Verify tag matches package version" guard that fails a release whose `v*` tag disagrees with `__version__`. A `## Releasing` section documenting the flow was added to the README.

## [0.1.7] - 2026-07-11

### Added

- `MqttClient.publish_and_flush(topic, data, qos=1, retain=False, timeout=1.0) -> bool`: publish a message and bounded-wait until it is actually sent to the broker. Returns `True` once flushed; returns `False` immediately (never raising, never blocking indefinitely) when there is no client, the client is not connected, the publish result code is a failure, or the flush does not complete within `timeout`. Lets a caller land a final retained message (for example a graceful state update) before a clean disconnect without a fixed sleep.
- Ruff formatting and linting: a `[tool.ruff]` config (line-length 100, target py310, the E/W/F/I/B/UP/SIM lint set), a `ruff-pre-commit` hook, and a `lint.yml` CI job running `ruff check` and `ruff format --check`.
- PyPI version and Ruff badges in the README.

### Changed

- `MqttClient.publish()` now returns paho's `MQTTMessageInfo` (or `None` when there is no client) instead of discarding it, so a caller can `wait_for_publish(timeout)` for a bounded flush. Backward compatible: callers that ignore the return value are unaffected.
- `MqttClient.stop()` is now bounded and broker-independent, taking a `timeout` (default 2.0s). It runs the potentially-blocking `disconnect()` + `loop_stop()` in a daemon helper thread and joins only for `timeout`, so a dead or unreachable broker can no longer stall the caller (previously `loop_stop()` joined the paho network thread with no timeout). The clean DISCONNECT is best-effort and never depended on; shutdown falls back to the daemon thread plus the LWT.
- Applied an initial Ruff format and lint cleanup across `src` and `tests` (no behavior change): import sorting, PEP 604 unions and `collections.abc.Callable`, `except Exception:` in place of bare `except:`, `contextlib.suppress`, and dropping a mutable default argument.

## [0.1.6] - 2026-06-13

### Added

- `MqttClient.unsubscribe(sub)`: remove a subscription's local callback and matcher entry (so a later re-publish will not dispatch and the on-reconnect recovery path will not re-subscribe it) and send UNSUBSCRIBE to the broker. Returns `True` when the filter was known, `False` otherwise.
- `CONTRIBUTING.md`, linked from the README.

### Changed

- Bumped the publish workflow's GitHub Actions to Node 24-compatible versions.

## [0.1.5] - 2026-06-08

### Added

- mTLS client certificate/key configuration for `MqttClient`: `tls_client_cert` / `tls_client_cert_data`, `tls_client_key` / `tls_client_key_data`, and `tls_client_key_password` (with matching `from_config` keys). In-memory PEM data is materialised to a 0600 temp file for the `load_cert_chain` call and unlinked afterward; the `*_data` form takes precedence over the file-path form.

## [0.1.4] - 2026-05-12

### Added

- A `setup.py` shim for compatibility with legacy setuptools that cannot build from `pyproject.toml` alone.

## [0.1.3] - 2026-05-06

### Changed

- Switched the build backend to `setuptools.build_meta` (from hatch).
- Relaxed the `paho-mqtt` dependency floor to `>=1.5.0` for Yocto compatibility.

## [0.1.1] - 2026-03-21

Initial standalone release, extracted from `ebus-sdk` (extraction commits dated 2026-03-14 predate the first tag).

### Added

- `MqttClient`: a wrapper around paho-mqtt v2 providing TLS (secure with CA verification, insecure, or plaintext), automatic reconnection with configurable backoff, subscription recovery on reconnect, topic pattern matching via paho's `MQTTMatcher`, Last Will and Testament (LWT), MQTTv3 and MQTTv5 support, and a `from_config` dict factory.
- `AUTH_TYPE_USER_PASS` constant and username/password authentication.
- MIT `LICENSE` and package metadata.
- PyPI trusted-publishing workflow.
