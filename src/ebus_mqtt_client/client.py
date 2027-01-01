import contextlib
import logging
import os
import ssl
import tempfile
import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import paho.mqtt.client as mqtt
import paho.mqtt.matcher as matcher

if TYPE_CHECKING:
    import asyncio
    import concurrent.futures

    from ebus_mqtt_client.asyncio_driver import AsyncioMqttDriver

_LOGGER = logging.getLogger(__name__)

# Default broker configuration
MQTT_DEFAULT_HOST = "127.0.0.1"
MQTT_DEFAULT_PORT = 1883

# Authentication types
AUTH_TYPE_USER_PASS = "USER_PASS"

# How many not-yet-connected publishes to hold (MqttClient.publish): one per
# retained topic, one per non-retained QoS 1/2 event.
# Sized to cover a whole device tree, which is the realistic worst case, while
# still being a bound: a client that never connects must not grow forever.
PENDING_LIMIT = 512

# How often wait_until_drained re-reads what is still outstanding. paho offers no
# drained notification to wait on, so the wait polls, backing off from the first
# interval to the second.
DRAIN_POLL_MIN = 0.005
DRAIN_POLL_MAX = 0.05
# How long one poll waits for paho's out-queue mutex before treating the reading
# as inconclusive and trying again. paho holds that mutex across its CONNACK
# replay, including the socket writes, and across a consumer's on_publish, so an
# unbounded wait for it could outlast the caller's own deadline inside here.
DRAIN_PEEK_TIMEOUT = 0.05


def _pubrel_already_sent(msg: Any) -> bool:
    """Whether paho had sent PUBREL for this QoS 2 message before the link went.

    paho's reconnect reset marks such a message ``mqtt_ms_resend_pubrel``, and
    one the reset found already awaiting PUBCOMP keeps
    ``mqtt_ms_wait_for_pubcomp``. Either way the PUBREL may have reached the
    broker, and a broker that releases a QoS 2 message at PUBREL (mosquitto
    does) may already have delivered it.

    The names are module-level in both majors, plain ints in 1.6.1 and an
    ``IntEnum`` in 2.x; the fallbacks are their 1.6.1 values, so a paho that
    stops exporting them still compares correctly.
    """
    state = getattr(msg, "state", None)
    if state is None:
        return False
    return state in (
        getattr(mqtt, "mqtt_ms_resend_pubrel", 4),
        getattr(mqtt, "mqtt_ms_wait_for_pubcomp", 7),
    )


def _validate_publish(topic: Any, data: Any, qos: Any, v5: bool) -> None:
    """Raise what paho's publish() raises for arguments it would reject.

    A publish held while the link is down never reaches paho until the flush,
    which runs on paho's network thread, where an exception would end the loop.
    Checking here keeps the error with the caller, as paho itself does. Mirrors
    paho 2.1.0 ``Client.publish`` and ``_encode_payload`` (1.6.1 is the same).
    """
    if not v5 and (topic is None or len(topic) == 0):
        raise ValueError("Invalid topic.")
    topic_bytes = topic.encode("utf-8")
    if b"+" in topic_bytes or b"#" in topic_bytes:
        raise ValueError("Publish topic cannot contain wildcards.")
    if len(topic_bytes) > 65535:
        raise ValueError("Publish topic is too long.")
    if qos < 0 or qos > 2:
        raise ValueError("Invalid QoS level.")
    if isinstance(data, str):
        size = len(data.encode("utf-8"))
    elif isinstance(data, (int, float)):
        size = len(str(data))
    elif data is None:
        size = 0
    elif isinstance(data, (bytes, bytearray)):
        size = len(data)
    else:
        raise TypeError("payload must be a string, bytearray, int, float or None.")
    if size > 268435455:
        raise ValueError("Payload too large.")


def _filters_overlap(a: str, b: str) -> bool:
    """True when some topic matches both filters ``a`` and ``b``.

    Follows MQTT matching: ``+`` matches one level, ``#`` matches the parent
    level and everything below it, and a wildcard in the first level does not
    match a topic that starts with ``$``.
    """
    la, lb = a.split("/"), b.split("/")
    for i, (x, y) in enumerate(zip(la, lb, strict=False)):
        if x in ("#", "+") or y in ("#", "+"):
            if i == 0 and (x.startswith("$") or y.startswith("$")):
                return False
            if x == "#" or y == "#":
                return True
            continue
        if x != y:
            return False
    if len(la) == len(lb):
        return True
    longer = la if len(la) > len(lb) else lb
    return len(longer) == min(len(la), len(lb)) + 1 and longer[-1] == "#"


class MqttClient:
    """MQTT client wrapper around paho-mqtt.

    Provides TLS support (secure, insecure, and none), automatic reconnection
    with backoff, subscription recovery on reconnect, topic pattern matching
    via paho's MQTTMatcher, and Last Will and Testament (LWT) support.

    Construction is decoupled from broker availability: ``__init__`` registers
    the connection target with ``connect_async`` but does not open a socket, so a
    down or briefly-unavailable broker never makes construction block or raise.
    The actual connect happens on the network thread started by :meth:`start`,
    which keeps retrying (with the reconnect backoff) until the broker appears.
    Use :meth:`is_connected` to observe when the link is up.

    Because of that deferral, a retained publish issued while the link is down is
    held (newest value per topic, bounded) and flushed on connect, ahead of
    ``on_connect_callback``, rather than dropped or left to paho's replay. A
    non-retained one is held in order at QoS 1 and 2 and dropped at QoS 0; see
    :meth:`publish`.
    """

    def __init__(
        self,
        client_id: str,
        endpoint: str,
        port: int,
        callback: Callable[[bytes | bytearray, Any], None] | None = None,
        username=None,
        password=None,
        use_tls: bool | None = False,
        tls_ca_cert: str | None = None,
        tls_ca_data: str | bytes | None = None,
        tls_insecure: bool | None = True,
        tls_client_cert: str | None = None,
        tls_client_cert_data: str | bytes | None = None,
        tls_client_key: str | None = None,
        tls_client_key_data: str | bytes | None = None,
        tls_client_key_password: str | None = None,
        v5: bool | None = False,
        lwt: dict | None = None,
        on_connect_callback: Callable | None = None,
        on_disconnect_callback: Callable | None = None,
    ):
        self.client_id = client_id
        self._v5 = bool(v5)
        try:
            if v5:
                self.mqttc = mqtt.Client(client_id=self.client_id, protocol=mqtt.MQTTv5)
            else:
                self.mqttc = mqtt.Client(client_id=self.client_id)
        except Exception:
            _LOGGER.exception("reason=mqttClientInstantiationException")

        # Last Will and Testament
        if lwt:
            self.lwt_topic = lwt.get("topic", None)
            self.lwt_payload = lwt.get("payload", None)
            self.lwt_retain = lwt.get("retain", True)
            self.lwt_qos = lwt.get("qos", 0)
            if self.lwt_topic and self.lwt_payload:
                self.mqttc.will_set(
                    topic=self.lwt_topic,
                    payload=self.lwt_payload,
                    retain=self.lwt_retain,
                    qos=self.lwt_qos,
                )

        self.mqttc.reconnect_delay_set(min_delay=1, max_delay=30)
        self.mqttc.on_connect = self._on_connect
        self.mqttc.on_disconnect = self._on_disconnect
        self.mqttc.on_message = self._on_message
        self.mqttc.user_data_set(callback)
        self.sub_callbacks: dict[str, tuple[Any, int]] = {}
        # What _on_message delivers per filter: (param, with_retain). One
        # assignment writes both and one lookup reads both, so paho's network
        # thread never pairs a resubscribe's new param with the old flag.
        self._sub_delivery: dict[str, tuple[Any, bool]] = {}
        self.sub_matcher = matcher.MQTTMatcher()
        self.on_connect_callback = on_connect_callback
        self.on_disconnect_callback = on_disconnect_callback

        self.is_running = False
        # Publishes issued while the link is down. A retained publish is keyed by
        # its topic (newest value wins); a non-retained one by a unique
        # ("event", n) key, so events keep their order and are never merged.
        # Values are (topic, data, qos, retain). See publish().
        self._pending: OrderedDict[str | tuple[str, int], tuple[str, Any, int, bool]] = (
            OrderedDict()
        )
        self._pending_seq = 0
        self._pending_dropped = 0
        # How far entries put back in front of the hold by an interrupted flush
        # widen pending_limit until the next flush.
        self._pending_extra = 0
        # Set by stop(), cleared by start(): nothing is held while stopped.
        self._stopped = False
        # Set by stop(), cleared by the next connect: what paho still holds from
        # before the stop is dropped there rather than reclaimed (GH #21).
        self._drop_leftovers = False
        # Whether publishes may go to paho: set when the flush on connect takes
        # the hold (under _pending_lock, so later publishes queue behind it),
        # cleared on disconnect. Distinct from paho's is_connected(), which turns
        # true at CONNACK, before the flush.
        self._link_ready = False
        # Bumped whenever the flush marks the link ready. wait_until_drained
        # carries it, so an acknowledgement is never confused with the same
        # message being sent again on a later link: a reconnect reuses neither
        # the message ids it was waiting on nor the hold entries the next flush
        # reclaims, so both halves of its predicate would otherwise read clean
        # while nothing had landed.
        self._link_epoch = 0
        # Lock order, never reversed: _pending_lock, then _hold_lock.
        # _pending_lock serialises every publish that reaches paho against the
        # flush. _hold_lock guards the hold and _link_ready and is never held
        # across a call into paho, so the not-ready path can take it from inside
        # a paho callback, which paho may run while holding its own locks.
        self._pending_lock = threading.Lock()
        self._hold_lock = threading.Lock()
        # What start(blocking=True) parks the caller on; set by stop().
        self._stopped_event = threading.Event()
        # Per-instance so a consumer can tune the bound without subclassing.
        self.pending_limit = PENDING_LIMIT
        if username and password:
            self.mqttc.username_pw_set(username, password)
        if use_tls:
            if (tls_ca_cert or tls_ca_data) and not tls_insecure:
                # Verify server certificate against provided CA cert
                if tls_ca_data:
                    _LOGGER.info("reason=mqttClientTlsSecure,ca_data=provided")
                    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
                    context.load_verify_locations(cadata=tls_ca_data)
                else:
                    _LOGGER.info(f"reason=mqttClientTlsSecure,ca_cert={tls_ca_cert}")
                    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
                    context.load_verify_locations(cafile=tls_ca_cert)
                self._load_client_cert_chain(
                    context,
                    tls_client_cert,
                    tls_client_cert_data,
                    tls_client_key,
                    tls_client_key_data,
                    tls_client_key_password,
                )
                self.mqttc.tls_set_context(context)
                self.mqttc.tls_insecure_set(False)
            else:
                # Insecure mode - skip certificate verification
                _LOGGER.info("reason=mqttClientTlsInsecure")
                context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
                context.check_hostname = False
                context.verify_mode = ssl.CERT_NONE
                self._load_client_cert_chain(
                    context,
                    tls_client_cert,
                    tls_client_cert_data,
                    tls_client_key,
                    tls_client_key_data,
                    tls_client_key_password,
                )
                self.mqttc.tls_set_context(context)
                self.mqttc.tls_insecure_set(True)
        # Resilient connect: use connect_async (which never blocks and never
        # raises on a down or unreachable broker) instead of the synchronous
        # connect(). The real TCP/MQTT connect runs on the network thread started
        # by start() -> loop_start(), which retries the first connection using the
        # reconnect backoff set above until the broker becomes reachable. This
        # decouples construction from broker availability: a broker that is briefly
        # unavailable at construction time (startup, restart, network blip) no
        # longer yields a silent, never-connecting zombie publisher. Guard the call
        # so construction stays exception-free even on bad connection parameters.
        try:
            self.mqttc.connect_async(endpoint, port, keepalive=60)
        except Exception:
            _LOGGER.exception(f"reason=mqttClientConnectAsyncException,client={self.client_id}")

    @staticmethod
    def _load_client_cert_chain(
        context: ssl.SSLContext,
        client_cert: str | None,
        client_cert_data: str | bytes | None,
        client_key: str | None,
        client_key_data: str | bytes | None,
        client_key_password: str | None,
    ) -> None:
        """Load a client certificate (and optional key) into the SSL context for mTLS.

        Prefers the in-memory ``*_data`` form over the file-path form when both are
        supplied (parallel to the CA cert precedence). ``ssl.SSLContext.load_cert_chain``
        only accepts file paths, so in-memory data is materialised to a 0600 temp file
        for the duration of the load and then unlinked.
        """
        if not any((client_cert, client_cert_data, client_key, client_key_data)):
            return

        if client_cert and client_cert_data:
            _LOGGER.warning("reason=mqttClientTlsClientCertConflict,using=data,ignored=path")
        if client_key and client_key_data:
            _LOGGER.warning("reason=mqttClientTlsClientKeyConflict,using=data,ignored=path")

        cert_data = client_cert_data if client_cert_data is not None else None
        key_data = client_key_data if client_key_data is not None else None
        cert_path = client_cert if cert_data is None else None
        key_path = client_key if key_data is None else None

        tmp_paths = []
        try:
            if cert_data is not None:
                cert_path = MqttClient._materialise_pem(cert_data, suffix=".crt")
                tmp_paths.append(cert_path)
            if key_data is not None:
                key_path = MqttClient._materialise_pem(key_data, suffix=".key")
                tmp_paths.append(key_path)

            if cert_path is None:
                # A client key with no client cert cannot form a certificate
                # chain (load_cert_chain requires a certfile), so there is
                # nothing to load. Log and skip rather than call load_cert_chain
                # with a missing certfile. The client cert is not loaded, so mTLS
                # is effectively not configured; if the broker requires a client
                # cert the TLS handshake will fail later. The finally block still
                # unlinks any key temp file materialised above.
                _LOGGER.warning(
                    "reason=mqttClientTlsClientKeyWithoutCert,effect=clientCertNotLoaded,mtls=disabled"
                )
                return

            _LOGGER.info(
                "reason=mqttClientTlsClientCertLoaded,cert=%s,key=%s",
                "data" if cert_data is not None else cert_path,
                "data" if key_data is not None else (key_path or "inline-with-cert"),
            )
            context.load_cert_chain(
                certfile=cert_path,
                keyfile=key_path,
                password=client_key_password,
            )
        finally:
            for path in tmp_paths:
                with contextlib.suppress(OSError):
                    os.unlink(path)

    @staticmethod
    def _materialise_pem(data: str | bytes, suffix: str) -> str:
        """Write PEM/DER bytes or string to a 0600 temp file and return its path."""
        payload = data.encode("utf-8") if isinstance(data, str) else data
        fd, path = tempfile.mkstemp(suffix=suffix, prefix="ebus-mqtt-")
        try:
            os.write(fd, payload)
        finally:
            os.close(fd)
        return path

    @classmethod
    def from_config(
        cls,
        mqtt_cfg: dict,
        client_id: str,
        callback: Callable[[bytes | bytearray, Any], None] | None = None,
        lwt: dict | None = None,
        on_connect_callback: Callable | None = None,
        on_disconnect_callback: Callable | None = None,
    ) -> "MqttClient":
        """Create an MqttClient from a configuration dictionary.

        Args:
            mqtt_cfg: Configuration dictionary with keys:
                - host: Broker hostname/IP (default: '127.0.0.1')
                - port: Broker port (default: 1883)
                - use_tls: Enable TLS (default: False)
                - tls_ca_cert: Path to CA certificate file (optional)
                - tls_ca_data: CA certificate content as PEM string or DER bytes (optional)
                - tls_insecure: Skip certificate verification (default: True)
                - tls_client_cert: Path to client certificate PEM (optional, mTLS)
                - tls_client_cert_data: Client cert as PEM string or DER bytes (optional, mTLS)
                - tls_client_key: Path to client private key PEM (optional, mTLS)
                - tls_client_key_data: Client key as PEM string or DER bytes (optional, mTLS)
                - tls_client_key_password: Passphrase for an encrypted client key (optional)
                - authentication: Dict with 'type', 'username', 'password' (optional)
            client_id: MQTT client identifier
            callback: Message callback function (optional)
            lwt: Last Will and Testament dict (optional)
            on_connect_callback: Callback invoked on successful connection (optional)
            on_disconnect_callback: Callback invoked on disconnect, receiving the
                paho reason code as its single argument (optional)

        Returns:
            Configured MqttClient instance
        """
        endpoint = mqtt_cfg.get("host", MQTT_DEFAULT_HOST)
        port = mqtt_cfg.get("port", MQTT_DEFAULT_PORT)
        use_tls = mqtt_cfg.get("use_tls", False)
        tls_ca_cert = mqtt_cfg.get("tls_ca_cert")
        tls_ca_data = mqtt_cfg.get("tls_ca_data")
        tls_insecure = mqtt_cfg.get("tls_insecure", True)
        tls_client_cert = mqtt_cfg.get("tls_client_cert")
        tls_client_cert_data = mqtt_cfg.get("tls_client_cert_data")
        tls_client_key = mqtt_cfg.get("tls_client_key")
        tls_client_key_data = mqtt_cfg.get("tls_client_key_data")
        tls_client_key_password = mqtt_cfg.get("tls_client_key_password")

        # Extract authentication credentials
        username = None
        password = None
        auth = mqtt_cfg.get("authentication", {})
        if auth.get("type") == AUTH_TYPE_USER_PASS:
            username = auth.get("username")
            password = auth.get("password")

        _LOGGER.info(
            f"reason=mqttClientFromConfig,host={endpoint},port={port},useTls={use_tls},clientID={client_id}"
        )

        return cls(
            client_id=client_id,
            endpoint=endpoint,
            port=port,
            callback=callback,
            username=username,
            password=password,
            use_tls=use_tls,
            tls_ca_cert=tls_ca_cert,
            tls_ca_data=tls_ca_data,
            tls_insecure=tls_insecure,
            tls_client_cert=tls_client_cert,
            tls_client_cert_data=tls_client_cert_data,
            tls_client_key=tls_client_key,
            tls_client_key_data=tls_client_key_data,
            tls_client_key_password=tls_client_key_password,
            lwt=lwt or {},
            on_connect_callback=on_connect_callback,
            on_disconnect_callback=on_disconnect_callback,
        )

    def is_connected(self):
        """Check if MQTT client is connected."""
        return self.mqttc.is_connected() if hasattr(self, "mqttc") else False

    def start(self, blocking=False):
        """Start the network loop, on a background thread either way.

        ``blocking=False`` returns at once and leaves paho's loop running on its
        own thread. ``blocking=True`` starts the same thread and then parks the
        calling thread until :meth:`stop`, for a consumer whose main thread has
        nothing else to do.

        **Callbacks never run on the calling thread**, in either mode. They run
        on paho's network thread, so a subscription callback, a connect
        callback and a publish from a worker thread are concurrent with each
        other and the consumer's own state needs its own guarding. Blocking mode
        ran paho's loop on the calling thread before 0.10.0, which delivered
        callbacks there; see the changelog.

        A broker that is down is retried rather than raised, in both modes: the
        connection is established on the loop, not here. Watch
        ``is_connected()`` or an ``on_connect_callback`` for the transition,
        not this call's return.

        :meth:`stop` is what releases blocking mode, and it must come from
        another thread or a signal handler. Calling it from a paho callback
        works but costs the whole ``stop`` timeout and logs
        ``reason=mqttStopTimeout``, because the shutdown waits on the very
        thread running the callback. Calling ``mqttc.disconnect()`` directly
        releases the caller only once paho's loop has actually exited, which is
        noticed within a second.
        """
        # Read before anything below overwrites it: paho returns INVAL for any
        # loop that is already running, including this client's own healthy one,
        # so the two cases are told apart here rather than from paho's return.
        was_running = self.is_running
        # Cleared first, so a stop() that lands before the loop exists cannot
        # have its release discarded and park the caller for good.
        self._stopped_event.clear()
        self.is_running = True
        self._resume_hold()
        # Compared against INVAL rather than SUCCESS because paho 1.6.1's
        # loop_start returns None on success.
        if self.mqttc.loop_start() == mqtt.MQTT_ERR_INVAL:
            if was_running:
                # A duplicate start() on a client that is already running. The
                # loop it wanted is the one already there, so this is a no-op
                # and must stay one: tearing the hold down here would silently
                # drop every later publish on a link that is still up.
                _LOGGER.warning(f"reason=mqttAlreadyStarted,client={self.client_id}")
                return
            # A loop with no running client behind it, which stop() leaves when
            # its bounded shutdown timed out. Nothing here owns it.
            _LOGGER.error(f"reason=mqttLoopAlreadyRunning,client={self.client_id}")
            self.is_running = False
            self._discard_hold()
            return
        if not blocking:
            return
        # Gated on is_running as well as the event: stop() clears that first, so
        # a release is never missed even if it lands between the clear above and
        # the wait. Waited in slices so a signal handler on this thread runs.
        while self.is_running and not self._stopped_event.wait(0.25):
            if self.is_running and not self._loop_alive():
                # paho's loop ended without stop(): a consumer's own
                # mqttc.disconnect(), or the loop thread dying.
                _LOGGER.warning(f"reason=mqttLoopExited,client={self.client_id}")
                self.is_running = False
                break

    def _loop_alive(self) -> bool:
        """Whether paho's network loop is still running.

        paho 2.x clears ``_thread`` when ``loop_forever`` returns; 1.6.1 leaves
        the object in place until ``loop_stop()`` joins it, so there it is the
        thread's own liveness that says. A paho exposing neither is reported as
        alive, which leaves :meth:`stop` as the only release, as documented.
        """
        thread = getattr(self.mqttc, "_thread", False)
        if thread is False:
            return True
        if thread is None:
            return False
        return bool(getattr(thread, "is_alive", lambda: True)())

    def asyncio_driver(
        self,
        loop: "asyncio.AbstractEventLoop | None" = None,
        executor: "concurrent.futures.Executor | None" = None,
    ) -> "AsyncioMqttDriver":
        """Return an :class:`AsyncioMqttDriver` bound to this client.

        Optional loop-native alternative to :meth:`start`: drives paho's network
        loop on an asyncio event loop instead of a background thread. Mutually
        exclusive with :meth:`start` per instance. The driver module is imported
        lazily here, so a thread-mode consumer never loads it.

        Call this from within a running event loop, or pass ``loop=`` explicitly;
        with ``loop=None`` the driver resolves the loop via
        ``asyncio.get_running_loop()`` and raises off-loop.
        """
        from ebus_mqtt_client.asyncio_driver import AsyncioMqttDriver

        return AsyncioMqttDriver(self, loop, executor)

    def stop(self, timeout: float = 2.0):
        """Stop the client within a small, broker-independent time bound.

        Shutdown must not depend on the broker being reachable. On a coordinated
        gateway reboot the broker can stop before its consumers, so stop() may run
        against a dead broker; a stop() that blocks then eats the service's
        SIGTERM budget and stalls the reboot.

        paho's ``loop_stop()`` joins the network thread with no timeout, which can
        stall the caller if that thread is wedged in a socket op or a reconnect
        backoff sleep. The paho 2.x network thread is a daemon, so it never blocks
        interpreter exit; we therefore run the potentially-blocking disconnect and
        loop_stop() in a helper thread and bound our wait on it with ``timeout``.
        If shutdown does not finish in time we return anyway and rely on the daemon
        thread plus the LWT (set at construction) to signal that we are gone. We do
        a best-effort clean DISCONNECT (to suppress the LWT when the broker is
        alive) but never depend on the broker ACKing it.
        """
        self.is_running = False
        if hasattr(self, "mqttc"):
            # Shorten any future reconnect backoff so the network thread is not
            # parked in a long sleep we would otherwise have to wait out.
            with contextlib.suppress(Exception):
                self.mqttc.reconnect_delay_set(min_delay=1, max_delay=1)
            shutdown = threading.Thread(
                target=self._shutdown_mqttc,
                name=f"mqtt-stop-{self.client_id}",
                daemon=True,
            )
            shutdown.start()
            shutdown.join(timeout)
            if shutdown.is_alive():
                _LOGGER.warning(f"reason=mqttStopTimeout,client={self.client_id},timeout={timeout}")
        # Drop anything still held: a stopped client has no connect left to
        # flush it on, and replaying it if the caller starts the client again
        # would resurrect state from before the stop.
        self._discard_hold()
        # Release subscription callbacks and matcher to free memory
        self.sub_callbacks.clear()
        self._sub_delivery.clear()
        self.sub_matcher = matcher.MQTTMatcher()
        self.on_connect_callback = None
        self.on_disconnect_callback = None
        # Last: releases a caller parked in start(blocking=True), once there is
        # nothing left for it to come back to.
        self._stopped_event.set()

    def _discard_hold(self) -> None:
        """Drop everything held and hold nothing until :meth:`_resume_hold`.

        Called by both stop paths (this client's and the asyncio driver's): a
        stopped client has no connect left to flush on, and replaying held
        state if it is started again would resurrect state from before the stop.
        """
        with self._hold_lock:
            self._link_ready = False
            self._stopped = True
            self._drop_leftovers = True
            self._pending.clear()
            self._pending_dropped = 0
            self._pending_extra = 0

    def _resume_hold(self) -> None:
        """Hold publishes again while the link is down (both start paths)."""
        with self._hold_lock:
            self._stopped = False

    def _shutdown_mqttc(self):
        """Best-effort disconnect + loop_stop; runs in a bounded helper thread.

        Takes no wrapper lock, and must not start: paho's loop has usually
        exited by the time ``disconnect()`` runs here, so paho writes the
        DISCONNECT inline on this thread, and a failed write runs
        ``on_disconnect`` here too. Holding _pending_lock across that would
        recreate the lock-order inversion that running paho's loop off the
        calling thread removed from :meth:`publish`.
        """
        with contextlib.suppress(Exception):
            self.mqttc.disconnect()
        try:
            self.mqttc.loop_stop()
        except Exception:
            _LOGGER.warning(f"reason=mqttLoopStopException,client={self.client_id}", exc_info=True)

    def publish(
        self,
        topic: str,
        data: str | bytes | bytearray | int | float | None,
        qos: int = 1,
        retain: bool = False,
    ) -> mqtt.MQTTMessageInfo | None:
        """Publish a message and return an MQTTMessageInfo (or None if no client).

        Returning the message info lets a caller optionally wait for the message
        to be flushed to the broker via ``msg_info.wait_for_publish(timeout)``.
        See :meth:`publish_and_flush` for a bounded convenience wrapper.

        Publishing while the link is down is an expected condition here, not a
        fault: ``__init__`` deliberately uses ``connect_async``, so CONNACK does
        not arrive until the network loop started by :meth:`start` gets it. The
        link counts as down from the disconnect until the flush on the next
        connect takes the hold, so a publish issued after CONNACK but before the
        flush joins the hold behind the older values rather than overtaking
        them. Such a publish is never handed to paho and never logged as a
        failure. It is held here (see :meth:`_hold`) and flushed on connect,
        before the subscription recovery and before ``on_connect_callback``:

        * a **retained** publish, at any QoS, is held newest-value-per-topic.
          Retained messages are state, and state that was true before the link
          came up is still true after it, but only the latest value of it.
        * a **non-retained** publish at **QoS 1 or 2** is held in order, one
          entry per publish, so every event is delivered once.
        * a **non-retained** publish at **QoS 0** is dropped: delivering a
          fire-and-forget event after an arbitrary delay announces something
          that was true once, which is worse than not delivering it.

        paho is kept out of this because of what it does with a QoS 1 or 2
        publish it refuses: it stores it and, on CONNACK, replays its whole queue
        in one burst that ignores ``max_inflight_messages`` and lands after
        anything ``on_connect`` published, so a stale value can overwrite a fresh
        one. At QoS 2 the burst can also exceed the broker's receive quota
        (mosquitto's ``max_inflight_messages``, default 20); mosquitto
        acknowledges the excess from an MQTT 3.1.1 client and discards it
        (GH #20). For the same reason, what paho keeps from a dropped link (QoS
        1 and 2 messages it accepted on the live link and had not finished
        delivering, and any it refused between the drop and ``on_disconnect``)
        is taken back on the next connect without a session and put in front
        of the hold, under the rules above, so the flush sends it (GH #21).
        What paho kept from before :meth:`stop` is dropped instead.

        Arguments paho would reject (a non-``str`` or wildcard topic, an empty
        topic under MQTT 3.1.1, a QoS outside 0-2, a payload paho cannot encode)
        raise here, with the exception paho itself raises, whether or not the
        publish is held. Every other failure still warns, and reports which
        result code. A held publish returns an ``MQTTMessageInfo`` with
        ``rc == MQTT_ERR_NO_CONN``, as paho reports a refused publish; the
        message is published afresh when the hold is flushed, so that info never
        completes. A message paho kept from a dropped link and the wrapper takes
        back has its info set the same way, and it never completes either.
        """
        if not hasattr(self, "mqttc"):
            _LOGGER.error(f"reason=mqttPublishNoClient,client={self.client_id},topic={topic}")
            return None
        _validate_publish(topic, data, qos, self._v5)
        # While the link is down, hold without touching paho or _pending_lock.
        # This is the path a publish from on_disconnect_callback takes, which
        # can run while paho holds its own out-queue mutex; taking _pending_lock
        # there could deadlock against a thread already inside paho's publish.
        with self._hold_lock:
            if not self._link_ready:
                return self._hold_or_drop(topic, data, qos, retain)
        # Held under the same lock as the flush so a publish issued while a
        # flush is in flight cannot be overtaken by the older value being
        # flushed for that topic; see _flush_pending.
        with self._pending_lock:
            msg_info = self._send(topic, data, qos, retain)
            if msg_info is None or (msg_info.rc == mqtt.MQTT_ERR_NO_CONN and qos == 0):
                with self._hold_lock:
                    return self._hold_or_drop(topic, data, qos, retain)
        if msg_info.rc == mqtt.MQTT_ERR_NO_CONN:
            # The link dropped and paho noticed before on_disconnect told us. At
            # QoS 1 and 2 paho has stored the message; the next connect reclaims
            # it into the hold (_reclaim_leftovers).
            _LOGGER.debug(
                f"reason=mqttPublishNotConnected,client={self.client_id},"
                f"topic={topic},qos={qos},disposition=queuedByPaho"
            )
        elif msg_info.rc != mqtt.MQTT_ERR_SUCCESS:
            _LOGGER.warning(
                f"reason=mqttPublishFail,client={self.client_id},topic={topic},rc={msg_info.rc}"
            )
        return msg_info

    def _send(self, topic: str, data: Any, qos: int, retain: bool) -> mqtt.MQTTMessageInfo | None:
        """Hand one publish to paho if the link is ready; never holds anything.

        Returns None when the link is not ready. Caller holds _pending_lock.
        """
        with self._hold_lock:
            if not self._link_ready or not self.mqttc.is_connected():
                return None
        return self.mqttc.publish(topic, data, qos, retain)

    def _hold_or_drop(self, topic: str, data: Any, qos: int, retain: bool) -> Any:
        """Hold a publish refused for want of a link, or drop it. Caller holds _hold_lock."""
        if (retain or qos > 0) and not self._stopped:
            self._hold(topic, data, qos, retain)
            disposition = "held"
        else:
            disposition = "dropped"
        _LOGGER.debug(
            f"reason=mqttPublishNotConnected,client={self.client_id},"
            f"topic={topic},qos={qos},disposition={disposition}"
        )
        msg_info = mqtt.MQTTMessageInfo(0)
        msg_info.rc = mqtt.MQTT_ERR_NO_CONN
        return msg_info

    def _hold(self, topic: str, data: Any, qos: int, retain: bool) -> None:
        """Keep a publish until the link is up. Caller holds _hold_lock.

        A retained publish is keyed by topic, keeping the newest value, which is
        not an optimisation: retained state is last-value-wins, so a queue that
        replayed every attempt in order could write a stale value on top of a
        newer one, leaving a device permanently announcing a state it had
        already left. A non-retained publish gets its own key, so events keep
        their order and none is merged away.

        Bounded by ``pending_limit``, evicting the oldest entry, so a client
        that never connects cannot grow forever. An overflow is reported once
        and then sampled, rather than once per drop.
        """
        key: str | tuple[str, int]
        if retain:
            key = topic
        else:
            key = ("event", self._pending_seq)
            self._pending_seq += 1
        limit = self.pending_limit + self._pending_extra
        if key not in self._pending and len(self._pending) >= limit:
            self._pending.popitem(last=False)
            self._note_pending_dropped()
        self._pending[key] = (topic, data, qos, retain)
        self._pending.move_to_end(key)

    def _note_pending_dropped(self) -> None:
        self._pending_dropped += 1
        if self._pending_dropped == 1 or self._pending_dropped % 100 == 0:
            _LOGGER.warning(
                f"reason=mqttPendingOverflow,client={self.client_id},"
                f"limit={self.pending_limit},dropped={self._pending_dropped}"
            )

    def _prepend(self, older: list[tuple[str, Any, int, bool]]) -> None:
        """Put entries an interrupted flush did not send back in front of the
        hold. Caller holds _hold_lock.

        A retained topic held in both keeps the newer (already held) value. The
        older entries were already accepted into the hold, so they widen
        ``pending_limit`` until the next flush rather than being evicted by
        what was held since. After :meth:`stop` they are discarded instead.
        """
        if self._stopped:
            return
        self._pending_extra += len(older)
        newer, self._pending = self._pending, OrderedDict()
        for entry in older:
            self._hold(*entry)
        for entry in newer.values():
            self._hold(*entry)

    def _take_paho_leftovers(self) -> list[Any]:
        """Remove from paho, oldest first, the messages it would replay after
        ``on_connect``. Caller holds _pending_lock, so no publish is inside paho.

        Prefers paho's public ``drop_out_messages()`` (paho > 2.1.0). Otherwise
        uses the private ``_out_messages`` and ``_out_message_mutex`` (the same
        in 1.6.1 and 2.1.0); without them, paho's replay is left alone.
        """
        drop = getattr(self.mqttc, "drop_out_messages", None)
        if callable(drop):
            return list(drop())
        out = getattr(self.mqttc, "_out_messages", None)
        mutex = getattr(self.mqttc, "_out_message_mutex", None)
        if not isinstance(out, dict) or mutex is None:
            return []
        with mutex:
            msgs = list(out.values())
            out.clear()
        return msgs

    def _reclaim_leftovers(self) -> None:
        """Move paho's leftovers from the previous connection to the front of
        the hold, so the flush sends them (GH #21). Caller holds _pending_lock.

        Runs from ``on_connect`` on a connect with no session. paho's reconnect
        reset has already returned every leftover to its unsent state and zeroed
        its inflight count, and its replay after ``on_connect`` would send them
        in one uncapped burst, after anything ``on_connect_callback`` published.
        Taken here, they follow the hold's rules: a retained value yields to a
        newer one held for its topic, a QoS 1 or 2 event keeps its place ahead
        of newer events, and a QoS 0 event is dropped. Leftovers from before
        :meth:`stop` are dropped. Each reclaimed message's info gets
        ``rc == MQTT_ERR_NO_CONN`` and never completes, as for a held publish.

        A non-retained QoS 2 message whose PUBREL paho had already sent is
        dropped rather than reclaimed, and reported as
        ``disposition=pubrelSent``: see :func:`_pubrel_already_sent` for why
        republishing it would deliver the event twice (GH #27).
        """
        try:
            msgs = self._take_paho_leftovers()
            taken = []
            pubrel_sent = 0
            for m in msgs:
                m.info.rc = mqtt.MQTT_ERR_NO_CONN
                if not m.retain and _pubrel_already_sent(m):
                    # Publishing this again would carry a new packet id, so it
                    # is not a retransmission and no broker can deduplicate it
                    # against the first. For a non-retained event that means a
                    # second delivery, which a consumer cannot tell from a
                    # fresh one, whereas an event that cannot be retransmitted
                    # is one the link being down is already allowed to lose.
                    # A retained value is exempt: republishing it writes the
                    # same payload to the same topic, so duplication is free
                    # and losing it is not.
                    pubrel_sent += 1
                    continue
                if m.retain or m.qos > 0:
                    taken.append((m.topic, m.payload, m.qos, bool(m.retain)))
        except Exception:
            # Raising here would end paho's network loop.
            _LOGGER.warning(f"reason=mqttReclaimFailed,client={self.client_id}", exc_info=True)
            return
        with self._hold_lock:
            stale, self._drop_leftovers = self._drop_leftovers, False
            held = 0 if stale or self._stopped else len(taken)
            if held:
                self._prepend(taken)
        for count, disposition in (
            (held, "held"),
            (len(msgs) - held - pubrel_sent, "dropped"),
            (pubrel_sent, "pubrelSent"),
        ):
            if count:
                _LOGGER.info(
                    f"reason=mqttLeftoversReclaimed,client={self.client_id},"
                    f"count={count},disposition={disposition}"
                )

    def _flush_pending(self, reclaim: bool = False) -> None:
        """Publish what was held while disconnected, oldest first, then mark the
        link ready so later publishes go straight to paho.

        Runs on paho's network thread from :meth:`_on_connect`, under the same
        lock :meth:`publish` takes for a live link, so a caller publishing
        concurrently either lands in the hold (the link is not ready yet) or
        after the flush. Without that, a newer value could reach the broker
        ahead of an older held one for the same topic and be overwritten by it.

        The flush publishes on a live link, so paho applies
        ``max_inflight_messages`` to it and queues the excess, rather than
        bursting past the broker's receive quota.

        If the link drops mid-flush, what was not sent goes back in front of the
        hold rather than being lost, so it survives to the next connect.

        With ``reclaim``, what paho kept from the previous connection is sent
        first; see :meth:`_reclaim_leftovers`.
        """
        with self._pending_lock:
            if reclaim:
                self._reclaim_leftovers()
            else:
                with self._hold_lock:
                    self._drop_leftovers = False
            with self._hold_lock:
                if self._stopped:
                    return
                held, self._pending = self._pending, OrderedDict()
                self._pending_extra = 0
                self._link_ready = True
                self._link_epoch += 1
            if not held:
                return
            unsent: list[tuple[str, Any, int, bool]] = []
            failed = 0
            for entry in held.values():
                topic, data, qos, retain = entry
                try:
                    info = self._send(topic, data, qos, retain)
                except Exception:
                    # publish() validates before holding, so this is paho
                    # rejecting something unforeseen. Raising here would end
                    # paho's network loop and lose the rest of the hold.
                    _LOGGER.warning(
                        f"reason=mqttPublishInvalid,client={self.client_id},topic={topic}",
                        exc_info=True,
                    )
                    failed += 1
                    continue
                if info is None or (info.rc == mqtt.MQTT_ERR_NO_CONN and qos == 0):
                    unsent.append(entry)
                elif info.rc not in (mqtt.MQTT_ERR_SUCCESS, mqtt.MQTT_ERR_NO_CONN):
                    # NO_CONN at QoS 1 or 2: paho stored it; the next connect
                    # reclaims it.
                    failed += 1
                    _LOGGER.warning(
                        f"reason=mqttPublishFail,client={self.client_id},topic={topic},rc={info.rc}"
                    )
            if unsent:
                # The link dropped mid-flush. What was not sent predates anything
                # held since the drop, so it goes back in front of it.
                with self._hold_lock:
                    self._prepend(unsent)
            _LOGGER.info(
                f"reason=mqttPendingFlushed,client={self.client_id},"
                f"count={len(held)},unsent={len(unsent)},failed={failed}"
            )

    def publish_and_flush(
        self,
        topic: str,
        data: str | bytes | bytearray | int | float | None,
        qos: int = 1,
        retain: bool = False,
        timeout: float = 1.0,
    ) -> bool:
        """Publish a message and wait, bounded, until it is flushed to the broker.

        Publishes ``data`` to ``topic`` and then blocks for at most ``timeout``
        seconds waiting for the message to be sent (``wait_for_publish``). Useful
        for landing a final retained message (e.g. a graceful state update) right
        before a clean disconnect, without resorting to a fixed sleep.

        Always bounded and safe: never blocks indefinitely, and never raises for
        the common failure modes. Returns True once the message is published;
        returns False immediately if there is no client or the link is not up
        (including after CONNACK, until the flush begins; a call made during
        the flush waits for it, then publishes), if the publish call itself
        fails, or if the flush does not complete within ``timeout``. It never
        holds the message.
        """
        if not hasattr(self, "mqttc"):
            _LOGGER.error(f"reason=mqttPublishFlushNoClient,client={self.client_id},topic={topic}")
            return False
        # Checked before _pending_lock, as in publish(), so a call from
        # on_disconnect_callback cannot deadlock (on_disconnect clears the flag
        # before invoking it).
        with self._hold_lock:
            ready = self._link_ready
        msg_info = None
        if ready:
            # Under _pending_lock, like publish(), so it cannot land ahead of an
            # older held value that the flush is about to send for the same topic.
            with self._pending_lock:
                msg_info = self._send(topic, data, qos, retain)
        if msg_info is None:
            _LOGGER.warning(
                f"reason=mqttPublishFlushNotConnected,client={self.client_id},topic={topic}"
            )
            return False
        if msg_info.rc != mqtt.MQTT_ERR_SUCCESS:
            _LOGGER.warning(f"reason=mqttPublishFail,client={self.client_id},topic={topic}")
            return False
        try:
            msg_info.wait_for_publish(timeout)
            # paho 1.6.1's wait returns, rather than raises, on a failure set
            # while waiting; is_published() raises on it in both majors. Under
            # paho 2.x the wait re-checks the result code and raises, so this
            # arm is reached by the timeout expiring, which is the ordinary
            # outcome of flushing a large tree under a short bound.
            if msg_info.is_published():
                return True
            _LOGGER.warning(
                f"reason=mqttPublishFlushUnconfirmed,client={self.client_id},"
                f"topic={topic},qos={qos}"
            )
            return False
        except (RuntimeError, ValueError) as e:
            _LOGGER.warning(
                f"reason=mqttPublishFlushTimeout,client={self.client_id},topic={topic},err={e}"
            )
            return False

    def wait_until_drained(self, timeout: float = 5.0) -> bool:
        """Wait, bounded, until what was published before this call has gone out.

        Returns True once nothing outstanding at the moment of the call is left:
        the hold is empty, every QoS 1 or 2 message paho was holding has been
        acknowledged (PUBACK at QoS 1, PUBCOMP at QoS 2), and paho has no bytes
        left to write. Returns False if that has not happened within ``timeout``
        seconds, if there is no client, if the link is not up (as
        :meth:`publish_and_flush` reports it), if the link drops or is
        re-established while waiting, or if this paho does not expose what it
        still holds. What was still outstanding is logged.

        A barrier, not a queue gauge. What another thread publishes after the
        call is not waited for: the wait is for the messages that existed at
        entry, by message id, so a client that keeps publishing still finishes
        rather than chasing a queue length that never reaches zero. True
        therefore does not mean the queue is empty now.

        QoS 0 is covered only as far as paho's socket. paho never records a
        QoS 0 publish among the messages it holds, so the most that can be said
        of one is that paho has no bytes left to write, which puts it in the
        kernel and not at the broker. Only QoS 1 and 2 carry an acknowledgement.

        For the moment before a deliberate disconnect: publish the last of a
        retained tree, drain, then :meth:`stop`. To land one specific message,
        use :meth:`publish_and_flush` instead.

        Call it from the publishing thread, never from ``on_connect_callback``,
        ``on_disconnect_callback`` or a subscription callback: those run on
        paho's network thread, which is the thread that delivers the
        acknowledgements being waited for, so a wait there can only time out. In
        asyncio mode use :meth:`AsyncioMqttDriver.wait_until_drained`, which
        keeps the blocking wait off the event loop for the same reason.

        ``timeout=0`` evaluates once and returns, for a caller that wants to ask
        rather than wait.
        """
        if not hasattr(self, "mqttc"):
            _LOGGER.error(f"reason=mqttDrainNoClient,client={self.client_id}")
            return False
        deadline = time.monotonic() + max(timeout, 0.0)
        snapshot = self._drain_snapshot(deadline)
        if isinstance(snapshot, str):
            _LOGGER.warning(f"reason={snapshot},client={self.client_id}")
            return False
        epoch, mids = snapshot
        interval = DRAIN_POLL_MIN
        while True:
            residue = self._drain_residue(epoch, mids)
            if residue is None:
                _LOGGER.warning(f"reason=mqttDrainLinkLost,client={self.client_id}")
                return False
            held, unacked, unwritten = residue
            if not held and not unacked and not unwritten:
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                # A one-shot probe reporting "not drained" is an answer, not a
                # problem, so it does not warn.
                _LOGGER.log(
                    logging.DEBUG if timeout <= 0 else logging.WARNING,
                    f"reason=mqttDrainIncomplete,client={self.client_id},held={held},"
                    f"unacked={unacked},unwritten={unwritten},timeout={timeout}",
                )
                return False
            time.sleep(min(interval, remaining))
            interval = min(interval * 2, DRAIN_POLL_MAX)

    def _drain_snapshot(self, deadline: float) -> "tuple[int, frozenset[int]] | str":
        """The link generation and the message ids paho holds, taken once any
        flush in progress has finished. On failure, the ``reason=`` code naming
        which way it failed, so the several ways stay distinguishable.

        Takes _pending_lock, bounded by ``deadline``: the flush holds it for its
        whole run (see :meth:`_flush_pending`), so waiting here is waiting for
        the hold to reach paho, which the drain has to wait for anyway, while a
        flush stuck in a socket write must not overrun the caller's bound.
        _pending_lock then paho's out-queue mutex is the order
        :meth:`_take_paho_leftovers` already requires of its caller.
        """
        if not self._pending_lock.acquire(timeout=max(deadline - time.monotonic(), 0.0)):
            return "mqttDrainFlushBusy"
        try:
            with self._hold_lock:
                if self._stopped:
                    return "mqttDrainStopped"
                if not self._link_ready:
                    return "mqttDrainNotConnected"
                epoch = self._link_epoch
            if not self.mqttc.is_connected():
                return "mqttDrainNotConnected"
            out, mutex = self._paho_out_queue()
            if out is None or mutex is None:
                # Without the out-queue nothing here can tell an acknowledged
                # QoS 1 or 2 message from one still waiting, and answering from
                # the hold alone would report "drained" on evidence that does
                # not support it.
                return "mqttDrainUnobservable"
            peek = min(DRAIN_PEEK_TIMEOUT, max(deadline - time.monotonic(), 0.0))
            if not mutex.acquire(timeout=peek):
                return "mqttDrainFlushBusy"
            try:
                return epoch, frozenset(out)
            finally:
                mutex.release()
        finally:
            self._pending_lock.release()

    def _drain_residue(self, epoch: int, mids: "frozenset[int]") -> "tuple[int, int, int] | None":
        """What is left of a snapshot: entries in the hold, snapshot message ids
        paho still holds, and packets paho has not written.

        None when the link went away or was re-established, which means the
        snapshot's messages are not landing on the connection it was taken from.
        Takes no wrapper lock across a call into paho, and never holds
        _hold_lock and paho's mutex at once: paho holds that mutex across a
        consumer's ``on_publish``, so anything held across acquiring it orders
        itself after arbitrary application code.
        """
        with self._hold_lock:
            if self._stopped or not self._link_ready or self._link_epoch != epoch:
                return None
            held = len(self._pending)
        if not self.mqttc.is_connected():
            return None
        out, mutex = self._paho_out_queue()
        if out is None or mutex is None:
            return None
        if not mutex.acquire(timeout=DRAIN_PEEK_TIMEOUT):
            # paho is inside its CONNACK replay or a consumer's on_publish.
            # Count the snapshot as outstanding and look again next time, rather
            # than waiting here behind code this library does not control.
            return held, len(mids), self._paho_unwritten()
        try:
            unacked = sum(1 for mid in mids if mid in out)
        finally:
            mutex.release()
        return held, unacked, self._paho_unwritten()

    def _paho_out_queue(self) -> "tuple[dict[int, Any] | None, Any]":
        """paho's QoS 1 and 2 messages awaiting acknowledgement, and the mutex
        guarding them, or ``(None, None)`` where this paho does not expose them.

        Never ``drop_out_messages()``, which :meth:`_take_paho_leftovers`
        prefers: that method is destructive, so an observer must not call it.
        The private names are the same in 1.6.1 and 2.1.0.
        """
        out = getattr(self.mqttc, "_out_messages", None)
        mutex = getattr(self.mqttc, "_out_message_mutex", None)
        if not isinstance(out, dict) or mutex is None:
            return None, None
        return out, mutex

    def _paho_unwritten(self) -> int:
        """How many packets paho has serialised and not yet written, 0 where
        this paho does not expose them.

        ``len`` on the deque, never ``want_write()``: in paho 1.6.1 that method
        pops the head and pushes it back with no lock, so calling it off the
        network thread can reorder the stream. The count is not per message or
        per QoS, so an unrelated SUBSCRIBE or PINGREQ also keeps a drain open;
        it waits longer, never shorter.
        """
        try:
            return len(self.mqttc._out_packet)
        except (AttributeError, TypeError):
            return 0

    def subscribe(self, sub: str, param: Any, qos: int = 1, *, with_retain: bool = False):
        """Subscribe to the topic filter ``sub``.

        A message matching ``sub`` is delivered as ``param(topic, payload)``, or,
        when the client was constructed with a ``callback``, as
        ``callback(topic, payload, param)``.

        With ``with_retain=True`` the delivery gains a trailing ``retained`` bool
        (paho's ``msg.retain``): ``param(topic, payload, retained)`` or
        ``callback(topic, payload, param, retained)``. Under MQTT 3.1.1 a broker
        sets the flag only when it replays a stored retained message to a new
        subscription, so ``retained`` is True for that replay and False for a
        message published while the subscription was already in place.

        A delivery carries no record of which subscription caused it, and each
        message is routed to one matching filter only. When filters overlap,
        ``retained`` is therefore also True for a replay caused by subscribing
        (or resubscribing, as reconnect recovery does) any other filter that
        overlaps this one, and a message may be routed to the other filter's
        callback instead. A ``with_retain`` subscription that overlaps another
        is logged as a warning.

        The subscription, ``with_retain`` included, is restored on reconnect.
        Subscribing to the same filter again replaces its ``param``, ``qos`` and
        ``with_retain``.
        """
        if not hasattr(self, "mqttc"):
            _LOGGER.error(f"reason=mqttSubscribeNoClient,client={self.client_id},sub={sub}")
            return
        for other, (_, other_with_retain) in list(self._sub_delivery.items()):
            if other != sub and (with_retain or other_with_retain) and _filters_overlap(sub, other):
                _LOGGER.warning(
                    f"reason=mqttSubscribeWithRetainOverlap,client={self.client_id},"
                    f"sub={sub},overlaps={other}"
                )
        self.sub_callbacks[sub] = (param, qos)
        self._sub_delivery[sub] = (param, with_retain)
        self.sub_matcher[sub] = sub
        self.mqttc.subscribe(sub, qos)

    def unsubscribe(self, sub: str) -> bool:
        """Unsubscribe from a previously-subscribed topic filter.

        Removes the local callback and matcher entry so a re-publish on the
        same filter won't dispatch, then sends UNSUBSCRIBE to the broker. The
        local cleanup also ensures the filter won't be re-subscribed by the
        on-reconnect recovery path.

        Returns True if the filter was known and removed; False otherwise. A
        no-op for unknown filters (matches paho's tolerant behavior).
        """
        if not hasattr(self, "mqttc"):
            _LOGGER.error(f"reason=mqttUnsubscribeNoClient,client={self.client_id},sub={sub}")
            return False
        if sub not in self.sub_callbacks:
            _LOGGER.debug(f"reason=mqttUnsubscribeUnknownSub,client={self.client_id},sub={sub}")
            return False
        del self.sub_callbacks[sub]
        del self._sub_delivery[sub]
        with contextlib.suppress(KeyError):
            del self.sub_matcher[sub]
        self.mqttc.unsubscribe(sub)
        _LOGGER.info(f"reason=mqttUnsubscribed,client={self.client_id},sub={sub}")
        return True

    def _on_connect(
        self, mqttc: mqtt.Client, userdata: Any, flags: Any, rc: Any, properties: Any = None
    ):
        # ``properties`` is passed by paho for MQTTv5 only (VERSION1 callbacks).
        if rc != 0:
            _LOGGER.warning(f"reason=mqttBrokerConnectRefused,client={self.client_id},rc={rc}")
            return
        _LOGGER.info(f"reason=mqttBrokerConnected,client={self.client_id}")

        # Before the subscriptions and before the caller's callback: whatever
        # was published while disconnected describes state that already exists,
        # so it belongs on the broker before anything reacts to being connected.
        # The callback's publishes reach paho after the flush, but a broker may
        # apply a QoS 2 message only at PUBREL (mosquitto does), so a retained
        # value the callback republishes wins over a flushed one only at the
        # same or a higher QoS. Without a session, what paho kept from the last
        # connection goes out in the flush too, rather than in paho's replay
        # after this callback (GH #21); with one, paho resumes it as the session
        # requires.
        if isinstance(flags, dict):
            session_present = bool(flags.get("session present"))
        else:
            session_present = bool(getattr(flags, "session_present", False))
        self._flush_pending(reclaim=not session_present)

        # Re-subscribe on reconnect (iterate shallow copy in case dict changes)
        for sub, (_, qos) in list(self.sub_callbacks.items()):
            result, msg_id = self.mqttc.subscribe(sub, qos)
            if result == mqtt.MQTT_ERR_SUCCESS:
                _LOGGER.info(f"reason=mqttSubscribeSuccess,client={self.client_id},sub={sub}")
            else:
                _LOGGER.warning(f"reason=mqttSubscribeFail,client={self.client_id},sub={sub}")
        # Invoke supplied on_connect_callback if provided
        if self.on_connect_callback:
            self.on_connect_callback()

    def _on_disconnect(self, mqttc: mqtt.Client, userdata: Any, rc: Any, properties: Any = None):
        # Before anything else, so a publish from here on (including from
        # on_disconnect_callback) is held rather than handed to paho.
        with self._hold_lock:
            self._link_ready = False
        if self.is_running and rc != mqtt.MQTT_ERR_SUCCESS:
            _LOGGER.warning(f"reason=mqttBrokerConnectionLost,rc={rc},client={self.client_id}")
        else:
            _LOGGER.info(f"reason=mqttBrokerDisconnected,client={self.client_id}")
        # Invoke supplied on_disconnect_callback if provided, passing the paho
        # reason code so the caller can distinguish a clean disconnect from a
        # dropped link. Best-effort: this runs on paho's network thread, so a
        # raising consumer callback must not kill the loop.
        if self.on_disconnect_callback:
            try:
                self.on_disconnect_callback(rc)
            except Exception:
                _LOGGER.warning(
                    f"reason=onDisconnectCallbackException,client={self.client_id}",
                    exc_info=True,
                )

    def _find_matching_sub(self, topic):
        try:
            return next(self.sub_matcher.iter_match(topic))
        except StopIteration:
            return None

    def _on_message(self, client: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage):
        try:
            sub = self._find_matching_sub(msg.topic)
        except Exception:
            _LOGGER.warning(
                f"reason=onMessageFindMatchingSubException,topic={msg.topic}",
                exc_info=True,
            )
            return

        if sub is None:
            _LOGGER.warning(f"reason=onMessageNoMatchingSubscription,topic={msg.topic}")
            return

        try:
            param, with_retain = self._sub_delivery[sub]
            extra = (bool(msg.retain),) if with_retain else ()
            if userdata:
                userdata(msg.topic, msg.payload, param, *extra)
            else:
                param(msg.topic, msg.payload, *extra)
        except Exception:
            _LOGGER.warning(
                f"reason=onMessageClientCallbackException,topic={msg.topic}",
                exc_info=True,
            )
