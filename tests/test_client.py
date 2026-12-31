import os
import ssl
import threading
import time
from unittest.mock import MagicMock, call, patch

import paho.mqtt.client as mqtt
import pytest

from ebus_mqtt_client import MqttClient
from ebus_mqtt_client.client import MQTT_DEFAULT_HOST, MQTT_DEFAULT_PORT, _filters_overlap


# Patch paho.mqtt.client.Client so no real broker connection is attempted
@pytest.fixture(autouse=True)
def mock_paho(monkeypatch):
    mock_client_cls = MagicMock()
    mock_instance = MagicMock()
    mock_client_cls.return_value = mock_instance
    mock_instance.is_connected.return_value = False
    mock_instance.subscribe.return_value = (0, 1)  # MQTT_ERR_SUCCESS, msg_id
    mock_instance.publish.return_value = MagicMock(rc=0)

    monkeypatch.setattr("ebus_mqtt_client.client.mqtt.Client", mock_client_cls)
    return {"cls": mock_client_cls, "instance": mock_instance}


def _wait_for(cond, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cond():
            return True
        time.sleep(0.01)
    return False


class TestDefaults:
    def test_default_host(self):
        assert MQTT_DEFAULT_HOST == "127.0.0.1"

    def test_default_port(self):
        assert MQTT_DEFAULT_PORT == 1883

    def test_no_env_var_lookup(self):
        """Defaults should be plain constants, not os.environ lookups."""
        import inspect

        import ebus_mqtt_client.client as mod

        source = inspect.getsource(mod)
        assert "EBUS_MQTT_HOST" not in source
        assert "EBUS_MQTT_PORT" not in source


class TestMqttClientInit:
    def test_basic_init(self, mock_paho):
        MqttClient(client_id="test", endpoint="localhost", port=1883)
        mock_paho["cls"].assert_called_once_with(client_id="test")
        mock_paho["instance"].connect_async.assert_called_once_with("localhost", 1883, keepalive=60)
        # Construction must not open a socket synchronously.
        mock_paho["instance"].connect.assert_not_called()

    def test_init_resilient_to_down_broker(self, mock_paho):
        """A broker that refuses at construction time must not break the constructor.

        The synchronous connect() this replaced raised ConnectionRefusedError on a
        down broker, leaving callers with a half-built, never-connecting client.
        connect_async defers the socket to the network loop, but we also guard the
        call so even an outright failure here cannot propagate out of __init__.
        """
        mock_paho["instance"].connect_async.side_effect = ConnectionRefusedError("broker down")
        # Must not raise.
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        assert client.is_connected() is False

    def test_v5_protocol(self, mock_paho):
        MqttClient(client_id="test-v5", endpoint="localhost", port=1883, v5=True)
        call_kwargs = mock_paho["cls"].call_args
        assert call_kwargs[1]["protocol"] is not None  # MQTTv5 passed

    def test_username_password(self, mock_paho):
        MqttClient(
            client_id="test",
            endpoint="localhost",
            port=1883,
            username="user",
            password="pass",
        )
        mock_paho["instance"].username_pw_set.assert_called_once_with("user", "pass")

    def test_no_auth_without_credentials(self, mock_paho):
        MqttClient(client_id="test", endpoint="localhost", port=1883)
        mock_paho["instance"].username_pw_set.assert_not_called()

    def test_lwt_set(self, mock_paho):
        lwt = {"topic": "status/offline", "payload": "gone", "retain": True, "qos": 1}
        MqttClient(client_id="test", endpoint="localhost", port=1883, lwt=lwt)
        mock_paho["instance"].will_set.assert_called_once_with(
            topic="status/offline", payload="gone", retain=True, qos=1
        )

    def test_lwt_not_set_when_empty(self, mock_paho):
        MqttClient(client_id="test", endpoint="localhost", port=1883, lwt={})
        mock_paho["instance"].will_set.assert_not_called()

    def test_reconnect_delay_set(self, mock_paho):
        MqttClient(client_id="test", endpoint="localhost", port=1883)
        mock_paho["instance"].reconnect_delay_set.assert_called_once_with(min_delay=1, max_delay=30)


class TestTLS:
    def test_tls_insecure(self, mock_paho):
        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx_cls.return_value = mock_ctx
            MqttClient(
                client_id="test",
                endpoint="localhost",
                port=8883,
                use_tls=True,
                tls_insecure=True,
            )
            mock_ctx_cls.assert_called_with(ssl.PROTOCOL_TLS_CLIENT)
            assert mock_ctx.check_hostname is False
            assert mock_ctx.verify_mode == ssl.CERT_NONE
            mock_paho["instance"].tls_insecure_set.assert_called_with(True)

    def test_tls_secure_with_ca_cert(self, mock_paho):
        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx_cls.return_value = mock_ctx
            MqttClient(
                client_id="test",
                endpoint="localhost",
                port=8883,
                use_tls=True,
                tls_ca_cert="/path/to/ca.pem",
                tls_insecure=False,
            )
            mock_ctx.load_verify_locations.assert_called_once_with(cafile="/path/to/ca.pem")
            mock_paho["instance"].tls_insecure_set.assert_called_with(False)

    def test_tls_secure_with_ca_data(self, mock_paho):
        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx_cls.return_value = mock_ctx
            MqttClient(
                client_id="test",
                endpoint="localhost",
                port=8883,
                use_tls=True,
                tls_ca_data="PEM-DATA-HERE",
                tls_insecure=False,
            )
            mock_ctx.load_verify_locations.assert_called_once_with(cadata="PEM-DATA-HERE")

    def test_no_tls_by_default(self, mock_paho):
        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            MqttClient(client_id="test", endpoint="localhost", port=1883)
            mock_ctx_cls.assert_not_called()


class TestMtls:
    def test_client_cert_path_with_ca(self, mock_paho):
        """Client cert + key paths are passed straight to load_cert_chain."""
        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx_cls.return_value = mock_ctx
            MqttClient(
                client_id="test",
                endpoint="localhost",
                port=8883,
                use_tls=True,
                tls_ca_cert="/path/to/ca.pem",
                tls_insecure=False,
                tls_client_cert="/path/to/client.crt",
                tls_client_key="/path/to/client.key",
            )
            mock_ctx.load_cert_chain.assert_called_once_with(
                certfile="/path/to/client.crt",
                keyfile="/path/to/client.key",
                password=None,
            )

    def test_client_cert_path_in_insecure_mode(self, mock_paho):
        """mTLS still works when the server cert is not verified (self-signed broker)."""
        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx_cls.return_value = mock_ctx
            MqttClient(
                client_id="test",
                endpoint="localhost",
                port=8883,
                use_tls=True,
                tls_insecure=True,
                tls_client_cert="/path/to/client.crt",
                tls_client_key="/path/to/client.key",
            )
            mock_ctx.load_cert_chain.assert_called_once_with(
                certfile="/path/to/client.crt",
                keyfile="/path/to/client.key",
                password=None,
            )

    def test_client_cert_data_materialised_to_tempfile(self, mock_paho):
        """In-memory PEM data is written to a temp file load_cert_chain can read."""
        cert_pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
        key_pem = "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----\n"
        seen = {}

        def fake_load(certfile, keyfile, password):
            # Capture the temp paths' contents before they're unlinked.
            with open(certfile, "rb") as f:
                seen["cert"] = f.read()
            with open(keyfile, "rb") as f:
                seen["key"] = f.read()
            seen["cert_path"] = certfile
            seen["key_path"] = keyfile

        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx.load_cert_chain.side_effect = fake_load
            mock_ctx_cls.return_value = mock_ctx
            MqttClient(
                client_id="test",
                endpoint="localhost",
                port=8883,
                use_tls=True,
                tls_ca_data="CA-PEM",
                tls_insecure=False,
                tls_client_cert_data=cert_pem,
                tls_client_key_data=key_pem,
            )
            assert seen["cert"] == cert_pem.encode("utf-8")
            assert seen["key"] == key_pem.encode("utf-8")
            # Temp files cleaned up after the load returned.
            assert not os.path.exists(seen["cert_path"])
            assert not os.path.exists(seen["key_path"])

    def test_client_key_data_as_bytes(self, mock_paho):
        """DER bytes (not PEM string) flow through unchanged."""
        cert_der = b"\x30\x82\x01\x00fake-cert-der"
        key_der = b"\x30\x82\x02\x00fake-key-der"
        seen = {}

        def fake_load(certfile, keyfile, password):
            with open(certfile, "rb") as f:
                seen["cert"] = f.read()
            with open(keyfile, "rb") as f:
                seen["key"] = f.read()

        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx.load_cert_chain.side_effect = fake_load
            mock_ctx_cls.return_value = mock_ctx
            MqttClient(
                client_id="test",
                endpoint="localhost",
                port=8883,
                use_tls=True,
                tls_insecure=True,
                tls_client_cert_data=cert_der,
                tls_client_key_data=key_der,
            )
            assert seen["cert"] == cert_der
            assert seen["key"] == key_der

    def test_client_key_password_passed_through(self, mock_paho):
        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx_cls.return_value = mock_ctx
            MqttClient(
                client_id="test",
                endpoint="localhost",
                port=8883,
                use_tls=True,
                tls_insecure=True,
                tls_client_cert="/path/to/client.crt",
                tls_client_key="/path/to/client.key",
                tls_client_key_password="hunter2",
            )
            _, kwargs = mock_ctx.load_cert_chain.call_args
            assert kwargs["password"] == "hunter2"

    def test_combined_cert_and_key_in_one_pem(self, mock_paho):
        """Cert PEM may contain the key; keyfile=None is the documented signal."""
        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx_cls.return_value = mock_ctx
            MqttClient(
                client_id="test",
                endpoint="localhost",
                port=8883,
                use_tls=True,
                tls_insecure=True,
                tls_client_cert="/path/to/combined.pem",
            )
            mock_ctx.load_cert_chain.assert_called_once_with(
                certfile="/path/to/combined.pem",
                keyfile=None,
                password=None,
            )

    def test_data_form_wins_over_path_with_warning(self, mock_paho, caplog):
        """When both *_data and the path are given, prefer *_data and warn."""
        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx_cls.return_value = mock_ctx
            with caplog.at_level("WARNING"):
                MqttClient(
                    client_id="test",
                    endpoint="localhost",
                    port=8883,
                    use_tls=True,
                    tls_insecure=True,
                    tls_client_cert="/path/to/ignored.crt",
                    tls_client_cert_data="PEM-DATA",
                    tls_client_key="/path/to/ignored.key",
                    tls_client_key_data="KEY-DATA",
                )
            kwargs = mock_ctx.load_cert_chain.call_args.kwargs
            assert kwargs["certfile"] != "/path/to/ignored.crt"
            assert kwargs["keyfile"] != "/path/to/ignored.key"
            warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
            assert any("ClientCertConflict" in m for m in warnings)
            assert any("ClientKeyConflict" in m for m in warnings)

    def test_no_mtls_when_no_client_cert_supplied(self, mock_paho):
        """Server-only TLS still works — load_cert_chain is NOT called."""
        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx_cls.return_value = mock_ctx
            MqttClient(
                client_id="test",
                endpoint="localhost",
                port=8883,
                use_tls=True,
                tls_ca_cert="/path/to/ca.pem",
                tls_insecure=False,
            )
            mock_ctx.load_cert_chain.assert_not_called()

    def test_client_key_without_cert_is_skipped(self, mock_paho, caplog):
        """A client key with no client cert can't form a chain: skip, don't crash.

        load_cert_chain requires a certfile; calling it with certfile=None raised
        TypeError during construction. Now the pairing is logged and skipped.
        """
        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx_cls.return_value = mock_ctx
            with caplog.at_level("WARNING"):
                MqttClient(
                    client_id="test",
                    endpoint="localhost",
                    port=8883,
                    use_tls=True,
                    tls_insecure=True,
                    tls_client_key="/path/to/client.key",
                )
            mock_ctx.load_cert_chain.assert_not_called()
            warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
            assert any("ClientKeyWithoutCert" in m for m in warnings)


class TestFromConfig:
    def test_defaults(self, mock_paho):
        MqttClient.from_config({}, client_id="cfg-test")
        mock_paho["instance"].connect_async.assert_called_once_with("127.0.0.1", 1883, keepalive=60)

    def test_custom_host_port(self, mock_paho):
        cfg = {"host": "broker.example.com", "port": 8883}
        MqttClient.from_config(cfg, client_id="cfg-test")
        mock_paho["instance"].connect_async.assert_called_once_with(
            "broker.example.com", 8883, keepalive=60
        )

    def test_auth_user_pass(self, mock_paho):
        cfg = {
            "authentication": {
                "type": "USER_PASS",
                "username": "admin",
                "password": "secret",
            }
        }
        MqttClient.from_config(cfg, client_id="cfg-test")
        mock_paho["instance"].username_pw_set.assert_called_once_with("admin", "secret")

    def test_auth_unknown_type_ignored(self, mock_paho):
        cfg = {
            "authentication": {
                "type": "CERTIFICATE",
                "cert": "/path/to/cert",
            }
        }
        MqttClient.from_config(cfg, client_id="cfg-test")
        mock_paho["instance"].username_pw_set.assert_not_called()

    def test_tls_config(self, mock_paho):
        with patch("ebus_mqtt_client.client.ssl.SSLContext"):
            cfg = {"use_tls": True, "tls_insecure": True}
            MqttClient.from_config(cfg, client_id="cfg-test")
            mock_paho["instance"].tls_insecure_set.assert_called_with(True)

    def test_lwt_passthrough(self, mock_paho):
        lwt = {"topic": "status", "payload": "offline"}
        MqttClient.from_config({}, client_id="cfg-test", lwt=lwt)
        mock_paho["instance"].will_set.assert_called_once()

    def test_mtls_config_path_form(self, mock_paho):
        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx_cls.return_value = mock_ctx
            cfg = {
                "use_tls": True,
                "tls_insecure": False,
                "tls_ca_cert": "/ca.pem",
                "tls_client_cert": "/client.crt",
                "tls_client_key": "/client.key",
                "tls_client_key_password": "pw",
            }
            MqttClient.from_config(cfg, client_id="cfg-test")
            mock_ctx.load_cert_chain.assert_called_once_with(
                certfile="/client.crt", keyfile="/client.key", password="pw"
            )

    def test_mtls_config_data_form(self, mock_paho):
        with patch("ebus_mqtt_client.client.ssl.SSLContext") as mock_ctx_cls:
            mock_ctx = MagicMock()
            mock_ctx_cls.return_value = mock_ctx
            cfg = {
                "use_tls": True,
                "tls_insecure": True,
                "tls_client_cert_data": "CERT-PEM",
                "tls_client_key_data": "KEY-PEM",
            }
            MqttClient.from_config(cfg, client_id="cfg-test")
            mock_ctx.load_cert_chain.assert_called_once()


class TestSubscriptions:
    def test_subscribe_stores_callback(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("sensors/#", handler, qos=1)

        assert "sensors/#" in client.sub_callbacks
        assert client.sub_callbacks["sensors/#"] == (handler, 1)
        mock_paho["instance"].subscribe.assert_called_with("sensors/#", 1)

    def test_subscription_recovery_on_connect(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("sensors/#", handler, qos=1)

        # Reset subscribe call count, then simulate reconnect
        mock_paho["instance"].subscribe.reset_mock()
        client._on_connect(mock_paho["instance"], None, {}, 0)

        mock_paho["instance"].subscribe.assert_called_once_with("sensors/#", 1)

    def test_on_connect_callback_invoked(self, mock_paho):
        on_connect = MagicMock()
        client = MqttClient(
            client_id="test",
            endpoint="localhost",
            port=1883,
            on_connect_callback=on_connect,
        )
        client._on_connect(mock_paho["instance"], None, {}, 0)
        on_connect.assert_called_once()

    def test_on_disconnect_callback_invoked_with_rc(self, mock_paho):
        on_disconnect = MagicMock()
        client = MqttClient(
            client_id="test",
            endpoint="localhost",
            port=1883,
            on_disconnect_callback=on_disconnect,
        )
        client._on_disconnect(mock_paho["instance"], None, 1)
        on_disconnect.assert_called_once_with(1)

    def test_on_disconnect_callback_exception_swallowed(self, mock_paho, caplog):
        """A raising consumer callback must not propagate out of the paho loop."""
        on_disconnect = MagicMock(side_effect=RuntimeError("boom"))
        client = MqttClient(
            client_id="test",
            endpoint="localhost",
            port=1883,
            on_disconnect_callback=on_disconnect,
        )
        with caplog.at_level("WARNING"):
            client._on_disconnect(mock_paho["instance"], None, 1)
        on_disconnect.assert_called_once_with(1)
        warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
        assert any("onDisconnectCallbackException" in m for m in warnings)


class TestUnsubscribe:
    def test_unsubscribe_removes_callback_and_calls_paho(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("sensors/#", handler, qos=1)

        result = client.unsubscribe("sensors/#")

        assert result is True
        assert "sensors/#" not in client.sub_callbacks
        mock_paho["instance"].unsubscribe.assert_called_once_with("sensors/#")

    def test_unsubscribe_stops_message_dispatch(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("sensors/+", handler, qos=1)
        client.unsubscribe("sensors/+")

        msg = MagicMock()
        msg.topic = "sensors/a"
        msg.payload = b"x"
        client._on_message(mock_paho["instance"], None, msg)

        handler.assert_not_called()

    def test_unsubscribe_unknown_returns_false_and_no_paho_call(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        result = client.unsubscribe("never/subscribed")

        assert result is False
        mock_paho["instance"].unsubscribe.assert_not_called()

    def test_unsubscribed_not_restored_on_reconnect(self, mock_paho):
        """After unsubscribe, on-reconnect recovery must not resurrect the filter."""
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("a/#", handler, qos=1)
        client.subscribe("b/#", handler, qos=1)
        client.unsubscribe("a/#")

        mock_paho["instance"].subscribe.reset_mock()
        client._on_connect(mock_paho["instance"], None, {}, 0)

        # Only "b/#" should be re-subscribed; "a/#" was unsubscribed
        subscribed_filters = [c[0][0] for c in mock_paho["instance"].subscribe.call_args_list]
        assert subscribed_filters == ["b/#"]


class TestPublish:
    def test_publish_calls_paho(self, mock_paho):
        mock_paho["instance"].is_connected.return_value = True
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        client._link_ready = True  # what the flush on connect sets
        client.publish("topic/a", "data", qos=0, retain=True)
        mock_paho["instance"].publish.assert_called_once_with("topic/a", "data", 0, True)

    def test_publish_returns_msg_info(self, mock_paho):
        mock_paho["instance"].is_connected.return_value = True
        msg_info = MagicMock(rc=0)
        mock_paho["instance"].publish.return_value = msg_info
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        client._link_ready = True
        assert client.publish("topic/a", "data") is msg_info

    def test_publish_while_disconnected_never_reaches_paho(self, mock_paho):
        # Handing paho a publish while the link is down is what lets it replay an
        # uncapped burst on CONNACK (GH #20), so the wrapper holds it instead.
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        info = client.publish("topic/a", "data", qos=2, retain=True)
        mock_paho["instance"].publish.assert_not_called()
        assert info.rc == mqtt.MQTT_ERR_NO_CONN

    def test_publish_no_client_returns_none(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        del client.mqttc
        assert client.publish("topic/a", "data") is None


class TestPublishAndFlush:
    def test_flush_success(self, mock_paho):
        msg_info = MagicMock(rc=0)
        msg_info.is_published.return_value = True
        mock_paho["instance"].is_connected.return_value = True
        mock_paho["instance"].publish.return_value = msg_info
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        client._link_ready = True

        assert client.publish_and_flush("topic/a", "data", timeout=0.5) is True
        msg_info.wait_for_publish.assert_called_once_with(0.5)

    def test_flush_not_connected_returns_false_without_publish(self, mock_paho):
        mock_paho["instance"].is_connected.return_value = False
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)

        assert client.publish_and_flush("topic/a", "data") is False
        mock_paho["instance"].publish.assert_not_called()

    def test_flush_no_client_returns_false(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        del client.mqttc
        assert client.publish_and_flush("topic/a", "data") is False

    def test_flush_publish_rc_failure_returns_false(self, mock_paho):
        msg_info = MagicMock(rc=1)  # non-zero rc == failure
        mock_paho["instance"].is_connected.return_value = True
        mock_paho["instance"].publish.return_value = msg_info
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)

        assert client.publish_and_flush("topic/a", "data") is False
        msg_info.wait_for_publish.assert_not_called()

    def test_flush_timeout_returns_false(self, mock_paho):
        msg_info = MagicMock(rc=0)
        msg_info.wait_for_publish.side_effect = RuntimeError("not published yet")
        mock_paho["instance"].is_connected.return_value = True
        mock_paho["instance"].publish.return_value = msg_info
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)

        assert client.publish_and_flush("topic/a", "data", timeout=0.1) is False

    def test_flush_unconfirmed_returns_false_and_logs(self, mock_paho, caplog):
        """The timeout arm: paho's wait returns rather than raises, and the
        message is still unpublished. Returns False, and says so."""
        msg_info = MagicMock(rc=0)
        msg_info.is_published.return_value = False
        mock_paho["instance"].is_connected.return_value = True
        mock_paho["instance"].publish.return_value = msg_info
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        client._link_ready = True

        with caplog.at_level("WARNING"):
            assert client.publish_and_flush("topic/a", "data", qos=2, timeout=0.1) is False
        unconfirmed = [r for r in caplog.records if "mqttPublishFlushUnconfirmed" in r.getMessage()]
        assert len(unconfirmed) == 1
        assert "topic=topic/a" in unconfirmed[0].getMessage()
        assert "qos=2" in unconfirmed[0].getMessage()


class TestStartStop:
    def test_start_nonblocking(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        client.start(blocking=False)
        assert client.is_running is True
        mock_paho["instance"].loop_start.assert_called_once()

    def test_blocking_mode_runs_pahos_loop_on_pahos_own_thread(self, mock_paho):
        """The whole point of the 0.10.0 change: blocking mode starts the same
        background loop thread mode does and parks the caller, rather than
        running paho's loop inline. loop_forever is never called from here."""
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        caller = threading.Thread(target=lambda: client.start(blocking=True), daemon=True)
        caller.start()
        try:
            assert _wait_for(lambda: mock_paho["instance"].loop_start.called)
        finally:
            client.stop(timeout=0.5)
            caller.join(5.0)
        assert not caller.is_alive(), "start(blocking=True) never released"
        mock_paho["instance"].loop_forever.assert_not_called()

    def test_blocking_mode_is_released_by_stop(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        caller = threading.Thread(target=lambda: client.start(blocking=True), daemon=True)
        caller.start()
        assert _wait_for(lambda: client.is_running)
        client.stop(timeout=0.5)
        caller.join(5.0)
        assert not caller.is_alive()
        assert client.is_running is False

    def test_a_stop_landing_before_the_park_is_not_lost(self, mock_paho):
        """stop() can arrive while start() is still setting up. The release must
        not be swallowed: the caller must never park on an event whose set()
        already happened. Interleaved deterministically by stopping from inside
        _resume_hold, which start() calls before the park."""
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        real_resume = client._resume_hold

        def resume_then_stop():
            real_resume()
            client.stop(timeout=0.2)

        with patch.object(client, "_resume_hold", side_effect=resume_then_stop):
            caller = threading.Thread(target=lambda: client.start(blocking=True), daemon=True)
            caller.start()
            caller.join(5.0)
        assert not caller.is_alive(), "start(blocking=True) parked after a stop()"

    def test_blocking_mode_returns_when_pahos_loop_ends_on_its_own(self, mock_paho, caplog):
        """A consumer calling mqttc.disconnect() directly ends paho's loop
        without stop(). paho 2.x clears _thread then; 1.6.1 leaves a Thread that
        is no longer alive, so liveness rather than identity is what is read."""
        instance = mock_paho["instance"]
        instance._thread = MagicMock()
        instance._thread.is_alive.return_value = True
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        caller = threading.Thread(target=lambda: client.start(blocking=True), daemon=True)
        caller.start()
        assert _wait_for(lambda: client.is_running)
        with caplog.at_level("WARNING"):
            instance._thread.is_alive.return_value = False  # the 1.6.1 shape
            caller.join(5.0)
        assert not caller.is_alive(), "a dead loop should release the caller"
        assert client.is_running is False
        assert [r for r in caplog.records if "mqttLoopExited" in r.getMessage()]

    def test_a_duplicate_start_on_a_running_client_is_a_no_op(self, mock_paho, caplog):
        """paho returns INVAL for any loop already running, including this
        client's own healthy one. Tearing the hold down on that reading would
        silently drop every later publish on a link that is still up, which is
        worse than the orphan-loop case the branch was written for."""
        mock_paho["instance"].loop_start.side_effect = [
            mqtt.MQTT_ERR_SUCCESS,
            mqtt.MQTT_ERR_INVAL,
        ]
        mock_paho["instance"].is_connected.return_value = True
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        client.start()
        client._link_ready = True
        with caplog.at_level("WARNING"):
            client.start()
        assert client.is_running is True, "a duplicate start() disabled the client"
        assert client._stopped is False
        assert client._link_ready is True, "the link was marked down while it was up"
        assert client.publish("a/state", "v", qos=1, retain=True) is not None
        assert [r for r in caplog.records if "mqttAlreadyStarted" in r.getMessage()]

    def test_a_duplicate_blocking_start_does_not_release_the_first_caller(self, mock_paho):
        """The same stray call must not unpark a caller sitting in
        start(blocking=True): its loop is still alive and no stop() has run."""
        mock_paho["instance"].loop_start.side_effect = [
            mqtt.MQTT_ERR_SUCCESS,
            mqtt.MQTT_ERR_INVAL,
        ]
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        parked = threading.Thread(target=lambda: client.start(blocking=True), daemon=True)
        parked.start()
        assert _wait_for(lambda: client.is_running)
        client.start()  # the stray duplicate, from somewhere else
        parked.join(1.0)
        assert parked.is_alive(), "a duplicate start() released the parked caller"
        client.stop(timeout=0.5)
        parked.join(5.0)
        assert not parked.is_alive()

    def test_a_loop_already_running_does_not_park_the_caller(self, mock_paho, caplog):
        """stop()'s bounded shutdown can time out and leave paho's thread alive,
        after which loop_start refuses. Parking forever on that would be worse
        than the connect failure this release fixed."""
        mock_paho["instance"].loop_start.return_value = mqtt.MQTT_ERR_INVAL
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        with caplog.at_level("ERROR"):
            caller = threading.Thread(target=lambda: client.start(blocking=True), daemon=True)
            caller.start()
            caller.join(5.0)
        assert not caller.is_alive()
        assert client.is_running is False
        assert [r for r in caplog.records if "mqttLoopAlreadyRunning" in r.getMessage()]

    def test_a_keyboard_interrupt_while_parked_propagates(self, mock_paho):
        """Ctrl-C reaches the caller, which is why the park is waited in slices.
        paho's loop is a daemon thread and survives, so a consumer without a
        finally: stop() keeps a live reconnecting client until process exit."""
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        with (
            patch.object(client._stopped_event, "wait", side_effect=KeyboardInterrupt),
            pytest.raises(KeyboardInterrupt),
        ):
            client.start(blocking=True)

    def test_start_never_calls_loop_forever_in_either_mode(self):
        """loop_forever on the calling thread is what made a publish from
        another thread race paho's inline write, and what raised on a down
        broker. Neither mode may reach for it."""
        import inspect

        import ebus_mqtt_client.client as mod

        assert "loop_forever" not in inspect.getsource(mod.MqttClient.start)

    def test_stop(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("test/#", handler)
        client.start()
        client.stop()

        assert client.is_running is False
        mock_paho["instance"].disconnect.assert_called_once()
        mock_paho["instance"].loop_stop.assert_called_once()
        assert len(client.sub_callbacks) == 0

    def test_stop_accepts_timeout(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        client.start()
        client.stop(timeout=0.5)
        mock_paho["instance"].loop_stop.assert_called_once()

    def test_stop_shortens_reconnect_backoff(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        client.stop()
        # The last reconnect_delay_set call (during stop) caps the backoff at 1s
        # so the network thread is not parked in a long sleep.
        mock_paho["instance"].reconnect_delay_set.assert_called_with(min_delay=1, max_delay=1)

    def test_stop_bounded_when_loop_stop_hangs(self, mock_paho):
        # Simulate a wedged network thread: loop_stop() blocks. stop() must still
        # return within its timeout rather than joining the hung thread.
        release = threading.Event()
        mock_paho["instance"].loop_stop.side_effect = lambda: release.wait(5)
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("test/#", handler)
        client.start()

        start = time.monotonic()
        client.stop(timeout=0.2)
        elapsed = time.monotonic() - start
        release.set()  # let the daemon helper unwind

        assert elapsed < 1.0
        assert client.is_running is False
        assert len(client.sub_callbacks) == 0

    def test_stop_no_client_does_not_raise(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        del client.mqttc
        client.stop()  # must not raise even with no underlying client
        assert client.is_running is False


class TestIsConnected:
    def test_connected(self, mock_paho):
        mock_paho["instance"].is_connected.return_value = True
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        assert client.is_connected() is True

    def test_not_connected(self, mock_paho):
        mock_paho["instance"].is_connected.return_value = False
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        assert client.is_connected() is False


class TestOnMessage:
    def test_dispatches_to_subscriber(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("ebus/5/+/$state", handler, qos=2)

        msg = MagicMock()
        msg.topic = "ebus/5/my-device/$state"
        msg.payload = b"ready"

        # userdata is None (no global callback) — handler is invoked directly
        client._on_message(mock_paho["instance"], None, msg)
        handler.assert_called_once_with("ebus/5/my-device/$state", b"ready")

    def test_no_matching_sub_does_not_raise(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        msg = MagicMock()
        msg.topic = "unmatched/topic"
        msg.payload = b"data"

        # Should be a no-op (logs a warning), not raise
        client._on_message(mock_paho["instance"], None, msg)


def _msg(topic, payload, retain):
    msg = MagicMock()
    msg.topic = topic
    msg.payload = payload
    msg.retain = retain
    return msg


class TestWithRetain:
    """GH #24: opt-in delivery of paho's msg.retain to subscription callbacks."""

    def test_default_delivery_omits_the_flag(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("a/+", handler)
        client._on_message(mock_paho["instance"], None, _msg("a/b", b"x", 1))
        handler.assert_called_once_with("a/b", b"x")

    @pytest.mark.parametrize("retain, expected", [(1, True), (0, False)])
    def test_with_retain_appends_the_flag(self, mock_paho, retain, expected):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("a/+", handler, with_retain=True)
        client._on_message(mock_paho["instance"], None, _msg("a/b", b"x", retain))
        handler.assert_called_once_with("a/b", b"x", expected)
        assert type(handler.call_args.args[2]) is bool

    def test_userdata_form_without_and_with_the_flag(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        dispatch = MagicMock()
        client.subscribe("plain/#", "p1")
        client.subscribe("flagged/#", "p2", with_retain=True)
        client._on_message(mock_paho["instance"], dispatch, _msg("plain/x", b"1", True))
        client._on_message(mock_paho["instance"], dispatch, _msg("flagged/x", b"2", True))
        assert dispatch.call_args_list == [
            call("plain/x", b"1", "p1"),
            call("flagged/x", b"2", "p2", True),
        ]

    def test_flag_is_per_subscription(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        plain, flagged = MagicMock(), MagicMock()
        client.subscribe("plain/#", plain)
        client.subscribe("flagged/#", flagged, with_retain=True)
        client._on_message(mock_paho["instance"], None, _msg("plain/x", b"1", False))
        client._on_message(mock_paho["instance"], None, _msg("flagged/x", b"2", False))
        plain.assert_called_once_with("plain/x", b"1")
        flagged.assert_called_once_with("flagged/x", b"2", False)

    def test_resubscribe_replaces_the_flag(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("a/#", handler, with_retain=True)
        client.subscribe("a/#", handler)
        client._on_message(mock_paho["instance"], None, _msg("a/x", b"1", True))
        handler.assert_called_once_with("a/x", b"1")

    def test_flag_survives_reconnect_recovery(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("a/#", handler, qos=2, with_retain=True)
        mock_paho["instance"].subscribe.reset_mock()
        client._on_disconnect(mock_paho["instance"], None, 1)
        client._on_connect(mock_paho["instance"], None, {}, 0)
        mock_paho["instance"].subscribe.assert_called_once_with("a/#", 2)
        client._on_message(mock_paho["instance"], None, _msg("a/x", b"1", True))
        handler.assert_called_once_with("a/x", b"1", True)

    def test_unsubscribe_forgets_the_flag(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("a/#", handler, with_retain=True)
        client.unsubscribe("a/#")
        client.subscribe("a/#", handler)
        client._on_message(mock_paho["instance"], None, _msg("a/x", b"1", True))
        handler.assert_called_once_with("a/x", b"1")

    @pytest.mark.parametrize("first_with_retain", [False, True])
    def test_resubscribe_never_pairs_param_with_the_other_flag(self, mock_paho, first_with_retain):
        # A message delivered after any of subscribe()'s writes (as paho's
        # network thread may) must reach either the old callback with the old
        # arity or the new one with the new arity.
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        calls = []

        def two_arg(topic, payload):
            calls.append("two")

        def three_arg(topic, payload, retained):
            calls.append("three")

        old, new = (three_arg, two_arg) if first_with_retain else (two_arg, three_arg)
        client.subscribe("a/#", old, with_retain=first_with_retain)

        class DeliverOnWrite(dict):
            def __setitem__(self, key, value):
                super().__setitem__(key, value)
                client._on_message(mock_paho["instance"], None, _msg("a/x", b"1", True))

        for name in ("sub_callbacks", "_sub_delivery"):
            setattr(client, name, DeliverOnWrite(getattr(client, name)))
        with patch("ebus_mqtt_client.client._LOGGER.warning") as warn:
            client.subscribe("a/#", new, with_retain=not first_with_retain)
        assert not [c for c in warn.call_args_list if "CallbackException" in c.args[0]]
        assert len(calls) == 2 and calls[-1] == ("three" if new is three_arg else "two")

    def test_sub_callbacks_shape_is_unchanged(self, mock_paho):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        handler = MagicMock()
        client.subscribe("a/#", handler, qos=1, with_retain=True)
        assert client.sub_callbacks["a/#"] == (handler, 1)

    @pytest.mark.parametrize(
        "a, b, expected",
        [
            ("a/b", "a/b", True),
            ("a/b", "a/c", False),
            ("a/b", "a/+", True),
            ("a/b", "a/#", True),
            ("a", "a/#", True),
            ("a", "a/+", False),
            ("a/b/c", "a/+", False),
            ("+/b", "a/+", True),
            ("#", "x/y/z", True),
            ("a/#", "b/#", False),
            ("#", "$SYS/x", False),
            ("+/x", "$SYS/x", False),
            ("$SYS/#", "$SYS/x", True),
        ],
    )
    def test_filters_overlap(self, a, b, expected):
        assert _filters_overlap(a, b) is expected
        assert _filters_overlap(b, a) is expected

    @pytest.mark.parametrize(
        "first, first_flag, second, second_flag",
        [
            ("a/b", True, "a/#", False),
            ("a/#", True, "a/b", False),
            ("a/#", False, "a/+", True),
        ],
    )
    def test_overlap_with_a_with_retain_filter_warns(
        self, mock_paho, caplog, first, first_flag, second, second_flag
    ):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        client.subscribe(first, MagicMock(), with_retain=first_flag)
        client.subscribe(second, MagicMock(), with_retain=second_flag)
        assert (
            f"reason=mqttSubscribeWithRetainOverlap,client=test,sub={second},overlaps={first}"
            in (caplog.text)
        )

    @pytest.mark.parametrize(
        "first, first_flag, second, second_flag",
        [
            ("a/#", False, "a/b", False),
            ("a/#", True, "b/#", True),
            ("a/#", True, "a/#", True),
        ],
    )
    def test_no_warning_without_a_with_retain_overlap(
        self, mock_paho, caplog, first, first_flag, second, second_flag
    ):
        client = MqttClient(client_id="test", endpoint="localhost", port=1883)
        client.subscribe(first, MagicMock(), with_retain=first_flag)
        client.subscribe(second, MagicMock(), with_retain=second_flag)
        assert "mqttSubscribeWithRetainOverlap" not in caplog.text
