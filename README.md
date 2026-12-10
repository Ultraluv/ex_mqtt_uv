# ExMqtt

Pure Elixir **MQTT 3.1.1 & MQTT 5.0** client library supporting `mqtt://`, `mqtts://`, `ws://`, and `wss://`, with built-in `:telemetry ~> 1.4` instrumentation.

Separates Sans-I/O protocol serialization, QoS state tracking, pluggable transports, and a `:gen_statem` connection manager with `active: :once` backpressure.

## Features

- **Dual Protocol Support**: Full MQTT 3.1.1 and MQTT 5.0 control packets, 27 MQTT 5.0 Properties (with allowlist and value-range validation), Reason Codes, Subscription Options, and `AUTH` enhanced authentication / re-authentication.
- **4 Transports + URI Parsing**: `mqtt://` (TCP), `mqtts://` (TLS), `ws://` and `wss://` (zero-dependency RFC 6455 WebSocket) via `ExMqtt.URI`.
- **Reliability & High Availability**:
  - QoS 0 / 1 / 2 delivery with dual-limit flow control (`min(max_inflight, receive_maximum)`) and periodic `retry_interval` retransmission.
  - Synchronous `publish/4` and non-blocking `publish_async/4` (message or callback).
  - Automatic or manual ACK mode (`auto_ack: false` with `puback/3`, `pubrec/3`, `pubrel/3`, `pubcomp/3`).
  - Exponential-backoff auto-reconnect, session resumption, `auto_resubscribe: true`, active `subscriptions/1` tracking, and multi-broker failover (`uris` / `hosts` + `shuffle_hosts`).
  - Bidirectional MQTT 5.0 Topic Alias support with automatic outbound compression (`auto_topic_alias: true`).
- **Security & Observability**: Zero-arity closure password redaction (`ExMqtt.Secret`), default system-CA TLS verification (`verify: :verify_peer` + `:public_key.cacerts_get()`), MQTT §4.7 topic filter matcher (`ExMqtt.TopicFilter`), and `:telemetry ~> 1.4` instrumentation (`ExMqtt.Telemetry`).

## Installation

Add `ex_mqtt_uv` to your `mix.exs` dependencies:

```elixir
def deps do
  [
    {:ex_mqtt_uv, "~> 0.1.4"}
  ]
end
```

## Quick Start

```elixir
{:ok, client} =
  ExMqtt.start_link(
    uri: "mqtt://127.0.0.1:1883",
    protocol_version: :"5.0", # or :"3.1.1"
    client_id: "demo_client",
    auto_topic_alias: true,
    auto_resubscribe: true,
    reconnect: true
  )

{:ok, _connack} = ExMqtt.connect(client)
{:ok, _suback} = ExMqtt.subscribe(client, {"sensors/#", 1})
:ok = ExMqtt.publish(client, "sensors/temp", "23.5", qos: 1, properties: %{content_type: "text/plain"})

receive do
  {:ex_mqtt, ^client, {:publish, msg}} ->
    IO.inspect({msg.topic, msg.payload, msg.properties})
end

:ok = ExMqtt.disconnect(client)
```

### TLS (`mqtts://`), WebSocket (`ws://` / `wss://`) & Multi-Broker Failover

```elixir
# MQTTS
{:ok, tls_client} =
  ExMqtt.start_link(
    uri: "mqtts://broker.example.com:8883",
    ssl_opts: [cacertfile: "/path/to/ca.crt", verify: :verify_peer]
  )

# WebSocket over TLS (WSS) with failover endpoints
{:ok, wss_client} =
  ExMqtt.start_link(
    uris: [
      "wss://user:pass@broker1.example.com:8084/mqtt",
      "wss://user:pass@broker2.example.com:8084/mqtt"
    ],
    shuffle_hosts: true,
    reconnect: true,
    ssl_opts: [cacertfile: "/path/to/ca.crt", verify: :verify_peer]
  )
```

## Architecture & Modules

| Layer / Feature | Modules |
|---|---|
| Public API, URI, Filters & Secrets | `ExMqtt`, `ExMqtt.URI`, `ExMqtt.TopicFilter`, `ExMqtt.Handler`, `ExMqtt.Secret` |
| Connection State Machine | `ExMqtt.Connection` (`:gen_statem`, failover, reconnect, auto-resubscribe, keep-alive) |
| Protocol Dispatch | `ExMqtt.Protocol`, `ExMqtt.Protocol.Codec` |
| MQTT 3.1.1 & 5.0 Codecs | `ExMqtt.Protocol.V311`, `ExMqtt.Protocol.V5`, `ExMqtt.Protocol.{Packet, Properties, ReasonCode, Types, Varint}` |
| Transport Adapters | `ExMqtt.Transport`, `ExMqtt.Transport.{TCP, TLS, WebSocket}` |
| QoS & Topic Alias State | `ExMqtt.State.Inflight`, `ExMqtt.State.TopicAlias` |
| Observability | `ExMqtt.Telemetry` (`:telemetry ~> 1.4`) |
| Examples & Fuzzing | `examples/<name>/<name>.exs` (6 examples + dev TLS certs), `fuzz/fuzz_decoders.exs` |

## Telemetry (`{:telemetry, "~> 1.4"}`)

Attach the built-in logger handler for quick observability:

```elixir
ExMqtt.Telemetry.attach_default_logger(level: :info)
```

Or attach your own handler to `ExMqtt.Telemetry.events/0`.

Pass an optional flat scalar `telemetry_context: %{...}` map to `ExMqtt.start_link/1` / `ExMqtt.Connection.start_link/1` to attach low-cardinality correlation metadata (e.g. `channel_id`, `config_revision`) to all emitted events without overwriting native library keys (`client_id`, `host`, `port`, `outcome`, `result`, etc.).

Raw wire frame capture (`[:ex_mqtt, :raw_frame]`) is disabled by default (`false`). Enable on demand via `ExMqtt.Telemetry.set_raw_frame(true)` or bind capture lifetime to a local sniffer process with `ExMqtt.Telemetry.set_raw_frame_owner(pid)`. `CONNECT`, `CONNACK`, `AUTH`, and malformed packets are automatically redacted (`bytes: :redacted, redacted?: true`).

## Development, Fuzzing & Examples

```bash
mix deps.get
mix format --check-formatted
mix compile --warnings-as-errors
mix test
mix docs
mix run fuzz/fuzz_decoders.exs 2000

# Start Mosquitto with mqtt:// (11883), mqtts:// (18883), ws:// (19001), wss:// (19443):
mosquitto -c examples/tls_and_websocket/mosquitto_tls_ws.conf

# Run examples:
mix run examples/basic_v311/basic_v311.exs mqtt://127.0.0.1:11883
mix run examples/basic_v5_properties/basic_v5_properties.exs mqtt://127.0.0.1:11883
mix run examples/custom_handler/custom_handler.exs mqtt://127.0.0.1:11883
mix run examples/request_response_v5/request_response_v5.exs mqtt://127.0.0.1:11883
mix run examples/reconnect_and_session/reconnect_and_session.exs mqtt://127.0.0.1:11883
mix run examples/tls_and_websocket/tls_and_websocket.exs mqtts://127.0.0.1:18883
mix run examples/tls_and_websocket/tls_and_websocket.exs ws://127.0.0.1:19001/mqtt
mix run examples/tls_and_websocket/tls_and_websocket.exs wss://127.0.0.1:19443/mqtt
```
