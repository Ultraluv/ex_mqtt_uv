# Changelog

## 0.1.5

### Fixed & Hardened
- Checked all `transport.setopts(socket, active: :once)` return values in `ExMqtt.Connection`, immediately invoking `handle_transport_error/3` on `{:error, reason}` instead of silently stalling.
- Added configurable `:max_buffer_bytes` (default `1_048_576`, or aligned with `:maximum_packet_size`) in `ExMqtt.Connection`, emitting redacted `:rx` `[:ex_mqtt, :raw_frame]` telemetry and closing the connection with `{:protocol_error, :buffer_overflow}` when incomplete receive buffers exceed the limit.

## 0.1.4

### Added
- `ExMqtt.TopicFilter` (`match?/2`, `valid_filter?/1`, `valid_topic?/1`) implementing MQTT 3.1.1 / 5.0 §4.7 topic filter validation and wildcard matching (including `+`, `#`, empty levels, and `$` system topic rules).
- Secure TLS defaults in `ExMqtt.Transport.TLS` and `ExMqtt.Transport.WebSocket` (`wss://`): when `:verify` and CA options are omitted, defaults to `verify: :verify_peer` with `:public_key.cacerts_get()` while preserving explicit overrides such as `ssl_opts: [verify: :verify_none]`.

### Fixed
- Drained pending in-flight `publish` and `subscribe`/`unsubscribe` calls on disconnect (`disconnect/2`, server `DISCONNECT`, protocol disconnect, and transport error): when `reconnect: false`, `clean_start: true`, or explicitly disconnecting, immediately finalizes outgoing publishes with `:session_lost` (emitting `[:ex_mqtt, :publish, :stop]`) and replies `{:error, :disconnected}` to pending control callers; when `reconnect: true` and `clean_start: false`, retains outgoing publishes for session resumption while replying `{:error, :disconnected}` to invalidated control callers.
- Emitted `[:ex_mqtt, :connection, :disconnected]` telemetry and owner/handler notifications on TCP/TLS/WebSocket connect failures (after failover exhaustion) and `:connack_timeout`.
- Emitted redacted `:rx` `[:ex_mqtt, :raw_frame]` telemetry (`bytes: :redacted, redacted?: true`) when malformed incoming bytes fail decoding.
- Whitelisted shared transport options in multi-URI `uris:` failover so top-level `:transport`/`:tls`/`:path` cannot override per-URI schemes and connection-level options (`:owner`, `:handler`, `:will`, `:telemetry_context`) are not leaked into `transport_opts`.

## 0.1.3

### Added
- Default-off, opt-in raw wire frame telemetry `[:ex_mqtt, :raw_frame]` controlled via `ExMqtt.Telemetry.set_raw_frame/1` and `ExMqtt.Telemetry.set_raw_frame_owner/1`, automatically redacting `CONNECT`, `CONNACK` (including MQTT 5 enhanced auth), `AUTH`, and malformed packets (`bytes: :redacted, redacted?: true`) while merging `telemetry_context`.

## 0.1.2

### Added
- Optional `telemetry_context: map()` on `ExMqtt.start_link/1` / `ExMqtt.Connection.start_link/1` for attaching flat scalar correlation metadata to all `ExMqtt.Telemetry` events without allowing caller context to overwrite native library keys.

## 0.1.1

### Added
- QoS 1/2 delivery terminal telemetry event `[:ex_mqtt, :publish, :stop]` with monotonic `duration`, `retry_count`, `result` (`:acknowledged`, `:rejected`, `:session_lost`), raw `reason_code`, `ack_type`, and caller-supplied `:publish_ref` correlation.
- Per-retransmission telemetry event `[:ex_mqtt, :publish, :retry]` and unexpected ACK diagnostic event `[:ex_mqtt, :ack, :unexpected]`.
- Session outcome and in-flight counts (`outcome: :resumed | :new_session`, `inflight_retained`, `inflight_dropped`) on `[:ex_mqtt, :connection, :connected]` and `inflight_retained` on `[:ex_mqtt, :connection, :disconnected]`.
- Explicit `:session_lost` failure delivery for both synchronous (`{:error, :session_lost}`) and asynchronous (`{:error, packet_id, :session_lost}` callback or `{:ex_mqtt, client, {:publish_failed, packet_id, :session_lost}}` message) callers when a session is not resumed.

## 0.1.0

### Added
- Unified MQTT 3.1.1 and MQTT 5.0 pure-Elixir client library (`ExMqtt`).
- Sans-I/O protocol layer with version-isolated codecs (`ExMqtt.Protocol.V311`, `ExMqtt.Protocol.V5`), full MQTT 5.0 Properties allowlist and value-range validation, Reason Codes, and strict Variable Byte Integer framing.
- Pluggable transport layer supporting `mqtt://` (`TCP`), `mqtts://` (`TLS`), `ws://`, and `wss://` (zero-dependency RFC 6455 `WebSocket`), plus one-step URI parsing (`ExMqtt.URI`).
- `:gen_statem` connection manager with QoS 0/1/2 inflight state machine, dual-limit flow control (`max_inflight` & `receive_maximum`), periodic `retry_interval` retransmission, synchronous `publish/4` and non-blocking `publish_async/4`, automatic or manual `auto_ack: false` acknowledgements, automatic outbound/inbound Topic Alias compression, MQTT 5.0 `AUTH` enhanced authentication and re-authentication, exponential-backoff reconnect with session resumption, `auto_resubscribe: true`, active `subscriptions/1` tracking, and multi-broker failover (`uris`/`hosts` + `shuffle_hosts`).
- Closure-based password redaction (`ExMqtt.Secret`), built-in `:telemetry ~> 1.4` instrumentation (`ExMqtt.Telemetry`), ExDoc documentation, 6 runnable examples with dev TLS certificates, and decoder fuzzing harness (`fuzz/fuzz_decoders.exs`).
