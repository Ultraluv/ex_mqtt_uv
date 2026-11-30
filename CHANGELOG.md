# Changelog

## 0.1.0

### Added
- Unified MQTT 3.1.1 and MQTT 5.0 pure-Elixir client library (`ExMqtt`).
- Sans-I/O protocol layer with version-isolated codecs (`ExMqtt.Protocol.V311`, `ExMqtt.Protocol.V5`), full MQTT 5.0 Properties allowlist and value-range validation, Reason Codes, and strict Variable Byte Integer framing.
- Pluggable transport layer supporting `mqtt://` (`TCP`), `mqtts://` (`TLS`), `ws://`, and `wss://` (zero-dependency RFC 6455 `WebSocket`), plus one-step URI parsing (`ExMqtt.URI`).
- `:gen_statem` connection manager with QoS 0/1/2 inflight state machine, dual-limit flow control (`max_inflight` & `receive_maximum`), periodic `retry_interval` retransmission, synchronous `publish/4` and non-blocking `publish_async/4`, automatic or manual `auto_ack: false` acknowledgements, automatic outbound/inbound Topic Alias compression, MQTT 5.0 `AUTH` enhanced authentication and re-authentication, exponential-backoff reconnect with session resumption, `auto_resubscribe: true`, active `subscriptions/1` tracking, and multi-broker failover (`uris`/`hosts` + `shuffle_hosts`).
- Closure-based password redaction (`ExMqtt.Secret`), built-in `:telemetry ~> 1.4` instrumentation (`ExMqtt.Telemetry`), ExDoc documentation, 6 runnable examples with dev TLS certificates, and decoder fuzzing harness (`fuzz/fuzz_decoders.exs`).
