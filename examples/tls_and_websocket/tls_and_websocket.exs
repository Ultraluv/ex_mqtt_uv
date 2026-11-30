# Connects over any supported URI scheme: mqtt://, mqtts://, ws://, or wss://.
#
# Start local Mosquitto with all 4 protocols enabled:
#   mosquitto -c examples/tls_and_websocket/mosquitto_tls_ws.conf
#
# Usage:
#   mix run examples/tls_and_websocket/tls_and_websocket.exs mqtt://127.0.0.1:1883
#   mix run examples/tls_and_websocket/tls_and_websocket.exs mqtts://127.0.0.1:8883
#   mix run examples/tls_and_websocket/tls_and_websocket.exs ws://127.0.0.1:9001/mqtt
#   mix run examples/tls_and_websocket/tls_and_websocket.exs wss://127.0.0.1:9443/mqtt
#   mix run examples/tls_and_websocket/tls_and_websocket.exs mqtts://127.0.0.1:8883 /custom/ca.crt

default_ca = Path.join(__DIR__, "certs/ca.crt")

[uri | rest] =
  case System.argv() do
    [] -> ["mqtt://127.0.0.1:1883"]
    args -> args
  end

ca_file = List.first(rest, default_ca)

ssl_opts = [
  cacertfile: ca_file,
  verify: :verify_peer,
  server_name_indication: ~c"localhost",
  customize_hostname_check: [
    match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
  ]
]

opts =
  [uri: uri, protocol_version: :"5.0", client_id: "ex_mqtt_uri_demo"] ++
    if String.starts_with?(uri, ["mqtts://", "wss://"]), do: [ssl_opts: ssl_opts], else: []

{:ok, client} = ExMqtt.start_link(opts)
{:ok, connack} = ExMqtt.connect(client)
IO.puts("Connected to #{uri}: #{inspect(connack)}")

:ok = ExMqtt.ping(client)
IO.puts("PINGRESP OK!")

:ok = ExMqtt.disconnect(client)
