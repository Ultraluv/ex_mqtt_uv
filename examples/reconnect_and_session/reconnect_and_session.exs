# Persistent session + exponential-backoff automatic reconnect demonstration.
#
# Usage:
#   mix run examples/reconnect_and_session.exs [uri]

uri = System.argv() |> List.first("mqtt://127.0.0.1:1883")

{:ok, client} =
  ExMqtt.start_link(
    uri: uri,
    protocol_version: :"5.0",
    client_id: "ex_mqtt_persistent_client",
    clean_start: false,
    reconnect: true,
    reconnect_interval: 500,
    reconnect_max_interval: 10_000,
    properties: %{session_expiry_interval: 300}
  )

{:ok, connack} = ExMqtt.connect(client)

IO.puts(
  "Connected (session_present=#{connack.session_present}). Status: #{inspect(ExMqtt.status(client))}"
)

:ok = ExMqtt.disconnect(client)
IO.puts("Disconnected cleanly.")
