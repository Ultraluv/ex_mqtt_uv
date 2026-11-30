# Basic MQTT 3.1.1 publish/subscribe example (QoS 0, 1, 2).
#
# Usage:
#   mix run examples/basic_v311.exs [uri]
#   mix run examples/basic_v311.exs mqtt://127.0.0.1:1883

uri = System.argv() |> List.first("mqtt://127.0.0.1:1883")

{:ok, client} =
  ExMqtt.start_link(
    uri: uri,
    protocol_version: :"3.1.1",
    client_id: "ex_mqtt_v311_example",
    keep_alive: 30
  )

{:ok, connack} = ExMqtt.connect(client)
IO.puts("[v3.1.1] Connected: #{inspect(connack)}")

{:ok, suback} = ExMqtt.subscribe(client, {"ex_mqtt/v311/#", 2})
IO.puts("[v3.1.1] Subscribed: #{inspect(suback)}")

for qos <- [0, 1, 2] do
  topic = "ex_mqtt/v311/qos#{qos}"
  payload = "hello from MQTT 3.1.1 (qos=#{qos})"
  :ok = ExMqtt.publish(client, topic, payload, qos: qos)

  receive do
    {:ex_mqtt, ^client, {:publish, msg}} ->
      IO.puts("[v3.1.1] Received topic=#{msg.topic} qos=#{msg.qos} payload=#{msg.payload}")
  after
    2_000 -> IO.puts("[v3.1.1] Timed out waiting for QoS #{qos} message")
  end
end

:ok = ExMqtt.ping(client)
{:ok, _unsuback} = ExMqtt.unsubscribe(client, "ex_mqtt/v311/#")
:ok = ExMqtt.disconnect(client)
IO.puts("[v3.1.1] Disconnected cleanly.")
