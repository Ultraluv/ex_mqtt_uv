# MQTT 5.0 example demonstrating Properties, auto Topic Alias compression,
# and built-in :telemetry logging.
#
# Usage:
#   mix run examples/basic_v5_properties.exs [uri]
#   mix run examples/basic_v5_properties.exs mqtt://127.0.0.1:1883

uri = System.argv() |> List.first("mqtt://127.0.0.1:1883")

:ok = ExMqtt.Telemetry.attach_default_logger(level: :info)

{:ok, client} =
  ExMqtt.start_link(
    uri: uri,
    protocol_version: :"5.0",
    client_id: "ex_mqtt_v5_example",
    auto_topic_alias: true,
    properties: %{
      session_expiry_interval: 60,
      receive_maximum: 32,
      topic_alias_maximum: 8,
      user_property: [{"app", "ex_mqtt_example"}]
    }
  )

{:ok, connack} = ExMqtt.connect(client)
IO.puts("[v5.0] Connected: #{inspect(connack)}")

topic = "ex_mqtt/v5/telemetry"
{:ok, _suback} = ExMqtt.subscribe(client, {topic, qos: 1, no_local: false})

props = %{
  payload_format_indicator: 1,
  content_type: "application/json",
  message_expiry_interval: 30,
  user_property: [{"unit", "celsius"}, {"sensor", "s-01"}]
}

for i <- 1..3 do
  payload = ~s({"temp":#{20 + i}})
  :ok = ExMqtt.publish(client, topic, payload, qos: 1, properties: props)

  receive do
    {:ex_mqtt, ^client, {:publish, msg}} ->
      IO.puts("[v5.0] Received ##{i}: payload=#{msg.payload} props=#{inspect(msg.properties)}")
  after
    2_000 -> IO.puts("[v5.0] Timeout waiting for message ##{i}")
  end
end

IO.puts("[v5.0] Outbound topic aliases: #{inspect(ExMqtt.status(client).outbound_topic_aliases)}")

:ok = ExMqtt.disconnect(client)
:ok = ExMqtt.Telemetry.detach_default_logger()
