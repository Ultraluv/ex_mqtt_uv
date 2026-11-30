# MQTT 5.0 Request/Response pattern using response_topic and correlation_data.
#
# Usage:
#   mix run examples/request_response_v5.exs [uri]

uri = System.argv() |> List.first("mqtt://127.0.0.1:1883")

{:ok, responder} =
  ExMqtt.start_link(uri: uri, protocol_version: :"5.0", client_id: "ex_mqtt_responder")

{:ok, requester} =
  ExMqtt.start_link(uri: uri, protocol_version: :"5.0", client_id: "ex_mqtt_requester")

{:ok, _} = ExMqtt.connect(responder)
{:ok, _} = ExMqtt.connect(requester)

{:ok, _} = ExMqtt.subscribe(responder, {"rpc/add", 1})
{:ok, _} = ExMqtt.subscribe(requester, {"rpc/reply/requester", 1})

corr_id = <<1, 2, 3, 4>>

:ok =
  ExMqtt.publish(requester, "rpc/add", "2+3",
    qos: 1,
    properties: %{
      response_topic: "rpc/reply/requester",
      correlation_data: corr_id
    }
  )

# Responder handles the request and publishes to response_topic with matching correlation_data
receive do
  {:ex_mqtt, ^responder, {:publish, req}} ->
    IO.puts("[Responder] Got request: #{req.payload}")

    :ok =
      ExMqtt.publish(responder, req.properties.response_topic, "5",
        qos: 1,
        properties: %{correlation_data: req.properties.correlation_data}
      )
after
  2_000 -> raise "responder timed out"
end

# Requester receives correlated reply
receive do
  {:ex_mqtt, ^requester, {:publish, resp}} ->
    IO.puts(
      "[Requester] Got reply=#{resp.payload}, correlation_match=#{resp.properties.correlation_data == corr_id}"
    )
after
  2_000 -> raise "requester timed out"
end

:ok = ExMqtt.disconnect(requester)
:ok = ExMqtt.disconnect(responder)
