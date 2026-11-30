# Custom ExMqtt.Handler behaviour example.
#
# Usage:
#   mix run examples/custom_handler.exs [uri]

defmodule DemoMqttHandler do
  use ExMqtt.Handler

  @impl true
  def init(parent), do: {:ok, %{parent: parent, count: 0}}

  @impl true
  def handle_connect(connack, state) do
    IO.puts("[Handler] Connected! session_present=#{connack.session_present}")
    {:ok, state}
  end

  @impl true
  def handle_message(publish, %{parent: parent, count: count} = state) do
    new_count = count + 1
    IO.puts("[Handler] Message ##{new_count} on #{publish.topic}: #{publish.payload}")
    send(parent, {:handled, new_count})
    {:ok, %{state | count: new_count}}
  end

  @impl true
  def handle_disconnect(reason, state) do
    IO.puts("[Handler] Disconnected: #{inspect(reason)}")
    {:ok, state}
  end
end

uri = System.argv() |> List.first("mqtt://127.0.0.1:1883")

{:ok, client} =
  ExMqtt.start_link(
    uri: uri,
    protocol_version: :"5.0",
    handler: {DemoMqttHandler, self()}
  )

{:ok, _} = ExMqtt.connect(client)
{:ok, _} = ExMqtt.subscribe(client, {"ex_mqtt/handler/demo", 1})
:ok = ExMqtt.publish(client, "ex_mqtt/handler/demo", "handled via callback", qos: 1)

receive do
  {:handled, 1} -> :ok
after
  2_000 -> IO.puts("Timed out waiting for handler callback")
end

:ok = ExMqtt.disconnect(client)
