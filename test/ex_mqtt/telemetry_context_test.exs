defmodule ExMqtt.TelemetryContextTest do
  use ExUnit.Case, async: false

  alias ExMqtt.Telemetry

  setup do
    id = "ex_mqtt-ctx-#{System.unique_integer([:positive])}"
    parent = self()
    :ok = :telemetry.attach_many(id, Telemetry.events(), &__MODULE__.forward/4, parent)
    on_exit(fn -> :telemetry.detach(id) end)
    :ok
  end

  def forward(event, meas, meta, owner), do: send(owner, {:telemetry, event, meas, meta})

  test "telemetry_context merges into connection events without overwriting native fields" do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)
    on_exit(fn -> :gen_tcp.close(listen) end)

    server =
      Task.async(fn ->
        {:ok, sock} = :gen_tcp.accept(listen, 2_000)
        {:ok, _connect_pkt} = :gen_tcp.recv(sock, 0, 2_000)

        # MQTT 5.0 CONNACK: packet type 2 (0x20), remaining len 3, flags 0, reason 0 (success), props len 0
        :ok = :gen_tcp.send(sock, <<0x20, 0x03, 0x00, 0x00, 0x00>>)
        Process.sleep(100)
        :gen_tcp.close(sock)
      end)

    {:ok, conn} =
      ExMqtt.start_link(
        host: "127.0.0.1",
        port: port,
        client_id: "ctx-client",
        telemetry_context: %{
          channel_id: "ch1",
          config_revision: 3,
          client_id: "spoofed",
          outcome: :spoofed
        }
      )

    on_exit(fn -> if Process.alive?(conn), do: :gen_statem.stop(conn) end)

    Telemetry.set_raw_frame_owner(self())
    on_exit(fn -> Telemetry.set_raw_frame_owner(nil) end)

    assert {:ok, _} = ExMqtt.connect(conn)

    assert_receive {:telemetry, [:ex_mqtt, :raw_frame], %{byte_size: size},
                    %{
                      channel_id: "ch1",
                      direction: :tx,
                      transport: :tcp,
                      bytes: :redacted,
                      redacted?: true
                    }}

    assert size > 5

    assert_receive {:telemetry, [:ex_mqtt, :raw_frame], %{byte_size: 5},
                    %{
                      channel_id: "ch1",
                      direction: :rx,
                      transport: :tcp,
                      bytes: :redacted,
                      redacted?: true
                    }}

    assert_receive {:telemetry, [:ex_mqtt, :connection, :connected], _,
                    %{
                      channel_id: "ch1",
                      config_revision: 3,
                      client_id: "ctx-client",
                      outcome: :new_session
                    }},
                   1_000

    Task.await(server, 2_000)
  end
end
