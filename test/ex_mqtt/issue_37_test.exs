defmodule ExMqtt.Issue37Test do
  use ExUnit.Case, async: false

  alias ExMqtt.{Connection, Telemetry}

  defmodule FailingSetoptsTransport do
    @behaviour ExMqtt.Transport

    @impl true
    def connect(_opts) do
      {:ok, %{calls: :counters.new(1, [])}}
    end

    @impl true
    def send(_socket, _data), do: :ok

    @impl true
    def setopts(%{calls: ref}, active: :once) do
      n = :counters.get(ref, 1) + 1
      :counters.put(ref, 1, n)

      if n == 1 do
        :ok
      else
        {:error, :einval}
      end
    end

    @impl true
    def close(_socket), do: :ok

    @impl true
    def parse_message(_socket, {:fake_data, bytes}), do: {:data, bytes}
    def parse_message(socket, :fake_continue), do: {:continue, socket}
    def parse_message(_socket, _msg), do: :unknown
  end

  test "ExMqtt.Connection closes connection and emits redacted raw_frame on buffer_overflow" do
    test_pid = self()
    handler_id = "issue37-overflow-#{System.unique_integer([:positive])}"

    Telemetry.set_raw_frame(true)

    on_exit(fn ->
      Telemetry.set_raw_frame(false)
      :telemetry.detach(handler_id)
    end)

    :telemetry.attach(
      handler_id,
      [:ex_mqtt, :raw_frame],
      fn _event, meas, meta, _ -> send(test_pid, {:raw_frame, meas, meta}) end,
      nil
    )

    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)
    on_exit(fn -> :gen_tcp.close(listen) end)

    broker_task =
      Task.async(fn ->
        {:ok, sock} = :gen_tcp.accept(listen, 2_000)
        {:ok, _connect_pkt} = :gen_tcp.recv(sock, 0, 2_000)
        # Send CONNACK (MQTT 5.0: 0x20, remaining len 3, flags 0, reason 0, props len 0)
        :ok = :gen_tcp.send(sock, <<0x20, 0x03, 0x00, 0x00, 0x00>>)
        Process.sleep(50)

        # Send an incomplete PUBLISH claiming remaining length 128, with 40 bytes (> 32 max_buffer_bytes)
        :ok = :gen_tcp.send(sock, <<0x30, 0x80, 0x01>> <> :binary.copy(<<0x41>>, 40))
        :gen_tcp.recv(sock, 0, 1_000)
        :gen_tcp.close(sock)
      end)

    {:ok, conn} =
      Connection.start_link(
        host: "127.0.0.1",
        port: port,
        owner: self(),
        max_buffer_bytes: 32,
        reconnect: false
      )

    on_exit(fn -> if Process.alive?(conn), do: GenServer.stop(conn) end)

    assert {:ok, _} = ExMqtt.connect(conn)

    assert_receive {:ex_mqtt, ^conn, {:disconnected, {:protocol_error, :buffer_overflow}}}, 1_000

    assert_receive {:raw_frame, %{byte_size: size},
                    %{direction: :rx, transport: :tcp, redacted?: true}}
                   when size > 32,
                   1_000

    Task.await(broker_task, 2_000)
  end

  test "ExMqtt.Connection triggers handle_transport_error when setopts(active: :once) fails" do
    {:ok, conn} =
      Connection.start_link(
        host: "127.0.0.1",
        port: 1883,
        owner: self(),
        transport: FailingSetoptsTransport,
        transport_opts: [test_pid: self()],
        reconnect: false
      )

    on_exit(fn -> if Process.alive?(conn), do: GenServer.stop(conn) end)

    connect_task = Task.async(fn -> ExMqtt.connect(conn) end)
    # Give connection a moment to enter :connecting state (1st setopts succeeds)
    Process.sleep(50)

    # Deliver CONNACK (MQTT 5.0); 2nd setopts(active: :once) fails with {:error, :einval}
    send(conn, {:fake_data, <<0x20, 0x03, 0x00, 0x00, 0x00>>})

    assert_receive {:ex_mqtt, ^conn, {:disconnected, :einval}}, 1_000
    _ = Task.await(connect_task, 2_000)
    assert %{state: :disconnected} = ExMqtt.status(conn)
  end
end
