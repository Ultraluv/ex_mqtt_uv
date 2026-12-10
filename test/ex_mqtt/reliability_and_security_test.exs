defmodule ExMqtt.ReliabilityAndSecurityTest do
  use ExUnit.Case, async: false
  doctest ExMqtt.TopicFilter

  alias ExMqtt.{Connection, Protocol, Telemetry, TopicFilter}
  alias ExMqtt.Protocol.Packet.{Connack, Connect, Publish, Subscribe}
  alias ExMqtt.Transport.{TCP, TLS, WebSocket}

  def forward_event(event, measurements, metadata, parent) do
    send(parent, {:tel, event, measurements, metadata})
  end

  defp attach_telemetry(events) do
    handler_id = "rel-sec-#{System.unique_integer([:positive])}"

    :ok =
      :telemetry.attach_many(
        handler_id,
        events,
        &__MODULE__.forward_event/4,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)
    handler_id
  end

  defp send_packet(sock, packet, version) do
    {:ok, bin} = Protocol.encode_binary(packet, version)
    :ok = :gen_tcp.send(sock, bin)
  end

  defp recv_packet(sock, version, buf \\ <<>>) do
    case Protocol.decode(buf, version) do
      {:ok, packet, rest} ->
        {:ok, packet, rest}

      :incomplete ->
        {:ok, chunk} = :gen_tcp.recv(sock, 0, 5_000)
        recv_packet(sock, version, buf <> chunk)
    end
  end

  describe "ISSUE-14: Drain inflight publish and control calls on disconnect" do
    test "QoS 1 sync publish returns {:error, :session_lost} immediately and emits publish:stop when broker closes TCP with reconnect: false" do
      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)
      client_id = "issue14_pub_#{System.unique_integer([:positive])}"
      attach_telemetry([[:ex_mqtt, :publish, :stop], [:ex_mqtt, :connection, :disconnected]])

      server_task =
        Task.async(fn ->
          {:ok, sock} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{}, <<>>} = recv_packet(sock, :"5.0")
          send_packet(sock, %Connack{reason_code: :success}, :"5.0")

          # Receive QoS 1 PUBLISH and close immediately without sending PUBACK
          {:ok, %Publish{qos: 1}, _rest} = recv_packet(sock, :"5.0")
          :gen_tcp.close(sock)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          protocol_version: :"5.0",
          client_id: client_id,
          reconnect: false
        )

      assert {:ok, %Connack{}} = ExMqtt.connect(client)

      started_ms = System.monotonic_time(:millisecond)
      assert {:error, :session_lost} = ExMqtt.publish(client, "test/drop", "v", qos: 1)
      elapsed_ms = System.monotonic_time(:millisecond) - started_ms
      assert elapsed_ms < 500

      assert_receive {:tel, [:ex_mqtt, :publish, :stop], %{retry_count: 0},
                      %{client_id: ^client_id, qos: 1, result: :session_lost}},
                     500

      assert_receive {:tel, [:ex_mqtt, :connection, :disconnected], %{inflight_retained: 0},
                      %{client_id: ^client_id, reason: :closed}},
                     500

      Task.await(server_task, 2_000)
    end

    test "sync subscribe returns {:error, :disconnected} immediately when broker closes TCP before SUBACK" do
      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)
      client_id = "issue14_sub_#{System.unique_integer([:positive])}"

      server_task =
        Task.async(fn ->
          {:ok, sock} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{}, <<>>} = recv_packet(sock, :"5.0")
          send_packet(sock, %Connack{reason_code: :success}, :"5.0")

          {:ok, %Subscribe{}, _rest} = recv_packet(sock, :"5.0")
          :gen_tcp.close(sock)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          protocol_version: :"5.0",
          client_id: client_id,
          reconnect: true,
          clean_start: false,
          reconnect_interval: 5_000
        )

      assert {:ok, %Connack{}} = ExMqtt.connect(client)

      started_ms = System.monotonic_time(:millisecond)
      assert {:error, :disconnected} = ExMqtt.subscribe(client, [{"a/b", 1}])
      elapsed_ms = System.monotonic_time(:millisecond) - started_ms
      assert elapsed_ms < 500

      Task.await(server_task, 2_000)
    end
  end

  describe "ISSUE-15: Connect failure and CONNACK timeout telemetry & notification" do
    test "emits disconnected telemetry with reason and telemetry_context on TCP connect refusal" do
      # Bind then immediately close to get an unused port
      {:ok, tmp} = :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, reuseaddr: true])
      {:ok, unused_port} = :inet.port(tmp)
      :gen_tcp.close(tmp)

      client_id = "issue15_refused_#{System.unique_integer([:positive])}"

      attach_telemetry([
        [:ex_mqtt, :connection, :connect, :start],
        [:ex_mqtt, :connection, :disconnected]
      ])

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: unused_port,
          client_id: client_id,
          owner: self(),
          reconnect: false,
          telemetry_context: %{channel_id: "mqtt_north_1"}
        )

      assert {:error, :econnrefused} = ExMqtt.connect(client)

      assert_receive {:tel, [:ex_mqtt, :connection, :connect, :start], _,
                      %{client_id: ^client_id, channel_id: "mqtt_north_1"}},
                     500

      assert_receive {:tel, [:ex_mqtt, :connection, :disconnected], %{count: 1},
                      %{
                        client_id: ^client_id,
                        channel_id: "mqtt_north_1",
                        reason: :econnrefused
                      }},
                     500

      assert_receive {:ex_mqtt, ^client, {:disconnected, :econnrefused}}, 500
    end

    test "emits disconnected telemetry and notifies owner on CONNACK timeout" do
      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)
      client_id = "issue15_timeout_#{System.unique_integer([:positive])}"

      attach_telemetry([
        [:ex_mqtt, :connection, :connect, :start],
        [:ex_mqtt, :connection, :disconnected]
      ])

      server_task =
        Task.async(fn ->
          {:ok, sock} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{}, <<>>} = recv_packet(sock, :"5.0")
          # Intentionally never reply CONNACK
          Process.sleep(300)
          :gen_tcp.close(sock)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          client_id: client_id,
          owner: self(),
          connect_timeout: 80,
          reconnect: false,
          telemetry_context: %{channel_id: "mqtt_north_timeout"}
        )

      assert {:error, :connect_timeout} = ExMqtt.connect(client)

      assert_receive {:tel, [:ex_mqtt, :connection, :disconnected], %{count: 1},
                      %{
                        client_id: ^client_id,
                        channel_id: "mqtt_north_timeout",
                        reason: :connect_timeout
                      }},
                     500

      assert_receive {:ex_mqtt, ^client, {:disconnected, :connect_timeout}}, 500

      Task.await(server_task, 2_000)
    end
  end

  describe "ISSUE-16: Malformed frame redacted raw_frame and ExMqtt.TopicFilter" do
    test "emits redacted :rx raw_frame telemetry on malformed incoming bytes" do
      Telemetry.set_raw_frame(true)
      on_exit(fn -> Telemetry.set_raw_frame(false) end)

      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)
      client_id = "issue16_malformed_#{System.unique_integer([:positive])}"
      attach_telemetry([[:ex_mqtt, :raw_frame]])

      server_task =
        Task.async(fn ->
          {:ok, sock} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{}, <<>>} = recv_packet(sock, :"5.0")
          send_packet(sock, %Connack{reason_code: :success}, :"5.0")

          receive do
            :send_malformed -> :ok
          end

          # Inject malformed packet with invalid 5-byte varint remaining length
          :ok = :gen_tcp.send(sock, <<0x30, 0xFF, 0xFF, 0xFF, 0xFF>>)
          Process.sleep(100)
          :gen_tcp.close(sock)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          protocol_version: :"5.0",
          client_id: client_id,
          reconnect: false,
          telemetry_context: %{channel_id: "mqtt_malformed"}
        )

      assert {:ok, %Connack{}} = ExMqtt.connect(client)
      send(server_task.pid, :send_malformed)

      assert_receive {:tel, [:ex_mqtt, :raw_frame], %{byte_size: 5},
                      %{
                        direction: :rx,
                        bytes: :redacted,
                        redacted?: true,
                        channel_id: "mqtt_malformed"
                      }},
                     1_000

      Task.await(server_task, 2_000)
    end

    test "ExMqtt.TopicFilter validates and matches MQTT §4.7 rules" do
      assert TopicFilter.valid_filter?("a/b/c")
      assert TopicFilter.valid_filter?("a/+/c")
      assert TopicFilter.valid_filter?("a/b/#")
      assert TopicFilter.valid_filter?("#")
      assert TopicFilter.valid_filter?("+")
      assert TopicFilter.valid_filter?("/+")
      assert TopicFilter.valid_filter?("+/+")

      refute TopicFilter.valid_filter?("")
      refute TopicFilter.valid_filter?("a/#/b")
      refute TopicFilter.valid_filter?("a/b#")
      refute TopicFilter.valid_filter?("a/+b")
      refute TopicFilter.valid_filter?("a/b" <> <<0>>)

      assert TopicFilter.valid_topic?("a/b/c")
      assert TopicFilter.valid_topic?("/finance")
      refute TopicFilter.valid_topic?("")
      refute TopicFilter.valid_topic?("a/+/b")
      refute TopicFilter.valid_topic?("a/#")
      refute TopicFilter.valid_topic?("a" <> <<0>>)

      # Multi-level # includes parent level
      assert TopicFilter.match?("sport/tennis/player1/#", "sport/tennis/player1")
      assert TopicFilter.match?("sport/tennis/player1/#", "sport/tennis/player1/ranking")
      assert TopicFilter.match?("sport/tennis/player1/#", "sport/tennis/player1/score/wimbledon")
      refute TopicFilter.match?("sport/tennis/player1/#", "sport/tennis/player2")

      # Single-level + and empty levels
      assert TopicFilter.match?("+/+", "/finance")
      assert TopicFilter.match?("/+", "/finance")
      refute TopicFilter.match?("+", "/finance")
      assert TopicFilter.match?("a//b", "a//b")
      assert TopicFilter.match?("a/+/b", "a//b")

      # System topics starting with $ (§4.7.2)
      refute TopicFilter.match?("#", "$SYS/broker/uptime")
      refute TopicFilter.match?("+/broker/uptime", "$SYS/broker/uptime")
      refute TopicFilter.match?("+/+/uptime", "$SYS/broker/uptime")
      assert TopicFilter.match?("$SYS/#", "$SYS/broker/uptime")
      assert TopicFilter.match?("$SYS/+/uptime", "$SYS/broker/uptime")
      assert TopicFilter.match?("$SYS/broker/+", "$SYS/broker/uptime")
    end
  end

  describe "ISSUE-17: Multi-URI failover whitelist and TLS default CA verification" do
    test "build_endpoints preserves per-URI transport and strips connection-level options" do
      endpoints =
        Connection.build_endpoints(
          uris: ["mqtts://a.example:8883", "mqtt://b.example:1883", "wss://c.example:8084/ws"],
          transport: TCP,
          tls: false,
          path: "/wrong",
          owner: self(),
          handler: SomeHandler,
          will: %{topic: "lwt", payload: "offline"},
          telemetry_context: %{channel_id: "ch1"},
          connect_timeout: 3_000,
          ssl_opts: [verify: :verify_none]
        )

      assert [ep1, ep2, ep3] = endpoints

      assert ep1.host == "a.example"
      assert ep1.port == 8883
      assert ep1.transport == TLS
      assert ep1.transport_opts[:transport] == TLS
      assert ep1.transport_opts[:connect_timeout] == 3_000
      assert ep1.transport_opts[:ssl_opts] == [verify: :verify_none]

      assert ep2.host == "b.example"
      assert ep2.port == 1883
      assert ep2.transport == TCP
      assert ep2.transport_opts[:transport] == TCP

      assert ep3.host == "c.example"
      assert ep3.port == 8084
      assert ep3.transport == WebSocket
      assert ep3.transport_opts[:tls] == true
      assert ep3.transport_opts[:path] == "/ws"

      for ep <- endpoints do
        refute Keyword.has_key?(ep.transport_opts, :owner)
        refute Keyword.has_key?(ep.transport_opts, :handler)
        refute Keyword.has_key?(ep.transport_opts, :will)
        refute Keyword.has_key?(ep.transport_opts, :telemetry_context)
      end
    end

    test "TLS.resolve_ssl_opts defaults to verify_peer with system cacerts while honoring explicit overrides" do
      default_opts = TLS.resolve_ssl_opts([])
      assert Keyword.get(default_opts, :verify) == :verify_peer

      if function_exported?(:public_key, :cacerts_get, 0) do
        assert Keyword.has_key?(default_opts, :cacerts)
      end

      assert TLS.resolve_ssl_opts(verify: :verify_none) == [verify: :verify_none]

      custom_ca = TLS.resolve_ssl_opts(cacertfile: "/tmp/custom_ca.pem")
      assert Keyword.get(custom_ca, :verify) == :verify_peer
      assert Keyword.get(custom_ca, :cacertfile) == "/tmp/custom_ca.pem"
      refute Keyword.has_key?(custom_ca, :cacerts)
    end
  end
end
