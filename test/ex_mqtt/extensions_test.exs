defmodule ExMqtt.ExtensionsTest do
  use ExUnit.Case

  alias ExMqtt.Protocol

  alias ExMqtt.Protocol.Packet.{
    Auth,
    Connack,
    Connect,
    Pingreq,
    Pingresp,
    Puback,
    Publish,
    Suback,
    Subscribe,
    Subscription
  }

  alias ExMqtt.Transport.WebSocket

  defmodule AuthHandler do
    use ExMqtt.Handler

    @impl true
    def init(test_pid), do: {:ok, test_pid}

    @impl true
    def handle_auth(%Auth{reason_code: :continue_authentication, properties: props}, test_pid) do
      challenge = Map.fetch!(props, :authentication_data)
      method = Map.fetch!(props, :authentication_method)
      send(test_pid, {:auth_challenge, challenge})

      reply = %Auth{
        reason_code: :continue_authentication,
        properties: %{
          authentication_method: method,
          authentication_data: "signed:" <> challenge
        }
      }

      {:reply, reply, test_pid}
    end

    def handle_auth(%Auth{reason_code: :success} = auth, test_pid) do
      send(test_pid, {:reauth_success, auth})
      {:ok, test_pid}
    end

    @impl true
    def handle_message(pub, test_pid) do
      send(test_pid, {:msg, pub})
      {:ok, test_pid}
    end
  end

  describe "MQTT 5.0 AUTH enhanced authentication and re-authentication" do
    test "completes challenge-response AUTH during CONNECT and supports reauthentication" do
      test_pid = self()

      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)

      server_task =
        Task.async(fn ->
          {:ok, sock} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{properties: cprops}, <<>>} = recv_packet(sock, :"5.0")
          assert cprops.authentication_method == "SCRAM-TEST"
          assert cprops.authentication_data == "client-first"

          # Send AUTH challenge
          send_packet(
            sock,
            %Auth{
              reason_code: :continue_authentication,
              properties: %{
                authentication_method: "SCRAM-TEST",
                authentication_data: "nonce-42"
              }
            },
            :"5.0"
          )

          # Expect signed AUTH response from AuthHandler
          {:ok, %Auth{reason_code: :continue_authentication, properties: aprops}, <<>>} =
            recv_packet(sock, :"5.0")

          assert aprops.authentication_data == "signed:nonce-42"

          # Accept connection
          send_packet(sock, %Connack{session_present: false, reason_code: :success}, :"5.0")

          # Expect re-authentication AUTH packet
          {:ok, %Auth{reason_code: :re_authenticate, properties: rprops}, <<>>} =
            recv_packet(sock, :"5.0")

          assert rprops.authentication_method == "SCRAM-TEST"
          assert rprops.authentication_data == "reauth-token"

          send_packet(
            sock,
            %Auth{reason_code: :success, properties: %{authentication_method: "SCRAM-TEST"}},
            :"5.0"
          )

          send(test_pid, :server_done)
          :gen_tcp.close(sock)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          protocol_version: :"5.0",
          handler: {AuthHandler, self()},
          properties: %{
            authentication_method: "SCRAM-TEST",
            authentication_data: "client-first"
          }
        )

      assert {:ok, %Connack{reason_code: :success}} = ExMqtt.connect(client)
      assert_receive {:auth_challenge, "nonce-42"}, 1_000

      assert :ok = ExMqtt.reauthenticate(client, "SCRAM-TEST", "reauth-token")
      assert_receive {:reauth_success, %Auth{reason_code: :success}}, 1_000
      assert_receive :server_done, 1_000

      Task.await(server_task, 2_000)
    end
  end

  describe "Auto-reconnect, session resumption, and outbound Topic Alias compression" do
    test "compresses outbound topics, reconnects on drop, and resends unacked QoS 1 with full topic" do
      test_pid = self()

      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)

      server_task =
        Task.async(fn ->
          # ---- Connection 1 ----
          {:ok, sock1} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{clean_start: false}, <<>>} = recv_packet(sock1, :"5.0")

          send_packet(
            sock1,
            %Connack{
              session_present: false,
              reason_code: :success,
              properties: %{topic_alias_maximum: 4}
            },
            :"5.0"
          )

          # First QoS 0 publish registers alias 1 with full topic
          {:ok, %Publish{topic: "devices/room1/temp", payload: "21", properties: p1}, rest} =
            recv_packet(sock1, :"5.0")

          assert p1.topic_alias == 1

          # Second QoS 0 publish sends empty topic "" + topic_alias: 1
          {:ok, %Publish{topic: "", payload: "22", properties: p2}, rest} =
            recv_packet(sock1, :"5.0", rest)

          assert p2.topic_alias == 1

          # Third publish is QoS 1; drop connection before PUBACK to force reconnect + resend
          {:ok, %Publish{qos: 1, topic: "devices/room1/alert", payload: "hot", packet_id: pid1},
           _} =
            recv_packet(sock1, :"5.0", rest)

          send(test_pid, {:first_conn_got_qos1, pid1})
          :gen_tcp.close(sock1)

          # ---- Connection 2 (auto-reconnected) ----
          {:ok, sock2} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{clean_start: false}, <<>>} = recv_packet(sock2, :"5.0")

          send_packet(
            sock2,
            %Connack{
              session_present: true,
              reason_code: :success,
              properties: %{topic_alias_maximum: 4}
            },
            :"5.0"
          )

          # Client must resend the unacked QoS 1 packet with dup: true and full topic (no stale alias)
          {:ok,
           %Publish{
             qos: 1,
             dup: true,
             topic: "devices/room1/alert",
             payload: "hot",
             packet_id: ^pid1,
             properties: resend_props
           }, <<>>} = recv_packet(sock2, :"5.0")

          refute Map.has_key?(resend_props, :topic_alias)

          send_packet(sock2, %Puback{packet_id: pid1, reason_code: :success}, :"5.0")

          send(test_pid, :resumed_and_acked)
          :gen_tcp.close(sock2)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          protocol_version: :"5.0",
          clean_start: false,
          reconnect: true,
          reconnect_interval: 50,
          reconnect_max_interval: 200,
          auto_topic_alias: true
        )

      assert {:ok, %Connack{session_present: false}} = ExMqtt.connect(client)

      assert :ok = ExMqtt.publish(client, "devices/room1/temp", "21", qos: 0)
      assert :ok = ExMqtt.publish(client, "devices/room1/temp", "22", qos: 0)
      assert %{"devices/room1/temp" => 1} = ExMqtt.status(client).outbound_topic_aliases

      # This QoS 1 publish will survive the disconnect and succeed after auto-reconnect!
      pub_task =
        Task.async(fn -> ExMqtt.publish(client, "devices/room1/alert", "hot", qos: 1) end)

      assert_receive {:first_conn_got_qos1, _pid}, 2_000
      assert_receive {:ex_mqtt, ^client, {:disconnected, :closed}}, 2_000
      assert_receive {:ex_mqtt, ^client, {:connected, %Connack{session_present: true}}}, 2_000
      assert_receive :resumed_and_acked, 2_000
      assert :ok = Task.await(pub_task, 2_000)

      Task.await(server_task, 2_000)
    end

    test "periodically retries unacknowledged QoS 1 publishes when retry_interval is set" do
      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)

      server_task =
        Task.async(fn ->
          {:ok, sock} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{}, <<>>} = recv_packet(sock, :"5.0")
          send_packet(sock, %Connack{reason_code: :success}, :"5.0")

          # Receive first QoS 1 publish (dup: false) and intentionally drop PUBACK
          {:ok, %Publish{qos: 1, dup: false, packet_id: pid}, rest} = recv_packet(sock, :"5.0")

          # Wait for periodic retry_interval resend (dup: true, same packet_id)
          {:ok, %Publish{qos: 1, dup: true, packet_id: ^pid}, _} = recv_packet(sock, :"5.0", rest)

          send_packet(sock, %Puback{packet_id: pid, reason_code: :success}, :"5.0")
          :gen_tcp.close(sock)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          protocol_version: :"5.0",
          retry_interval: 50
        )

      assert {:ok, %Connack{reason_code: :success}} = ExMqtt.connect(client)
      assert :ok = ExMqtt.publish(client, "retry/topic", "payload", qos: 1)

      Task.await(server_task, 2_000)
    end

    test "auto_resubscribe: true automatically re-subscribes after reconnect with session_present: false" do
      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)

      server_task =
        Task.async(fn ->
          # Connection 1: accept, subscribe, then drop socket
          {:ok, sock1} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{clean_start: true}, <<>>} = recv_packet(sock1, :"5.0")
          send_packet(sock1, %Connack{session_present: false, reason_code: :success}, :"5.0")

          {:ok,
           %Subscribe{
             packet_id: sid1,
             subscriptions: [%Subscription{topic_filter: "alerts/#", qos: 1}]
           }, _} =
            recv_packet(sock1, :"5.0")

          send_packet(sock1, %Suback{packet_id: sid1, reason_codes: [:granted_qos_1]}, :"5.0")
          Process.sleep(30)
          :gen_tcp.close(sock1)

          # Connection 2: broker starts clean session (session_present: false)
          {:ok, sock2} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{clean_start: true}, <<>>} = recv_packet(sock2, :"5.0")
          send_packet(sock2, %Connack{session_present: false, reason_code: :success}, :"5.0")

          # Expect automatic SUBSCRIBE from client!
          {:ok,
           %Subscribe{
             packet_id: sid2,
             subscriptions: [%Subscription{topic_filter: "alerts/#", qos: 1}]
           }, _} =
            recv_packet(sock2, :"5.0")

          send_packet(sock2, %Suback{packet_id: sid2, reason_codes: [:granted_qos_1]}, :"5.0")

          # Broker pushes a message on the re-subscribed topic
          send_packet(sock2, %Publish{topic: "alerts/fire", payload: "critical", qos: 0}, :"5.0")
          Process.sleep(50)
          :gen_tcp.close(sock2)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          protocol_version: :"5.0",
          clean_start: true,
          reconnect: true,
          reconnect_interval: 50,
          auto_resubscribe: true
        )

      assert {:ok, %Connack{session_present: false}} = ExMqtt.connect(client)

      assert {:ok, %Suback{reason_codes: [:granted_qos_1]}} =
               ExMqtt.subscribe(client, {"alerts/#", 1})

      assert_receive {:ex_mqtt, ^client, {:disconnected, :closed}}, 2_000
      assert_receive {:ex_mqtt, ^client, {:connected, %Connack{session_present: false}}}, 2_000

      assert_receive {:ex_mqtt, ^client,
                      {:publish, %Publish{topic: "alerts/fire", payload: "critical"}}},
                     2_000

      assert Map.has_key?(ExMqtt.subscriptions(client), "alerts/#")
      Task.await(server_task, 2_000)
    end
  end

  describe "RFC 6455 WebSocket Transport" do
    test "encodes/decodes masked frames of varying sizes" do
      for payload <- [<<>>, "hello", :binary.copy(<<0xAB>>, 300)] do
        frame = WebSocket.encode_client_frame(0x2, payload)
        assert {:ok, 1, 0x2, ^payload, <<>>} = WebSocket.decode_one_frame(frame)
      end
    end

    test "completes HTTP Upgrade handshake and exchanges MQTT 5.0 packets over ws://" do
      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)

      server_task =
        Task.async(fn ->
          {:ok, sock} = :gen_tcp.accept(listen, 5_000)
          {:ok, req} = :gen_tcp.recv(sock, 0, 5_000)
          assert req =~ "GET /mqtt HTTP/1.1"
          assert req =~ "Sec-WebSocket-Protocol: mqtt"

          [_, key] = Regex.run(~r/Sec-WebSocket-Key:\s*([^\r\n]+)/i, req)

          accept =
            :crypto.hash(:sha, String.trim(key) <> "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
            |> Base.encode64()

          resp =
            "HTTP/1.1 101 Switching Protocols\r\n" <>
              "Upgrade: websocket\r\n" <>
              "Connection: Upgrade\r\n" <>
              "Sec-WebSocket-Accept: #{accept}\r\n" <>
              "Sec-WebSocket-Protocol: mqtt\r\n\r\n"

          :ok = :gen_tcp.send(sock, resp)

          # Receive masked WS frame containing MQTT CONNECT
          {:ok, raw1} = :gen_tcp.recv(sock, 0, 5_000)
          {:ok, 1, 0x2, mqtt_connect_bin, <<>>} = WebSocket.decode_one_frame(raw1)

          {:ok, %Connect{client_id: "ws_client"}, <<>>} =
            Protocol.decode(mqtt_connect_bin, :"5.0")

          # Send WS Ping frame followed by unmasked WS Binary frame containing CONNACK
          ws_ping = <<1::1, 0::3, 0x9::4, 0::1, 4::7, "ping">>
          {:ok, connack_bin} = Protocol.encode_binary(%Connack{reason_code: :success}, :"5.0")

          ws_connack =
            <<1::1, 0::3, 0x2::4, 0::1, byte_size(connack_bin)::7, connack_bin::binary>>

          :ok = :gen_tcp.send(sock, ws_ping <> ws_connack)

          # Expect masked WS Pong from client
          {:ok, raw2} = :gen_tcp.recv(sock, 0, 5_000)
          {:ok, 1, 0xA, "ping", rest2} = WebSocket.decode_one_frame(raw2)

          # Expect MQTT PINGREQ over WS
          raw_ping =
            if rest2 == <<>> do
              {:ok, chunk} = :gen_tcp.recv(sock, 0, 5_000)
              chunk
            else
              rest2
            end

          {:ok, 1, 0x2, mqtt_ping_bin, <<>>} = WebSocket.decode_one_frame(raw_ping)
          {:ok, %Pingreq{}, <<>>} = Protocol.decode(mqtt_ping_bin, :"5.0")

          {:ok, pingresp_bin} = Protocol.encode_binary(%Pingresp{}, :"5.0")

          ws_pingresp =
            <<1::1, 0::3, 0x2::4, 0::1, byte_size(pingresp_bin)::7, pingresp_bin::binary>>

          :ok = :gen_tcp.send(sock, ws_pingresp)

          :gen_tcp.close(sock)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          path: "/mqtt",
          transport: ExMqtt.Transport.WebSocket,
          protocol_version: :"5.0",
          client_id: "ws_client"
        )

      assert {:ok, %Connack{reason_code: :success}} = ExMqtt.connect(client)
      assert :ok = ExMqtt.ping(client)

      Task.await(server_task, 2_000)
    end
  end

  # ---- Test Socket Helpers ----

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
end
