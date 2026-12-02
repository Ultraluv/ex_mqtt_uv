defmodule ExMqtt.DeliveryTelemetryTest do
  use ExUnit.Case

  alias ExMqtt.Protocol
  alias ExMqtt.Protocol.Packet.{Connack, Connect, Puback, Pubcomp, Publish, Pubrec, Pubrel}
  alias ExMqtt.Telemetry

  def forward_event(event, measurements, metadata, {test_pid, client_id}) do
    if metadata[:client_id] == client_id do
      send(test_pid, {:tel, event, measurements, metadata})
    end
  end

  defp attach_telemetry(client_id) do
    handler_id = "delivery_tel_#{client_id}"

    :ok =
      :telemetry.attach_many(
        handler_id,
        Telemetry.events(),
        &__MODULE__.forward_event/4,
        {self(), client_id}
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)
  end

  describe "1. QoS 1 positive, no_matching_subscribers, and negative ACKs" do
    test "emits :acknowledged for :success and :no_matching_subscribers, and :rejected for >= 0x80" do
      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)
      client_id = "tel_qos1_#{System.unique_integer([:positive])}"
      attach_telemetry(client_id)

      server_task =
        Task.async(fn ->
          {:ok, sock} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{}, <<>>} = recv_packet(sock, :"5.0")
          send_packet(sock, %Connack{reason_code: :success}, :"5.0")

          {:ok, %Publish{packet_id: p1}, rest} = recv_packet(sock, :"5.0")
          send_packet(sock, %Puback{packet_id: p1, reason_code: :success}, :"5.0")

          {:ok, %Publish{packet_id: p2}, rest} = recv_packet(sock, :"5.0", rest)
          send_packet(sock, %Puback{packet_id: p2, reason_code: :no_matching_subscribers}, :"5.0")

          {:ok, %Publish{packet_id: p3}, _rest} = recv_packet(sock, :"5.0", rest)
          send_packet(sock, %Puback{packet_id: p3, reason_code: :not_authorized}, :"5.0")

          Process.sleep(50)
          :gen_tcp.close(sock)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          protocol_version: :"5.0",
          client_id: client_id
        )

      assert {:ok, %Connack{}} = ExMqtt.connect(client)

      assert :ok = ExMqtt.publish(client, "soe/1", "a", qos: 1, publish_ref: {:soe, 1})

      assert_receive {:tel, [:ex_mqtt, :publish, :stop], %{duration: d1, retry_count: 0},
                      %{
                        qos: 1,
                        result: :acknowledged,
                        reason_code: :success,
                        ack_type: :puback,
                        publish_ref: {:soe, 1}
                      }},
                     1_000

      assert d1 >= 0

      assert :ok = ExMqtt.publish(client, "soe/2", "b", qos: 1, publish_ref: {:soe, 2})

      assert_receive {:tel, [:ex_mqtt, :publish, :stop], %{retry_count: 0},
                      %{
                        qos: 1,
                        result: :acknowledged,
                        reason_code: :no_matching_subscribers,
                        ack_type: :puback,
                        publish_ref: {:soe, 2}
                      }},
                     1_000

      assert {:error, :not_authorized} =
               ExMqtt.publish(client, "soe/3", "c", qos: 1, publish_ref: {:soe, 3})

      assert_receive {:tel, [:ex_mqtt, :publish, :stop], %{retry_count: 0},
                      %{
                        qos: 1,
                        result: :rejected,
                        reason_code: :not_authorized,
                        ack_type: :puback,
                        publish_ref: {:soe, 3}
                      }},
                     1_000

      Task.await(server_task, 2_000)
    end
  end

  describe "2. QoS 2 normal completion and negative PUBREC rejection" do
    test "emits no stop on positive PUBREC, emits once on PUBCOMP, and immediately rejects on negative PUBREC" do
      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)
      client_id = "tel_qos2_#{System.unique_integer([:positive])}"
      attach_telemetry(client_id)

      test_pid = self()

      server_task =
        Task.async(fn ->
          {:ok, sock} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{}, <<>>} = recv_packet(sock, :"5.0")
          send_packet(sock, %Connack{reason_code: :success}, :"5.0")

          # Normal QoS 2
          {:ok, %Publish{qos: 2, packet_id: p1}, rest} = recv_packet(sock, :"5.0")
          send_packet(sock, %Pubrec{packet_id: p1, reason_code: :success}, :"5.0")
          {:ok, %Pubrel{packet_id: ^p1}, rest} = recv_packet(sock, :"5.0", rest)
          send(test_pid, :got_pubrel)

          receive do
            :send_pubcomp -> :ok
          end

          send_packet(sock, %Pubcomp{packet_id: p1, reason_code: :success}, :"5.0")

          # Rejected QoS 2 on PUBREC
          {:ok, %Publish{qos: 2, packet_id: p2}, _rest} = recv_packet(sock, :"5.0", rest)
          send_packet(sock, %Pubrec{packet_id: p2, reason_code: :quota_exceeded}, :"5.0")

          Process.sleep(50)
          :gen_tcp.close(sock)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          protocol_version: :"5.0",
          client_id: client_id
        )

      assert {:ok, %Connack{}} = ExMqtt.connect(client)

      assert {:ok, p1} =
               ExMqtt.publish_async(client, "soe/q2_ok", "1", qos: 2, publish_ref: :q2_ok)

      assert_receive :got_pubrel, 1_000

      # Positive PUBREC must NOT emit publish:stop yet
      refute_receive {:tel, [:ex_mqtt, :publish, :stop], _, %{publish_ref: :q2_ok}}, 50

      send(server_task.pid, :send_pubcomp)
      assert_receive {:ex_mqtt, ^client, {:pubcomp, ^p1, :success}}, 1_000

      assert_receive {:tel, [:ex_mqtt, :publish, :stop], %{retry_count: 0},
                      %{
                        packet_id: ^p1,
                        qos: 2,
                        result: :acknowledged,
                        reason_code: :success,
                        ack_type: :pubcomp,
                        publish_ref: :q2_ok
                      }},
                     1_000

      # Negative PUBREC immediately terminates with :rejected
      assert {:error, :quota_exceeded} =
               ExMqtt.publish(client, "soe/q2_rej", "2", qos: 2, publish_ref: :q2_rej)

      assert_receive {:tel, [:ex_mqtt, :publish, :stop], %{retry_count: 0},
                      %{
                        qos: 2,
                        result: :rejected,
                        reason_code: :quota_exceeded,
                        ack_type: :pubrec,
                        publish_ref: :q2_rej
                      }},
                     1_000

      Task.await(server_task, 2_000)
    end
  end

  describe "3. Session resumption tracks retry_count and full duration" do
    test "retains inflight across disconnect, emits publish:retry, and emits single publish:stop" do
      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)
      client_id = "tel_resume_#{System.unique_integer([:positive])}"
      attach_telemetry(client_id)

      server_task =
        Task.async(fn ->
          {:ok, sock1} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{clean_start: false}, <<>>} = recv_packet(sock1, :"5.0")
          send_packet(sock1, %Connack{session_present: false, reason_code: :success}, :"5.0")

          {:ok, %Publish{qos: 1, dup: false, packet_id: pid}, _} = recv_packet(sock1, :"5.0")
          :gen_tcp.close(sock1)

          {:ok, sock2} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{clean_start: false}, <<>>} = recv_packet(sock2, :"5.0")
          send_packet(sock2, %Connack{session_present: true, reason_code: :success}, :"5.0")

          {:ok, %Publish{qos: 1, dup: true, packet_id: ^pid}, _} = recv_packet(sock2, :"5.0")
          send_packet(sock2, %Puback{packet_id: pid, reason_code: :success}, :"5.0")

          Process.sleep(50)
          :gen_tcp.close(sock2)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          protocol_version: :"5.0",
          client_id: client_id,
          clean_start: false,
          reconnect: true,
          reconnect_interval: 50
        )

      assert {:ok, %Connack{session_present: false}} = ExMqtt.connect(client)

      pub_task =
        Task.async(fn ->
          ExMqtt.publish(client, "soe/resume", "payload", qos: 1, publish_ref: :soe_resume)
        end)

      assert_receive {:tel, [:ex_mqtt, :connection, :disconnected], %{inflight_retained: 1},
                      %{reason: :closed}},
                     2_000

      assert_receive {:tel, [:ex_mqtt, :connection, :connected],
                      %{inflight_retained: 1, inflight_dropped: 0},
                      %{outcome: :resumed, session_present: true}},
                     2_000

      assert_receive {:tel, [:ex_mqtt, :publish, :retry], %{retry_count: 1},
                      %{packet_type: :publish, reason: :session_resumed, publish_ref: :soe_resume}},
                     2_000

      assert :ok = Task.await(pub_task, 2_000)

      assert_receive {:tel, [:ex_mqtt, :publish, :stop], %{duration: duration, retry_count: 1},
                      %{
                        qos: 1,
                        result: :acknowledged,
                        reason_code: :success,
                        ack_type: :puback,
                        publish_ref: :soe_resume
                      }},
                     1_000

      # Duration spans the disconnect/reconnect (~50ms+)
      assert System.convert_time_unit(duration, :native, :millisecond) >= 40
      refute_receive {:tel, [:ex_mqtt, :publish, :stop], _, %{publish_ref: :soe_resume}}, 50

      Task.await(server_task, 2_000)
    end
  end

  describe "4. Session lost notifies sync and async callers and emits :session_lost per publish" do
    test "drops all 3 inflight publishes, notifies sync/callback/message callers, and matches inflight_dropped" do
      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)
      client_id = "tel_lost_#{System.unique_integer([:positive])}"
      attach_telemetry(client_id)

      server_task =
        Task.async(fn ->
          {:ok, sock1} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{}, <<>>} = recv_packet(sock1, :"5.0")
          send_packet(sock1, %Connack{session_present: false, reason_code: :success}, :"5.0")

          # Receive 3 QoS 1 publishes and drop connection without ACKs
          {:ok, %Publish{}, rest} = recv_packet(sock1, :"5.0")
          {:ok, %Publish{}, rest} = recv_packet(sock1, :"5.0", rest)
          {:ok, %Publish{}, _rest} = recv_packet(sock1, :"5.0", rest)
          :gen_tcp.close(sock1)

          # Reconnect with session_present: false (broker lost session)
          {:ok, sock2} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{}, <<>>} = recv_packet(sock2, :"5.0")
          send_packet(sock2, %Connack{session_present: false, reason_code: :success}, :"5.0")

          Process.sleep(100)
          :gen_tcp.close(sock2)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          protocol_version: :"5.0",
          client_id: client_id,
          clean_start: false,
          reconnect: true,
          reconnect_interval: 50
        )

      assert {:ok, %Connack{}} = ExMqtt.connect(client)

      test_pid = self()

      # 1. Async with callback
      assert {:ok, p1} =
               ExMqtt.publish_async(client, "soe/1", "1",
                 qos: 1,
                 publish_ref: :ref1,
                 callback: fn res -> send(test_pid, {:cb_res, res}) end
               )

      # 2. Async with message notification
      assert {:ok, p2} =
               ExMqtt.publish_async(client, "soe/2", "2", qos: 1, publish_ref: :ref2)

      # 3. Sync publish
      sync_task =
        Task.async(fn ->
          ExMqtt.publish(client, "soe/3", "3", qos: 1, publish_ref: :ref3)
        end)

      # Connected event reports new_session and inflight_dropped: 3
      assert_receive {:tel, [:ex_mqtt, :connection, :connected],
                      %{inflight_retained: 0, inflight_dropped: 3},
                      %{outcome: :new_session, session_present: false}},
                     2_000

      # All 3 callers receive explicit :session_lost failures
      assert_receive {:cb_res, {:error, ^p1, :session_lost}}, 1_000
      assert_receive {:ex_mqtt, ^client, {:publish_failed, ^p2, :session_lost}}, 1_000
      assert {:error, :session_lost} = Task.await(sync_task, 2_000)

      # Exactly 3 :session_lost terminal telemetry events
      for ref <- [:ref1, :ref2, :ref3] do
        assert_receive {:tel, [:ex_mqtt, :publish, :stop], %{retry_count: 0},
                        %{
                          qos: 1,
                          result: :session_lost,
                          reason_code: nil,
                          ack_type: nil,
                          publish_ref: ^ref
                        }},
                       1_000
      end

      Task.await(server_task, 2_000)
    end
  end

  describe "5. Caller wait timeout, duplicate ACK, and unknown packet ID" do
    test "preserves protocol lifecycle after sync timeout and emits ack:unexpected on duplicates/unknowns" do
      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

      {:ok, port} = :inet.port(listen)
      client_id = "tel_dup_#{System.unique_integer([:positive])}"
      attach_telemetry(client_id)

      test_pid = self()

      server_task =
        Task.async(fn ->
          {:ok, sock} = :gen_tcp.accept(listen, 5_000)
          {:ok, %Connect{}, <<>>} = recv_packet(sock, :"5.0")
          send_packet(sock, %Connack{reason_code: :success}, :"5.0")

          {:ok, %Publish{qos: 1, packet_id: pid}, _} = recv_packet(sock, :"5.0")
          send(test_pid, {:got_publish, pid})

          # Wait until caller has timed out
          receive do
            :send_acks -> :ok
          end

          # Send legitimate PUBACK, then duplicate PUBACK, then unknown packet_id PUBACK
          send_packet(sock, %Puback{packet_id: pid, reason_code: :success}, :"5.0")
          send_packet(sock, %Puback{packet_id: pid, reason_code: :success}, :"5.0")
          send_packet(sock, %Puback{packet_id: 9999, reason_code: :success}, :"5.0")

          Process.sleep(50)
          :gen_tcp.close(sock)
          :gen_tcp.close(listen)
        end)

      {:ok, client} =
        ExMqtt.start_link(
          host: "127.0.0.1",
          port: port,
          protocol_version: :"5.0",
          client_id: client_id
        )

      assert {:ok, %Connack{}} = ExMqtt.connect(client)

      # Caller times out after 50ms, but protocol layer keeps waiting
      assert {:timeout, _} =
               catch_exit(
                 ExMqtt.publish(client, "soe/slow", "x", qos: 1, timeout: 50, publish_ref: :slow)
               )

      assert_receive {:got_publish, pid}, 1_000
      refute_receive {:tel, [:ex_mqtt, :publish, :stop], _, %{publish_ref: :slow}}, 50

      # Now broker sends PUBACK + duplicate PUBACK + unknown PUBACK
      send(server_task.pid, :send_acks)

      # Exactly ONE publish:stop
      assert_receive {:tel, [:ex_mqtt, :publish, :stop], _,
                      %{packet_id: ^pid, result: :acknowledged, publish_ref: :slow}},
                     1_000

      refute_receive {:tel, [:ex_mqtt, :publish, :stop], _, _}, 100

      # Two ack:unexpected events (duplicate + unknown)
      assert_receive {:tel, [:ex_mqtt, :ack, :unexpected], %{count: 1},
                      %{ack_type: :puback, packet_id: ^pid, reason: :not_found}},
                     1_000

      assert_receive {:tel, [:ex_mqtt, :ack, :unexpected], %{count: 1},
                      %{ack_type: :puback, packet_id: 9999, reason: :not_found}},
                     1_000

      Task.await(server_task, 2_000)
    end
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
end
