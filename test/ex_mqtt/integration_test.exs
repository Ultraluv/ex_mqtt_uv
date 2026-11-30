defmodule ExMqtt.IntegrationTest do
  use ExUnit.Case

  alias ExMqtt.Protocol.Packet.{Connack, Publish, Suback, Unsuback}
  alias ExMqtt.Telemetry

  defmodule TestHandler do
    use ExMqtt.Handler

    @impl true
    def init(test_pid), do: {:ok, test_pid}

    @impl true
    def handle_connect(connack, pid) do
      send(pid, {:handler_connected, connack})
      {:ok, pid}
    end

    @impl true
    def handle_message(publish, pid) do
      send(pid, {:handler_message, publish})
      {:ok, pid}
    end

    @impl true
    def handle_disconnect(reason, pid) do
      send(pid, {:handler_disconnected, reason})
      {:ok, pid}
    end
  end

  setup_all do
    case System.find_executable("mosquitto") do
      nil ->
        {:ok, broker: nil}

      mosquitto_bin ->
        tmp_dir =
          Path.join(System.tmp_dir!(), "ex_mqtt_mosquitto_#{System.unique_integer([:positive])}")

        File.mkdir_p!(tmp_dir)

        certs = generate_tls_certs(tmp_dir)
        tcp_port = free_tcp_port()
        tls_port = free_tcp_port()
        ws_port = free_tcp_port()
        wss_port = free_tcp_port()

        conf_path = Path.join(tmp_dir, "mosquitto.conf")

        File.write!(conf_path, """
        allow_anonymous true

        listener #{tcp_port} 127.0.0.1
        protocol mqtt

        listener #{tls_port} 127.0.0.1
        protocol mqtt
        cafile #{certs.ca_cert}
        certfile #{certs.server_cert}
        keyfile #{certs.server_key}

        listener #{ws_port} 127.0.0.1
        protocol websockets

        listener #{wss_port} 127.0.0.1
        protocol websockets
        cafile #{certs.ca_cert}
        certfile #{certs.server_cert}
        keyfile #{certs.server_key}
        """)

        broker_port =
          Port.open({:spawn_executable, mosquitto_bin}, [
            :binary,
            :exit_status,
            args: ["-c", conf_path]
          ])

        for p <- [tcp_port, tls_port, ws_port, wss_port] do
          wait_until_listening(p, 30)
        end

        on_exit(fn ->
          if Port.info(broker_port) != nil do
            Port.close(broker_port)
          end

          File.rm_rf(tmp_dir)
        end)

        {:ok,
         broker: %{
           tcp_port: tcp_port,
           tls_port: tls_port,
           ws_port: ws_port,
           wss_port: wss_port,
           ca_cert: certs.ca_cert
         }}
    end
  end

  for version <- [:"3.1.1", :"5.0"] do
    @tag :integration
    test "end-to-end pub/sub QoS 0/1/2, ping, unsubscribe, disconnect on MQTT #{version}", %{
      broker: broker
    } do
      if is_nil(broker), do: flunk("mosquitto binary not available")

      {:ok, client} =
        ExMqtt.start_link(
          uri: "mqtt://127.0.0.1:#{broker.tcp_port}",
          protocol_version: unquote(version),
          client_id: "ex_mqtt_test_#{unquote(version)}_#{System.unique_integer([:positive])}",
          keep_alive: 30
        )

      assert {:ok, %Connack{reason_code: :success}} = ExMqtt.connect(client)
      assert %{state: :connected, protocol_version: unquote(version)} = ExMqtt.status(client)

      assert :ok = ExMqtt.ping(client)

      topic_prefix = "ex_mqtt/#{unquote(version)}/#{System.unique_integer([:positive])}"

      assert {:ok, %Suback{reason_codes: [:granted_qos_2]}} =
               ExMqtt.subscribe(client, {"#{topic_prefix}/#", 2})

      for qos <- [0, 1, 2] do
        topic = "#{topic_prefix}/qos#{qos}"
        payload = "hello-qos-#{qos}"

        assert :ok = ExMqtt.publish(client, topic, payload, qos: qos)

        assert_receive {:ex_mqtt, ^client,
                        {:publish, %Publish{topic: ^topic, payload: ^payload, qos: ^qos}}},
                       2_000
      end

      assert {:ok, %Unsuback{}} = ExMqtt.unsubscribe(client, "#{topic_prefix}/#")
      assert :ok = ExMqtt.disconnect(client)
      assert %{state: :disconnected} = ExMqtt.status(client)
    end
  end

  @tag :integration
  test "all 4 URI schemes (mqtt://, mqtts://, ws://, wss://) work end-to-end against Mosquitto 2.0",
       %{broker: broker} do
    if is_nil(broker), do: flunk("mosquitto binary not available")

    ssl_opts = [
      cacertfile: broker.ca_cert,
      verify: :verify_peer,
      server_name_indication: ~c"localhost",
      customize_hostname_check: [
        match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
      ]
    ]

    cases = [
      {"mqtt", "mqtt://127.0.0.1:#{broker.tcp_port}", []},
      {"mqtts", "mqtts://127.0.0.1:#{broker.tls_port}", [ssl_opts: ssl_opts]},
      {"ws", "ws://127.0.0.1:#{broker.ws_port}/mqtt", []},
      {"wss", "wss://127.0.0.1:#{broker.wss_port}/mqtt", [ssl_opts: ssl_opts]}
    ]

    for {label, uri, extra_opts} <- cases do
      {:ok, client} =
        ExMqtt.start_link(
          [
            uri: uri,
            protocol_version: :"5.0",
            client_id: "ex_mqtt_#{label}_#{System.unique_integer([:positive])}"
          ] ++ extra_opts
        )

      assert {:ok, %Connack{reason_code: :success}} = ExMqtt.connect(client)

      topic = "ex_mqtt/scheme/#{label}/#{System.unique_integer([:positive])}"
      payload = "payload-over-#{label}"

      assert {:ok, %Suback{reason_codes: [:granted_qos_1]}} = ExMqtt.subscribe(client, {topic, 1})
      assert :ok = ExMqtt.publish(client, topic, payload, qos: 1)

      assert_receive {:ex_mqtt, ^client, {:publish, %Publish{topic: ^topic, payload: ^payload}}},
                     2_000

      assert :ok = ExMqtt.disconnect(client)
    end
  end

  @tag :integration
  test "MQTT 5.0 properties pass through mosquitto and work with custom Handler", %{
    broker: broker
  } do
    if is_nil(broker), do: flunk("mosquitto binary not available")

    {:ok, client} =
      ExMqtt.start_link(
        uri: "mqtt://127.0.0.1:#{broker.tcp_port}",
        protocol_version: :"5.0",
        handler: {TestHandler, self()},
        properties: %{
          receive_maximum: 32,
          topic_alias_maximum: 8
        }
      )

    assert {:ok, %Connack{reason_code: :success}} = ExMqtt.connect(client)
    assert_receive {:handler_connected, %Connack{reason_code: :success}}, 1_000

    topic = "ex_mqtt/v5props/#{System.unique_integer([:positive])}"
    assert {:ok, %Suback{reason_codes: [:granted_qos_1]}} = ExMqtt.subscribe(client, {topic, 1})

    props = %{
      payload_format_indicator: 1,
      content_type: "application/json",
      response_topic: "ex_mqtt/reply",
      correlation_data: <<1, 2, 3, 4>>,
      user_property: [{"source", "ex_mqtt"}, {"version", "5.0"}]
    }

    assert :ok = ExMqtt.publish(client, topic, ~s({"ok":true}), qos: 1, properties: props)

    assert_receive {:handler_message,
                    %Publish{topic: ^topic, payload: ~s({"ok":true}), properties: recv_props}},
                   2_000

    assert recv_props.payload_format_indicator == 1
    assert recv_props.content_type == "application/json"
    assert recv_props.response_topic == "ex_mqtt/reply"
    assert recv_props.correlation_data == <<1, 2, 3, 4>>
    assert recv_props.user_property == [{"source", "ex_mqtt"}, {"version", "5.0"}]

    assert :ok = ExMqtt.disconnect(client)
    assert_receive {:handler_disconnected, :normal_disconnection}, 1_000
  end

  @tag :integration
  test "MQTT 5.0 auto_topic_alias works end-to-end against mosquitto", %{broker: broker} do
    if is_nil(broker), do: flunk("mosquitto binary not available")

    {:ok, client} =
      ExMqtt.start_link(
        uri: "mqtt://127.0.0.1:#{broker.tcp_port}",
        protocol_version: :"5.0",
        auto_topic_alias: true
      )

    assert {:ok, %Connack{reason_code: :success}} = ExMqtt.connect(client)

    topic = "ex_mqtt/alias/#{System.unique_integer([:positive])}"
    assert {:ok, %Suback{reason_codes: [:granted_qos_1]}} = ExMqtt.subscribe(client, {topic, 1})

    for i <- 1..3 do
      payload = "msg-#{i}"
      assert :ok = ExMqtt.publish(client, topic, payload, qos: 1)

      assert_receive {:ex_mqtt, ^client, {:publish, %Publish{topic: ^topic, payload: ^payload}}},
                     2_000
    end

    assert Map.has_key?(ExMqtt.status(client).outbound_topic_aliases, topic)

    # Validation error must not pollute topic_alias table or tear down the connection
    assert {:error, :wildcard_in_publish_topic} =
             ExMqtt.publish(client, "ex_mqtt/bad/#", "nope", qos: 0)

    refute Map.has_key?(ExMqtt.status(client).outbound_topic_aliases, "ex_mqtt/bad/#")
    assert ExMqtt.status(client).state == :connected

    assert :ok = ExMqtt.disconnect(client)
  end

  @tag :integration
  test "emits :telemetry events throughout connection, pub/sub, and disconnect lifecycle", %{
    broker: broker
  } do
    if is_nil(broker), do: flunk("mosquitto binary not available")

    test_pid = self()
    handler_id = "ex_mqtt_telemetry_test_#{System.unique_integer([:positive])}"
    client_id = "ex_mqtt_tel_#{System.unique_integer([:positive])}"

    :ok =
      :telemetry.attach_many(
        handler_id,
        Telemetry.events(),
        &__MODULE__.forward_telemetry/4,
        {test_pid, client_id}
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    {:ok, client} =
      ExMqtt.start_link(
        uri: "mqtt://127.0.0.1:#{broker.tcp_port}",
        protocol_version: :"5.0",
        client_id: client_id
      )

    assert {:ok, %Connack{reason_code: :success}} = ExMqtt.connect(client)

    topic = "ex_mqtt/telemetry/#{System.unique_integer([:positive])}"
    assert {:ok, %Suback{}} = ExMqtt.subscribe(client, {topic, 1})
    assert :ok = ExMqtt.publish(client, topic, "telemetry-payload", qos: 1)
    assert_receive {:ex_mqtt, ^client, {:publish, %Publish{topic: ^topic}}}, 2_000
    assert :ok = ExMqtt.disconnect(client)

    assert_receive {:telemetry_event, [:ex_mqtt, :connection, :connect, :start], _, _}, 1_000
    assert_receive {:telemetry_event, [:ex_mqtt, :connection, :connected], _, _}, 1_000
    assert_receive {:telemetry_event, [:ex_mqtt, :subscribe, :stop], _, _}, 1_000

    assert_receive {:telemetry_event, [:ex_mqtt, :publish, :sent], %{payload_bytes: 17},
                    %{topic: ^topic, qos: 1}},
                   1_000

    assert_receive {:telemetry_event, [:ex_mqtt, :publish, :received], %{payload_bytes: 17},
                    %{topic: ^topic, qos: 1}},
                   1_000

    assert_receive {:telemetry_event, [:ex_mqtt, :connection, :disconnected], _,
                    %{reason: :normal_disconnection}},
                   1_000
  end

  @tag :integration
  test "publish_async, manual auto_ack: false, subscriptions/1, Secret redaction, and multi-URI failover",
       %{broker: broker} do
    if is_nil(broker), do: flunk("mosquitto binary not available")

    dead_port = free_tcp_port()

    # 1. Failover from dead_port to live mosquitto port + Secret password redaction
    {:ok, client} =
      ExMqtt.start_link(
        uris: ["mqtt://127.0.0.1:#{dead_port}", "mqtt://127.0.0.1:#{broker.tcp_port}"],
        protocol_version: :"5.0",
        username: "demo",
        password: "super-secret-password",
        auto_ack: false,
        max_inflight: 16
      )

    # Verify password is never visible in process state dump
    refute inspect(:sys.get_state(client)) =~ "super-secret-password"

    assert {:ok, %Connack{reason_code: :success}} = ExMqtt.connect(client)
    assert ExMqtt.status(client).port == broker.tcp_port
    assert ExMqtt.status(client).inflight_limit <= 16

    # 2. Active subscriptions tracking
    topic = "ex_mqtt/client_features/#{System.unique_integer([:positive])}"
    assert ExMqtt.subscriptions(client) == %{}
    assert {:ok, %Suback{}} = ExMqtt.subscribe(client, {topic, 2})
    assert Map.has_key?(ExMqtt.subscriptions(client), topic)

    # 3. publish_async QoS 1 with callback + manual PUBACK on inbound receive
    test_pid = self()

    assert {:ok, pub1_id} =
             ExMqtt.publish_async(client, topic, "async-qos1",
               qos: 1,
               callback: fn res -> send(test_pid, {:cb_ack, res}) end
             )

    assert_receive {:cb_ack, {:ok, ^pub1_id}}, 2_000

    assert_receive {:ex_mqtt, ^client,
                    {:publish,
                     %Publish{topic: ^topic, payload: "async-qos1", qos: 1, packet_id: in_pid1}}},
                   2_000

    assert :ok = ExMqtt.puback(client, in_pid1)

    # 4. publish_async QoS 2 (message notification) + manual PUBREC/PUBCOMP handshake
    assert {:ok, pub2_id} = ExMqtt.publish_async(client, topic, "async-qos2", qos: 2)
    assert_receive {:ex_mqtt, ^client, {:pubcomp, ^pub2_id, :success}}, 2_000

    assert_receive {:ex_mqtt, ^client,
                    {:publish,
                     %Publish{topic: ^topic, payload: "async-qos2", qos: 2, packet_id: in_pid2}}},
                   2_000

    assert :ok = ExMqtt.pubrec(client, in_pid2)
    assert_receive {:ex_mqtt, ^client, {:pubrel, ^in_pid2}}, 2_000
    assert :ok = ExMqtt.pubcomp(client, in_pid2)

    # 5. Unsubscribe removes from active subscriptions
    assert {:ok, %Unsuback{}} = ExMqtt.unsubscribe(client, topic)
    assert ExMqtt.subscriptions(client) == %{}

    assert :ok = ExMqtt.disconnect(client)
  end

  def forward_telemetry(event, measurements, metadata, {test_pid, client_id}) do
    if metadata[:client_id] == client_id do
      send(test_pid, {:telemetry_event, event, measurements, metadata})
    end
  end

  defp generate_tls_certs(dir) do
    ca_key = Path.join(dir, "ca.key")
    ca_cert = Path.join(dir, "ca.crt")
    server_key = Path.join(dir, "server.key")
    server_csr = Path.join(dir, "server.csr")
    server_cert = Path.join(dir, "server.crt")
    ext_file = Path.join(dir, "ext.cnf")

    File.write!(ext_file, "subjectAltName=IP:127.0.0.1,DNS:localhost\n")

    {_, 0} =
      System.cmd(
        "openssl",
        [
          "req",
          "-x509",
          "-newkey",
          "rsa:2048",
          "-nodes",
          "-keyout",
          ca_key,
          "-out",
          ca_cert,
          "-days",
          "1",
          "-subj",
          "/CN=ExMqttTestCA"
        ],
        stderr_to_stdout: true
      )

    {_, 0} =
      System.cmd(
        "openssl",
        [
          "req",
          "-newkey",
          "rsa:2048",
          "-nodes",
          "-keyout",
          server_key,
          "-out",
          server_csr,
          "-subj",
          "/CN=localhost"
        ],
        stderr_to_stdout: true
      )

    {_, 0} =
      System.cmd(
        "openssl",
        [
          "x509",
          "-req",
          "-in",
          server_csr,
          "-CA",
          ca_cert,
          "-CAkey",
          ca_key,
          "-CAcreateserial",
          "-out",
          server_cert,
          "-days",
          "1",
          "-extfile",
          ext_file
        ],
        stderr_to_stdout: true
      )

    %{ca_cert: ca_cert, server_cert: server_cert, server_key: server_key}
  end

  defp free_tcp_port do
    {:ok, sock} = :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, reuseaddr: true])
    {:ok, port} = :inet.port(sock)
    :gen_tcp.close(sock)
    port
  end

  defp wait_until_listening(_port, 0), do: raise("mosquitto failed to start in time")

  defp wait_until_listening(port, attempts) do
    case :gen_tcp.connect({127, 0, 0, 1}, port, [:binary], 200) do
      {:ok, sock} ->
        :gen_tcp.close(sock)
        :ok

      {:error, _} ->
        Process.sleep(100)
        wait_until_listening(port, attempts - 1)
    end
  end
end
