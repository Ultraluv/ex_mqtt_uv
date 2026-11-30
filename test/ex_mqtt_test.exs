defmodule ExMqttTest do
  use ExUnit.Case

  doctest ExMqtt.URI

  alias ExMqtt.{Protocol, Secret, Telemetry, URI}
  alias ExMqtt.Transport.{TCP, TLS, WebSocket}

  test "normalizes supported protocol version inputs" do
    assert {:ok, :"3.1.1"} = Protocol.normalize_version(:"3.1.1")
    assert {:ok, :"3.1.1"} = Protocol.normalize_version(:v311)
    assert {:ok, :"3.1.1"} = Protocol.normalize_version(4)
    assert {:ok, :"3.1.1"} = Protocol.normalize_version("3.1.1")

    assert {:ok, :"5.0"} = Protocol.normalize_version(:"5.0")
    assert {:ok, :"5.0"} = Protocol.normalize_version(:v5)
    assert {:ok, :"5.0"} = Protocol.normalize_version(5)
    assert {:ok, :"5.0"} = Protocol.normalize_version("5.0")

    assert {:error, {:unsupported_version, :"3.1"}} = Protocol.normalize_version(:"3.1")
  end

  test "parses mqtt://, mqtts://, ws://, and wss:// URIs" do
    assert {:ok, [transport: TCP, host: "127.0.0.1", port: 1883]} =
             URI.parse("mqtt://127.0.0.1")

    assert {:ok, [transport: TLS, host: "broker.local", port: 8883]} =
             URI.parse("mqtts://broker.local")

    assert {:ok,
            [transport: WebSocket, tls: false, host: "broker.local", port: 8083, path: "/ws"]} =
             URI.parse("ws://broker.local:8083/ws")

    assert {:ok,
            [
              transport: WebSocket,
              tls: true,
              host: "broker.local",
              port: 443,
              path: "/mqtt",
              username: "u",
              password: "p"
            ]} = URI.parse("wss://u:p@broker.local")

    assert {:error, {:unsupported_scheme, "http"}} = URI.parse("http://broker.local")
    assert {:error, :missing_host} = URI.parse("mqtt://")
  end

  test "explicit options override URI-expanded options" do
    opts = URI.expand_opts(uri: "mqtts://broker.local:8883", port: 9883, client_id: "c1")
    assert opts[:transport] == TLS
    assert opts[:host] == "broker.local"
    assert opts[:port] == 9883
    assert opts[:client_id] == "c1"
  end

  test "telemetry default logger attaches and detaches cleanly" do
    id = "ex_mqtt-test-logger-#{System.unique_integer([:positive])}"
    assert is_list(Telemetry.events())
    assert length(Telemetry.events()) >= 10
    assert :ok = Telemetry.attach_default_logger(id: id, level: :debug)
    assert :ok = Telemetry.detach_default_logger(id)
  end

  test "ExMqtt.Secret wraps and unwraps passwords without leaking plaintext" do
    wrapped = Secret.wrap("top-secret-123")
    assert is_function(wrapped, 0)
    refute inspect(wrapped) =~ "top-secret-123"
    assert Secret.unwrap(wrapped) == "top-secret-123"
    assert Secret.unwrap(Secret.wrap(wrapped)) == "top-secret-123"
    assert Secret.wrap(nil) == nil
  end
end
