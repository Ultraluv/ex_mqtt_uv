defmodule ExMqtt.MixProject do
  use Mix.Project

  @version "0.1.4"
  @source_url "https://github.com/Ultraluv/ex_mqtt_uv"

  def project do
    [
      app: :ex_mqtt_uv,
      version: @version,
      elixir: "~> 1.15",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      description:
        "Pure Elixir MQTT 3.1.1 and MQTT 5.0 client library supporting mqtt://, mqtts://, ws://, and wss:// with :telemetry instrumentation.",
      package: package(),
      docs: docs()
    ]
  end

  def application do
    [
      extra_applications: [:logger, :ssl, :crypto],
      mod: {ExMqtt.Application, []}
    ]
  end

  defp deps do
    [
      {:telemetry, "~> 1.4"},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false},
      {:dialyxir, "~> 1.4", only: :dev, runtime: false}
    ]
  end

  defp package do
    [
      name: "ex_mqtt_uv",
      files: ~w(lib .formatter.exs mix.exs README.md CHANGELOG.md LICENSE),
      licenses: ["MIT"],
      links: %{
        "GitHub" => @source_url,
        "Changelog" => "#{@source_url}/blob/main/CHANGELOG.md"
      }
    ]
  end

  defp docs do
    [
      main: "ExMqtt",
      source_ref: "v#{@version}",
      source_url: @source_url,
      extras: ["README.md", "CHANGELOG.md", "LICENSE"],
      groups_for_modules: [
        Client: [
          ExMqtt,
          ExMqtt.Connection,
          ExMqtt.Handler,
          ExMqtt.URI,
          ExMqtt.TopicFilter,
          ExMqtt.Secret,
          ExMqtt.Telemetry
        ],
        Protocol: [
          ExMqtt.Protocol,
          ExMqtt.Protocol.Codec,
          ExMqtt.Protocol.V311,
          ExMqtt.Protocol.V5,
          ExMqtt.Protocol.Packet,
          ExMqtt.Protocol.Properties,
          ExMqtt.Protocol.ReasonCode,
          ExMqtt.Protocol.Types,
          ExMqtt.Protocol.Varint
        ],
        Transport: [
          ExMqtt.Transport,
          ExMqtt.Transport.TCP,
          ExMqtt.Transport.TLS,
          ExMqtt.Transport.WebSocket
        ],
        State: [
          ExMqtt.State.Inflight,
          ExMqtt.State.TopicAlias
        ]
      ]
    ]
  end
end
