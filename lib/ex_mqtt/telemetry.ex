defmodule ExMqtt.Telemetry do
  @moduledoc """
  Telemetry instrumentation for `ExMqtt` using `:telemetry ~> 1.4`.

  ## Events

  ### Connection & Session Lifecycle (`ExMqtt.Connection`)
  - `[:ex_mqtt, :connection, :connect, :start]` - emitted when opening transport & sending CONNECT
  - `[:ex_mqtt, :connection, :connected]` - emitted when CONNACK `:success` is received; includes
    `outcome: :resumed | :new_session` in metadata and `inflight_retained` / `inflight_dropped` in measurements
  - `[:ex_mqtt, :connection, :disconnected]` - emitted when the connection closes or is refused;
    includes `inflight_retained` in measurements
  - `[:ex_mqtt, :connection, :reconnect, :scheduled]` - emitted when an exponential-backoff reconnect timer is scheduled

  ### Messaging, Delivery Terminal States & Subscriptions
  - `[:ex_mqtt, :publish, :sent]` - emitted when an outbound PUBLISH is first transmitted
  - `[:ex_mqtt, :publish, :retry]` - emitted each time an in-flight QoS 1/2 PUBLISH or PUBREL is retransmitted
  - `[:ex_mqtt, :publish, :stop]` - emitted at most once per in-flight QoS 1/2 publish upon reaching a
    terminal state (`:acknowledged`, `:rejected`, or `:session_lost`), with `duration` (native monotonic units)
    and `retry_count`
  - `[:ex_mqtt, :publish, :received]` - emitted when an inbound PUBLISH is delivered
  - `[:ex_mqtt, :ack, :unexpected]` - emitted when a duplicate, unknown, or illegal-state PUBACK/PUBREC/PUBCOMP arrives
  - `[:ex_mqtt, :subscribe, :stop]` - emitted when SUBACK is received
  - `[:ex_mqtt, :unsubscribe, :stop]` - emitted when UNSUBACK is received

  ### Packets & Enhanced Authentication (MQTT 5.0)
  - `[:ex_mqtt, :packet, :sent]` - emitted for every encoded MQTT control packet sent over the wire
  - `[:ex_mqtt, :packet, :received]` - emitted for every decoded MQTT control packet received
  - `[:ex_mqtt, :auth, :sent]` - emitted when an outbound MQTT 5.0 AUTH packet is sent
  - `[:ex_mqtt, :auth, :received]` - emitted when an inbound MQTT 5.0 AUTH packet is received
  """

  require Logger

  @events [
    [:ex_mqtt, :raw_frame],
    [:ex_mqtt, :connection, :connect, :start],
    [:ex_mqtt, :connection, :connected],
    [:ex_mqtt, :connection, :disconnected],
    [:ex_mqtt, :connection, :reconnect, :scheduled],
    [:ex_mqtt, :publish, :sent],
    [:ex_mqtt, :publish, :retry],
    [:ex_mqtt, :publish, :stop],
    [:ex_mqtt, :publish, :received],
    [:ex_mqtt, :ack, :unexpected],
    [:ex_mqtt, :subscribe, :stop],
    [:ex_mqtt, :unsubscribe, :stop],
    [:ex_mqtt, :packet, :sent],
    [:ex_mqtt, :packet, :received],
    [:ex_mqtt, :auth, :sent],
    [:ex_mqtt, :auth, :received]
  ]

  @doc """
  Returns the list of all telemetry event names emitted by `ExMqtt`.
  """
  @spec events() :: [list(atom())]
  def events, do: @events

  @doc """
  Normalizes an optional caller-supplied `telemetry_context` map to flat scalar values.
  """
  @spec normalize_context(term()) :: map()
  def normalize_context(ctx) when is_map(ctx) and not is_struct(ctx) do
    for {k, v} <- ctx,
        is_atom(k) or is_binary(k),
        is_binary(v) or is_atom(v) or is_number(v) or is_boolean(v),
        into: %{} do
      {k, v}
    end
  end

  def normalize_context(_), do: %{}

  @doc """
  Merges caller `telemetry_context` underneath library `metadata` so native keys cannot be overwritten.
  """
  @spec merge_context(map() | nil, map()) :: map()
  def merge_context(nil, metadata), do: metadata

  def merge_context(context, metadata) when is_map(context) and map_size(context) == 0,
    do: metadata

  def merge_context(context, metadata) when is_map(context) and is_map(metadata),
    do: Map.merge(context, metadata)

  def merge_context(_, metadata), do: metadata

  @doc """
  Executes a telemetry event with measurements and metadata.
  """
  @spec execute(list(atom()), map(), map()) :: :ok
  def execute(event, measurements \\ %{}, metadata \\ %{}) do
    :telemetry.execute(event, measurements, metadata)
  end

  @doc """
  Wraps an operation in `:telemetry.span/3`.
  """
  @spec span(list(atom()), map(), (-> {term(), map()})) :: term()
  def span(event_prefix, start_metadata, fun) when is_function(fun, 0) do
    :telemetry.span(event_prefix, start_metadata, fun)
  end

  @doc """
  Attaches a default `Logger`-based telemetry handler for debugging and observability.
  """
  @spec attach_default_logger(keyword()) :: :ok | {:error, :already_exists}
  def attach_default_logger(opts \\ []) do
    level = Keyword.get(opts, :level, :debug)
    handler_id = Keyword.get(opts, :id, "ex_mqtt-default-logger")

    :telemetry.attach_many(
      handler_id,
      @events -- [[:ex_mqtt, :raw_frame]],
      &__MODULE__.handle_event/4,
      %{level: level}
    )
  end

  @doc """
  Detaches the default telemetry logger handler.
  """
  @spec detach_default_logger(String.t()) :: :ok | {:error, :not_found}
  def detach_default_logger(handler_id \\ "ex_mqtt-default-logger") do
    :telemetry.detach(handler_id)
  end

  @doc false
  def handle_event(event, measurements, metadata, %{level: level}) do
    Logger.log(level, fn ->
      "[ExMqtt] #{Enum.join(event, ".")} measurements=#{inspect(measurements)} metadata=#{inspect(metadata)}"
    end)
  end

  @doc "Enables or disables raw frame telemetry for this library at runtime (default: false)."
  def set_raw_frame(enabled) when is_boolean(enabled) do
    :persistent_term.put({__MODULE__, :raw_frame}, enabled)
  end

  @doc "Enables raw frame telemetry while the given local capture process is alive."
  def set_raw_frame_owner(owner) when is_pid(owner) and node(owner) == node() do
    :persistent_term.put({__MODULE__, :raw_frame_owner}, owner)
  end

  def set_raw_frame_owner(nil) do
    :persistent_term.erase({__MODULE__, :raw_frame_owner})
    :ok
  end

  @doc false
  def raw_frame_enabled? do
    :persistent_term.get({__MODULE__, :raw_frame}, false) or
      case :persistent_term.get({__MODULE__, :raw_frame_owner}, nil) do
        nil -> false
        pid -> Process.alive?(pid)
      end
  end

  @doc false
  def raw_frame(direction, transport, data, context, opts \\ []) do
    if raw_frame_enabled?() do
      bytes = IO.iodata_to_binary(data)
      redacted? = Keyword.get(opts, :redacted?, false) or sensitive_packet?(bytes)
      event = [:ex_mqtt, :raw_frame]
      measurements = %{byte_size: byte_size(bytes)}

      metadata = %{
        direction: direction,
        transport: transport,
        bytes: if(redacted?, do: :redacted, else: bytes),
        redacted?: redacted?,
        summary: nil
      }

      execute(event, measurements, merge_context(context, metadata))
    end

    :ok
  end

  # MQTT 5 can also carry enhanced authentication data in CONNACK.
  defp sensitive_packet?(<<type::4, _flags::4, _::binary>>), do: type in [1, 2, 15]
  defp sensitive_packet?(_), do: true
end
