defmodule ExMqtt do
  @moduledoc """
  An Elixir MQTT client library supporting both **MQTT 3.1.1** and **MQTT 5.0**.

  Separates Sans-I/O protocol serialization, QoS state tracking, pluggable
  transports (`mqtt://`, `mqtts://`, `ws://`, `wss://`), and a `:gen_statem`
  connection process with `active: :once` backpressure.

  ## Quick Example

      {:ok, client} =
        ExMqtt.start_link(
          uri: "mqtt://127.0.0.1:1883",
          protocol_version: :"5.0",
          client_id: "demo_client"
        )

      {:ok, connack} = ExMqtt.connect(client)
      {:ok, suback} = ExMqtt.subscribe(client, {"sensors/#", 1})
      :ok = ExMqtt.publish(client, "sensors/temp", "23.5", qos: 1)

      receive do
        {:ex_mqtt, ^client, {:publish, msg}} ->
          IO.inspect({msg.topic, msg.payload, msg.properties})
      end

      :ok = ExMqtt.disconnect(client)

  ## Supported URI Schemes

  - `mqtt://host:1883` (`ExMqtt.Transport.TCP`)
  - `mqtts://host:8883` (`ExMqtt.Transport.TLS`)
  - `ws://host:80/mqtt` (`ExMqtt.Transport.WebSocket`)
  - `wss://host:443/mqtt` (`ExMqtt.Transport.WebSocket` with `tls: true`)

  ## Telemetry

  Built-in `:telemetry` instrumentation is provided by `ExMqtt.Telemetry`:

      ExMqtt.Telemetry.attach_default_logger(level: :info)
  """

  alias ExMqtt.Connection
  alias ExMqtt.Protocol.Packet.{Connack, Suback, Subscription, Unsuback}

  @type client :: GenServer.server()

  @doc """
  Starts a linked MQTT client process.

  ## Options
  - `:uri` - Optional connection URI (`mqtt://`, `mqtts://`, `ws://`, `wss://`). Explicit options override URI fields.
  - `:uris` - Optional list of failover URIs tried in round-robin order (supports `:shuffle_hosts`)
  - `:host` - Broker hostname or IP string (required unless `:uri`, `:uris`, or `:hosts` is provided)
  - `:hosts` - Optional list of `{host, port}` failover endpoints
  - `:shuffle_hosts` - Shuffle `:hosts` / `:uris` on startup (default `false`)
  - `:port` - Broker port (default `1883` for TCP, `8883` for TLS)
  - `:transport` - Transport module implementing `ExMqtt.Transport` (default `ExMqtt.Transport.TCP`)
  - `:protocol_version` - `:"3.1.1"` (`:v311`, `4`) or `:"5.0"` (`:v5`, `5`). Defaults to `:"5.0"`.
  - `:client_id` - Client identifier string (auto-generated if omitted)
  - `:clean_start` / `:clean_session` - Boolean (default `true`)
  - `:keep_alive` - Keep-alive interval in seconds (default `60`)
  - `:username` / `:password` - Optional credentials (password is wrapped via `ExMqtt.Secret` so it never leaks in logs/state dumps)
  - `:will` - Optional `%ExMqtt.Protocol.Packet.Will{}` or keyword list
  - `:properties` - MQTT 5.0 CONNECT properties map (ignored in 3.1.1)
  - `:handler` - Optional `{HandlerModule, arg}` implementing `ExMqtt.Handler`
  - `:owner` - Process receiving `{:ex_mqtt, pid, event}` when `:handler` is omitted (default `self()`)
  - `:auto_connect` - Automatically connect on startup (default `false`)
  - `:auto_ack` - Automatically send PUBACK/PUBREC/PUBCOMP for inbound QoS 1/2 packets (default `true`)
  - `:auto_resubscribe` - Automatically re-subscribe to previous subscriptions when reconnecting with `session_present: false` (default `false`)
  - `:max_inflight` - Client-side maximum concurrent QoS 1/2 publishes (default `65_535`, combined with server `receive_maximum` via `min/2`)
  - `:retry_interval` - Optional periodic inflight retransmission interval in ms (default `nil`)
  - `:reconnect` - Automatically reconnect with exponential backoff on unexpected disconnect (default `false`)
  - `:reconnect_interval` - Initial reconnect delay in ms (default `1_000`)
  - `:reconnect_max_interval` - Maximum reconnect backoff delay in ms (default `30_000`)
  - `:auto_topic_alias` - Automatically compress outbound PUBLISH topics using MQTT 5.0 Topic Aliases (default `false`)
  - `:connect_timeout` - Socket & CONNACK timeout in ms (default `5_000`)
  - `:name` - Optional process registration name
  """
  @spec start_link(keyword()) :: :gen_statem.start_ret()
  def start_link(opts) do
    Connection.start_link(opts)
  end

  @doc "Child spec for placing an `ExMqtt` client under a Supervisor."
  def child_spec(opts) do
    %{
      id: Keyword.get(opts, :id, __MODULE__),
      start: {__MODULE__, :start_link, [opts]},
      type: :worker,
      restart: :permanent,
      shutdown: 5_000
    }
  end

  @doc "Synchronously connects to the broker and waits for CONNACK."
  @spec connect(client(), timeout()) :: {:ok, Connack.t()} | {:error, term()}
  def connect(client, timeout \\ 5_000) do
    :gen_statem.call(client, :connect, timeout)
  end

  @doc """
  Publishes a message to `topic`.

  ## Options
  - `:qos` - `0`, `1`, or `2` (default `0`)
  - `:retain` - boolean (default `false`)
  - `:properties` - MQTT 5.0 PUBLISH properties map (default `%{}`)
  - `:publish_ref` - optional caller correlation reference echoed in `:publish` telemetry events
  - `:timeout` - call timeout in ms (default `5_000`)
  """
  @spec publish(client(), String.t(), binary(), keyword()) :: :ok | {:error, term()}
  def publish(client, topic, payload, opts \\ []) when is_binary(topic) and is_binary(payload) do
    timeout = Keyword.get(opts, :timeout, 5_000)
    :gen_statem.call(client, {:publish, topic, payload, opts}, timeout)
  end

  @doc """
  Subscribes to one or more topic filters.

  `topics` may be a single filter or a list of:
  - `"topic/filter"` (QoS 0)
  - `{"topic/filter", qos}`
  - `{"topic/filter", qos: 1, no_local: true, retain_as_published: false, retain_handling: 0}`
  - `%ExMqtt.Protocol.Packet.Subscription{}`
  """
  @spec subscribe(
          client(),
          String.t() | {String.t(), term()} | Subscription.t() | list(),
          keyword()
        ) :: {:ok, Suback.t()} | {:error, term()}
  def subscribe(client, topics, opts \\ []) do
    list = if is_list(topics), do: topics, else: [topics]
    timeout = Keyword.get(opts, :timeout, 5_000)
    :gen_statem.call(client, {:subscribe, list, opts}, timeout)
  end

  @doc "Unsubscribes from one or more topic filters."
  @spec unsubscribe(client(), String.t() | [String.t()], keyword()) ::
          {:ok, Unsuback.t()} | {:error, term()}
  def unsubscribe(client, topics, opts \\ []) do
    list = if is_list(topics), do: topics, else: [topics]
    timeout = Keyword.get(opts, :timeout, 5_000)
    :gen_statem.call(client, {:unsubscribe, list, opts}, timeout)
  end

  @doc "Sends a PINGREQ and waits for PINGRESP."
  @spec ping(client(), timeout()) :: :ok | {:error, term()}
  def ping(client, timeout \\ 5_000) do
    :gen_statem.call(client, :ping, timeout)
  end

  @doc """
  Sends an MQTT 5.0 `AUTH` packet (for enhanced authentication or re-authentication).
  Returns `{:error, :auth_unsupported_in_v311}` on MQTT 3.1.1 connections.
  """
  @spec auth(client(), atom() | byte(), map(), timeout()) :: :ok | {:error, term()}
  def auth(client, reason_code, properties \\ %{}, timeout \\ 5_000) do
    :gen_statem.call(client, {:auth, reason_code, properties}, timeout)
  end

  @doc """
  Initiates MQTT 5.0 re-authentication on an established connection.
  """
  @spec reauthenticate(client(), String.t(), binary() | nil, map(), timeout()) ::
          :ok | {:error, term()}
  def reauthenticate(client, method, auth_data \\ nil, extra_props \\ %{}, timeout \\ 5_000)
      when is_binary(method) do
    props =
      extra_props
      |> Map.put(:authentication_method, method)
      |> then(fn p ->
        if is_nil(auth_data), do: p, else: Map.put(p, :authentication_data, auth_data)
      end)

    auth(client, :re_authenticate, props, timeout)
  end

  @doc "Gracefully disconnects from the broker."
  @spec disconnect(client(), keyword()) :: :ok
  def disconnect(client, opts \\ []) do
    timeout = Keyword.get(opts, :timeout, 5_000)
    :gen_statem.call(client, {:disconnect, opts}, timeout)
  end

  @doc """
  Publishes a message asynchronously without blocking for QoS 1/2 broker ACKs.

  - For QoS 0, returns `:ok`.
  - For QoS 1/2, immediately returns `{:ok, packet_id}` once transmitted. When
    the broker ACK arrives or the session is lost, either invokes `:callback`
    (if provided as a 1-arity function receiving `{:ok, packet_id}` or
    `{:error, packet_id, reason}`) or sends
    `{:ex_mqtt, client, {:puback | :pubcomp | :pubrec, packet_id, reason_code}}`
    (or `{:ex_mqtt, client, {:publish_failed, packet_id, :session_lost}}`) to
    the calling process. Supports `:publish_ref` for telemetry correlation.
  """
  @spec publish_async(client(), String.t(), binary(), keyword()) ::
          :ok | {:ok, 1..65_535} | {:error, term()}
  def publish_async(client, topic, payload, opts \\ [])
      when is_binary(topic) and is_binary(payload) do
    timeout = Keyword.get(opts, :timeout, 5_000)
    :gen_statem.call(client, {:publish_async, topic, payload, opts, self()}, timeout)
  end

  @doc "Manually sends a `PUBACK` (when `auto_ack: false`)."
  @spec puback(client(), 1..65_535, keyword()) :: :ok | {:error, term()}
  def puback(client, packet_id, opts \\ []) when packet_id in 1..65_535 do
    :gen_statem.call(client, {:manual_ack, :puback, packet_id, opts})
  end

  @doc "Manually sends a `PUBREC` (when `auto_ack: false`)."
  @spec pubrec(client(), 1..65_535, keyword()) :: :ok | {:error, term()}
  def pubrec(client, packet_id, opts \\ []) when packet_id in 1..65_535 do
    :gen_statem.call(client, {:manual_ack, :pubrec, packet_id, opts})
  end

  @doc "Manually sends a `PUBREL`."
  @spec pubrel(client(), 1..65_535, keyword()) :: :ok | {:error, term()}
  def pubrel(client, packet_id, opts \\ []) when packet_id in 1..65_535 do
    :gen_statem.call(client, {:manual_ack, :pubrel, packet_id, opts})
  end

  @doc "Manually sends a `PUBCOMP` (when `auto_ack: false`)."
  @spec pubcomp(client(), 1..65_535, keyword()) :: :ok | {:error, term()}
  def pubcomp(client, packet_id, opts \\ []) when packet_id in 1..65_535 do
    :gen_statem.call(client, {:manual_ack, :pubcomp, packet_id, opts})
  end

  @doc "Returns the map of currently active subscriptions (`%{topic_filter => %Subscription{}}`)."
  @spec subscriptions(client()) :: %{optional(String.t()) => Subscription.t()}
  def subscriptions(client) do
    :gen_statem.call(client, :subscriptions)
  end

  @doc "Returns current connection status and negotiated parameters."
  @spec status(client()) :: map()
  def status(client) do
    :gen_statem.call(client, :status)
  end
end
