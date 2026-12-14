defmodule ExMqtt.Connection do
  @moduledoc """
  `:gen_statem`-based MQTT client connection process supporting both MQTT 3.1.1 and MQTT 5.0.

  States:
  - `:disconnected` - no active socket
  - `:connecting`   - transport open, CONNECT sent, awaiting CONNACK (or AUTH exchange in 5.0)
  - `:connected`    - MQTT session established
  """

  @behaviour :gen_statem

  alias ExMqtt.Protocol

  alias ExMqtt.Protocol.Packet.{
    Auth,
    Connack,
    Connect,
    Disconnect,
    Pingreq,
    Pingresp,
    Puback,
    Pubcomp,
    Publish,
    Pubrec,
    Pubrel,
    Suback,
    Subscribe,
    Subscription,
    Unsuback,
    Unsubscribe,
    Will
  }

  alias ExMqtt.Protocol.ReasonCode
  alias ExMqtt.Secret
  alias ExMqtt.State.{Inflight, TopicAlias}
  alias ExMqtt.Telemetry
  alias ExMqtt.Transport.TCP
  alias ExMqtt.URI, as: MqttURI

  @default_keep_alive 60
  @default_connect_timeout 5_000
  @default_reconnect_interval 1_000
  @default_reconnect_max_interval 30_000
  @default_max_buffer_bytes 1_048_576

  defstruct [
    :host,
    :port,
    :transport,
    :transport_opts,
    :endpoints,
    :endpoint_index,
    :protocol_version,
    :client_id,
    :clean_start,
    :keep_alive,
    :effective_keep_alive,
    :username,
    :password,
    :will,
    :connect_properties,
    :connect_timeout,
    :reconnect,
    :reconnect_interval,
    :reconnect_max_interval,
    :retry_interval,
    :auto_ack,
    :auto_resubscribe,
    :auto_topic_alias,
    :owner,
    :handler_mod,
    :handler_state,
    :socket,
    :connect_from,
    :ping_from,
    :max_packet_size,
    :server_properties,
    max_buffer_bytes: @default_max_buffer_bytes,
    telemetry_context: %{},
    reconnect_attempts: 0,
    subscriptions: %{},
    buffer: <<>>,
    inflight: %Inflight{},
    topic_alias: %TopicAlias{}
  ]

  @doc "Starts a linked MQTT client connection process."
  def start_link(opts) when is_list(opts) do
    opts = Keyword.put_new(opts, :owner, self())
    name_opt = if name = Keyword.get(opts, :name), do: [name], else: []

    case name_opt do
      [] -> :gen_statem.start_link(__MODULE__, opts, [])
      [name] -> :gen_statem.start_link(name, __MODULE__, opts, [])
    end
  end

  @impl :gen_statem
  def callback_mode, do: :handle_event_function

  @impl :gen_statem
  def init(opts) do
    opts = MqttURI.expand_opts(opts)

    protocol_version =
      opts
      |> Keyword.get(:protocol_version, :"5.0")
      |> Protocol.normalize_version!()

    endpoints = build_endpoints(opts)
    first_ep = hd(endpoints)

    clean_start = Keyword.get(opts, :clean_start, Keyword.get(opts, :clean_session, true))
    keep_alive = Keyword.get(opts, :keep_alive, @default_keep_alive)
    connect_props = Keyword.get(opts, :properties, %{})
    client_topic_alias_max = Map.get(connect_props, :topic_alias_maximum, 0)
    max_inflight = Keyword.get(opts, :max_inflight, 65_535)

    {handler_mod, handler_state} =
      case Keyword.get(opts, :handler) do
        {mod, arg} ->
          {:ok, st} = mod.init(arg)
          {mod, st}

        nil ->
          {nil, nil}
      end

    data = %__MODULE__{
      host: first_ep.host,
      port: first_ep.port,
      transport: first_ep.transport,
      transport_opts: first_ep.transport_opts,
      endpoints: endpoints,
      endpoint_index: 0,
      protocol_version: protocol_version,
      client_id: Keyword.get_lazy(opts, :client_id, &generate_client_id/0),
      clean_start: clean_start,
      keep_alive: keep_alive,
      effective_keep_alive: keep_alive,
      username: Keyword.get(opts, :username, first_ep.username),
      password: Secret.wrap(Keyword.get(opts, :password, first_ep.password)),
      will: normalize_will(Keyword.get(opts, :will)),
      connect_properties: connect_props,
      connect_timeout: Keyword.get(opts, :connect_timeout, @default_connect_timeout),
      reconnect: Keyword.get(opts, :reconnect, false),
      reconnect_interval: Keyword.get(opts, :reconnect_interval, @default_reconnect_interval),
      reconnect_max_interval:
        Keyword.get(opts, :reconnect_max_interval, @default_reconnect_max_interval),
      retry_interval: Keyword.get(opts, :retry_interval),
      auto_ack: Keyword.get(opts, :auto_ack, true),
      auto_resubscribe: Keyword.get(opts, :auto_resubscribe, false),
      auto_topic_alias: Keyword.get(opts, :auto_topic_alias, false),
      owner: Keyword.get(opts, :owner),
      handler_mod: handler_mod,
      handler_state: handler_state,
      max_buffer_bytes:
        resolve_max_buffer_bytes(
          Keyword.get(opts, :max_buffer_bytes),
          Map.get(connect_props, :maximum_packet_size)
        ),
      telemetry_context: Telemetry.normalize_context(Keyword.get(opts, :telemetry_context)),
      inflight: Inflight.new(max_inflight: max_inflight),
      topic_alias: TopicAlias.new(client_topic_alias_max, 0)
    }

    actions =
      if Keyword.get(opts, :auto_connect, false) do
        [{:next_event, :internal, :do_connect}]
      else
        []
      end

    {:ok, :disconnected, data, actions}
  end

  # ---- Public call events ----

  @impl :gen_statem
  def handle_event({:call, from}, :status, state, data) do
    info = %{
      state: state,
      protocol_version: data.protocol_version,
      client_id: data.client_id,
      host: data.host,
      port: data.port,
      keep_alive: data.effective_keep_alive,
      inflight_count: Inflight.outgoing_count(data.inflight),
      inflight_limit: Inflight.effective_limit(data.inflight),
      server_properties: data.server_properties || %{},
      outbound_topic_aliases: data.topic_alias.outbound,
      reconnect_attempts: data.reconnect_attempts
    }

    {:keep_state_and_data, [{:reply, from, info}]}
  end

  def handle_event({:call, from}, :subscriptions, _state, data) do
    {:keep_state_and_data, [{:reply, from, data.subscriptions}]}
  end

  def handle_event({:call, from}, :connect, :disconnected, data) do
    do_connect(%{data | connect_from: from})
  end

  def handle_event({:call, from}, :connect, :connected, _data) do
    {:keep_state_and_data, [{:reply, from, {:error, :already_connected}}]}
  end

  def handle_event({:call, from}, :connect, :connecting, _data) do
    {:keep_state_and_data, [{:reply, from, {:error, :already_connecting}}]}
  end

  def handle_event(:internal, :do_connect, :disconnected, data) do
    do_connect(data)
  end

  def handle_event({:timeout, :reconnect}, :retry, :disconnected, data) do
    do_connect(advance_endpoint(data))
  end

  def handle_event({:call, from}, {:publish, topic, payload, opts}, :connected, data) do
    do_publish(topic, payload, opts, {:sync, from}, data)
  end

  def handle_event(
        {:call, from},
        {:publish_async, topic, payload, opts, caller_pid},
        :connected,
        data
      ) do
    callback = Keyword.get(opts, :callback)
    do_publish(topic, payload, opts, {:async, caller_pid, callback, from}, data)
  end

  def handle_event({:call, from}, {:manual_ack, ack_type, packet_id, opts}, :connected, data) do
    reason_code = Keyword.get(opts, :reason_code, :success)
    props = Keyword.get(opts, :properties, %{})

    packet =
      case ack_type do
        :puback -> %Puback{packet_id: packet_id, reason_code: reason_code, properties: props}
        :pubrec -> %Pubrec{packet_id: packet_id, reason_code: reason_code, properties: props}
        :pubrel -> %Pubrel{packet_id: packet_id, reason_code: reason_code, properties: props}
        :pubcomp -> %Pubcomp{packet_id: packet_id, reason_code: reason_code, properties: props}
      end

    case send_packet(data, packet) do
      :ok ->
        data =
          if ack_type == :pubcomp do
            {_status, inflight} = Inflight.complete_incoming_qos2(data.inflight, packet_id)
            %{data | inflight: inflight}
          else
            data
          end

        {:keep_state, data, [{:reply, from, :ok} | keep_alive_action(data)]}

      {:error, reason} ->
        {:keep_state_and_data, [{:reply, from, {:error, reason}}]}

      {:transport_error, reason} ->
        handle_transport_error(reason, data, [{:reply, from, {:error, reason}}])
    end
  end

  def handle_event({:call, from}, {:subscribe, subs, opts}, :connected, data) do
    props = Keyword.get(opts, :properties, %{})
    normalized = Enum.map(subs, &normalize_subscription/1)

    with {:ok, pid, inflight1} <- Inflight.allocate_packet_id(data.inflight),
         packet = %Subscribe{packet_id: pid, subscriptions: normalized, properties: props},
         :ok <- send_packet(data, packet) do
      inflight2 = Inflight.track_control(inflight1, pid, :subscribe, from, normalized)
      {:keep_state, %{data | inflight: inflight2}, keep_alive_action(data)}
    else
      {:transport_error, reason} ->
        handle_transport_error(reason, data, [{:reply, from, {:error, reason}}])

      {:error, reason} ->
        {:keep_state_and_data, [{:reply, from, {:error, reason}}]}
    end
  end

  def handle_event({:call, from}, {:unsubscribe, filters, opts}, :connected, data) do
    props = Keyword.get(opts, :properties, %{})

    with {:ok, pid, inflight1} <- Inflight.allocate_packet_id(data.inflight),
         packet = %Unsubscribe{packet_id: pid, topic_filters: filters, properties: props},
         :ok <- send_packet(data, packet) do
      inflight2 = Inflight.track_control(inflight1, pid, :unsubscribe, from, filters)
      {:keep_state, %{data | inflight: inflight2}, keep_alive_action(data)}
    else
      {:transport_error, reason} ->
        handle_transport_error(reason, data, [{:reply, from, {:error, reason}}])

      {:error, reason} ->
        {:keep_state_and_data, [{:reply, from, {:error, reason}}]}
    end
  end

  def handle_event({:call, from}, {:auth, reason_code, props}, state, data)
      when state in [:connecting, :connected] do
    if data.protocol_version != :"5.0" do
      {:keep_state_and_data, [{:reply, from, {:error, :auth_unsupported_in_v311}}]}
    else
      packet = %Auth{reason_code: reason_code, properties: props}

      case send_packet(data, packet) do
        :ok ->
          Telemetry.execute(
            [:ex_mqtt, :auth, :sent],
            %{count: 1},
            telemetry_meta(data, %{reason_code: reason_code})
          )

          actions = if state == :connected, do: keep_alive_action(data), else: []
          {:keep_state_and_data, [{:reply, from, :ok} | actions]}

        {:transport_error, reason} ->
          handle_transport_error(reason, data, [{:reply, from, {:error, reason}}])

        {:error, reason} ->
          {:keep_state_and_data, [{:reply, from, {:error, reason}}]}
      end
    end
  end

  def handle_event({:call, from}, :ping, :connected, %{ping_from: pending})
      when not is_nil(pending) do
    {:keep_state_and_data, [{:reply, from, {:error, :ping_in_progress}}]}
  end

  def handle_event({:call, from}, :ping, :connected, data) do
    case send_packet(data, %Pingreq{}) do
      :ok ->
        {:keep_state, %{data | ping_from: from},
         [
           {{:timeout, :ping_timeout}, data.connect_timeout, :pong_timeout}
           | keep_alive_action(data)
         ]}

      {:transport_error, reason} ->
        handle_transport_error(reason, data, [{:reply, from, {:error, reason}}])

      {:error, reason} ->
        {:keep_state_and_data, [{:reply, from, {:error, reason}}]}
    end
  end

  def handle_event({:call, from}, {:disconnect, opts}, :connected, data) do
    reason_code = Keyword.get(opts, :reason_code, :normal_disconnection)
    props = Keyword.get(opts, :properties, %{})
    _ = send_packet(data, %Disconnect{reason_code: reason_code, properties: props})
    ping_reply = maybe_reply(data.ping_from, {:error, :disconnected})
    data = close_socket(%{data | reconnect: false, ping_from: nil})
    {data, inflight_actions} = drain_inflight_on_disconnect(data, true)
    data = notify_disconnect(data, reason_code)

    {:next_state, :disconnected, data,
     [cancel_keep_alive(), cancel_ping_timeout(), cancel_retry_timer(), {:reply, from, :ok}] ++
       ping_reply ++ inflight_actions}
  end

  def handle_event({:call, from}, {:disconnect, _opts}, _state, data) do
    connect_reply = maybe_reply(data.connect_from, {:error, :disconnected})
    ping_reply = maybe_reply(data.ping_from, {:error, :disconnected})
    data = close_socket(%{data | reconnect: false, connect_from: nil, ping_from: nil})
    {data, inflight_actions} = drain_inflight_on_disconnect(data, true)

    {:next_state, :disconnected, data,
     [
       {{:timeout, :reconnect}, :cancel},
       {{:timeout, :connect_timeout}, :cancel},
       cancel_retry_timer(),
       {:reply, from, :ok}
     ] ++ connect_reply ++ ping_reply ++ inflight_actions}
  end

  def handle_event({:call, from}, _req, state, _data) when state != :connected do
    {:keep_state_and_data, [{:reply, from, {:error, :not_connected}}]}
  end

  # ---- Timeouts ----

  def handle_event({:timeout, :connect_timeout}, :connack_timeout, :connecting, data) do
    reply_actions = maybe_reply(data.connect_from, {:error, :connect_timeout})
    data = close_socket(%{data | connect_from: nil})
    data = notify_disconnect(data, :connect_timeout)
    {data, reconnect_actions} = maybe_schedule_reconnect(data)
    {:next_state, :disconnected, data, reply_actions ++ reconnect_actions}
  end

  def handle_event({:timeout, :keep_alive}, :ping, :connected, data) do
    case send_packet(data, %Pingreq{}) do
      :ok ->
        {:keep_state_and_data,
         [
           {{:timeout, :ping_timeout}, data.connect_timeout, :pong_timeout}
           | keep_alive_action(data)
         ]}

      {:transport_error, reason} ->
        handle_transport_error(reason, data, [])

      {:error, _reason} ->
        :keep_state_and_data
    end
  end

  def handle_event({:timeout, :ping_timeout}, :pong_timeout, :connected, data) do
    reply_actions = maybe_reply(data.ping_from, {:error, :ping_timeout})
    handle_transport_error(:ping_timeout, %{data | ping_from: nil}, reply_actions)
  end

  def handle_event(
        {:timeout, :inflight_retry},
        :retry,
        :connected,
        %{retry_interval: interval} = data
      )
      when is_integer(interval) and interval > 0 do
    {retries, inflight} = Inflight.take_expired_for_retry(data.inflight, interval)

    Enum.each(retries, fn {pkt, entry} ->
      if send_packet(data, pkt) == :ok do
        emit_publish_retry(data, pkt, entry, :retry_interval)
      end
    end)

    {:keep_state, %{data | inflight: inflight}, retry_timer_action(data)}
  end

  # ---- Transport Messages ----

  def handle_event(:info, msg, state, %{socket: socket} = data)
      when state in [:connecting, :connected] and not is_nil(socket) do
    case data.transport.parse_message(socket, msg) do
      {:data, chunk} ->
        process_incoming_bytes(state, %{data | buffer: data.buffer <> chunk})

      {:data, chunk, new_socket} ->
        process_incoming_bytes(state, %{data | socket: new_socket, buffer: data.buffer <> chunk})

      {:continue, new_socket} ->
        case data.transport.setopts(new_socket, active: :once) do
          :ok ->
            {:keep_state, %{data | socket: new_socket}}

          {:error, reason} ->
            handle_transport_error(reason, %{data | socket: new_socket}, [])
        end

      :closed ->
        handle_transport_error(:closed, data, [])

      {:error, reason} ->
        handle_transport_error(reason, data, [])

      :unknown ->
        :keep_state_and_data
    end
  end

  def handle_event(:info, _msg, _state, _data) do
    :keep_state_and_data
  end

  @impl :gen_statem
  def terminate(_reason, _state, data) do
    _ = close_socket(data)
    :ok
  end

  # ---- Publish Helper (Sync & Async) ----

  defp do_publish(topic, payload, opts, mode, data) do
    qos = Keyword.get(opts, :qos, 0)
    retain = Keyword.get(opts, :retain, false)
    props = Keyword.get(opts, :properties, %{})
    publish_ref = Keyword.get(opts, :publish_ref)

    {wire_topic, wire_props, next_topic_alias} = maybe_apply_outbound_alias(data, topic, props)

    case qos do
      0 ->
        packet = %Publish{
          topic: wire_topic,
          payload: payload,
          qos: 0,
          retain: retain,
          properties: wire_props
        }

        from = extract_call_from(mode)

        case send_packet(data, packet) do
          :ok ->
            emit_publish_sent(data, topic, wire_topic, 0, payload, nil, publish_ref)

            {:keep_state, %{data | topic_alias: next_topic_alias},
             [{:reply, from, :ok} | keep_alive_action(data)]}

          {:transport_error, reason} ->
            handle_transport_error(reason, data, [{:reply, from, {:error, reason}}])

          {:error, reason} ->
            {:keep_state, data, [{:reply, from, {:error, reason}}]}
        end

      q when q in [1, 2] ->
        ack_target =
          case mode do
            {:sync, from} -> {:sync, from}
            {:async, caller_pid, callback, _from} -> {:async, caller_pid, callback}
          end

        with {:ok, pid, inflight1} <- Inflight.allocate_packet_id(data.inflight),
             stored_packet = %Publish{
               topic: topic,
               payload: payload,
               qos: q,
               retain: retain,
               packet_id: pid,
               properties: Map.delete(props, :topic_alias)
             },
             wire_packet = %Publish{
               topic: wire_topic,
               payload: payload,
               qos: q,
               retain: retain,
               packet_id: pid,
               properties: wire_props
             },
             {:ok, inflight2} <-
               Inflight.track_outgoing_publish(
                 inflight1,
                 stored_packet,
                 ack_target,
                 publish_ref: publish_ref
               ),
             :ok <- send_packet(data, wire_packet) do
          emit_publish_sent(data, topic, wire_topic, q, payload, pid, publish_ref)

          reply_actions =
            case mode do
              {:sync, _from} -> []
              {:async, _caller_pid, _cb, from} -> [{:reply, from, {:ok, pid}}]
            end

          {:keep_state, %{data | inflight: inflight2, topic_alias: next_topic_alias},
           reply_actions ++ keep_alive_action(data)}
        else
          {:transport_error, reason} ->
            handle_transport_error(reason, data, [
              {:reply, extract_call_from(mode), {:error, reason}}
            ])

          {:error, reason} ->
            {:keep_state, data, [{:reply, extract_call_from(mode), {:error, reason}}]}
        end

      _ ->
        {:keep_state, data, [{:reply, extract_call_from(mode), {:error, :invalid_qos}}]}
    end
  end

  defp extract_call_from({:sync, from}), do: from
  defp extract_call_from({:async, _pid, _cb, from}), do: from

  # ---- Connection & Packet Processing Internals ----

  defp do_connect(data) do
    Telemetry.execute(
      [:ex_mqtt, :connection, :connect, :start],
      %{system_time: System.system_time()},
      telemetry_meta(data)
    )

    case data.transport.connect(data.transport_opts) do
      {:ok, socket} ->
        data = %{data | socket: socket, buffer: <<>>}

        connect_packet = %Connect{
          client_id: data.client_id,
          clean_start: data.clean_start,
          keep_alive: data.keep_alive,
          username: data.username,
          password: Secret.unwrap(data.password),
          will: data.will,
          properties: data.connect_properties
        }

        with :ok <- send_packet(data, connect_packet),
             :ok <- data.transport.setopts(socket, active: :once) do
          {:next_state, :connecting, data,
           [{{:timeout, :connect_timeout}, data.connect_timeout, :connack_timeout}]}
        else
          {:transport_error, reason} ->
            handle_connect_failure(reason, data)

          {:error, reason} ->
            handle_connect_failure(reason, data)
        end

      {:error, reason} ->
        handle_connect_failure(reason, data)
    end
  end

  defp handle_connect_failure(reason, data) do
    # If caller is waiting on explicit connect/2 and multiple endpoints exist, try failover immediately
    if not is_nil(data.connect_from) and length(data.endpoints) > 1 and
         data.endpoint_index + 1 < length(data.endpoints) do
      data = close_socket(data)
      do_connect(advance_endpoint(data))
    else
      reply_actions = maybe_reply(data.connect_from, {:error, reason})
      data = close_socket(%{data | connect_from: nil})
      data = notify_disconnect(data, reason)
      {data, reconnect_actions} = maybe_schedule_reconnect(data)
      {:next_state, :disconnected, data, reply_actions ++ reconnect_actions}
    end
  end

  defp process_incoming_bytes(state, data) do
    if byte_size(data.buffer) > data.max_buffer_bytes do
      if Telemetry.raw_frame_enabled?() and data.buffer != <<>> do
        Telemetry.raw_frame(:rx, capture_transport(data), data.buffer, data.telemetry_context,
          redacted?: true
        )
      end

      handle_transport_error({:protocol_error, :buffer_overflow}, %{data | buffer: <<>>}, [])
    else
      case Protocol.decode_all(data.buffer, data.protocol_version) do
        {:ok, packets, rest} ->
          if Telemetry.raw_frame_enabled?(), do: capture_incoming(data.buffer, data)
          data = %{data | buffer: rest}

          case dispatch_packets(packets, state, data, []) do
            {:next_state, new_state, new_data, actions} ->
              if new_state in [:connecting, :connected] and not is_nil(new_data.socket) do
                case new_data.transport.setopts(new_data.socket, active: :once) do
                  :ok ->
                    {:next_state, new_state, new_data, actions}

                  {:error, reason} ->
                    handle_transport_error(reason, new_data, actions)
                end
              else
                {:next_state, new_state, new_data, actions}
              end

            {:keep_state, new_data, actions} ->
              if not is_nil(new_data.socket) do
                case new_data.transport.setopts(new_data.socket, active: :once) do
                  :ok ->
                    {:keep_state, new_data, actions}

                  {:error, reason} ->
                    handle_transport_error(reason, new_data, actions)
                end
              else
                {:keep_state, new_data, actions}
              end
          end

        {:error, reason} ->
          if Telemetry.raw_frame_enabled?() and data.buffer != <<>> do
            Telemetry.raw_frame(:rx, capture_transport(data), data.buffer, data.telemetry_context,
              redacted?: true
            )
          end

          handle_transport_error({:protocol_error, reason}, data, [])
      end
    end
  end

  defp resolve_max_buffer_bytes(val, _max_pkt) when is_integer(val) and val > 0, do: val

  defp resolve_max_buffer_bytes(nil, max_pkt) when is_integer(max_pkt) and max_pkt > 0,
    do: max_pkt

  defp resolve_max_buffer_bytes(_val, _max_pkt), do: @default_max_buffer_bytes

  defp capture_incoming(buffer, data) do
    case ExMqtt.Protocol.Types.deframe(buffer) do
      {:ok, _type, _flags, _body, rest} ->
        bytes = binary_part(buffer, 0, byte_size(buffer) - byte_size(rest))
        Telemetry.raw_frame(:rx, capture_transport(data), bytes, data.telemetry_context)
        capture_incoming(rest, data)

      _ ->
        :ok
    end
  end

  defp capture_transport(%{transport: ExMqtt.Transport.TLS}), do: :tls
  defp capture_transport(%{socket: %ExMqtt.Transport.WebSocket{raw_mod: :ssl}}), do: :tls
  defp capture_transport(_data), do: :tcp

  defp dispatch_packets([], state, data, actions) do
    {:next_state, state, data, Enum.reverse(actions)}
  end

  defp dispatch_packets([packet | rest], state, data, actions) do
    Telemetry.execute(
      [:ex_mqtt, :packet, :received],
      %{count: 1},
      telemetry_meta(data, %{packet_type: packet_name(packet)})
    )

    case handle_packet(packet, state, data) do
      {:next_state, :disconnected, new_data, new_actions} ->
        {:next_state, :disconnected, new_data, Enum.reverse(actions) ++ new_actions}

      {:next_state, new_state, new_data, new_actions} ->
        dispatch_packets(rest, new_state, new_data, Enum.reverse(new_actions) ++ actions)

      {:keep_state, new_data, new_actions} ->
        dispatch_packets(rest, state, new_data, Enum.reverse(new_actions) ++ actions)
    end
  end

  # ---- Packet Handlers ----

  defp handle_packet(%Connack{reason_code: :success} = connack, :connecting, data) do
    props = connack.properties

    effective_keep_alive = Map.get(props, :server_keep_alive, data.keep_alive)
    assigned_id = Map.get(props, :assigned_client_identifier, data.client_id)
    max_packet_size = Map.get(props, :maximum_packet_size)
    server_topic_alias_max = Map.get(props, :topic_alias_maximum, 0)

    inflight =
      case Map.get(props, :receive_maximum) do
        rm when is_integer(rm) and rm >= 1 -> Inflight.set_receive_maximum(data.inflight, rm)
        _ -> data.inflight
      end

    {dropped_outgoing, dropped_ctrl_callers, inflight, subs, resubscribe_list, outcome} =
      if connack.session_present do
        {[], [], inflight, data.subscriptions, [], :resumed}
      else
        {dropped_out, ctrl_callers, cleared} = Inflight.clear_session(inflight)

        if data.auto_resubscribe and map_size(data.subscriptions) > 0 do
          {dropped_out, ctrl_callers, cleared, data.subscriptions, Map.values(data.subscriptions),
           :new_session}
        else
          {dropped_out, ctrl_callers, cleared, %{}, [], :new_session}
        end
      end

    {resend_pairs, inflight} =
      if connack.session_present do
        Inflight.mark_all_for_resend(inflight)
      else
        {[], inflight}
      end

    inflight_retained = Inflight.outgoing_count(inflight)
    inflight_dropped = length(dropped_outgoing)
    connect_from = data.connect_from

    data = %{
      data
      | client_id: assigned_id,
        effective_keep_alive: effective_keep_alive,
        max_packet_size: max_packet_size,
        server_properties: props,
        inflight: inflight,
        subscriptions: subs,
        topic_alias: TopicAlias.reset(data.topic_alias, server_topic_alias_max),
        connect_from: nil,
        reconnect_attempts: 0
    }

    Telemetry.execute(
      [:ex_mqtt, :connection, :connected],
      %{
        count: 1,
        inflight_retained: inflight_retained,
        inflight_dropped: inflight_dropped
      },
      telemetry_meta(data, %{
        session_present: connack.session_present,
        outcome: outcome
      })
    )

    dropped_actions =
      Enum.flat_map(dropped_outgoing, fn entry ->
        finalize_outgoing(data, entry, :session_lost, nil, nil)
      end)

    Enum.each(resend_pairs, fn {pkt, entry} ->
      if send_packet(data, pkt) == :ok do
        emit_publish_retry(data, pkt, entry, :session_resumed)
      end
    end)

    data =
      if resubscribe_list != [] do
        case Inflight.allocate_packet_id(data.inflight) do
          {:ok, pid, inflight1} ->
            pkt = %Subscribe{packet_id: pid, subscriptions: resubscribe_list}

            case send_packet(data, pkt) do
              :ok ->
                inflight2 =
                  Inflight.track_control(inflight1, pid, :subscribe, nil, resubscribe_list)

                %{data | inflight: inflight2}

              _ ->
                data
            end

          _ ->
            data
        end
      else
        data
      end

    data = notify_connect(data, connack)

    ctrl_cancel_replies =
      Enum.map(dropped_ctrl_callers, &{:reply, &1, {:error, :session_lost}})

    connect_reply = maybe_reply(connect_from, {:ok, connack})

    {:next_state, :connected, data,
     [{{:timeout, :connect_timeout}, :cancel} | keep_alive_action(data)] ++
       retry_timer_action(data) ++ connect_reply ++ dropped_actions ++ ctrl_cancel_replies}
  end

  defp handle_packet(%Connack{reason_code: rc}, :connecting, data) do
    reply_actions = maybe_reply(data.connect_from, {:error, {:connack_refused, rc}})
    data = close_socket(%{data | connect_from: nil})
    data = notify_disconnect(data, {:connack_refused, rc})
    {data, reconnect_actions} = maybe_schedule_reconnect(data)

    {:next_state, :disconnected, data,
     [{{:timeout, :connect_timeout}, :cancel} | reply_actions] ++ reconnect_actions}
  end

  defp handle_packet(%Auth{} = auth, state, %{protocol_version: :"5.0"} = data)
       when state in [:connecting, :connected] do
    Telemetry.execute(
      [:ex_mqtt, :auth, :received],
      %{count: 1},
      telemetry_meta(data, %{reason_code: auth.reason_code})
    )

    case notify_auth(data, auth) do
      {:reply, %Auth{} = reply_auth, new_data} ->
        case send_packet(new_data, reply_auth) do
          :ok ->
            Telemetry.execute(
              [:ex_mqtt, :auth, :sent],
              %{count: 1},
              telemetry_meta(new_data, %{reason_code: reply_auth.reason_code})
            )

            actions =
              if state == :connecting do
                [{{:timeout, :connect_timeout}, new_data.connect_timeout, :connack_timeout}]
              else
                keep_alive_action(new_data)
              end

            {:keep_state, new_data, actions}

          {:transport_error, reason} ->
            handle_transport_error(reason, new_data, [])

          {:error, reason} ->
            handle_transport_error(reason, new_data, [])
        end

      {:ok, new_data} ->
        {:keep_state, new_data, []}
    end
  end

  defp handle_packet(%Publish{} = pub, :connected, data) do
    case resolve_inbound_topic(pub, data) do
      {:ok, resolved_pub, data} ->
        handle_inbound_publish(resolved_pub, data)

      {:error, reason} ->
        handle_protocol_disconnect(reason, data)
    end
  end

  defp handle_packet(%Puback{packet_id: pid, reason_code: rc}, :connected, data) do
    case Inflight.ack_puback(data.inflight, pid) do
      {:ok, entry, inflight} ->
        result = if ReasonCode.error?(rc), do: :rejected, else: :acknowledged
        actions = finalize_outgoing(data, entry, result, :puback, rc)
        {:keep_state, %{data | inflight: inflight}, actions}

      {:error, reason} ->
        emit_unexpected_ack(data, :puback, pid, reason, rc)
        {:keep_state, data, []}
    end
  end

  defp handle_packet(%Pubrec{packet_id: pid, reason_code: rc}, :connected, data) do
    error? = ReasonCode.error?(rc)

    case Inflight.ack_pubrec(data.inflight, pid, error?) do
      {:ok, :aborted, entry, inflight} ->
        actions = finalize_outgoing(data, entry, :rejected, :pubrec, rc)
        {:keep_state, %{data | inflight: inflight}, actions}

      {:ok, :send_pubrel, _entry, inflight} ->
        _ = send_packet(data, %Pubrel{packet_id: pid})
        {:keep_state, %{data | inflight: inflight}, []}

      {:error, reason} ->
        emit_unexpected_ack(data, :pubrec, pid, reason, rc)
        {:keep_state, data, []}
    end
  end

  defp handle_packet(%Pubrel{packet_id: pid}, :connected, data) do
    if data.auto_ack do
      {status, inflight} = Inflight.complete_incoming_qos2(data.inflight, pid)

      rc =
        if status == :ok or data.protocol_version == :"3.1.1" do
          :success
        else
          :packet_identifier_not_found
        end

      _ = send_packet(data, %Pubcomp{packet_id: pid, reason_code: rc})
      {:keep_state, %{data | inflight: inflight}, []}
    else
      if is_pid(data.owner) do
        send(data.owner, {:ex_mqtt, self(), {:pubrel, pid}})
      end

      {:keep_state, data, []}
    end
  end

  defp handle_packet(%Pubcomp{packet_id: pid, reason_code: rc}, :connected, data) do
    case Inflight.ack_pubcomp(data.inflight, pid) do
      {:ok, entry, inflight} ->
        result = if ReasonCode.error?(rc), do: :rejected, else: :acknowledged
        actions = finalize_outgoing(data, entry, result, :pubcomp, rc)
        {:keep_state, %{data | inflight: inflight}, actions}

      {:error, reason} ->
        emit_unexpected_ack(data, :pubcomp, pid, reason, rc)
        {:keep_state, data, []}
    end
  end

  defp handle_packet(%Suback{packet_id: pid} = suback, :connected, data) do
    Telemetry.execute(
      [:ex_mqtt, :subscribe, :stop],
      %{count: length(suback.reason_codes)},
      telemetry_meta(data, %{packet_id: pid, reason_codes: suback.reason_codes})
    )

    case Inflight.pop_control(data.inflight, pid, :subscribe) do
      {:ok, %{from: from, payload: requested_subs}, inflight} ->
        subs =
          record_granted_subscriptions(data.subscriptions, requested_subs, suback.reason_codes)

        {:keep_state, %{data | inflight: inflight, subscriptions: subs},
         maybe_reply(from, {:ok, suback})}

      :error ->
        {:keep_state, data, []}
    end
  end

  defp handle_packet(%Unsuback{packet_id: pid} = unsuback, :connected, data) do
    Telemetry.execute(
      [:ex_mqtt, :unsubscribe, :stop],
      %{count: 1},
      telemetry_meta(data, %{packet_id: pid, reason_codes: unsuback.reason_codes})
    )

    case Inflight.pop_control(data.inflight, pid, :unsubscribe) do
      {:ok, %{from: from, payload: filters}, inflight} ->
        subs = Map.drop(data.subscriptions, filters || [])

        {:keep_state, %{data | inflight: inflight, subscriptions: subs},
         [{:reply, from, {:ok, unsuback}}]}

      :error ->
        {:keep_state, data, []}
    end
  end

  defp handle_packet(%Pingresp{}, :connected, data) do
    reply_actions = maybe_reply(data.ping_from, :ok)
    {:keep_state, %{data | ping_from: nil}, [cancel_ping_timeout() | reply_actions]}
  end

  defp handle_packet(%Disconnect{reason_code: rc}, :connected, data) do
    ping_reply = maybe_reply(data.ping_from, {:error, :disconnected})
    data = close_socket(%{data | ping_from: nil})
    {data, inflight_actions} = drain_inflight_on_disconnect(data, false)
    data = notify_disconnect(data, {:server_disconnect, rc})
    {data, reconnect_actions} = maybe_schedule_reconnect(data)

    {:next_state, :disconnected, data,
     [cancel_keep_alive(), cancel_ping_timeout(), cancel_retry_timer()] ++
       ping_reply ++ inflight_actions ++ reconnect_actions}
  end

  defp handle_packet(_unexpected, _state, data) do
    handle_protocol_disconnect(:protocol_error, data)
  end

  # ---- Single Outgoing Publish Finalizer (Telemetry + Caller Notification) ----

  defp finalize_outgoing(data, entry, result, ack_type, reason_code) do
    duration = System.monotonic_time() - entry.first_sent_at

    Telemetry.execute(
      [:ex_mqtt, :publish, :stop],
      %{duration: duration, retry_count: entry.retry_count},
      telemetry_meta(data, %{
        packet_id: entry.packet_id,
        qos: entry.qos,
        result: result,
        reason_code: reason_code,
        ack_type: ack_type,
        publish_ref: entry.publish_ref
      })
    )

    notify_outgoing_caller(entry.ack_target, result, ack_type, entry.packet_id, reason_code)
  end

  defp notify_outgoing_caller({:sync, from}, :acknowledged, _ack_type, _pid, _rc) do
    [{:reply, from, :ok}]
  end

  defp notify_outgoing_caller({:sync, from}, :rejected, _ack_type, _pid, rc) do
    [{:reply, from, {:error, rc}}]
  end

  defp notify_outgoing_caller({:sync, from}, :session_lost, _ack_type, _pid, _rc) do
    [{:reply, from, {:error, :session_lost}}]
  end

  defp notify_outgoing_caller({:async, _caller_pid, cb}, :acknowledged, _ack_type, pid, _rc)
       when is_function(cb, 1) do
    cb.({:ok, pid})
    []
  end

  defp notify_outgoing_caller({:async, _caller_pid, cb}, :rejected, _ack_type, pid, rc)
       when is_function(cb, 1) do
    cb.({:error, pid, rc})
    []
  end

  defp notify_outgoing_caller({:async, _caller_pid, cb}, :session_lost, _ack_type, pid, _rc)
       when is_function(cb, 1) do
    cb.({:error, pid, :session_lost})
    []
  end

  defp notify_outgoing_caller({:async, caller_pid, nil}, :session_lost, _ack_type, pid, _rc)
       when is_pid(caller_pid) do
    send(caller_pid, {:ex_mqtt, self(), {:publish_failed, pid, :session_lost}})
    []
  end

  defp notify_outgoing_caller({:async, caller_pid, nil}, _result, ack_type, pid, rc)
       when is_pid(caller_pid) do
    send(caller_pid, {:ex_mqtt, self(), {ack_type, pid, rc}})
    []
  end

  defp notify_outgoing_caller(_, _result, _ack_type, _pid, _rc), do: []

  # ---- Outbound & Inbound Topic Alias Helpers ----

  defp maybe_apply_outbound_alias(
         %{protocol_version: :"5.0", auto_topic_alias: true, topic_alias: ta},
         topic,
         props
       ) do
    TopicAlias.apply_outbound(ta, topic, props)
  end

  defp maybe_apply_outbound_alias(%{topic_alias: ta}, topic, props) do
    {topic, props, ta}
  end

  defp resolve_inbound_topic(%Publish{} = pub, %{protocol_version: :"3.1.1"} = data) do
    {:ok, pub, data}
  end

  defp resolve_inbound_topic(%Publish{topic: topic, properties: props} = pub, data) do
    case TopicAlias.resolve_inbound(data.topic_alias, topic, Map.get(props, :topic_alias)) do
      {:ok, resolved_topic, ta} ->
        {:ok, %{pub | topic: resolved_topic}, %{data | topic_alias: ta}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp handle_inbound_publish(%Publish{qos: 0} = pub, data) do
    data = notify_message(data, pub)
    {:keep_state, data, []}
  end

  defp handle_inbound_publish(%Publish{qos: 1, packet_id: pid} = pub, data) do
    data = notify_message(data, pub)

    if data.auto_ack do
      _ = send_packet(data, %Puback{packet_id: pid})
    end

    {:keep_state, data, []}
  end

  defp handle_inbound_publish(%Publish{qos: 2, packet_id: pid} = pub, data) do
    case Inflight.track_incoming_qos2(data.inflight, pid) do
      {:new, inflight} ->
        data = notify_message(%{data | inflight: inflight}, pub)

        if data.auto_ack do
          _ = send_packet(data, %Pubrec{packet_id: pid})
        end

        {:keep_state, data, []}

      {:duplicate, inflight} ->
        if data.auto_ack do
          _ = send_packet(data, %Pubrec{packet_id: pid})
        end

        {:keep_state, %{data | inflight: inflight}, []}
    end
  end

  # ---- Send & Error Helpers ----

  defp send_packet(data, packet) do
    with {:ok, iodata} <- Protocol.encode(packet, data.protocol_version),
         :ok <- check_max_packet_size(iodata, data.max_packet_size) do
      case data.transport.send(data.socket, iodata) do
        :ok ->
          if Telemetry.raw_frame_enabled?() do
            Telemetry.raw_frame(:tx, capture_transport(data), iodata, data.telemetry_context)
          end

          Telemetry.execute(
            [:ex_mqtt, :packet, :sent],
            %{bytes: IO.iodata_length(iodata)},
            telemetry_meta(data, %{packet_type: packet_name(packet)})
          )

          :ok

        {:error, reason} ->
          {:transport_error, reason}
      end
    end
  end

  defp check_max_packet_size(_iodata, nil), do: :ok

  defp check_max_packet_size(iodata, max) do
    if IO.iodata_length(iodata) <= max do
      :ok
    else
      {:error, :packet_too_large}
    end
  end

  defp handle_protocol_disconnect(reason, data) do
    if data.protocol_version == :"5.0" and not is_nil(data.socket) do
      _ = send_packet(data, %Disconnect{reason_code: reason})
    end

    ping_reply = maybe_reply(data.ping_from, {:error, :disconnected})
    data = close_socket(%{data | ping_from: nil})
    {data, inflight_actions} = drain_inflight_on_disconnect(data, false)
    data = notify_disconnect(data, reason)
    {data, reconnect_actions} = maybe_schedule_reconnect(data)

    {:next_state, :disconnected, data,
     [cancel_keep_alive(), cancel_ping_timeout(), cancel_retry_timer()] ++
       ping_reply ++ inflight_actions ++ reconnect_actions}
  end

  defp handle_transport_error(reason, data, extra_actions) do
    connect_reply = maybe_reply(data.connect_from, {:error, reason})
    ping_reply = maybe_reply(data.ping_from, {:error, reason})
    data = close_socket(%{data | connect_from: nil, ping_from: nil})
    {data, inflight_actions} = drain_inflight_on_disconnect(data, false)
    data = notify_disconnect(data, reason)
    {data, reconnect_actions} = maybe_schedule_reconnect(data)

    {:next_state, :disconnected, data,
     [
       cancel_keep_alive(),
       cancel_ping_timeout(),
       cancel_retry_timer(),
       {{:timeout, :connect_timeout}, :cancel}
     ] ++ connect_reply ++ ping_reply ++ inflight_actions ++ extra_actions ++ reconnect_actions}
  end

  defp drain_inflight_on_disconnect(data, force_clear?) do
    if force_clear? or not data.reconnect or data.clean_start do
      {dropped_outgoing, ctrl_callers, cleared_inflight} = Inflight.clear_session(data.inflight)
      data = %{data | inflight: cleared_inflight}

      outgoing_actions =
        Enum.flat_map(dropped_outgoing, fn entry ->
          finalize_outgoing(data, entry, :session_lost, nil, nil)
        end)

      control_actions = Enum.map(ctrl_callers, &{:reply, &1, {:error, :disconnected}})
      {data, outgoing_actions ++ control_actions}
    else
      {ctrl_callers, updated_inflight} = Inflight.clear_control(data.inflight)
      control_actions = Enum.map(ctrl_callers, &{:reply, &1, {:error, :disconnected}})
      {%{data | inflight: updated_inflight}, control_actions}
    end
  end

  defp close_socket(%{socket: nil} = data), do: data

  defp close_socket(%{socket: socket, transport: transport} = data) do
    _ = transport.close(socket)
    %{data | socket: nil, buffer: <<>>}
  end

  # ---- Notifications ----

  defp notify_message(data, pub) do
    Telemetry.execute(
      [:ex_mqtt, :publish, :received],
      %{payload_bytes: byte_size(pub.payload)},
      telemetry_meta(data, %{topic: pub.topic, qos: pub.qos})
    )

    do_notify_message(data, pub)
  end

  defp do_notify_message(%{handler_mod: nil, owner: owner} = data, pub) when is_pid(owner) do
    send(owner, {:ex_mqtt, self(), {:publish, pub}})
    data
  end

  defp do_notify_message(%{handler_mod: mod, handler_state: st} = data, pub)
       when not is_nil(mod) do
    {:ok, new_st} = mod.handle_message(pub, st)
    %{data | handler_state: new_st}
  end

  defp do_notify_message(data, _pub), do: data

  defp notify_connect(%{handler_mod: nil, owner: owner} = data, connack) when is_pid(owner) do
    send(owner, {:ex_mqtt, self(), {:connected, connack}})
    data
  end

  defp notify_connect(%{handler_mod: mod, handler_state: st} = data, connack)
       when not is_nil(mod) do
    {:ok, new_st} = mod.handle_connect(connack, st)
    %{data | handler_state: new_st}
  end

  defp notify_connect(data, _connack), do: data

  defp notify_disconnect(data, reason) do
    Telemetry.execute(
      [:ex_mqtt, :connection, :disconnected],
      %{count: 1, inflight_retained: Inflight.outgoing_count(data.inflight)},
      telemetry_meta(data, %{reason: reason})
    )

    do_notify_disconnect(data, reason)
  end

  defp do_notify_disconnect(%{handler_mod: nil, owner: owner} = data, reason)
       when is_pid(owner) do
    send(owner, {:ex_mqtt, self(), {:disconnected, reason}})
    data
  end

  defp do_notify_disconnect(%{handler_mod: mod, handler_state: st} = data, reason)
       when not is_nil(mod) do
    {:ok, new_st} = mod.handle_disconnect(reason, st)
    %{data | handler_state: new_st}
  end

  defp do_notify_disconnect(data, _reason), do: data

  defp notify_auth(%{handler_mod: nil, owner: owner} = data, auth) when is_pid(owner) do
    send(owner, {:ex_mqtt, self(), {:auth, auth}})
    {:ok, data}
  end

  defp notify_auth(%{handler_mod: mod, handler_state: st} = data, auth) when not is_nil(mod) do
    case mod.handle_auth(auth, st) do
      {:reply, %Auth{} = reply_auth, new_st} ->
        {:reply, reply_auth, %{data | handler_state: new_st}}

      {:ok, new_st} ->
        {:ok, %{data | handler_state: new_st}}
    end
  end

  defp notify_auth(data, _auth), do: {:ok, data}

  # ---- Multi-broker Failover Helpers ----

  @transport_opt_whitelist [:connect_timeout, :socket_opts, :ssl_opts, :headers, :subprotocol]

  @doc false
  def build_endpoints(opts) do
    base_transport = Keyword.get(opts, :transport, TCP)
    shared_transport_opts = Keyword.take(opts, @transport_opt_whitelist)

    list =
      cond do
        is_list(opts[:uris]) and opts[:uris] != [] ->
          Enum.map(opts[:uris], fn uri_str ->
            parsed = MqttURI.parse!(uri_str)
            uri_transport_opts = Keyword.drop(parsed, [:username, :password])
            merged = Keyword.merge(shared_transport_opts, uri_transport_opts)

            %{
              host: Keyword.fetch!(merged, :host),
              port: Keyword.fetch!(merged, :port),
              transport: Keyword.get(merged, :transport, TCP),
              transport_opts: merged,
              username: Keyword.get(parsed, :username),
              password: Secret.wrap(Keyword.get(parsed, :password))
            }
          end)

        is_list(opts[:hosts]) and opts[:hosts] != [] ->
          extra_base_opts = Keyword.take(opts, [:transport, :tls, :path])

          Enum.map(opts[:hosts], fn {h, p} ->
            merged =
              shared_transport_opts
              |> Keyword.merge(extra_base_opts)
              |> Keyword.merge(host: h, port: p)

            %{
              host: h,
              port: p,
              transport: base_transport,
              transport_opts: merged,
              username: nil,
              password: nil
            }
          end)

        true ->
          host = Keyword.fetch!(opts, :host)
          port = Keyword.get(opts, :port, default_port(base_transport, opts))
          extra_base_opts = Keyword.take(opts, [:transport, :tls, :path])

          merged =
            shared_transport_opts
            |> Keyword.merge(extra_base_opts)
            |> Keyword.merge(host: host, port: port)

          [
            %{
              host: host,
              port: port,
              transport: base_transport,
              transport_opts: merged,
              username: nil,
              password: nil
            }
          ]
      end

    if Keyword.get(opts, :shuffle_hosts, false) do
      Enum.shuffle(list)
    else
      list
    end
  end

  defp advance_endpoint(%{endpoints: endpoints, endpoint_index: idx} = data) do
    next_idx = rem(idx + 1, length(endpoints))
    ep = Enum.at(endpoints, next_idx)

    %{
      data
      | endpoint_index: next_idx,
        host: ep.host,
        port: ep.port,
        transport: ep.transport,
        transport_opts: ep.transport_opts,
        username: ep.username || data.username,
        password: ep.password || data.password
    }
  end

  # ---- Subscription Tracking ----

  defp record_granted_subscriptions(subs, requested, reason_codes) when is_list(requested) do
    requested
    |> Enum.zip(reason_codes)
    |> Enum.reduce(subs, fn {%Subscription{topic_filter: tf} = sub, rc}, acc ->
      if ReasonCode.error?(rc) do
        acc
      else
        Map.put(acc, tf, sub)
      end
    end)
  end

  defp record_granted_subscriptions(subs, _requested, _reason_codes), do: subs

  # ---- Utility Helpers ----

  defp keep_alive_action(%{effective_keep_alive: ka}) when is_integer(ka) and ka > 0 do
    [{{:timeout, :keep_alive}, ka * 1_000, :ping}]
  end

  defp keep_alive_action(_), do: []

  defp retry_timer_action(%{retry_interval: ms}) when is_integer(ms) and ms > 0 do
    [{{:timeout, :inflight_retry}, ms, :retry}]
  end

  defp retry_timer_action(_), do: []

  defp cancel_keep_alive, do: {{:timeout, :keep_alive}, :cancel}
  defp cancel_ping_timeout, do: {{:timeout, :ping_timeout}, :cancel}
  defp cancel_retry_timer, do: {{:timeout, :inflight_retry}, :cancel}

  defp maybe_schedule_reconnect(%{reconnect: true} = data) do
    shift = min(data.reconnect_attempts, 10)
    delay = min(data.reconnect_interval * Bitwise.bsl(1, shift), data.reconnect_max_interval)
    attempt = data.reconnect_attempts + 1

    Telemetry.execute(
      [:ex_mqtt, :connection, :reconnect, :scheduled],
      %{delay_ms: delay, attempt: attempt},
      telemetry_meta(data)
    )

    {%{data | reconnect_attempts: attempt}, [{{:timeout, :reconnect}, delay, :retry}]}
  end

  defp maybe_schedule_reconnect(data), do: {data, []}

  defp emit_publish_sent(data, topic, wire_topic, qos, payload, packet_id, publish_ref) do
    Telemetry.execute(
      [:ex_mqtt, :publish, :sent],
      %{payload_bytes: byte_size(payload)},
      telemetry_meta(data, %{
        topic: topic,
        qos: qos,
        packet_id: packet_id,
        publish_ref: publish_ref,
        compressed: wire_topic == ""
      })
    )
  end

  defp emit_publish_retry(data, pkt, entry, reason) do
    Telemetry.execute(
      [:ex_mqtt, :publish, :retry],
      %{retry_count: entry.retry_count},
      telemetry_meta(data, %{
        packet_id: entry.packet_id,
        qos: entry.qos,
        packet_type: packet_name(pkt),
        reason: reason,
        publish_ref: entry.publish_ref
      })
    )
  end

  defp emit_unexpected_ack(data, ack_type, packet_id, reason, reason_code) do
    Telemetry.execute(
      [:ex_mqtt, :ack, :unexpected],
      %{count: 1},
      telemetry_meta(data, %{
        packet_id: packet_id,
        ack_type: ack_type,
        reason: reason,
        reason_code: reason_code
      })
    )
  end

  defp telemetry_meta(data, extra \\ %{}) do
    native =
      Map.merge(
        %{
          client_id: data.client_id,
          host: data.host,
          port: data.port,
          transport: data.transport,
          protocol_version: data.protocol_version
        },
        extra
      )

    Telemetry.merge_context(data.telemetry_context, native)
  end

  defp packet_name(%mod{}) do
    mod |> Module.split() |> List.last() |> String.downcase() |> String.to_atom()
  end

  defp maybe_reply(nil, _reply), do: []
  defp maybe_reply(from, reply), do: [{:reply, from, reply}]

  defp default_port(ExMqtt.Transport.TLS, _opts), do: 8883

  defp default_port(ExMqtt.Transport.WebSocket, opts) do
    if Keyword.get(opts, :tls, false), do: 443, else: 80
  end

  defp default_port(_, _opts), do: 1883

  defp generate_client_id do
    "ex_mqtt_" <> (:crypto.strong_rand_bytes(8) |> Base.encode16(case: :lower))
  end

  defp normalize_will(nil), do: nil
  defp normalize_will(%Will{} = will), do: will
  defp normalize_will(opts) when is_list(opts), do: struct!(Will, opts)
  defp normalize_will(opts) when is_map(opts), do: struct!(Will, opts)

  defp normalize_subscription(%Subscription{} = sub), do: sub
  defp normalize_subscription(topic) when is_binary(topic), do: %Subscription{topic_filter: topic}

  defp normalize_subscription({topic, qos}) when is_binary(topic) and qos in [0, 1, 2] do
    %Subscription{topic_filter: topic, qos: qos}
  end

  defp normalize_subscription({topic, opts}) when is_binary(topic) and is_list(opts) do
    struct!(Subscription, [{:topic_filter, topic} | opts])
  end
end
