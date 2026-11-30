defmodule ExMqtt.Protocol.V311 do
  @moduledoc """
  MQTT 3.1.1 protocol codec implementing OASIS MQTT 3.1.1 packet encoding and decoding.
  """

  @behaviour ExMqtt.Protocol.Codec

  alias ExMqtt.Protocol.{ReasonCode, Types}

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

  @protocol_name "MQTT"
  @protocol_level 4

  @impl true
  def version, do: :"3.1.1"

  @impl true
  def protocol_level, do: @protocol_level

  # ---- Encoding ----

  @impl true
  def encode(%Connect{} = p) do
    if is_nil(p.username) and not is_nil(p.password) do
      {:error, :password_without_username}
    else
      {will_flag, will_qos, will_retain} =
        case p.will do
          nil -> {0, 0, 0}
          %Will{qos: q, retain: r} -> {1, q, Types.bool_to_bit(r)}
        end

      user_flag = Types.bool_to_bit(not is_nil(p.username))
      pass_flag = Types.bool_to_bit(not is_nil(p.password))
      clean_flag = Types.bool_to_bit(p.clean_start)

      connect_flags =
        <<user_flag::1, pass_flag::1, will_retain::1, will_qos::2, will_flag::1, clean_flag::1,
          0::1>>

      with {:ok, proto_name} <- Types.encode_string(@protocol_name),
           {:ok, client_id} <- Types.encode_string(p.client_id),
           {:ok, will_bin} <- encode_will(p.will),
           {:ok, user_bin} <- encode_optional_string(p.username),
           {:ok, pass_bin} <- encode_optional_binary(p.password) do
        var_header = [proto_name, <<@protocol_level::8>>, connect_flags, <<p.keep_alive::16-big>>]
        payload = [client_id, will_bin, user_bin, pass_bin]
        Types.frame(Types.connect(), 0, [var_header, payload])
      end
    end
  end

  def encode(%Connack{session_present: sp, reason_code: rc}) do
    with {:ok, code} <- ReasonCode.encode_v311_connack(rc) do
      flags_byte = Types.bool_to_bit(sp)
      Types.frame(Types.connack(), 0, <<flags_byte::8, code::8>>)
    end
  end

  def encode(%Publish{qos: qos, topic: topic} = p) when qos in [0, 1, 2] do
    cond do
      topic == "" ->
        {:error, :empty_topic}

      String.contains?(topic, ["+", "#"]) ->
        {:error, :wildcard_in_publish_topic}

      true ->
        dup_bit = if qos == 0, do: 0, else: Types.bool_to_bit(p.dup)
        retain_bit = Types.bool_to_bit(p.retain)
        <<flags::4>> = <<dup_bit::1, qos::2, retain_bit::1>>

        with {:ok, topic_bin} <- Types.encode_string(topic),
             {:ok, pid_bin} <- encode_publish_packet_id(qos, p.packet_id) do
          Types.frame(Types.publish(), flags, [topic_bin, pid_bin, p.payload])
        end
    end
  end

  def encode(%Publish{}), do: {:error, :invalid_qos}

  def encode(%Puback{packet_id: pid}) when pid in 1..65_535 do
    Types.frame(Types.puback(), 0, <<pid::16-big>>)
  end

  def encode(%Pubrec{packet_id: pid}) when pid in 1..65_535 do
    Types.frame(Types.pubrec(), 0, <<pid::16-big>>)
  end

  def encode(%Pubrel{packet_id: pid}) when pid in 1..65_535 do
    Types.frame(Types.pubrel(), 0b0010, <<pid::16-big>>)
  end

  def encode(%Pubcomp{packet_id: pid}) when pid in 1..65_535 do
    Types.frame(Types.pubcomp(), 0, <<pid::16-big>>)
  end

  def encode(%Subscribe{packet_id: pid, subscriptions: subs})
      when pid in 1..65_535 and is_list(subs) and subs != [] do
    with {:ok, payload} <- encode_subscriptions(subs, []) do
      Types.frame(Types.subscribe(), 0b0010, [<<pid::16-big>>, payload])
    end
  end

  def encode(%Subscribe{}), do: {:error, :invalid_subscribe}

  def encode(%Suback{packet_id: pid, reason_codes: codes})
      when pid in 1..65_535 and is_list(codes) and codes != [] do
    with {:ok, bytes} <- encode_suback_codes(codes, []) do
      Types.frame(Types.suback(), 0, [<<pid::16-big>>, bytes])
    end
  end

  def encode(%Unsubscribe{packet_id: pid, topic_filters: filters})
      when pid in 1..65_535 and is_list(filters) and filters != [] do
    with {:ok, payload} <- encode_string_list(filters, []) do
      Types.frame(Types.unsubscribe(), 0b0010, [<<pid::16-big>>, payload])
    end
  end

  def encode(%Unsubscribe{}), do: {:error, :invalid_unsubscribe}

  def encode(%Unsuback{packet_id: pid}) when pid in 1..65_535 do
    Types.frame(Types.unsuback(), 0, <<pid::16-big>>)
  end

  def encode(%Pingreq{}), do: Types.frame(Types.pingreq(), 0, <<>>)
  def encode(%Pingresp{}), do: Types.frame(Types.pingresp(), 0, <<>>)
  def encode(%Disconnect{}), do: Types.frame(Types.disconnect(), 0, <<>>)
  def encode(%Auth{}), do: {:error, :auth_unsupported_in_v311}
  def encode(_), do: {:error, :invalid_packet}

  # ---- Decoding ----

  @impl true
  def decode_packet(1, 0, body) do
    with {:ok, @protocol_name,
          <<@protocol_level::8, flags::binary-size(1), keep_alive::16-big, rest::binary>>} <-
           Types.decode_string(body),
         <<user_f::1, pass_f::1, will_r::1, will_q::2, will_f::1, clean_f::1, 0::1>> <- flags,
         true <- will_q in [0, 1, 2],
         {:ok, client_id, rest1} <- Types.decode_string(rest),
         {:ok, will, rest2} <- decode_will(will_f, will_q, will_r, rest1),
         {:ok, username, rest3} <- decode_optional_string(user_f, rest2),
         {:ok, password, <<>>} <- decode_optional_binary(pass_f, rest3) do
      {:ok,
       %Connect{
         client_id: client_id,
         clean_start: clean_f == 1,
         keep_alive: keep_alive,
         username: username,
         password: password,
         will: will,
         properties: %{}
       }}
    else
      {:error, reason} -> {:error, reason}
      _ -> {:error, :malformed_connect}
    end
  end

  def decode_packet(2, 0, <<0::7, sp::1, code::8>>) do
    with {:ok, reason} <- ReasonCode.decode_v311_connack(code) do
      {:ok, %Connack{session_present: sp == 1, reason_code: reason, properties: %{}}}
    end
  end

  def decode_packet(3, flags, body) do
    <<dup::1, qos::2, retain::1>> = <<flags::4>>

    if qos == 3 do
      {:error, :invalid_qos}
    else
      with {:ok, topic, rest} <- Types.decode_string(body),
           {:ok, packet_id, payload} <- decode_publish_packet_id(qos, rest) do
        {:ok,
         %Publish{
           topic: topic,
           payload: payload,
           qos: qos,
           dup: dup == 1,
           retain: retain == 1,
           packet_id: packet_id,
           properties: %{}
         }}
      end
    end
  end

  def decode_packet(4, 0, <<pid::16-big>>) when pid != 0 do
    {:ok, %Puback{packet_id: pid, reason_code: :success, properties: %{}}}
  end

  def decode_packet(5, 0, <<pid::16-big>>) when pid != 0 do
    {:ok, %Pubrec{packet_id: pid, reason_code: :success, properties: %{}}}
  end

  def decode_packet(6, 0b0010, <<pid::16-big>>) when pid != 0 do
    {:ok, %Pubrel{packet_id: pid, reason_code: :success, properties: %{}}}
  end

  def decode_packet(7, 0, <<pid::16-big>>) when pid != 0 do
    {:ok, %Pubcomp{packet_id: pid, reason_code: :success, properties: %{}}}
  end

  def decode_packet(8, 0b0010, <<pid::16-big, rest::binary>>)
      when pid != 0 and byte_size(rest) > 0 do
    with {:ok, subs} <- decode_subscriptions(rest, []) do
      {:ok, %Subscribe{packet_id: pid, subscriptions: subs, properties: %{}}}
    end
  end

  def decode_packet(9, 0, <<pid::16-big, rest::binary>>) when pid != 0 and byte_size(rest) > 0 do
    with {:ok, codes} <- decode_suback_codes(rest, []) do
      {:ok, %Suback{packet_id: pid, reason_codes: codes, properties: %{}}}
    end
  end

  def decode_packet(10, 0b0010, <<pid::16-big, rest::binary>>)
      when pid != 0 and byte_size(rest) > 0 do
    with {:ok, filters} <- decode_string_list(rest, []) do
      {:ok, %Unsubscribe{packet_id: pid, topic_filters: filters, properties: %{}}}
    end
  end

  def decode_packet(11, 0, <<pid::16-big>>) when pid != 0 do
    {:ok, %Unsuback{packet_id: pid, reason_codes: [], properties: %{}}}
  end

  def decode_packet(12, 0, <<>>), do: {:ok, %Pingreq{}}
  def decode_packet(13, 0, <<>>), do: {:ok, %Pingresp{}}
  def decode_packet(14, 0, <<>>), do: {:ok, %Disconnect{}}
  def decode_packet(15, _flags, _body), do: {:error, :auth_unsupported_in_v311}
  def decode_packet(_type, _flags, _body), do: {:error, :malformed_packet}

  # ---- Helpers ----

  defp encode_will(nil), do: {:ok, <<>>}

  defp encode_will(%Will{topic: topic, payload: payload}) do
    with {:ok, t} <- Types.encode_string(topic),
         {:ok, p} <- Types.encode_binary(payload) do
      {:ok, [t, p]}
    end
  end

  defp decode_will(0, 0, 0, rest), do: {:ok, nil, rest}
  defp decode_will(0, _, _, _rest), do: {:error, :malformed_connect}

  defp decode_will(1, qos, retain, rest) do
    with {:ok, topic, rest1} <- Types.decode_string(rest),
         {:ok, payload, rest2} <- Types.decode_binary(rest1) do
      {:ok, %Will{topic: topic, payload: payload, qos: qos, retain: retain == 1}, rest2}
    end
  end

  defp encode_optional_string(nil), do: {:ok, <<>>}
  defp encode_optional_string(str), do: Types.encode_string(str)

  defp encode_optional_binary(nil), do: {:ok, <<>>}
  defp encode_optional_binary(bin), do: Types.encode_binary(bin)

  defp decode_optional_string(0, rest), do: {:ok, nil, rest}
  defp decode_optional_string(1, rest), do: Types.decode_string(rest)

  defp decode_optional_binary(0, rest), do: {:ok, nil, rest}
  defp decode_optional_binary(1, rest), do: Types.decode_binary(rest)

  defp encode_publish_packet_id(0, _), do: {:ok, <<>>}

  defp encode_publish_packet_id(qos, pid) when qos in [1, 2] and pid in 1..65_535,
    do: {:ok, <<pid::16-big>>}

  defp encode_publish_packet_id(_, _), do: {:error, :invalid_packet_id}

  defp decode_publish_packet_id(0, rest), do: {:ok, nil, rest}

  defp decode_publish_packet_id(_, <<pid::16-big, rest::binary>>) when pid != 0,
    do: {:ok, pid, rest}

  defp decode_publish_packet_id(_, _), do: {:error, :invalid_packet_id}

  defp encode_subscriptions([], acc), do: {:ok, Enum.reverse(acc)}

  defp encode_subscriptions([%Subscription{topic_filter: tf, qos: qos} | rest], acc)
       when qos in [0, 1, 2] do
    with {:ok, encoded_tf} <- Types.encode_string(tf) do
      encode_subscriptions(rest, [[encoded_tf, <<qos::8>>] | acc])
    end
  end

  defp encode_subscriptions(_, _), do: {:error, :invalid_subscription}

  defp decode_subscriptions(<<>>, acc), do: {:ok, Enum.reverse(acc)}

  defp decode_subscriptions(bin, acc) do
    with {:ok, tf, <<0::6, qos::2, rest::binary>>} <- Types.decode_string(bin),
         true <- qos in [0, 1, 2] do
      decode_subscriptions(rest, [%Subscription{topic_filter: tf, qos: qos} | acc])
    else
      {:error, reason} -> {:error, reason}
      _ -> {:error, :malformed_subscribe}
    end
  end

  defp encode_suback_codes([], acc), do: {:ok, Enum.reverse(acc)}

  defp encode_suback_codes([code | rest], acc) do
    with {:ok, byte} <- ReasonCode.encode_v311_suback(code) do
      encode_suback_codes(rest, [<<byte::8>> | acc])
    end
  end

  defp decode_suback_codes(<<>>, acc), do: {:ok, Enum.reverse(acc)}

  defp decode_suback_codes(<<byte::8, rest::binary>>, acc) do
    with {:ok, code} <- ReasonCode.decode_v311_suback(byte) do
      decode_suback_codes(rest, [code | acc])
    end
  end

  defp encode_string_list([], acc), do: {:ok, Enum.reverse(acc)}

  defp encode_string_list([s | rest], acc) do
    with {:ok, enc} <- Types.encode_string(s) do
      encode_string_list(rest, [enc | acc])
    end
  end

  defp decode_string_list(<<>>, acc), do: {:ok, Enum.reverse(acc)}

  defp decode_string_list(bin, acc) do
    with {:ok, s, rest} <- Types.decode_string(bin) do
      decode_string_list(rest, [s | acc])
    end
  end
end
