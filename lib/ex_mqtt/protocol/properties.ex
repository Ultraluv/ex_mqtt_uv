defmodule ExMqtt.Protocol.Properties do
  @moduledoc """
  MQTT 5.0 Properties serialization, deserialization, value-range validation,
  and per-packet allowlist validation.
  """

  alias ExMqtt.Protocol.{Types, Varint}

  # Property definitions: {id, key, type, repeatable?}
  @definitions [
    {0x01, :payload_format_indicator, :byte, false},
    {0x02, :message_expiry_interval, :u32, false},
    {0x03, :content_type, :utf8, false},
    {0x08, :response_topic, :utf8, false},
    {0x09, :correlation_data, :binary, false},
    {0x0B, :subscription_identifier, :varint, true},
    {0x11, :session_expiry_interval, :u32, false},
    {0x12, :assigned_client_identifier, :utf8, false},
    {0x13, :server_keep_alive, :u16, false},
    {0x15, :authentication_method, :utf8, false},
    {0x16, :authentication_data, :binary, false},
    {0x17, :request_problem_information, :byte, false},
    {0x18, :will_delay_interval, :u32, false},
    {0x19, :request_response_information, :byte, false},
    {0x1A, :response_information, :utf8, false},
    {0x1C, :server_reference, :utf8, false},
    {0x1F, :reason_string, :utf8, false},
    {0x21, :receive_maximum, :u16, false},
    {0x22, :topic_alias_maximum, :u16, false},
    {0x23, :topic_alias, :u16, false},
    {0x24, :maximum_qos, :byte, false},
    {0x25, :retain_available, :byte, false},
    {0x26, :user_property, :utf8_pair, true},
    {0x27, :maximum_packet_size, :u32, false},
    {0x28, :wildcard_subscription_available, :byte, false},
    {0x29, :subscription_identifier_available, :byte, false},
    {0x2A, :shared_subscription_available, :byte, false}
  ]

  @by_id Map.new(@definitions, fn {id, key, type, rep} -> {id, {key, type, rep}} end)
  @by_key Map.new(@definitions, fn {id, key, type, rep} -> {key, {id, type, rep}} end)

  @allowed_properties %{
    connect: [
      :session_expiry_interval,
      :receive_maximum,
      :maximum_packet_size,
      :topic_alias_maximum,
      :request_response_information,
      :request_problem_information,
      :user_property,
      :authentication_method,
      :authentication_data
    ],
    connack: [
      :session_expiry_interval,
      :receive_maximum,
      :maximum_qos,
      :retain_available,
      :maximum_packet_size,
      :assigned_client_identifier,
      :topic_alias_maximum,
      :reason_string,
      :user_property,
      :wildcard_subscription_available,
      :subscription_identifier_available,
      :shared_subscription_available,
      :server_keep_alive,
      :response_information,
      :server_reference,
      :authentication_method,
      :authentication_data
    ],
    will: [
      :will_delay_interval,
      :payload_format_indicator,
      :message_expiry_interval,
      :content_type,
      :response_topic,
      :correlation_data,
      :user_property
    ],
    publish: [
      :payload_format_indicator,
      :message_expiry_interval,
      :topic_alias,
      :response_topic,
      :correlation_data,
      :user_property,
      :subscription_identifier,
      :content_type
    ],
    puback: [:reason_string, :user_property],
    pubrec: [:reason_string, :user_property],
    pubrel: [:reason_string, :user_property],
    pubcomp: [:reason_string, :user_property],
    subscribe: [:subscription_identifier, :user_property],
    suback: [:reason_string, :user_property],
    unsubscribe: [:user_property],
    unsuback: [:reason_string, :user_property],
    disconnect: [
      :session_expiry_interval,
      :reason_string,
      :user_property,
      :server_reference
    ],
    auth: [
      :authentication_method,
      :authentication_data,
      :reason_string,
      :user_property
    ]
  }

  @doc """
  Encodes a map of properties for the given `context` (e.g. `:connect`, `:publish`, `:will`)
  prefixed by its Variable Byte Integer property length.
  """
  @spec encode(map(), atom()) :: {:ok, iodata()} | {:error, term()}
  def encode(props, _context) when props == %{} or is_nil(props) do
    {:ok, <<0>>}
  end

  def encode(props, context) when is_map(props) do
    allowed = Map.get(@allowed_properties, context, [])

    with {:ok, body} <- encode_entries(Map.to_list(props), allowed, []),
         {:ok, len_bin} <- Varint.encode(IO.iodata_length(body)) do
      {:ok, [len_bin, body]}
    end
  end

  defp encode_entries([], _allowed, acc), do: {:ok, Enum.reverse(acc)}

  defp encode_entries([{key, value} | rest], allowed, acc) do
    cond do
      key not in allowed ->
        {:error, {:property_not_allowed, key}}

      true ->
        case Map.fetch(@by_key, key) do
          {:ok, {id, type, repeatable?}} ->
            with {:ok, encoded} <- encode_value(id, key, type, repeatable?, value) do
              encode_entries(rest, allowed, [encoded | acc])
            end

          :error ->
            {:error, {:unknown_property, key}}
        end
    end
  end

  defp encode_value(id, :user_property, :utf8_pair, true, pairs) when is_list(pairs) do
    Enum.reduce_while(pairs, {:ok, []}, fn
      {k, v}, {:ok, acc} ->
        with {:ok, ek} <- Types.encode_string(k),
             {:ok, ev} <- Types.encode_string(v) do
          {:cont, {:ok, [[<<id::8>>, ek, ev] | acc]}}
        else
          err -> {:halt, err}
        end

      other, _ ->
        {:halt, {:error, {:invalid_user_property, other}}}
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      err -> err
    end
  end

  defp encode_value(id, :subscription_identifier, :varint, true, values) when is_list(values) do
    Enum.reduce_while(values, {:ok, []}, fn val, {:ok, acc} ->
      if is_integer(val) and val >= 1 and val <= 268_435_455 do
        {:ok, encoded} = Varint.encode(val)
        {:cont, {:ok, [[<<id::8>>, encoded] | acc]}}
      else
        {:halt, {:error, {:invalid_property_value, :subscription_identifier, val}}}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      err -> err
    end
  end

  defp encode_value(id, :subscription_identifier, :varint, true, val) when is_integer(val) do
    encode_value(id, :subscription_identifier, :varint, true, [val])
  end

  defp encode_value(id, _key, :byte, false, val) when is_boolean(val) do
    {:ok, <<id::8, Types.bool_to_bit(val)::8>>}
  end

  defp encode_value(id, key, :byte, false, val)
       when is_integer(val) and val >= 0 and val <= 255 do
    with :ok <- validate_prop_value(key, val) do
      {:ok, <<id::8, val::8>>}
    end
  end

  defp encode_value(id, key, :u16, false, val)
       when is_integer(val) and val >= 0 and val <= 65_535 do
    with :ok <- validate_prop_value(key, val) do
      {:ok, <<id::8, val::16-big>>}
    end
  end

  defp encode_value(id, key, :u32, false, val)
       when is_integer(val) and val >= 0 and val <= 4_294_967_295 do
    with :ok <- validate_prop_value(key, val) do
      {:ok, <<id::8, val::32-big>>}
    end
  end

  defp encode_value(id, _key, :utf8, false, val) do
    with {:ok, encoded} <- Types.encode_string(val) do
      {:ok, [<<id::8>>, encoded]}
    end
  end

  defp encode_value(id, _key, :binary, false, val) do
    with {:ok, encoded} <- Types.encode_binary(val) do
      {:ok, [<<id::8>>, encoded]}
    end
  end

  defp encode_value(_id, key, _type, _rep, val) do
    {:error, {:invalid_property_value, key, val}}
  end

  @binary_flag_props [
    :payload_format_indicator,
    :request_problem_information,
    :request_response_information,
    :maximum_qos,
    :retain_available,
    :wildcard_subscription_available,
    :subscription_identifier_available,
    :shared_subscription_available
  ]

  @nonzero_int_props [
    :receive_maximum,
    :topic_alias,
    :maximum_packet_size
  ]

  defp validate_prop_value(key, val) when key in @binary_flag_props and val not in [0, 1] do
    {:error, {:invalid_property_value, key, val}}
  end

  defp validate_prop_value(key, 0) when key in @nonzero_int_props do
    {:error, {:invalid_property_value, key, 0}}
  end

  defp validate_prop_value(_key, _val), do: :ok

  @doc """
  Decodes an MQTT 5.0 Properties section from the front of `binary`.
  """
  @spec decode(binary(), atom()) :: {:ok, map(), binary()} | {:error, term()}
  def decode(binary, context) when is_binary(binary) do
    allowed = Map.get(@allowed_properties, context, [])

    case Varint.decode(binary) do
      {:ok, 0, rest} ->
        {:ok, %{}, rest}

      {:ok, prop_len, rest} when byte_size(rest) >= prop_len ->
        <<prop_bin::binary-size(^prop_len), after_props::binary>> = rest

        with {:ok, props} <- decode_loop(prop_bin, allowed, %{}) do
          {:ok, finalize_props(props), after_props}
        end

      {:ok, _prop_len, _rest} ->
        {:error, :malformed_properties}

      :incomplete ->
        {:error, :malformed_properties}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp decode_loop(<<>>, _allowed, acc), do: {:ok, acc}

  defp decode_loop(<<id::8, rest::binary>>, allowed, acc) do
    case Map.fetch(@by_id, id) do
      {:ok, {key, type, repeatable?}} ->
        cond do
          key not in allowed ->
            {:error, {:property_not_allowed, key}}

          not repeatable? and Map.has_key?(acc, key) ->
            {:error, {:duplicate_property, key}}

          true ->
            with {:ok, value, rest2} <- decode_value(type, rest),
                 :ok <- validate_prop_value(key, value) do
              acc2 =
                if repeatable? do
                  Map.update(acc, key, [value], &[value | &1])
                else
                  Map.put(acc, key, value)
                end

              decode_loop(rest2, allowed, acc2)
            end
        end

      :error ->
        {:error, {:unknown_property_id, id}}
    end
  end

  defp decode_value(:byte, <<val::8, rest::binary>>), do: {:ok, val, rest}
  defp decode_value(:u16, <<val::16-big, rest::binary>>), do: {:ok, val, rest}
  defp decode_value(:u32, <<val::32-big, rest::binary>>), do: {:ok, val, rest}
  defp decode_value(:utf8, bin), do: Types.decode_string(bin)
  defp decode_value(:binary, bin), do: Types.decode_binary(bin)

  defp decode_value(:varint, bin) do
    case Varint.decode(bin) do
      {:ok, val, rest} when val >= 1 -> {:ok, val, rest}
      {:ok, 0, _rest} -> {:error, :invalid_subscription_identifier}
      _ -> {:error, :malformed_properties}
    end
  end

  defp decode_value(:utf8_pair, bin) do
    with {:ok, k, rest1} <- Types.decode_string(bin),
         {:ok, v, rest2} <- Types.decode_string(rest1) do
      {:ok, {k, v}, rest2}
    end
  end

  defp decode_value(_, _), do: {:error, :malformed_properties}

  defp finalize_props(props) do
    props
    |> maybe_reverse(:user_property)
    |> maybe_reverse(:subscription_identifier)
  end

  defp maybe_reverse(props, key) do
    case Map.fetch(props, key) do
      {:ok, list} -> Map.put(props, key, Enum.reverse(list))
      :error -> props
    end
  end
end
