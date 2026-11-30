defmodule ExMqtt.Protocol.ReasonCode do
  @moduledoc """
  MQTT 3.1.1 Return Codes and MQTT 5.0 Reason Codes bidirectional mapping.
  """

  # ---- MQTT 3.1.1 CONNACK Return Codes ----
  @v311_connack_codes %{
    0x00 => :success,
    0x01 => :unacceptable_protocol_version,
    0x02 => :identifier_rejected,
    0x03 => :server_unavailable,
    0x04 => :bad_user_name_or_password,
    0x05 => :not_authorized
  }

  @v311_connack_atoms Map.new(@v311_connack_codes, fn {k, v} -> {v, k} end)

  # ---- MQTT 3.1.1 SUBACK Return Codes ----
  @v311_suback_codes %{
    0x00 => :granted_qos_0,
    0x01 => :granted_qos_1,
    0x02 => :granted_qos_2,
    0x80 => :unspecified_error
  }

  @v311_suback_atoms Map.new(@v311_suback_codes, fn {k, v} -> {v, k} end)

  # ---- MQTT 5.0 Reason Codes ----
  @v5_codes %{
    0x00 => :success,
    0x01 => :granted_qos_1,
    0x02 => :granted_qos_2,
    0x04 => :disconnect_with_will_message,
    0x10 => :no_matching_subscribers,
    0x11 => :no_subscription_existed,
    0x18 => :continue_authentication,
    0x19 => :re_authenticate,
    0x80 => :unspecified_error,
    0x81 => :malformed_packet,
    0x82 => :protocol_error,
    0x83 => :implementation_specific_error,
    0x84 => :unsupported_protocol_version,
    0x85 => :client_identifier_not_valid,
    0x86 => :bad_user_name_or_password,
    0x87 => :not_authorized,
    0x88 => :server_unavailable,
    0x89 => :server_busy,
    0x8A => :banned,
    0x8B => :server_shutting_down,
    0x8C => :bad_authentication_method,
    0x8D => :keep_alive_timeout,
    0x8E => :session_taken_over,
    0x8F => :topic_filter_invalid,
    0x90 => :topic_name_invalid,
    0x91 => :packet_identifier_in_use,
    0x92 => :packet_identifier_not_found,
    0x93 => :receive_maximum_exceeded,
    0x94 => :topic_alias_invalid,
    0x95 => :packet_too_large,
    0x96 => :message_rate_too_high,
    0x97 => :quota_exceeded,
    0x98 => :administrative_action,
    0x99 => :payload_format_invalid,
    0x9A => :retain_not_supported,
    0x9B => :qos_not_supported,
    0x9C => :use_another_server,
    0x9D => :server_moved,
    0x9E => :shared_subscriptions_not_supported,
    0x9F => :connection_rate_exceeded,
    0xA0 => :maximum_connect_time,
    0xA1 => :subscription_identifiers_not_supported,
    0xA2 => :wildcard_subscriptions_not_supported
  }

  @v5_atoms @v5_codes
            |> Map.new(fn {k, v} -> {v, k} end)
            |> Map.merge(%{
              normal_disconnection: 0x00,
              granted_qos_0: 0x00
            })

  @doc "Decodes a MQTT 3.1.1 CONNACK return code byte."
  @spec decode_v311_connack(byte()) :: {:ok, atom()} | {:error, {:unknown_reason_code, byte()}}
  def decode_v311_connack(byte) do
    case Map.fetch(@v311_connack_codes, byte) do
      {:ok, atom} -> {:ok, atom}
      :error -> {:error, {:unknown_reason_code, byte}}
    end
  end

  @doc "Encodes a MQTT 3.1.1 CONNACK return code atom or byte."
  @spec encode_v311_connack(atom() | byte()) :: {:ok, byte()} | {:error, term()}
  def encode_v311_connack(byte) when is_integer(byte) and byte in 0..5, do: {:ok, byte}

  def encode_v311_connack(atom) when is_atom(atom) do
    case Map.fetch(@v311_connack_atoms, atom) do
      {:ok, byte} -> {:ok, byte}
      :error -> {:error, {:invalid_reason_code, atom}}
    end
  end

  def encode_v311_connack(other), do: {:error, {:invalid_reason_code, other}}

  @doc "Decodes a MQTT 3.1.1 SUBACK return code byte."
  @spec decode_v311_suback(byte()) :: {:ok, atom()} | {:error, {:unknown_reason_code, byte()}}
  def decode_v311_suback(byte) do
    case Map.fetch(@v311_suback_codes, byte) do
      {:ok, atom} -> {:ok, atom}
      :error -> {:error, {:unknown_reason_code, byte}}
    end
  end

  @doc "Encodes a MQTT 3.1.1 SUBACK return code atom or byte."
  @spec encode_v311_suback(atom() | byte()) :: {:ok, byte()} | {:error, term()}
  def encode_v311_suback(byte) when byte in [0x00, 0x01, 0x02, 0x80], do: {:ok, byte}

  def encode_v311_suback(atom) when is_atom(atom) do
    case Map.fetch(@v311_suback_atoms, atom) do
      {:ok, byte} -> {:ok, byte}
      :error -> {:error, {:invalid_reason_code, atom}}
    end
  end

  def encode_v311_suback(other), do: {:error, {:invalid_reason_code, other}}

  @doc """
  Decodes an MQTT 5.0 Reason Code byte with packet-type-specific meaning for `0x00`.
  """
  @spec decode_v5(byte(), atom()) :: {:ok, atom()} | {:error, {:unknown_reason_code, byte()}}
  def decode_v5(0x00, :disconnect), do: {:ok, :normal_disconnection}
  def decode_v5(0x00, :suback), do: {:ok, :granted_qos_0}

  def decode_v5(byte, _packet_type) do
    case Map.fetch(@v5_codes, byte) do
      {:ok, atom} -> {:ok, atom}
      :error -> {:error, {:unknown_reason_code, byte}}
    end
  end

  @doc "Encodes an MQTT 5.0 Reason Code atom or byte."
  @spec encode_v5(atom() | byte()) :: {:ok, byte()} | {:error, term()}
  def encode_v5(byte) when is_integer(byte) and byte >= 0 and byte <= 0xFF, do: {:ok, byte}

  def encode_v5(atom) when is_atom(atom) do
    case Map.fetch(@v5_atoms, atom) do
      {:ok, byte} -> {:ok, byte}
      :error -> {:error, {:invalid_reason_code, atom}}
    end
  end

  def encode_v5(other), do: {:error, {:invalid_reason_code, other}}

  @doc "Returns true when the reason code represents an error (>= 0x80)."
  @spec error?(atom() | byte()) :: boolean()
  def error?(byte) when is_integer(byte), do: byte >= 0x80
  def error?(:success), do: false
  def error?(:normal_disconnection), do: false
  def error?(:granted_qos_0), do: false
  def error?(:granted_qos_1), do: false
  def error?(:granted_qos_2), do: false
  def error?(:disconnect_with_will_message), do: false
  def error?(:no_matching_subscribers), do: false
  def error?(:no_subscription_existed), do: false
  def error?(:continue_authentication), do: false
  def error?(:re_authenticate), do: false
  def error?(_), do: true
end
