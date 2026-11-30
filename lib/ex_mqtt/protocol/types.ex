defmodule ExMqtt.Protocol.Types do
  @moduledoc """
  Primitive MQTT wire-format encoding and decoding helpers (UTF-8 strings,
  binary data, fixed headers, and packet type constants).
  """

  alias ExMqtt.Protocol.Varint

  @max_u16 65_535

  # MQTT Control Packet types (high 4 bits of fixed header byte 1)
  @connect 1
  @connack 2
  @publish 3
  @puback 4
  @pubrec 5
  @pubrel 6
  @pubcomp 7
  @subscribe 8
  @suback 9
  @unsubscribe 10
  @unsuback 11
  @pingreq 12
  @pingresp 13
  @disconnect 14
  @auth 15

  def connect, do: @connect
  def connack, do: @connack
  def publish, do: @publish
  def puback, do: @puback
  def pubrec, do: @pubrec
  def pubrel, do: @pubrel
  def pubcomp, do: @pubcomp
  def subscribe, do: @subscribe
  def suback, do: @suback
  def unsubscribe, do: @unsubscribe
  def unsuback, do: @unsuback
  def pingreq, do: @pingreq
  def pingresp, do: @pingresp
  def disconnect, do: @disconnect
  def auth, do: @auth

  @doc """
  Encodes a UTF-8 string with a 2-byte big-endian length prefix.
  Validates UTF-8 and rejects U+0000 null characters per MQTT spec.
  """
  @spec encode_string(binary()) :: {:ok, iodata()} | {:error, atom()}
  def encode_string(str) when is_binary(str) do
    len = byte_size(str)

    cond do
      len > @max_u16 ->
        {:error, :string_too_long}

      not String.valid?(str) ->
        {:error, :invalid_utf8}

      :binary.match(str, <<0>>) != :nomatch ->
        {:error, :null_char_in_string}

      true ->
        {:ok, [<<len::16-big>>, str]}
    end
  end

  def encode_string(_), do: {:error, :invalid_string}

  @doc """
  Decodes a length-prefixed UTF-8 string from `binary`.
  """
  @spec decode_string(binary()) :: {:ok, String.t(), binary()} | {:error, atom()}
  def decode_string(<<len::16-big, str::binary-size(len), rest::binary>>) do
    cond do
      not String.valid?(str) ->
        {:error, :invalid_utf8}

      :binary.match(str, <<0>>) != :nomatch ->
        {:error, :null_char_in_string}

      true ->
        {:ok, str, rest}
    end
  end

  def decode_string(_), do: {:error, :malformed_packet}

  @doc """
  Encodes a length-prefixed binary payload (2-byte big-endian length prefix).
  """
  @spec encode_binary(binary()) :: {:ok, iodata()} | {:error, atom()}
  def encode_binary(bin) when is_binary(bin) do
    len = byte_size(bin)

    if len > @max_u16 do
      {:error, :binary_too_long}
    else
      {:ok, [<<len::16-big>>, bin]}
    end
  end

  def encode_binary(_), do: {:error, :invalid_binary}

  @doc """
  Decodes a length-prefixed binary payload from `binary`.
  """
  @spec decode_binary(binary()) :: {:ok, binary(), binary()} | {:error, atom()}
  def decode_binary(<<len::16-big, data::binary-size(len), rest::binary>>) do
    {:ok, data, rest}
  end

  def decode_binary(_), do: {:error, :malformed_packet}

  @doc """
  Wraps a variable header + payload iodata with the MQTT Fixed Header.
  """
  @spec frame(non_neg_integer(), non_neg_integer(), iodata()) ::
          {:ok, iodata()} | {:error, atom()}
  def frame(packet_type, flags, body) do
    remaining_length = IO.iodata_length(body)

    with {:ok, varint} <- Varint.encode(remaining_length) do
      {:ok, [<<packet_type::4, flags::4>>, varint, body]}
    end
  end

  @doc """
  Extracts one complete MQTT frame `{packet_type, flags, body, rest}` from a TCP stream buffer.
  Returns `:incomplete` when the buffer does not yet contain a full packet.
  """
  @spec deframe(binary()) ::
          {:ok, non_neg_integer(), non_neg_integer(), binary(), binary()}
          | :incomplete
          | {:error, atom()}
  def deframe(<<>>), do: :incomplete

  def deframe(<<packet_type::4, flags::4, rest::binary>>) do
    case Varint.decode(rest) do
      :incomplete ->
        :incomplete

      {:error, reason} ->
        {:error, reason}

      {:ok, remaining_length, after_len} ->
        if byte_size(after_len) < remaining_length do
          :incomplete
        else
          <<body::binary-size(^remaining_length), trailing::binary>> = after_len
          {:ok, packet_type, flags, body, trailing}
        end
    end
  end

  @doc """
  Converts a boolean to `1` or `0`.
  """
  @spec bool_to_bit(boolean()) :: 0 | 1
  def bool_to_bit(true), do: 1
  def bool_to_bit(false), do: 0
end
