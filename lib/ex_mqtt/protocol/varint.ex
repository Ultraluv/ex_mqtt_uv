defmodule ExMqtt.Protocol.Varint do
  @moduledoc """
  MQTT Variable Byte Integer encoding and decoding (1 to 4 bytes, max 268,435,455).
  """

  import Bitwise

  @max_value 268_435_455

  @doc """
  Encodes a non-negative integer (`0..268_435_455`) into a Variable Byte Integer binary.
  """
  @spec encode(non_neg_integer()) :: {:ok, binary()} | {:error, :varint_out_of_range}
  def encode(value) when is_integer(value) and value >= 0 and value <= @max_value do
    {:ok, do_encode(value, <<>>)}
  end

  def encode(_), do: {:error, :varint_out_of_range}

  @doc """
  Same as `encode/1` but returns the binary directly or raises `ArgumentError`.
  """
  @spec encode!(non_neg_integer()) :: binary()
  def encode!(value) do
    case encode(value) do
      {:ok, bin} -> bin
      {:error, reason} -> raise ArgumentError, "invalid varint #{inspect(value)}: #{reason}"
    end
  end

  defp do_encode(value, acc) when value < 128 do
    <<acc::binary, value::8>>
  end

  defp do_encode(value, acc) do
    byte = (value &&& 0x7F) ||| 0x80
    do_encode(value >>> 7, <<acc::binary, byte::8>>)
  end

  @doc """
  Decodes a Variable Byte Integer from the front of `binary`.

  Returns:
  - `{:ok, value, rest}` on success
  - `:incomplete` when more bytes are needed
  - `{:error, :malformed_varint}` when the encoding exceeds 4 bytes
  """
  @spec decode(binary()) ::
          {:ok, non_neg_integer(), binary()} | :incomplete | {:error, :malformed_varint}
  def decode(binary) when is_binary(binary) do
    do_decode(binary, 0, 0)
  end

  defp do_decode(<<>>, _acc, _shift), do: :incomplete

  defp do_decode(<<0::1, 0::7, _rest::binary>>, _acc, shift) when shift > 0 do
    {:error, :malformed_varint}
  end

  defp do_decode(<<0::1, val::7, rest::binary>>, acc, shift) when shift <= 21 do
    {:ok, acc + (val <<< shift), rest}
  end

  defp do_decode(<<1::1, val::7, rest::binary>>, acc, shift) when shift < 21 do
    do_decode(rest, acc + (val <<< shift), shift + 7)
  end

  defp do_decode(<<1::1, _val::7, _rest::binary>>, _acc, 21) do
    {:error, :malformed_varint}
  end
end
