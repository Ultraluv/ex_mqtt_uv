defmodule ExMqtt.Protocol do
  @moduledoc """
  Unified Sans-I/O protocol entry point dispatching between MQTT 3.1.1 (`V311`)
  and MQTT 5.0 (`V5`) codecs.

  ## Version Selection

  Supported version identifiers (all normalized to `:"3.1.1"` or `:"5.0"`):
  - MQTT 3.1.1: `:"3.1.1"`, `:v311`, `4`, `"3.1.1"`
  - MQTT 5.0:   `:"5.0"`, `:v5`, `5`, `"5.0"`
  """

  alias ExMqtt.Protocol.{Packet, Types, V311, V5}

  @type version :: :"3.1.1" | :"5.0"
  @type version_input :: version() | :v311 | :v5 | 4 | 5 | String.t()

  @doc "Normalizes user-provided protocol version into `:\"3.1.1\"` or `:\"5.0\"`."
  @spec normalize_version(version_input()) ::
          {:ok, version()} | {:error, {:unsupported_version, term()}}
  def normalize_version(v) when v in [:"3.1.1", :v311, 4, "3.1.1"], do: {:ok, :"3.1.1"}
  def normalize_version(v) when v in [:"5.0", :v5, 5, "5.0"], do: {:ok, :"5.0"}
  def normalize_version(other), do: {:error, {:unsupported_version, other}}

  @doc "Same as `normalize_version/1` but raises on unsupported version."
  @spec normalize_version!(version_input()) :: version()
  def normalize_version!(v) do
    case normalize_version(v) do
      {:ok, ver} -> ver
      {:error, reason} -> raise ArgumentError, "invalid MQTT version: #{inspect(reason)}"
    end
  end

  @doc "Returns the codec module for the given normalized protocol version."
  @spec codec_for(version()) :: module()
  def codec_for(:"3.1.1"), do: V311
  def codec_for(:"5.0"), do: V5

  @doc "Encodes an `ExMqtt.Protocol.Packet` struct into iodata for `version`."
  @spec encode(Packet.t(), version_input()) :: {:ok, iodata()} | {:error, term()}
  def encode(packet, version \\ :"5.0") do
    with {:ok, ver} <- normalize_version(version) do
      codec_for(ver).encode(packet)
    end
  end

  @doc "Encodes a packet directly into a flat binary."
  @spec encode_binary(Packet.t(), version_input()) :: {:ok, binary()} | {:error, term()}
  def encode_binary(packet, version \\ :"5.0") do
    with {:ok, iodata} <- encode(packet, version) do
      {:ok, IO.iodata_to_binary(iodata)}
    end
  end

  @doc """
  Decodes a single MQTT packet from the front of `buffer`.

  Returns:
  - `{:ok, packet, rest}` when a complete packet was decoded
  - `:incomplete` when more bytes are needed from the transport
  - `{:error, reason}` when the packet violates the selected protocol version
  """
  @spec decode(binary(), version_input()) ::
          {:ok, Packet.t(), binary()} | :incomplete | {:error, term()}
  def decode(buffer, version \\ :"5.0") when is_binary(buffer) do
    with {:ok, ver} <- normalize_version(version) do
      case Types.deframe(buffer) do
        :incomplete ->
          :incomplete

        {:error, reason} ->
          {:error, reason}

        {:ok, packet_type, flags, body, rest} ->
          case codec_for(ver).decode_packet(packet_type, flags, body) do
            {:ok, packet} -> {:ok, packet, rest}
            {:error, reason} -> {:error, reason}
          end
      end
    end
  end

  @doc """
  Decodes all complete MQTT packets from `buffer`, returning `{:ok, packets, remaining_buffer}`
  or `{:error, reason}` if a malformed packet is encountered.
  """
  @spec decode_all(binary(), version_input()) ::
          {:ok, [Packet.t()], binary()} | {:error, term()}
  def decode_all(buffer, version \\ :"5.0") when is_binary(buffer) do
    with {:ok, ver} <- normalize_version(version) do
      do_decode_all(buffer, codec_for(ver), [])
    end
  end

  defp do_decode_all(buffer, codec, acc) do
    case Types.deframe(buffer) do
      :incomplete ->
        {:ok, Enum.reverse(acc), buffer}

      {:error, reason} ->
        {:error, reason}

      {:ok, packet_type, flags, body, rest} ->
        case codec.decode_packet(packet_type, flags, body) do
          {:ok, packet} -> do_decode_all(rest, codec, [packet | acc])
          {:error, reason} -> {:error, reason}
        end
    end
  end
end
