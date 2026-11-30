defmodule ExMqtt.Protocol.Codec do
  @moduledoc """
  Behaviour implemented by each MQTT protocol version codec (`V311`, `V5`).
  """

  alias ExMqtt.Protocol.Packet

  @callback version() :: :"3.1.1" | :"5.0"
  @callback protocol_level() :: 4 | 5
  @callback encode(Packet.t()) :: {:ok, iodata()} | {:error, term()}
  @callback decode_packet(
              packet_type :: non_neg_integer(),
              flags :: non_neg_integer(),
              body :: binary()
            ) :: {:ok, Packet.t()} | {:error, term()}
end
