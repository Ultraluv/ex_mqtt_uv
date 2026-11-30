defmodule ExMqtt.Transport do
  @moduledoc """
  Pluggable transport behaviour for BEAM `active: :once` non-blocking socket messaging.
  """

  @type socket :: term()
  @type opts :: keyword()

  @callback connect(opts()) :: {:ok, socket()} | {:error, term()}
  @callback send(socket(), iodata()) :: :ok | {:error, term()}
  @callback setopts(socket(), keyword()) :: :ok | {:error, term()}
  @callback close(socket()) :: :ok
  @callback parse_message(socket(), term()) ::
              {:data, binary()}
              | {:data, binary(), socket()}
              | {:continue, socket()}
              | :closed
              | {:error, term()}
              | :unknown
end
