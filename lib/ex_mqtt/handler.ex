defmodule ExMqtt.Handler do
  @moduledoc """
  Callback behaviour for handling incoming MQTT messages, MQTT 5.0 AUTH challenges,
  and connection lifecycle events.

  If you do not provide a `:handler` module in `ExMqtt.start_link/1`, events are
  sent as Erlang messages to the `:owner` process (defaults to the caller of `start_link/1`):

  - `{:ex_mqtt, client_pid, {:publish, %ExMqtt.Protocol.Packet.Publish{}}}`
  - `{:ex_mqtt, client_pid, {:connected, %ExMqtt.Protocol.Packet.Connack{}}}`
  - `{:ex_mqtt, client_pid, {:disconnected, reason}}`
  - `{:ex_mqtt, client_pid, {:auth, %ExMqtt.Protocol.Packet.Auth{}}}`
  """

  alias ExMqtt.Protocol.Packet.{Auth, Connack, Publish}

  @callback init(arg :: term()) :: {:ok, state :: term()}
  @callback handle_message(Publish.t(), state :: term()) :: {:ok, new_state :: term()}
  @callback handle_connect(Connack.t(), state :: term()) :: {:ok, new_state :: term()}
  @callback handle_disconnect(reason :: term(), state :: term()) :: {:ok, new_state :: term()}
  @callback handle_auth(Auth.t(), state :: term()) ::
              {:ok, new_state :: term()} | {:reply, Auth.t(), new_state :: term()}

  @optional_callbacks handle_connect: 2, handle_disconnect: 2, handle_auth: 2

  defmacro __using__(_opts) do
    quote do
      @behaviour ExMqtt.Handler

      @impl true
      def init(arg), do: {:ok, arg}

      @impl true
      def handle_connect(_connack, state), do: {:ok, state}

      @impl true
      def handle_disconnect(_reason, state), do: {:ok, state}

      @impl true
      def handle_auth(_auth, state), do: {:ok, state}

      defoverridable init: 1, handle_connect: 2, handle_disconnect: 2, handle_auth: 2
    end
  end
end
