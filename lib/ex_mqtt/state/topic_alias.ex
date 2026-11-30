defmodule ExMqtt.State.TopicAlias do
  @moduledoc """
  MQTT 5.0 bidirectional Topic Alias table.

  - `inbound` maps broker-assigned alias integers to topic names (bounded by
    the client's `topic_alias_maximum`).
  - `outbound` maps topic names to client-assigned alias integers (bounded by
    the broker's `topic_alias_maximum` received in CONNACK).
  """

  @type t :: %__MODULE__{
          inbound_max: non_neg_integer(),
          outbound_max: non_neg_integer(),
          inbound: %{optional(pos_integer()) => String.t()},
          outbound: %{optional(String.t()) => pos_integer()},
          next_outbound_alias: pos_integer()
        }

  defstruct inbound_max: 0,
            outbound_max: 0,
            inbound: %{},
            outbound: %{},
            next_outbound_alias: 1

  @doc "Creates a fresh TopicAlias table (reset on every new network connection)."
  @spec new(non_neg_integer(), non_neg_integer()) :: t()
  def new(inbound_max \\ 0, outbound_max \\ 0) do
    %__MODULE__{inbound_max: inbound_max, outbound_max: outbound_max}
  end

  @doc "Resets all alias mappings (required by MQTT 5.0 spec on disconnect/reconnect)."
  @spec reset(t(), non_neg_integer()) :: t()
  def reset(%__MODULE__{inbound_max: in_max}, outbound_max \\ 0) do
    new(in_max, outbound_max)
  end

  @doc """
  Resolves an incoming PUBLISH topic and optional `:topic_alias` property.
  """
  @spec resolve_inbound(t(), String.t(), pos_integer() | nil) ::
          {:ok, String.t(), t()} | {:error, :topic_alias_invalid}
  def resolve_inbound(state, topic, nil) when topic != "" do
    {:ok, topic, state}
  end

  def resolve_inbound(_state, "", nil) do
    {:error, :topic_alias_invalid}
  end

  def resolve_inbound(%__MODULE__{inbound_max: max}, _topic, alias_id)
      when not is_integer(alias_id) or alias_id < 1 or alias_id > max do
    {:error, :topic_alias_invalid}
  end

  def resolve_inbound(%__MODULE__{inbound: inbound} = state, "", alias_id) do
    case Map.fetch(inbound, alias_id) do
      {:ok, topic} -> {:ok, topic, state}
      :error -> {:error, :topic_alias_invalid}
    end
  end

  def resolve_inbound(%__MODULE__{inbound: inbound} = state, topic, alias_id) do
    {:ok, topic, %{state | inbound: Map.put(inbound, alias_id, topic)}}
  end

  @doc """
  Applies automatic outbound Topic Alias compression for a PUBLISH packet.

  - If the broker advertised `outbound_max == 0` or the caller already set `:topic_alias`,
    the topic and properties are left unchanged.
  - On first publish of a topic (while `next_outbound_alias <= outbound_max`), registers
    the alias and keeps the full topic name + `topic_alias: alias_id`.
  - On subsequent publishes of that same topic on the same connection, replaces the
    wire topic with `""` and sets `topic_alias: alias_id`.
  """
  @spec apply_outbound(t(), String.t(), map()) :: {String.t(), map(), t()}
  def apply_outbound(%__MODULE__{outbound_max: 0} = state, topic, props) do
    {topic, props, state}
  end

  def apply_outbound(state, "", props), do: {"", props, state}

  def apply_outbound(state, topic, %{topic_alias: _} = props) do
    {topic, props, state}
  end

  def apply_outbound(%__MODULE__{outbound: outbound} = state, topic, props) do
    case Map.fetch(outbound, topic) do
      {:ok, alias_id} ->
        {"", Map.put(props, :topic_alias, alias_id), state}

      :error ->
        if state.next_outbound_alias <= state.outbound_max do
          alias_id = state.next_outbound_alias

          new_state = %{
            state
            | outbound: Map.put(outbound, topic, alias_id),
              next_outbound_alias: alias_id + 1
          }

          {topic, Map.put(props, :topic_alias, alias_id), new_state}
        else
          {topic, props, state}
        end
    end
  end
end
