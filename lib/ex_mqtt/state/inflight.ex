defmodule ExMqtt.State.Inflight do
  @moduledoc """
  Pure functional QoS 1/2 publish state machine and packet identifier manager,
  supporting strict QoS state transitions, dual-limit flow control
  (`min(max_inflight, server_receive_maximum)`), monotonic delivery timing,
  retry counting, and periodic retry scanning.

  ## Outgoing QoS state transitions
  - QoS 1: `:puback_pending` --(recv PUBACK)--> completed & removed
  - QoS 2: `:pubrec_pending` --(recv PUBREC)--> `:pubcomp_pending` --(recv PUBCOMP)--> completed & removed

  ## Incoming QoS 2 state transitions
  - recv PUBLISH (QoS 2) --> `:pubrel_pending` (send PUBREC, deliver message once)
  - recv PUBREL --> completed & removed (send PUBCOMP)
  """

  alias ExMqtt.Protocol.Packet.{Publish, Pubrel}

  @max_packet_id 65_535

  @type outgoing_state :: :puback_pending | :pubrec_pending | :pubcomp_pending

  @type ack_target ::
          {:sync, GenServer.from()}
          | {:async, pid(), (term() -> any()) | nil}
          | nil

  @type outgoing_entry :: %{
          packet_id: 1..65_535,
          qos: 1 | 2,
          state: outgoing_state(),
          packet: Publish.t() | Pubrel.t(),
          ack_target: ack_target(),
          publish_ref: term(),
          first_sent_at: integer(),
          last_sent_at: integer(),
          retry_count: non_neg_integer(),
          seq: non_neg_integer()
        }

  @type control_entry :: %{
          type: :subscribe | :unsubscribe,
          from: GenServer.from() | nil,
          payload: term()
        }

  @type t :: %__MODULE__{
          next_packet_id: 1..65_535,
          next_seq: non_neg_integer(),
          max_inflight: pos_integer(),
          receive_maximum: pos_integer(),
          outgoing: %{optional(1..65_535) => outgoing_entry()},
          incoming_qos2: %{optional(1..65_535) => :pubrel_pending},
          pending_control: %{optional(1..65_535) => control_entry()}
        }

  defstruct next_packet_id: 1,
            next_seq: 1,
            max_inflight: 65_535,
            receive_maximum: 65_535,
            outgoing: %{},
            incoming_qos2: %{},
            pending_control: %{}

  @doc """
  Creates a new inflight state.

  ## Options
  - `:max_inflight` - Client-side maximum concurrent QoS 1/2 publishes (default `65_535`)
  - `:receive_maximum` - Server-advertised Receive Maximum (default `65_535`)
  """
  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    %__MODULE__{
      max_inflight: Keyword.get(opts, :max_inflight, 65_535),
      receive_maximum: Keyword.get(opts, :receive_maximum, 65_535)
    }
  end

  @doc "Returns the effective inflight window `min(max_inflight, receive_maximum)`."
  @spec effective_limit(t()) :: pos_integer()
  def effective_limit(%__MODULE__{max_inflight: local, receive_maximum: server}) do
    min(local, server)
  end

  @doc "Updates the negotiated server `receive_maximum` (MQTT 5.0 CONNACK)."
  @spec set_receive_maximum(t(), pos_integer()) :: t()
  def set_receive_maximum(%__MODULE__{} = state, max) when is_integer(max) and max >= 1 do
    %{state | receive_maximum: max}
  end

  @doc "Returns the number of active outgoing QoS 1/2 publishes."
  @spec outgoing_count(t()) :: non_neg_integer()
  def outgoing_count(%__MODULE__{outgoing: out}), do: map_size(out)

  @doc "Returns true when outgoing inflight count has reached `effective_limit/1`."
  @spec full?(t()) :: boolean()
  def full?(%__MODULE__{outgoing: out} = state), do: map_size(out) >= effective_limit(state)

  @doc "Allocates the next unused Packet Identifier (`1..65_535`)."
  @spec allocate_packet_id(t()) :: {:ok, 1..65_535, t()} | {:error, :no_packet_id_available}
  def allocate_packet_id(%__MODULE__{} = state) do
    do_allocate(state, state.next_packet_id, 0)
  end

  defp do_allocate(_state, _candidate, attempts) when attempts >= @max_packet_id do
    {:error, :no_packet_id_available}
  end

  defp do_allocate(state, candidate, attempts) do
    if in_use?(state, candidate) do
      do_allocate(state, next_id(candidate), attempts + 1)
    else
      {:ok, candidate, %{state | next_packet_id: next_id(candidate)}}
    end
  end

  defp in_use?(state, pid) do
    Map.has_key?(state.outgoing, pid) or Map.has_key?(state.pending_control, pid)
  end

  defp next_id(@max_packet_id), do: 1
  defp next_id(id), do: id + 1

  # ---- Outgoing PUBLISH (QoS 1 / 2) ----

  @doc """
  Tracks a newly sent outgoing QoS 1 or QoS 2 PUBLISH packet.

  Optional `opts`:
  - `:publish_ref` - caller-provided correlation reference echoed in telemetry metadata
  """
  @spec track_outgoing_publish(t(), Publish.t(), ack_target(), keyword()) ::
          {:ok, t()} | {:error, :receive_maximum_exceeded | :packet_id_in_use}
  def track_outgoing_publish(
        %__MODULE__{} = state,
        %Publish{packet_id: pid, qos: qos} = packet,
        ack_target,
        opts \\ []
      )
      when qos in [1, 2] and pid in 1..65_535 do
    cond do
      full?(state) ->
        {:error, :receive_maximum_exceeded}

      Map.has_key?(state.outgoing, pid) ->
        {:error, :packet_id_in_use}

      true ->
        pub_state = if qos == 1, do: :puback_pending, else: :pubrec_pending

        entry = %{
          packet_id: pid,
          qos: qos,
          state: pub_state,
          packet: packet,
          ack_target: ack_target,
          publish_ref: Keyword.get(opts, :publish_ref),
          first_sent_at: System.monotonic_time(),
          last_sent_at: System.monotonic_time(:millisecond),
          retry_count: 0,
          seq: state.next_seq
        }

        {:ok,
         %{
           state
           | outgoing: Map.put(state.outgoing, pid, entry),
             next_seq: state.next_seq + 1
         }}
    end
  end

  @doc "Processes an incoming PUBACK for an outgoing QoS 1 publish."
  @spec ack_puback(t(), 1..65_535) ::
          {:ok, outgoing_entry(), t()} | {:error, :not_found | :illegal_state}
  def ack_puback(%__MODULE__{outgoing: out} = state, pid) do
    case Map.fetch(out, pid) do
      {:ok, %{state: :puback_pending} = entry} ->
        {:ok, entry, maybe_reset_seq(%{state | outgoing: Map.delete(out, pid)})}

      {:ok, _entry} ->
        {:error, :illegal_state}

      :error ->
        {:error, :not_found}
    end
  end

  @doc """
  Processes an incoming PUBREC for an outgoing QoS 2 publish.
  """
  @spec ack_pubrec(t(), 1..65_535, boolean()) ::
          {:ok, :send_pubrel | :aborted, outgoing_entry(), t()}
          | {:error, :not_found | :illegal_state}
  def ack_pubrec(%__MODULE__{outgoing: out} = state, pid, error? \\ false) do
    case Map.fetch(out, pid) do
      {:ok, %{state: :pubrec_pending} = entry} when error? ->
        {:ok, :aborted, entry, maybe_reset_seq(%{state | outgoing: Map.delete(out, pid)})}

      {:ok, %{state: :pubrec_pending} = entry} ->
        updated = %{
          entry
          | state: :pubcomp_pending,
            packet: %Pubrel{packet_id: pid},
            last_sent_at: System.monotonic_time(:millisecond)
        }

        {:ok, :send_pubrel, updated, %{state | outgoing: Map.put(out, pid, updated)}}

      {:ok, _entry} ->
        {:error, :illegal_state}

      :error ->
        {:error, :not_found}
    end
  end

  @doc "Processes an incoming PUBCOMP for an outgoing QoS 2 publish."
  @spec ack_pubcomp(t(), 1..65_535) ::
          {:ok, outgoing_entry(), t()} | {:error, :not_found | :illegal_state}
  def ack_pubcomp(%__MODULE__{outgoing: out} = state, pid) do
    case Map.fetch(out, pid) do
      {:ok, %{state: :pubcomp_pending} = entry} ->
        {:ok, entry, maybe_reset_seq(%{state | outgoing: Map.delete(out, pid)})}

      {:ok, _entry} ->
        {:error, :illegal_state}

      :error ->
        {:error, :not_found}
    end
  end

  # ---- Incoming QoS 2 PUBLISH ----

  @doc "Records an incoming QoS 2 PUBLISH."
  @spec track_incoming_qos2(t(), 1..65_535) :: {:new | :duplicate, t()}
  def track_incoming_qos2(%__MODULE__{incoming_qos2: inc} = state, pid) do
    if Map.has_key?(inc, pid) do
      {:duplicate, state}
    else
      {:new, %{state | incoming_qos2: Map.put(inc, pid, :pubrel_pending)}}
    end
  end

  @doc "Completes an incoming QoS 2 PUBLISH upon receiving PUBREL."
  @spec complete_incoming_qos2(t(), 1..65_535) :: {:ok | :not_found, t()}
  def complete_incoming_qos2(%__MODULE__{incoming_qos2: inc} = state, pid) do
    if Map.has_key?(inc, pid) do
      {:ok, %{state | incoming_qos2: Map.delete(inc, pid)}}
    else
      {:not_found, state}
    end
  end

  # ---- Control packets (SUBSCRIBE / UNSUBSCRIBE) ----

  @doc "Tracks a pending SUBSCRIBE or UNSUBSCRIBE request with its payload."
  @spec track_control(t(), 1..65_535, :subscribe | :unsubscribe, GenServer.from() | nil, term()) ::
          t()
  def track_control(%__MODULE__{pending_control: pc} = state, pid, type, from, payload \\ nil) do
    %{state | pending_control: Map.put(pc, pid, %{type: type, from: from, payload: payload})}
  end

  @doc "Pops a pending SUBSCRIBE or UNSUBSCRIBE request."
  @spec pop_control(t(), 1..65_535, :subscribe | :unsubscribe) ::
          {:ok, control_entry(), t()} | :error
  def pop_control(%__MODULE__{pending_control: pc} = state, pid, expected_type) do
    case Map.fetch(pc, pid) do
      {:ok, %{type: ^expected_type} = entry} ->
        {:ok, entry, %{state | pending_control: Map.delete(pc, pid)}}

      _ ->
        :error
    end
  end

  # ---- Retransmission & Session Resumption ----

  @doc """
  Returns all unacknowledged outgoing packets ordered by original sequence number
  (without mutating retry counters).
  """
  @spec packets_to_resend(t()) :: [Publish.t() | Pubrel.t()]
  def packets_to_resend(%__MODULE__{outgoing: out}) do
    out
    |> Map.values()
    |> Enum.sort_by(& &1.seq)
    |> Enum.map(&mark_dup/1)
  end

  @doc """
  Marks all unacknowledged outgoing entries for retransmission on session resumption
  (`session_present: true`), incrementing `retry_count` and refreshing `last_sent_at`
  while preserving `first_sent_at`.

  Returns `{[{packet, updated_entry}], updated_state}` ordered by sequence number.
  """
  @spec mark_all_for_resend(t(), integer()) ::
          {[{Publish.t() | Pubrel.t(), outgoing_entry()}], t()}
  def mark_all_for_resend(
        %__MODULE__{outgoing: out} = state,
        now \\ System.monotonic_time(:millisecond)
      ) do
    entries = out |> Map.values() |> Enum.sort_by(& &1.seq)
    advance_retries(state, entries, now)
  end

  @doc """
  Finds unacknowledged outgoing entries older than `retry_interval_ms`, increments
  their `retry_count`, refreshes `last_sent_at` (preserving `first_sent_at`), and
  returns `{[{packet, updated_entry}], updated_state}` ordered by sequence number.
  """
  @spec take_expired_for_retry(t(), pos_integer(), integer()) ::
          {[{Publish.t() | Pubrel.t(), outgoing_entry()}], t()}
  def take_expired_for_retry(
        %__MODULE__{outgoing: out} = state,
        retry_interval_ms,
        now \\ System.monotonic_time(:millisecond)
      ) do
    expired_entries =
      out
      |> Map.values()
      |> Enum.filter(fn entry -> now - entry.last_sent_at >= retry_interval_ms end)
      |> Enum.sort_by(& &1.seq)

    advance_retries(state, expired_entries, now)
  end

  @doc """
  Clears all pending SUBSCRIBE/UNSUBSCRIBE control requests while retaining outgoing QoS 1/2
  publishes (used when disconnecting with `reconnect: true` and `clean_start: false`).
  """
  @spec clear_control(t()) :: {[GenServer.from()], t()}
  def clear_control(%__MODULE__{pending_control: pc} = state) do
    ctrl_callers = pc |> Map.values() |> Enum.map(& &1.from) |> Enum.reject(&is_nil/1)
    {ctrl_callers, %{state | pending_control: %{}}}
  end

  @doc """
  Clears all session state (used when broker responds with `session_present: false`).

  Returns `{dropped_outgoing_entries, dropped_control_callers, cleared_state}` where
  `dropped_outgoing_entries` are ordered by original sequence number so the caller
  can emit per-publish `:session_lost` terminal telemetry and notify both sync and
  async callers.
  """
  @spec clear_session(t()) :: {[outgoing_entry()], [GenServer.from()], t()}
  def clear_session(%__MODULE__{outgoing: out, pending_control: pc} = state) do
    dropped_outgoing = out |> Map.values() |> Enum.sort_by(& &1.seq)
    ctrl_callers = pc |> Map.values() |> Enum.map(& &1.from) |> Enum.reject(&is_nil/1)

    {dropped_outgoing, ctrl_callers,
     %{state | outgoing: %{}, incoming_qos2: %{}, pending_control: %{}, next_seq: 1}}
  end

  defp advance_retries(%__MODULE__{outgoing: out} = state, entries, now) do
    {pairs_rev, updated_out} =
      Enum.reduce(entries, {[], out}, fn entry, {acc_pairs, acc_out} ->
        updated = %{
          entry
          | retry_count: entry.retry_count + 1,
            last_sent_at: now
        }

        {[{mark_dup(updated), updated} | acc_pairs], Map.put(acc_out, entry.packet_id, updated)}
      end)

    {Enum.reverse(pairs_rev), %{state | outgoing: updated_out}}
  end

  defp mark_dup(%{packet: %Publish{} = pub}), do: %{pub | dup: true}
  defp mark_dup(%{packet: %Pubrel{} = rel}), do: rel

  defp maybe_reset_seq(%__MODULE__{outgoing: out} = state) when map_size(out) == 0 do
    %{state | next_seq: 1}
  end

  defp maybe_reset_seq(state), do: state
end
