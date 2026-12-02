defmodule ExMqtt.StateTest do
  use ExUnit.Case, async: true

  alias ExMqtt.Protocol.Packet.{Publish, Pubrel}
  alias ExMqtt.State.{Inflight, TopicAlias}

  describe "Inflight QoS state machine" do
    test "QoS 1 lifecycle and Receive Maximum enforcement" do
      state = Inflight.new(receive_maximum: 2)

      {:ok, id1, state} = Inflight.allocate_packet_id(state)
      {:ok, id2, state} = Inflight.allocate_packet_id(state)
      assert {id1, id2} == {1, 2}

      pub1 = %Publish{topic: "a", payload: "1", qos: 1, packet_id: id1}
      pub2 = %Publish{topic: "b", payload: "2", qos: 1, packet_id: id2}

      {:ok, state} = Inflight.track_outgoing_publish(state, pub1, nil)
      {:ok, state} = Inflight.track_outgoing_publish(state, pub2, nil)
      assert Inflight.full?(state)

      {:ok, id3, state} = Inflight.allocate_packet_id(state)
      pub3 = %Publish{topic: "c", payload: "3", qos: 1, packet_id: id3}

      assert {:error, :receive_maximum_exceeded} =
               Inflight.track_outgoing_publish(state, pub3, nil)

      assert {:ok, %{packet_id: ^id1}, state} = Inflight.ack_puback(state, id1)
      refute Inflight.full?(state)
      assert {:error, :not_found} = Inflight.ack_puback(state, id1)
    end

    test "QoS 2 outgoing lifecycle and session resend ordering" do
      state = Inflight.new()
      {:ok, id1, state} = Inflight.allocate_packet_id(state)
      {:ok, id2, state} = Inflight.allocate_packet_id(state)

      pub1 = %Publish{topic: "t1", payload: "p1", qos: 2, packet_id: id1}
      pub2 = %Publish{topic: "t2", payload: "p2", qos: 1, packet_id: id2}

      {:ok, state} = Inflight.track_outgoing_publish(state, pub1, nil)
      {:ok, state} = Inflight.track_outgoing_publish(state, pub2, nil)

      # Receive PUBREC for id1 -> transitions to pubcomp_pending with PUBREL stored
      assert {:ok, :send_pubrel, _entry, state} = Inflight.ack_pubrec(state, id1, false)
      # Illegal PUBACK on a QoS 2 entry
      assert {:error, :illegal_state} = Inflight.ack_puback(state, id1)

      # On session resumption, id1 resends PUBREL and id2 resends PUBLISH with dup: true
      assert [%Pubrel{packet_id: ^id1}, %Publish{packet_id: ^id2, dup: true}] =
               Inflight.packets_to_resend(state)

      assert {:ok, _entry, state} = Inflight.ack_pubcomp(state, id1)
      assert Inflight.outgoing_count(state) == 1
    end

    test "QoS 2 incoming deduplication" do
      state = Inflight.new()
      assert {:new, state} = Inflight.track_incoming_qos2(state, 55)
      assert {:duplicate, state} = Inflight.track_incoming_qos2(state, 55)
      assert {:ok, state} = Inflight.complete_incoming_qos2(state, 55)
      assert {:not_found, _state} = Inflight.complete_incoming_qos2(state, 55)
    end

    test "enforces min(max_inflight, receive_maximum) and finds expired entries for retry" do
      state =
        Inflight.new(max_inflight: 3)
        |> Inflight.set_receive_maximum(2)

      assert Inflight.effective_limit(state) == 2

      {:ok, id1, state} = Inflight.allocate_packet_id(state)
      pub1 = %Publish{topic: "r/1", payload: "p", qos: 1, packet_id: id1}
      {:ok, state} = Inflight.track_outgoing_publish(state, pub1, nil)

      now = System.monotonic_time(:millisecond)
      assert {[], state} = Inflight.take_expired_for_retry(state, 5_000, now)

      assert {[{%Publish{packet_id: ^id1, dup: true}, %{retry_count: 1}}], _state} =
               Inflight.take_expired_for_retry(state, 5_000, now + 5_001)
    end
  end

  describe "TopicAlias" do
    test "registers and resolves inbound aliases" do
      ta = TopicAlias.new(2, 0)

      assert {:ok, "sensors/a", ta} = TopicAlias.resolve_inbound(ta, "sensors/a", 1)
      assert {:ok, "sensors/a", ta} = TopicAlias.resolve_inbound(ta, "", 1)
      assert {:error, :topic_alias_invalid} = TopicAlias.resolve_inbound(ta, "", 2)
      assert {:error, :topic_alias_invalid} = TopicAlias.resolve_inbound(ta, "sensors/c", 3)
      assert {:error, :topic_alias_invalid} = TopicAlias.resolve_inbound(ta, "", nil)
    end

    test "assigns and compresses outbound aliases up to outbound_max" do
      ta = TopicAlias.new(0, 2)

      # First publish of "a/b" registers alias 1 with full topic
      assert {"a/b", %{topic_alias: 1}, ta} = TopicAlias.apply_outbound(ta, "a/b", %{})
      # Second publish of "a/b" compresses topic to ""
      assert {"", %{topic_alias: 1}, ta} = TopicAlias.apply_outbound(ta, "a/b", %{})
      # First publish of "c/d" registers alias 2
      assert {"c/d", %{topic_alias: 2}, ta} = TopicAlias.apply_outbound(ta, "c/d", %{})
      # Exceeding outbound_max (2) falls back to full topic without alias
      assert {"e/f", %{}, _ta} = TopicAlias.apply_outbound(ta, "e/f", %{})
    end
  end
end
