defmodule ExMqtt.ProtocolTest do
  use ExUnit.Case, async: true

  alias ExMqtt.Protocol
  alias ExMqtt.Protocol.Varint

  alias ExMqtt.Protocol.Packet.{
    Auth,
    Connack,
    Connect,
    Disconnect,
    Pingreq,
    Pingresp,
    Puback,
    Pubcomp,
    Publish,
    Pubrec,
    Pubrel,
    Suback,
    Subscribe,
    Subscription,
    Unsuback,
    Unsubscribe,
    Will
  }

  describe "Varint" do
    test "encodes and decodes boundary values" do
      for val <- [0, 1, 127, 128, 16_383, 16_384, 2_097_151, 2_097_152, 268_435_455] do
        assert {:ok, bin} = Varint.encode(val)
        assert {:ok, ^val, <<>>} = Varint.decode(bin)
      end
    end

    test "rejects out-of-range and malformed varints" do
      assert {:error, :varint_out_of_range} = Varint.encode(-1)
      assert {:error, :varint_out_of_range} = Varint.encode(268_435_456)
      assert :incomplete = Varint.decode(<<0x80>>)
      assert {:error, :malformed_varint} = Varint.decode(<<0x80, 0x00>>)
      assert {:error, :malformed_varint} = Varint.decode(<<0x80, 0x80, 0x80, 0x80>>)
    end
  end

  describe "MQTT 3.1.1 round-trip" do
    test "all control packets encode and decode accurately" do
      packets = [
        %Connect{
          client_id: "c311",
          clean_start: false,
          keep_alive: 30,
          username: "alice",
          password: "secret",
          will: %Will{topic: "status/c311", payload: "offline", qos: 1, retain: true}
        },
        %Connack{session_present: true, reason_code: :success},
        %Connack{session_present: false, reason_code: :not_authorized},
        %Publish{topic: "a/b", payload: "hello", qos: 0, dup: false, retain: true},
        %Publish{topic: "a/b", payload: "qos1", qos: 1, dup: true, retain: false, packet_id: 42},
        %Publish{
          topic: "a/b",
          payload: <<1, 2, 3>>,
          qos: 2,
          dup: false,
          retain: false,
          packet_id: 43
        },
        %Puback{packet_id: 42},
        %Pubrec{packet_id: 43},
        %Pubrel{packet_id: 43},
        %Pubcomp{packet_id: 43},
        %Subscribe{
          packet_id: 100,
          subscriptions: [
            %Subscription{topic_filter: "a/+", qos: 1},
            %Subscription{topic_filter: "b/#", qos: 2}
          ]
        },
        %Suback{
          packet_id: 100,
          reason_codes: [:granted_qos_1, :granted_qos_2, :unspecified_error]
        },
        %Unsubscribe{packet_id: 101, topic_filters: ["a/+", "b/#"]},
        %Unsuback{packet_id: 101},
        %Pingreq{},
        %Pingresp{},
        %Disconnect{}
      ]

      for packet <- packets do
        assert {:ok, bin} = Protocol.encode_binary(packet, :"3.1.1")
        assert {:ok, ^packet, <<>>} = Protocol.decode(bin, :"3.1.1")
      end
    end

    test "rejects MQTT 5.0 AUTH packet in 3.1.1 mode" do
      assert {:error, :auth_unsupported_in_v311} = Protocol.encode(%Auth{}, :"3.1.1")
      assert {:error, :auth_unsupported_in_v311} = Protocol.decode(<<0xF0, 0x00>>, :"3.1.1")
    end
  end

  describe "MQTT 5.0 round-trip" do
    test "all control packets with properties encode and decode accurately" do
      packets = [
        %Connect{
          client_id: "c50",
          clean_start: true,
          keep_alive: 45,
          username: "bob",
          password: "pw",
          will: %Will{
            topic: "will/c50",
            payload: "bye",
            qos: 2,
            retain: true,
            properties: %{
              will_delay_interval: 10,
              payload_format_indicator: 1,
              content_type: "text/plain",
              user_property: [{"env", "prod"}]
            }
          },
          properties: %{
            session_expiry_interval: 3600,
            receive_maximum: 100,
            maximum_packet_size: 65_536,
            topic_alias_maximum: 16,
            user_property: [{"k1", "v1"}, {"k2", "v2"}]
          }
        },
        %Connack{
          session_present: false,
          reason_code: :success,
          properties: %{
            receive_maximum: 50,
            server_keep_alive: 30,
            topic_alias_maximum: 10,
            assigned_client_identifier: "srv-123"
          }
        },
        %Publish{
          topic: "telemetry/1",
          payload: ~s({"t":22.5}),
          qos: 1,
          packet_id: 7,
          properties: %{
            payload_format_indicator: 1,
            message_expiry_interval: 60,
            content_type: "application/json",
            response_topic: "reply/1",
            correlation_data: <<1, 2, 3, 4>>,
            subscription_identifier: [1, 2],
            user_property: [{"trace", "abc"}, {"trace", "def"}]
          }
        },
        %Puback{packet_id: 7, reason_code: :success, properties: %{}},
        %Puback{
          packet_id: 8,
          reason_code: :no_matching_subscribers,
          properties: %{reason_string: "none"}
        },
        %Pubrec{packet_id: 9, reason_code: :success, properties: %{}},
        %Pubrel{packet_id: 9, reason_code: :success, properties: %{}},
        %Pubcomp{packet_id: 9, reason_code: :packet_identifier_not_found, properties: %{}},
        %Subscribe{
          packet_id: 20,
          properties: %{subscription_identifier: [42], user_property: [{"s", "1"}]},
          subscriptions: [
            %Subscription{
              topic_filter: "events/#",
              qos: 2,
              no_local: true,
              retain_as_published: true,
              retain_handling: 1
            }
          ]
        },
        %Suback{
          packet_id: 20,
          reason_codes: [:granted_qos_2],
          properties: %{reason_string: "ok"}
        },
        %Unsubscribe{
          packet_id: 21,
          topic_filters: ["events/#"],
          properties: %{user_property: [{"u", "1"}]}
        },
        %Unsuback{packet_id: 21, reason_codes: [:success], properties: %{}},
        %Pingreq{},
        %Pingresp{},
        %Disconnect{reason_code: :normal_disconnection, properties: %{}},
        %Disconnect{
          reason_code: :session_taken_over,
          properties: %{reason_string: "duplicate client", session_expiry_interval: 0}
        },
        %Auth{
          reason_code: :continue_authentication,
          properties: %{authentication_method: "SCRAM-SHA-256", authentication_data: <<9, 8, 7>>}
        }
      ]

      for packet <- packets do
        assert {:ok, bin} = Protocol.encode_binary(packet, :"5.0")
        assert {:ok, ^packet, <<>>} = Protocol.decode(bin, :"5.0")
      end
    end

    test "uses compact 2-byte encoding for success PUBACK without properties" do
      {:ok, bin} = Protocol.encode_binary(%Puback{packet_id: 12, reason_code: :success}, :"5.0")
      assert bin == <<0x40, 0x02, 0x00, 0x0C>>
    end

    test "rejects disallowed property for packet type" do
      bad = %Publish{topic: "a", payload: "b", qos: 0, properties: %{server_keep_alive: 10}}
      assert {:error, {:property_not_allowed, :server_keep_alive}} = Protocol.encode(bad, :"5.0")

      assert {:error, {:invalid_property_value, :receive_maximum, 0}} =
               Protocol.encode(
                 %Connect{client_id: "c", properties: %{receive_maximum: 0}},
                 :"5.0"
               )

      assert {:error, {:invalid_property_value, :maximum_qos, 2}} =
               Protocol.encode(%Connack{properties: %{maximum_qos: 2}}, :"5.0")

      assert {:error, {:invalid_property_value, :receive_maximum, 0}} =
               Protocol.encode(
                 %Connect{client_id: "c", properties: %{receive_maximum: 0}},
                 :"5.0"
               )

      assert {:error, {:invalid_property_value, :maximum_qos, 2}} =
               Protocol.encode(%Connack{properties: %{maximum_qos: 2}}, :"5.0")
    end

    test "rejects wildcards and invalid empty topics in PUBLISH" do
      assert {:error, :wildcard_in_publish_topic} =
               Protocol.encode(%Publish{topic: "a/+/b", payload: "x", qos: 0}, :"3.1.1")

      assert {:error, :wildcard_in_publish_topic} =
               Protocol.encode(%Publish{topic: "a/#", payload: "x", qos: 0}, :"5.0")

      assert {:error, :empty_topic} =
               Protocol.encode(%Publish{topic: "", payload: "x", qos: 0}, :"3.1.1")

      assert {:error, :empty_topic_without_alias} =
               Protocol.encode(%Publish{topic: "", payload: "x", qos: 0}, :"5.0")

      assert {:ok, _} =
               Protocol.encode(
                 %Publish{topic: "", payload: "x", qos: 0, properties: %{topic_alias: 1}},
                 :"5.0"
               )
    end
  end

  describe "TCP framing (partial and coalesced packets)" do
    test "decode_all handles multiple packets plus trailing partial packet" do
      {:ok, p1} = Protocol.encode_binary(%Pingreq{}, :"5.0")
      {:ok, p2} = Protocol.encode_binary(%Publish{topic: "t", payload: "12345", qos: 0}, :"5.0")
      <<p2_part::binary-size(4), p2_rest::binary>> = p2

      assert {:ok, [%Pingreq{}], ^p2_part} = Protocol.decode_all(p1 <> p2_part, :"5.0")

      assert {:ok, [%Publish{topic: "t", payload: "12345"}], <<>>} =
               Protocol.decode_all(p2_part <> p2_rest, :"5.0")
    end
  end
end
