defmodule ExMqtt.Protocol.Packet do
  @moduledoc """
  Unified MQTT Control Packet structs shared by both MQTT 3.1.1 and MQTT 5.0.

  Version-specific fields (such as `properties` and `reason_code`) are present
  on the structs with sensible defaults so upper layers (state machine and client
  API) can operate on one consistent representation regardless of protocol version.
  """

  @type qos :: 0 | 1 | 2
  @type packet_id :: 1..65_535
  @type properties :: %{optional(atom()) => term()}

  defmodule Will do
    @moduledoc "Last Will and Testament configuration."
    @type t :: %__MODULE__{
            topic: String.t(),
            payload: binary(),
            qos: 0 | 1 | 2,
            retain: boolean(),
            properties: map()
          }

    @enforce_keys [:topic]
    defstruct [
      :topic,
      payload: <<>>,
      qos: 0,
      retain: false,
      properties: %{}
    ]
  end

  defmodule Subscription do
    @moduledoc "Single topic filter entry inside a SUBSCRIBE packet."
    @type retain_handling :: 0 | 1 | 2
    @type t :: %__MODULE__{
            topic_filter: String.t(),
            qos: 0 | 1 | 2,
            no_local: boolean(),
            retain_as_published: boolean(),
            retain_handling: retain_handling()
          }

    @enforce_keys [:topic_filter]
    defstruct [
      :topic_filter,
      qos: 0,
      no_local: false,
      retain_as_published: false,
      retain_handling: 0
    ]
  end

  defmodule Connect do
    @moduledoc "MQTT CONNECT packet (client -> broker)."
    @type t :: %__MODULE__{
            client_id: String.t(),
            clean_start: boolean(),
            keep_alive: non_neg_integer(),
            username: String.t() | nil,
            password: binary() | nil,
            will: ExMqtt.Protocol.Packet.Will.t() | nil,
            properties: map()
          }

    defstruct client_id: "",
              clean_start: true,
              keep_alive: 60,
              username: nil,
              password: nil,
              will: nil,
              properties: %{}
  end

  defmodule Connack do
    @moduledoc "MQTT CONNACK packet (broker -> client)."
    @type t :: %__MODULE__{
            session_present: boolean(),
            reason_code: atom() | non_neg_integer(),
            properties: map()
          }

    defstruct session_present: false,
              reason_code: :success,
              properties: %{}
  end

  defmodule Publish do
    @moduledoc "MQTT PUBLISH packet (bidirectional)."
    @type t :: %__MODULE__{
            topic: String.t(),
            payload: binary(),
            qos: 0 | 1 | 2,
            dup: boolean(),
            retain: boolean(),
            packet_id: 1..65_535 | nil,
            properties: map()
          }

    defstruct topic: "",
              payload: <<>>,
              qos: 0,
              dup: false,
              retain: false,
              packet_id: nil,
              properties: %{}
  end

  defmodule Puback do
    @moduledoc "MQTT PUBACK packet (QoS 1 acknowledgement)."
    @type t :: %__MODULE__{
            packet_id: 1..65_535,
            reason_code: atom() | non_neg_integer(),
            properties: map()
          }

    @enforce_keys [:packet_id]
    defstruct [:packet_id, reason_code: :success, properties: %{}]
  end

  defmodule Pubrec do
    @moduledoc "MQTT PUBREC packet (QoS 2 part 1)."
    @type t :: %__MODULE__{
            packet_id: 1..65_535,
            reason_code: atom() | non_neg_integer(),
            properties: map()
          }

    @enforce_keys [:packet_id]
    defstruct [:packet_id, reason_code: :success, properties: %{}]
  end

  defmodule Pubrel do
    @moduledoc "MQTT PUBREL packet (QoS 2 part 2)."
    @type t :: %__MODULE__{
            packet_id: 1..65_535,
            reason_code: atom() | non_neg_integer(),
            properties: map()
          }

    @enforce_keys [:packet_id]
    defstruct [:packet_id, reason_code: :success, properties: %{}]
  end

  defmodule Pubcomp do
    @moduledoc "MQTT PUBCOMP packet (QoS 2 part 3)."
    @type t :: %__MODULE__{
            packet_id: 1..65_535,
            reason_code: atom() | non_neg_integer(),
            properties: map()
          }

    @enforce_keys [:packet_id]
    defstruct [:packet_id, reason_code: :success, properties: %{}]
  end

  defmodule Subscribe do
    @moduledoc "MQTT SUBSCRIBE packet (client -> broker)."
    @type t :: %__MODULE__{
            packet_id: 1..65_535,
            subscriptions: [ExMqtt.Protocol.Packet.Subscription.t()],
            properties: map()
          }

    @enforce_keys [:packet_id, :subscriptions]
    defstruct [:packet_id, :subscriptions, properties: %{}]
  end

  defmodule Suback do
    @moduledoc "MQTT SUBACK packet (broker -> client)."
    @type t :: %__MODULE__{
            packet_id: 1..65_535,
            reason_codes: [atom() | non_neg_integer()],
            properties: map()
          }

    @enforce_keys [:packet_id, :reason_codes]
    defstruct [:packet_id, :reason_codes, properties: %{}]
  end

  defmodule Unsubscribe do
    @moduledoc "MQTT UNSUBSCRIBE packet (client -> broker)."
    @type t :: %__MODULE__{
            packet_id: 1..65_535,
            topic_filters: [String.t()],
            properties: map()
          }

    @enforce_keys [:packet_id, :topic_filters]
    defstruct [:packet_id, :topic_filters, properties: %{}]
  end

  defmodule Unsuback do
    @moduledoc "MQTT UNSUBACK packet (broker -> client)."
    @type t :: %__MODULE__{
            packet_id: 1..65_535,
            reason_codes: [atom() | non_neg_integer()],
            properties: map()
          }

    @enforce_keys [:packet_id]
    defstruct [:packet_id, reason_codes: [], properties: %{}]
  end

  defmodule Pingreq do
    @moduledoc "MQTT PINGREQ packet."
    @type t :: %__MODULE__{}
    defstruct []
  end

  defmodule Pingresp do
    @moduledoc "MQTT PINGRESP packet."
    @type t :: %__MODULE__{}
    defstruct []
  end

  defmodule Disconnect do
    @moduledoc "MQTT DISCONNECT packet (client -> broker, and broker -> client in 5.0)."
    @type t :: %__MODULE__{
            reason_code: atom() | non_neg_integer(),
            properties: map()
          }

    defstruct reason_code: :normal_disconnection,
              properties: %{}
  end

  defmodule Auth do
    @moduledoc "MQTT 5.0 AUTH packet for enhanced authentication."
    @type t :: %__MODULE__{
            reason_code: atom() | non_neg_integer(),
            properties: map()
          }

    defstruct reason_code: :success,
              properties: %{}
  end

  @type t ::
          Connect.t()
          | Connack.t()
          | Publish.t()
          | Puback.t()
          | Pubrec.t()
          | Pubrel.t()
          | Pubcomp.t()
          | Subscribe.t()
          | Suback.t()
          | Unsubscribe.t()
          | Unsuback.t()
          | Pingreq.t()
          | Pingresp.t()
          | Disconnect.t()
          | Auth.t()
end
