# Protocol & WebSocket decoder fuzzing harness.
# Hammers Varint, Types, Properties, MQTT 3.1.1, MQTT 5.0, WebSocket framing,
# and URI parsers with both purely random binaries and valid-header mutated frames.
#
# Run with: mix run fuzz/fuzz_decoders.exs [iterations]

alias ExMqtt.Protocol
alias ExMqtt.Protocol.{Properties, Types, V311, V5, Varint}
alias ExMqtt.Transport.WebSocket
alias ExMqtt.URI, as: MqttURI

iters = System.argv() |> List.first("1000") |> String.to_integer()

raw_decoders = [
  {:varint, &Varint.decode/1},
  {:utf8_string, &Types.decode_string/1},
  {:binary_data, &Types.decode_binary/1},
  {:deframe, &Types.deframe/1},
  {:props_connect, &Properties.decode(&1, :connect)},
  {:props_connack, &Properties.decode(&1, :connack)},
  {:props_publish, &Properties.decode(&1, :publish)},
  {:props_subscribe, &Properties.decode(&1, :subscribe)},
  {:props_disconnect, &Properties.decode(&1, :disconnect)},
  {:props_auth, &Properties.decode(&1, :auth)},
  {:v311_decode, &Protocol.decode(&1, :"3.1.1")},
  {:v311_decode_all, &Protocol.decode_all(&1, :"3.1.1")},
  {:v5_decode, &Protocol.decode(&1, :"5.0")},
  {:v5_decode_all, &Protocol.decode_all(&1, :"5.0")},
  {:ws_frame, &WebSocket.decode_one_frame/1},
  {:uri_parse, &MqttURI.parse/1}
]

run_safe = fn name, input, fun ->
  try do
    _ = fun.(input)
  rescue
    e ->
      IO.puts("CRASH in #{name} on #{inspect(input)}: #{Exception.message(e)}")
      IO.puts(Exception.format_stacktrace(__STACKTRACE__))
      System.halt(1)
  end
end

# 1. Pure random binary fuzzing
for _ <- 1..iters do
  len = :rand.uniform(128) - 1
  bin = :crypto.strong_rand_bytes(len)

  Enum.each(raw_decoders, fn {name, fun} ->
    run_safe.(name, bin, fun)
  end)
end

# 2. Structure-aware fuzzing: valid fixed headers (packet types 1..15) + random bodies
for _ <- 1..iters do
  packet_type = :rand.uniform(15)
  flags = :rand.uniform(16) - 1
  body = :crypto.strong_rand_bytes(:rand.uniform(64) - 1)

  run_safe.(:v311_packet, {packet_type, flags, body}, fn {t, f, b} ->
    V311.decode_packet(t, f, b)
  end)

  run_safe.(:v5_packet, {packet_type, flags, body}, fn {t, f, b} ->
    V5.decode_packet(t, f, b)
  end)
end

total_cases = iters * (length(raw_decoders) + 2)

IO.puts(
  "Fuzzing passed: #{iters} iterations (#{length(raw_decoders)} raw + 2 structured decoders) = #{total_cases} fuzz cases with 0 crashes!"
)
