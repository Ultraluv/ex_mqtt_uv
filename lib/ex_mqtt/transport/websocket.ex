defmodule ExMqtt.Transport.WebSocket do
  @moduledoc """
  Zero-dependency RFC 6455 WebSocket transport (`ws://` and `wss://`) for MQTT over WebSocket.

  Implements HTTP/1.1 Upgrade handshake (`Sec-WebSocket-Protocol: mqtt`),
  client-side frame masking, fragmented binary frame reassembly, and automatic
  WebSocket Ping/Pong and Close control-frame handling.

  ## Options
  - `:host` (required) - Broker hostname or IP
  - `:port` - Port (default `80` for `ws`, `443` for `wss`)
  - `:path` - WebSocket path (default `"/mqtt"`)
  - `:tls` - Boolean enabling `wss://` via `:ssl` (default `false`)
  - `:subprotocol` - WebSocket subprotocol (default `"mqtt"`)
  - `:headers` - Extra `[{name, value}]` HTTP headers for the Upgrade request
  - `:socket_opts` / `:ssl_opts` - Extra options forwarded to `:gen_tcp` / `:ssl`
  """

  @behaviour ExMqtt.Transport

  import Bitwise

  @ws_guid "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
  @default_timeout 5_000

  defstruct [
    :raw_socket,
    :raw_mod,
    buffer: <<>>,
    frag_acc: []
  ]

  @impl true
  def connect(opts) do
    host = Keyword.fetch!(opts, :host)
    tls? = Keyword.get(opts, :tls, false)
    port = Keyword.get(opts, :port, if(tls?, do: 443, else: 80))
    path = Keyword.get(opts, :path, "/mqtt")
    subprotocol = Keyword.get(opts, :subprotocol, "mqtt")
    extra_headers = Keyword.get(opts, :headers, [])
    timeout = Keyword.get(opts, :connect_timeout, @default_timeout)

    raw_mod = if tls?, do: :ssl, else: :gen_tcp

    extra_sock_opts =
      if tls?,
        do: opts |> Keyword.get(:ssl_opts, []) |> ExMqtt.Transport.TLS.resolve_ssl_opts(),
        else: Keyword.get(opts, :socket_opts, [])

    base_opts = [:binary, active: false, packet: :raw, nodelay: true]

    with {:ok, raw_socket} <-
           raw_mod.connect(to_charlist(host), port, base_opts ++ extra_sock_opts, timeout),
         {:ok, trailing} <-
           perform_handshake(
             raw_mod,
             raw_socket,
             host,
             port,
             path,
             subprotocol,
             extra_headers,
             timeout
           ) do
      {:ok, %__MODULE__{raw_socket: raw_socket, raw_mod: raw_mod, buffer: trailing}}
    end
  end

  @impl true
  def send(%__MODULE__{raw_mod: raw_mod, raw_socket: raw_socket}, data) do
    payload = IO.iodata_to_binary(data)
    frame = encode_client_frame(0x2, payload)
    raw_mod.send(raw_socket, frame)
  end

  @impl true
  def setopts(%__MODULE__{raw_mod: :gen_tcp, raw_socket: raw_socket, buffer: buf}, opts) do
    if buf != <<>> and Keyword.get(opts, :active) == :once and
         decode_one_frame(buf) != :incomplete do
      Kernel.send(self(), {:tcp, raw_socket, <<>>})
      :ok
    else
      :inet.setopts(raw_socket, opts)
    end
  end

  def setopts(%__MODULE__{raw_mod: :ssl, raw_socket: raw_socket, buffer: buf}, opts) do
    if buf != <<>> and Keyword.get(opts, :active) == :once and
         decode_one_frame(buf) != :incomplete do
      Kernel.send(self(), {:ssl, raw_socket, <<>>})
      :ok
    else
      :ssl.setopts(raw_socket, opts)
    end
  end

  @impl true
  def close(%__MODULE__{raw_mod: raw_mod, raw_socket: raw_socket}) do
    _ = raw_mod.send(raw_socket, encode_client_frame(0x8, <<1000::16-big>>))
    raw_mod.close(raw_socket)
  end

  @impl true
  def parse_message(%__MODULE__{raw_mod: :gen_tcp, raw_socket: sock} = ws, {:tcp, sock, chunk}) do
    handle_incoming_chunk(ws, chunk)
  end

  def parse_message(%__MODULE__{raw_mod: :gen_tcp, raw_socket: sock}, {:tcp_closed, sock}) do
    :closed
  end

  def parse_message(%__MODULE__{raw_mod: :gen_tcp, raw_socket: sock}, {:tcp_error, sock, reason}) do
    {:error, reason}
  end

  def parse_message(%__MODULE__{raw_mod: :ssl, raw_socket: sock} = ws, {:ssl, sock, chunk}) do
    handle_incoming_chunk(ws, chunk)
  end

  def parse_message(%__MODULE__{raw_mod: :ssl, raw_socket: sock}, {:ssl_closed, sock}) do
    :closed
  end

  def parse_message(%__MODULE__{raw_mod: :ssl, raw_socket: sock}, {:ssl_error, sock, reason}) do
    {:error, reason}
  end

  def parse_message(_ws, _msg), do: :unknown

  # ---- HTTP/1.1 WebSocket Upgrade Handshake ----

  defp perform_handshake(
         raw_mod,
         raw_socket,
         host,
         port,
         path,
         subprotocol,
         extra_headers,
         timeout
       ) do
    key = :crypto.strong_rand_bytes(16) |> Base.encode64()
    expected_accept = :crypto.hash(:sha, key <> @ws_guid) |> Base.encode64()

    host_header =
      if port in [80, 443], do: host, else: "#{host}:#{port}"

    headers =
      [
        {"Host", host_header},
        {"Upgrade", "websocket"},
        {"Connection", "Upgrade"},
        {"Sec-WebSocket-Key", key},
        {"Sec-WebSocket-Version", "13"}
      ] ++
        if(is_binary(subprotocol) and subprotocol != "",
          do: [{"Sec-WebSocket-Protocol", subprotocol}],
          else: []
        ) ++ extra_headers

    header_lines = Enum.map_join(headers, "\r\n", fn {k, v} -> "#{k}: #{v}" end)
    request = "GET #{path} HTTP/1.1\r\n#{header_lines}\r\n\r\n"

    with :ok <- raw_mod.send(raw_socket, request),
         {:ok, header_block, trailing} <- recv_http_headers(raw_mod, raw_socket, <<>>, timeout),
         :ok <- validate_handshake_response(header_block, expected_accept) do
      {:ok, trailing}
    else
      {:error, reason} ->
        _ = raw_mod.close(raw_socket)
        {:error, reason}
    end
  end

  defp recv_http_headers(raw_mod, raw_socket, acc, timeout) do
    case :binary.split(acc, "\r\n\r\n") do
      [headers, trailing] ->
        {:ok, headers, trailing}

      [_incomplete] ->
        if byte_size(acc) > 16_384 do
          {:error, :ws_handshake_too_large}
        else
          case raw_mod.recv(raw_socket, 0, timeout) do
            {:ok, chunk} -> recv_http_headers(raw_mod, raw_socket, acc <> chunk, timeout)
            {:error, reason} -> {:error, reason}
          end
        end
    end
  end

  defp validate_handshake_response(header_block, expected_accept) do
    [status_line | header_lines] = String.split(header_block, "\r\n")

    if Regex.match?(~r/^HTTP\/1\.1\s+101(\s|$)/i, status_line) do
      headers =
        Map.new(header_lines, fn line ->
          case String.split(line, ":", parts: 2) do
            [k, v] -> {String.downcase(String.trim(k)), String.trim(v)}
            _ -> {"", ""}
          end
        end)

      case Map.get(headers, "sec-websocket-accept") do
        ^expected_accept -> :ok
        _ -> {:error, :ws_invalid_accept}
      end
    else
      {:error, {:ws_handshake_failed, status_line}}
    end
  end

  # ---- Frame Encoding (Client -> Server, MUST be masked) ----

  @doc false
  def encode_client_frame(opcode, payload) when is_binary(payload) do
    mask_key = :crypto.strong_rand_bytes(4)
    masked = mask_payload(payload, mask_key)
    len = byte_size(payload)

    len_header =
      cond do
        len < 126 -> <<1::1, len::7>>
        len <= 65_535 -> <<1::1, 126::7, len::16-big>>
        true -> <<1::1, 127::7, len::64-big>>
      end

    <<1::1, 0::3, opcode::4, len_header::binary, mask_key::binary, masked::binary>>
  end

  @doc false
  def mask_payload(payload, <<m0::8, m1::8, m2::8, m3::8>>) do
    do_mask(payload, m0, m1, m2, m3, <<>>)
  end

  defp do_mask(<<a::8, b::8, c::8, d::8, rest::binary>>, m0, m1, m2, m3, acc) do
    do_mask(
      rest,
      m0,
      m1,
      m2,
      m3,
      <<acc::binary, bxor(a, m0)::8, bxor(b, m1)::8, bxor(c, m2)::8, bxor(d, m3)::8>>
    )
  end

  defp do_mask(<<a::8, b::8, c::8>>, m0, m1, m2, _m3, acc) do
    <<acc::binary, bxor(a, m0)::8, bxor(b, m1)::8, bxor(c, m2)::8>>
  end

  defp do_mask(<<a::8, b::8>>, m0, m1, _m2, _m3, acc) do
    <<acc::binary, bxor(a, m0)::8, bxor(b, m1)::8>>
  end

  defp do_mask(<<a::8>>, m0, _m1, _m2, _m3, acc) do
    <<acc::binary, bxor(a, m0)::8>>
  end

  defp do_mask(<<>>, _m0, _m1, _m2, _m3, acc), do: acc

  # ---- Frame Decoding (Server -> Client) ----

  defp handle_incoming_chunk(ws, chunk) do
    decode_frames(%{ws | buffer: ws.buffer <> chunk}, [])
  end

  defp decode_frames(ws, out_chunks) do
    case decode_one_frame(ws.buffer) do
      :incomplete ->
        case out_chunks do
          [] -> {:continue, ws}
          chunks -> {:data, IO.iodata_to_binary(Enum.reverse(chunks)), ws}
        end

      {:ok, fin, opcode, payload, rest} ->
        ws = %{ws | buffer: rest}

        case opcode do
          # Binary or Text data frame
          op when op in [0x1, 0x2] ->
            if fin == 1 do
              decode_frames(ws, [payload | out_chunks])
            else
              decode_frames(%{ws | frag_acc: [payload]}, out_chunks)
            end

          # Continuation frame
          0x0 ->
            acc = [payload | ws.frag_acc]

            if fin == 1 do
              full = acc |> Enum.reverse() |> IO.iodata_to_binary()
              decode_frames(%{ws | frag_acc: []}, [full | out_chunks])
            else
              decode_frames(%{ws | frag_acc: acc}, out_chunks)
            end

          # Ping -> respond with Pong
          0x9 ->
            _ = ws.raw_mod.send(ws.raw_socket, encode_client_frame(0xA, payload))
            decode_frames(ws, out_chunks)

          # Pong -> ignore
          0xA ->
            decode_frames(ws, out_chunks)

          # Close -> reply Close and signal closed
          0x8 ->
            _ = ws.raw_mod.send(ws.raw_socket, encode_client_frame(0x8, <<1000::16-big>>))
            :closed

          _ ->
            {:error, {:ws_unknown_opcode, opcode}}
        end
    end
  end

  @doc false
  def decode_one_frame(<<fin::1, _rsv::3, opcode::4, masked::1, len7::7, rest::binary>>) do
    with {:ok, payload_len, rest1} <- decode_length(len7, rest),
         {:ok, payload, rest2} <- decode_payload(masked, payload_len, rest1) do
      {:ok, fin, opcode, payload, rest2}
    end
  end

  def decode_one_frame(_), do: :incomplete

  defp decode_length(126, <<len::16-big, rest::binary>>), do: {:ok, len, rest}
  defp decode_length(126, _), do: :incomplete
  defp decode_length(127, <<len::64-big, rest::binary>>), do: {:ok, len, rest}
  defp decode_length(127, _), do: :incomplete
  defp decode_length(len, rest), do: {:ok, len, rest}

  defp decode_payload(0, len, bin) when byte_size(bin) >= len do
    <<payload::binary-size(^len), rest::binary>> = bin
    {:ok, payload, rest}
  end

  defp decode_payload(1, len, <<mask_key::binary-size(4), bin::binary>>)
       when byte_size(bin) >= len do
    <<masked::binary-size(^len), rest::binary>> = bin
    {:ok, mask_payload(masked, mask_key), rest}
  end

  defp decode_payload(_, _, _), do: :incomplete
end
