defmodule ExMqtt.Transport.TCP do
  @moduledoc """
  Plain TCP transport backed by `:gen_tcp`.
  """

  @behaviour ExMqtt.Transport

  @default_port 1883
  @default_timeout 5_000

  @impl true
  def connect(opts) do
    host = opts |> Keyword.fetch!(:host) |> to_charlist()
    port = Keyword.get(opts, :port, @default_port)
    timeout = Keyword.get(opts, :connect_timeout, @default_timeout)
    extra_opts = Keyword.get(opts, :socket_opts, [])

    tcp_opts =
      [:binary, active: false, packet: :raw, nodelay: true] ++ extra_opts

    :gen_tcp.connect(host, port, tcp_opts, timeout)
  end

  @impl true
  def send(socket, data) do
    :gen_tcp.send(socket, data)
  end

  @impl true
  def setopts(socket, opts) do
    :inet.setopts(socket, opts)
  end

  @impl true
  def close(socket) do
    :gen_tcp.close(socket)
  end

  @impl true
  def parse_message(socket, {:tcp, socket, data}), do: {:data, data}
  def parse_message(socket, {:tcp_closed, socket}), do: :closed
  def parse_message(socket, {:tcp_error, socket, reason}), do: {:error, reason}
  def parse_message(_socket, _msg), do: :unknown
end
