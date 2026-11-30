defmodule ExMqtt.Transport.TLS do
  @moduledoc """
  TLS transport backed by Erlang `:ssl`.
  """

  @behaviour ExMqtt.Transport

  @default_port 8883
  @default_timeout 5_000

  @impl true
  def connect(opts) do
    host = opts |> Keyword.fetch!(:host) |> to_charlist()
    port = Keyword.get(opts, :port, @default_port)
    timeout = Keyword.get(opts, :connect_timeout, @default_timeout)
    ssl_opts = Keyword.get(opts, :ssl_opts, [])

    base_opts = [:binary, active: false, packet: :raw, nodelay: true]
    :ssl.connect(host, port, base_opts ++ ssl_opts, timeout)
  end

  @impl true
  def send(socket, data) do
    :ssl.send(socket, data)
  end

  @impl true
  def setopts(socket, opts) do
    :ssl.setopts(socket, opts)
  end

  @impl true
  def close(socket) do
    :ssl.close(socket)
  end

  @impl true
  def parse_message(socket, {:ssl, socket, data}), do: {:data, data}
  def parse_message(socket, {:ssl_closed, socket}), do: :closed
  def parse_message(socket, {:ssl_error, socket, reason}), do: {:error, reason}
  def parse_message(_socket, _msg), do: :unknown
end
