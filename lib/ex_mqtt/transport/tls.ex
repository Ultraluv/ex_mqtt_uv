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
    ssl_opts = opts |> Keyword.get(:ssl_opts, []) |> resolve_ssl_opts()

    base_opts = [:binary, active: false, packet: :raw, nodelay: true]
    :ssl.connect(host, port, base_opts ++ ssl_opts, timeout)
  end

  @doc false
  @spec resolve_ssl_opts(keyword()) :: keyword()
  def resolve_ssl_opts(ssl_opts) when is_list(ssl_opts) do
    has_verify? = Keyword.has_key?(ssl_opts, :verify)
    has_ca? = Keyword.has_key?(ssl_opts, :cacerts) or Keyword.has_key?(ssl_opts, :cacertfile)

    cond do
      has_verify? ->
        ssl_opts

      has_ca? ->
        Keyword.put(ssl_opts, :verify, :verify_peer)

      true ->
        default_ca_opts() ++ [verify: :verify_peer] ++ ssl_opts
    end
  end

  defp default_ca_opts do
    if function_exported?(:public_key, :cacerts_get, 0) do
      try do
        [cacerts: :public_key.cacerts_get()]
      rescue
        _ -> []
      end
    else
      []
    end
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
