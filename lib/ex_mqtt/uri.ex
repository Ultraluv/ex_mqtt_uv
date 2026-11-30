defmodule ExMqtt.URI do
  @moduledoc """
  Parses MQTT connection URIs into `ExMqtt.start_link/1` keyword options.

  ## Supported Schemes

  - `mqtt://` (or `tcp://`) -> `ExMqtt.Transport.TCP`, default port `1883`
  - `mqtts://` (or `tls://`, `ssl://`) -> `ExMqtt.Transport.TLS`, default port `8883`
  - `ws://` -> `ExMqtt.Transport.WebSocket` (`tls: false`), default port `80`, default path `"/mqtt"`
  - `wss://` -> `ExMqtt.Transport.WebSocket` (`tls: true`), default port `443`, default path `"/mqtt"`

  ## Examples

      iex> ExMqtt.URI.parse("mqtt://broker.local")
      {:ok, [transport: ExMqtt.Transport.TCP, host: "broker.local", port: 1883]}

      iex> ExMqtt.URI.parse("wss://alice:secret@broker.local:8084/mqtt")
      {:ok,
       [
         transport: ExMqtt.Transport.WebSocket,
         tls: true,
         host: "broker.local",
         port: 8084,
         path: "/mqtt",
         username: "alice",
         password: "secret"
       ]}
  """

  alias ExMqtt.Transport.{TCP, TLS, WebSocket}

  @doc """
  Parses an MQTT URI string into connection options.
  """
  @spec parse(String.t()) :: {:ok, keyword()} | {:error, term()}
  def parse(uri_string) when is_binary(uri_string) do
    uri = URI.parse(uri_string)

    with {:ok, scheme_opts, default_port, ws?} <- scheme_options(uri.scheme),
         {:ok, host} <- validate_host(uri.host) do
      port = uri.port || default_port

      opts =
        scheme_opts
        |> Keyword.merge(host: host, port: port)
        |> maybe_put_path(ws?, uri.path, uri.query)
        |> maybe_put_userinfo(uri.userinfo)

      {:ok, opts}
    end
  end

  def parse(other), do: {:error, {:invalid_uri, other}}

  @doc """
  Same as `parse/1`, raising `ArgumentError` on invalid URIs.
  """
  @spec parse!(String.t()) :: keyword()
  def parse!(uri_string) do
    case parse(uri_string) do
      {:ok, opts} ->
        opts

      {:error, reason} ->
        raise ArgumentError, "invalid MQTT URI #{inspect(uri_string)}: #{inspect(reason)}"
    end
  end

  @doc """
  Expands the `:uri` option inside a keyword list if present. Explicit keyword
  options take precedence over values parsed from `:uri`.
  """
  @spec expand_opts(keyword()) :: keyword()
  def expand_opts(opts) when is_list(opts) do
    case Keyword.pop(opts, :uri) do
      {nil, opts} ->
        opts

      {uri_string, rest_opts} ->
        parsed = parse!(uri_string)
        Keyword.merge(parsed, rest_opts)
    end
  end

  defp scheme_options(scheme) when scheme in ["mqtt", "tcp"],
    do: {:ok, [transport: TCP], 1883, false}

  defp scheme_options(scheme) when scheme in ["mqtts", "tls", "ssl"],
    do: {:ok, [transport: TLS], 8883, false}

  defp scheme_options("ws"),
    do: {:ok, [transport: WebSocket, tls: false], 80, true}

  defp scheme_options("wss"),
    do: {:ok, [transport: WebSocket, tls: true], 443, true}

  defp scheme_options(other),
    do: {:error, {:unsupported_scheme, other}}

  defp validate_host(host) when is_binary(host) and host != "", do: {:ok, host}
  defp validate_host(_), do: {:error, :missing_host}

  defp maybe_put_path(opts, false, _path, _query), do: opts

  defp maybe_put_path(opts, true, path, query) do
    base_path = if is_binary(path) and path != "", do: path, else: "/mqtt"
    full_path = if is_binary(query) and query != "", do: "#{base_path}?#{query}", else: base_path
    opts ++ [path: full_path]
  end

  defp maybe_put_userinfo(opts, nil), do: opts

  defp maybe_put_userinfo(opts, userinfo) do
    case String.split(userinfo, ":", parts: 2) do
      [user, pass] ->
        opts ++ [username: URI.decode(user), password: URI.decode(pass)]

      [user] ->
        opts ++ [username: URI.decode(user)]
    end
  end
end
