defmodule ExMqtt.TopicFilter do
  @moduledoc """
  MQTT 3.1.1 (§4.7) and MQTT 5.0 (§4.7) topic name and topic filter validation
  and wildcard matching utilities.

  Supports:
  - Single-level wildcard `+` (must occupy an entire topic level).
  - Multi-level wildcard `#` (must occupy the entire final topic level and matches
    zero or more levels, including the parent level).
  - System topics beginning with `$` (per MQTT §4.7.2, a topic starting with `$`
    does not match a filter beginning with `+` or `#`).
  """

  @doc """
  Returns `true` if `filter` is a valid MQTT topic filter per §4.7.
  """
  @spec valid_filter?(term()) :: boolean()
  def valid_filter?(filter) when is_binary(filter) and byte_size(filter) > 0 do
    String.valid?(filter) and not String.contains?(filter, <<0>>) and
      filter |> String.split("/") |> valid_filter_levels?()
  end

  def valid_filter?(_), do: false

  @doc """
  Returns `true` if `topic` is a valid MQTT topic name per §4.7 (non-empty UTF-8
  without NUL, `+`, or `#`).
  """
  @spec valid_topic?(term()) :: boolean()
  def valid_topic?(topic) when is_binary(topic) and byte_size(topic) > 0 do
    String.valid?(topic) and
      not String.contains?(topic, [<<0>>, "+", "#"])
  end

  def valid_topic?(_), do: false

  @doc """
  Returns `true` if `topic` matches `filter` according to MQTT 3.1.1 / 5.0 §4.7.

  Returns `false` if either `filter` or `topic` is invalid.

  ## Examples

      iex> ExMqtt.TopicFilter.match?("sport/tennis/player1/#", "sport/tennis/player1")
      true

      iex> ExMqtt.TopicFilter.match?("sport/+/player1", "sport/tennis/player1")
      true

      iex> ExMqtt.TopicFilter.match?("#", "$SYS/broker/uptime")
      false

      iex> ExMqtt.TopicFilter.match?("$SYS/#", "$SYS/broker/uptime")
      true
  """
  @spec match?(term(), term()) :: boolean()
  def match?(filter, topic) do
    if valid_filter?(filter) and valid_topic?(topic) do
      if dollar_blocked?(filter, topic) do
        false
      else
        match_levels(String.split(filter, "/"), String.split(topic, "/"))
      end
    else
      false
    end
  end

  defp dollar_blocked?(<<first, _::binary>>, <<"$", _::binary>>) when first in [?+, ?#],
    do: true

  defp dollar_blocked?(_filter, _topic), do: false

  defp valid_filter_levels?(["#"]), do: true
  defp valid_filter_levels?(["#" | _rest]), do: false
  defp valid_filter_levels?(["+" | rest]), do: valid_filter_levels?(rest)

  defp valid_filter_levels?([level | rest]) do
    if String.contains?(level, ["+", "#"]) do
      false
    else
      valid_filter_levels?(rest)
    end
  end

  defp valid_filter_levels?([]), do: true

  defp match_levels(["#"], _topic_levels), do: true
  defp match_levels([], []), do: true
  defp match_levels(["+" | f_rest], [_t | t_rest]), do: match_levels(f_rest, t_rest)
  defp match_levels([same | f_rest], [same | t_rest]), do: match_levels(f_rest, t_rest)
  defp match_levels(_filter_levels, _topic_levels), do: false
end
