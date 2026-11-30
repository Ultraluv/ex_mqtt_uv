defmodule ExMqtt.Secret do
  @moduledoc """
  Wraps sensitive values (such as broker passwords) inside a zero-arity closure
  so they are never exposed in crash dumps, `:sys.get_state/1`, or logs.
  """

  @type t(value) :: (-> value)

  @doc "Wraps `value` in a zero-arity closure. `nil` is left as `nil`."
  @spec wrap(nil) :: nil
  @spec wrap(term()) :: t(term())
  def wrap(nil), do: nil
  def wrap(fun) when is_function(fun, 0), do: fun
  def wrap(value), do: fn -> value end

  @doc "Unwraps a wrapped secret (or returns a plain value directly)."
  @spec unwrap(t(value) | value) :: value when value: var
  def unwrap(fun) when is_function(fun, 0), do: unwrap(fun.())
  def unwrap(value), do: value
end
