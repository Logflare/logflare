defmodule Logflare.SynLogFilter do
  @moduledoc """
  Primary logger filter that drops the NOTICE-level lifecycle events `syn` emits, such as
  scopes being added and nodes joining or leaving. Warnings and errors from `syn` still pass.
  """

  @spec filter(:logger.log_event(), term()) :: :stop | :ignore
  def filter(%{level: :notice, meta: %{mfa: {module, _function, _arity}}}, _extra)
      when is_atom(module) do
    if syn_module?(module), do: :stop, else: :ignore
  end

  def filter(_log_event, _extra), do: :ignore

  @spec syn_module?(module()) :: boolean()
  defp syn_module?(module), do: module |> Atom.to_string() |> String.starts_with?("syn_")
end
