defmodule Logflare.Backends.Adaptor.ClickHouseAdaptor.ConnectionLogFilter do
  @moduledoc """
  Logger filter that leaves the response text out of the log lines for failed `Ch` connections.

  `DBConnection` logs these from its own process. The ClickHouse error code is kept where the log
  event has it.
  """

  @spec filter(:logger.log_event(), term()) :: :logger.log_event() | :ignore
  def filter(
        %{
          meta: %{crash_reason: {%Ch.Error{code: code}, stacktrace}, mfa: {module, _fun, _arity}}
        } = event,
        _extra
      )
      when module == DBConnection.Connection do
    message = describe(code)
    error = %Ch.Error{code: code, message: message}

    %{
      event
      | msg: {:string, "Ch.Connection failed to connect: #{message}"},
        meta: %{event.meta | crash_reason: {error, stacktrace}}
    }
  end

  # A connection that fails its idle ping is logged without a `crash_reason`.
  def filter(%{msg: {:string, message}, meta: %{mfa: {module, _fun, _arity}}} = event, _extra)
      when module == DBConnection.Connection do
    if response_text?(message),
      do: %{event | msg: {:string, "Ch.Connection disconnected: #{describe(nil)}"}},
      else: :ignore
  end

  def filter(_event, _extra), do: :ignore

  # Logger removes a filter that raises, and a response can contain bytes that aren't valid UTF-8.
  @spec response_text?(IO.chardata()) :: boolean()
  defp response_text?(message) do
    case :unicode.characters_to_binary(message) do
      text when is_binary(text) -> String.contains?(text, "** (Ch.Error)")
      _invalid -> true
    end
  end

  @spec describe(non_neg_integer() | nil) :: String.t()
  defp describe(nil), do: "unexpected response"
  defp describe(code), do: "ClickHouse error code #{code}"
end
