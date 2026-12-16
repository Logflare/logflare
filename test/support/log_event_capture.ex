defmodule Logflare.Test.LogEventCapture do
  @moduledoc false

  import ExUnit.Callbacks, only: [on_exit: 1]

  @spec attach() :: :ok
  def attach do
    handler_id = :"log_event_capture_#{System.unique_integer([:positive])}"
    :ok = :logger.add_handler(handler_id, __MODULE__, %{level: :all, config: %{pid: self()}})
    on_exit(fn -> :logger.remove_handler(handler_id) end)
  end

  @spec log(:logger.log_event(), :logger.handler_config()) :: :ok
  def log(event, %{config: %{pid: pid}}) do
    send(pid, {:log_event, event})
    :ok
  end
end
