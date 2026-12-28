defmodule Logflare.JsonLogHandler do
  @moduledoc """
  Adds a second `:logger` handler that writes every log event to standard output as Google Cloud
  structured JSON, next to the default handler. Enabled by `LOGFLARE_LOGGER_JSON`.
  """

  alias LoggerJSON.Formatters.GoogleCloud

  @handler_id :logger_json

  @spec add() :: :ok | {:error, term()}
  def add do
    if Application.get_env(:logflare, :logger_json?, false) do
      :logger.add_handler(@handler_id, :logger_std_h, handler_config())
    else
      :ok
    end
  end

  @spec handler_config() :: :logger.handler_config()
  def handler_config do
    %{
      formatter: GoogleCloud.new(metadata: :all, reported_levels: []),
      config: %{
        type: :standard_io,
        sync_mode_qlen: 10_000,
        drop_mode_qlen: 10_000,
        flush_qlen: 20_000
      }
    }
  end
end
