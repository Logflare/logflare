defmodule Logflare.Alerting.Issues do
  @moduledoc """
  Ingests alert result rows into `system.alerts` as `kind: issue` events.
  """

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Alerting.Fingerprint
  alias Logflare.Backends
  alias Logflare.LogEvent
  alias Logflare.Sources

  @doc """
  Ingests each row as a log event, with its optional `name`, `description` and `severity`
  columns and any other columns as attributes, creating `system.alerts` first if needed. The
  row's `id`, `timestamp` and `message` columns are dropped, so each event gets a fresh id and
  the run's timestamp, and keeps the issue name as its message.
  Returns what `Backends.ingest_logs/2` returns, or the error from creating the source.
  """
  @spec ingest(AlertQuery.t(), [map()]) :: {:ok, non_neg_integer()} | {:error, term()}
  def ingest(%AlertQuery{} = alert, rows) do
    with {:ok, _} <- Sources.create_alerts_source(alert.user_id) do
      source = Sources.get_by(user_id: alert.user_id, system_source_type: :alerts)

      rows
      |> Enum.map(&LogEvent.make(params(alert, &1), %{source: source}))
      |> Backends.ingest_logs(source)
    end
  end

  defp params(alert, row) do
    row
    |> Map.drop(~w(id timestamp message))
    |> Map.merge(%{
      "event_message" => row["name"] || alert.name,
      "kind" => "issue",
      "fingerprint" => Fingerprint.compute(alert, row),
      "alert_uid" => alert.token
    })
  end
end
