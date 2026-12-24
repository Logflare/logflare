defmodule Logflare.Backends.Adaptor.PostgresAdaptor.RetentionWorker do
  @moduledoc """
  Deletes log events older than their source's retention from the default Postgres backend
  of a single-tenant deployment (`POSTGRES_BACKEND_URL`).

  BigQuery enforces source retention with table TTLs, Postgres tables have no equivalent.
  Postgres backends that users add themselves point at their own databases and are left alone.
  """

  use Oban.Worker, queue: :default, max_attempts: 1

  require Logger

  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Backends.Backend
  alias Logflare.SingleTenant
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.User

  @impl Oban.Worker
  @spec perform(Oban.Job.t()) :: :ok
  def perform(_job) do
    if SingleTenant.postgres_backend?() do
      delete_expired_events(SingleTenant.get_default_user())
    end

    :ok
  end

  @spec delete_expired_events(User.t() | nil) :: :ok
  defp delete_expired_events(nil), do: :ok

  defp delete_expired_events(%User{} = user) do
    backend = SingleTenant.get_default_backend()

    user
    |> Sources.list_sources_by_user()
    |> Enum.each(&delete_expired_events(Sources.put_retention_days(&1), backend))
  end

  @spec delete_expired_events(Source.t(), Backend.t()) :: :ok
  defp delete_expired_events(%Source{retention_days: days} = source, backend)
       when is_integer(days) and days > 0 do
    cutoff = NaiveDateTime.add(NaiveDateTime.utc_now(), -days, :day)

    case PostgresAdaptor.delete_log_events_before(source, backend, cutoff) do
      {:ok, 0} ->
        :ok

      {:ok, count} ->
        Logger.info("Deleted #{count} log events older than #{days} days",
          source_id: source.token
        )

      {:error, reason} ->
        Logger.warning("Could not delete expired log events: #{inspect(reason)}",
          source_id: source.token
        )
    end
  end

  defp delete_expired_events(%Source{}, _backend), do: :ok
end
