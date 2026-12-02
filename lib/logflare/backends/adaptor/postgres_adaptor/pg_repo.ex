defmodule Logflare.Backends.Adaptor.PostgresAdaptor.PgRepo do
  @moduledoc """
  Creates a Ecto.Repo for a source backend configuration, runs migrations and connects to it.

  Using the Source Backend source id we create a new Ecto.Repo which whom we will
  be able to connect to the configured PSQL URL, run migrations and insert data.
  """

  import Ecto.Query

  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Backends.Adaptor.PostgresAdaptor.PgLogEvent
  alias Logflare.Backends.Adaptor.PostgresAdaptor.SharedRepo
  alias Logflare.Backends.Backend
  alias Logflare.LogEvent
  alias Logflare.Sources.Source
  alias Ecto.Adapters.SQL

  @doc """
  Dynamically compiles a new Ecto.Repo module for a given source.
  Requires `:source` to be preloaded.
  """
  @spec create_repo(Backend.t()) :: atom()
  def create_repo(%Backend{} = backend) do
    {:ok, _} = SharedRepo.set_repo(backend)

    SharedRepo
  end

  @doc """
  Creates the Events table for the given source.
  """
  @spec create_events_table(Adaptor.source_backend()) ::
          :ok | {:error, :failed_migration}
  def create_events_table({source, backend}) do
    create_repo(backend)

    SharedRepo.with_repo(backend, fn ->
      SharedRepo.migrate!(source)
    end)
  end

  @doc """
  Returns the table name for a given Source.
  """
  @spec table_name(Source.t()) :: binary()
  def table_name(%Source{token: token}) do
    token
    |> Atom.to_string()
    |> String.replace("-", "_")
    |> then(&"log_events_#{&1}")
  end

  @doc """
  Drops the migration table.
  """
  @spec destroy_instance(Adaptor.source_backend(), timeout()) :: :ok
  def destroy_instance({source, backend}, timeout \\ 5000) do
    SharedRepo.with_repo(backend, fn ->
      do_destroy_instance(source, timeout)
    end)
  end

  defp do_destroy_instance(source, timeout) do
    if Process.whereis(SharedRepo) != nil do
      if SQL.table_exists?(SharedRepo, table_name(source)) do
        SharedRepo.down!(source)
      end

      SharedRepo.stop(timeout)
    end
  end

  @doc """
  Inserts a LogEvent into the given source backend table
  """
  @spec insert_log_event(Source.t(), Backend.t(), LogEvent.t()) :: {:ok, PgLogEvent.t()}
  def insert_log_event(source, backend, %LogEvent{} = le),
    do: insert_log_events(source, backend, [le])

  def insert_log_events(source, backend, events) when is_list(events) do
    table = PostgresAdaptor.table_name(source)

    schema = backend.config["schema"] || backend.config[:schema]

    event_params =
      Enum.map(events, fn log_event ->
        timestamp =
          log_event.body["timestamp"]
          |> DateTime.from_unix!(:microsecond)
          |> DateTime.to_naive()

        params = %{
          id: log_event.body["id"],
          event_message: log_event.body["event_message"],
          timestamp: timestamp,
          body: log_event.body
        }

        params
      end)

    SharedRepo.with_repo(backend, fn ->
      {count, _} = SharedRepo.insert_all(table, event_params, prefix: schema)
      {:ok, count}
    end)
  end

  @doc """
  Deletes the events of the given source with a timestamp before `cutoff`, `batch_size`
  rows at a time, and returns how many were deleted.
  """
  @spec delete_log_events_before(Source.t(), Backend.t(), NaiveDateTime.t(), pos_integer()) ::
          {:ok, non_neg_integer()} | {:error, :cannot_connect}
  def delete_log_events_before(source, backend, cutoff, batch_size \\ 10_000) do
    table = table_name(source)
    schema = backend.config["schema"] || backend.config[:schema]

    SharedRepo.with_repo(backend, fn ->
      if events_table_exists?(table, schema) do
        {:ok, delete_batches(table, schema, cutoff, batch_size, 0)}
      else
        {:ok, 0}
      end
    end)
  end

  @spec events_table_exists?(binary(), binary() | nil) :: boolean()
  defp events_table_exists?(table, schema) do
    from(t in "tables",
      prefix: "information_schema",
      where: t.table_name == ^table,
      where: t.table_schema == fragment("coalesce(?, current_schema())", type(^schema, :string))
    )
    |> SharedRepo.exists?()
  end

  @spec delete_batches(
          binary(),
          binary() | nil,
          NaiveDateTime.t(),
          pos_integer(),
          non_neg_integer()
        ) :: non_neg_integer()
  defp delete_batches(table, schema, cutoff, batch_size, deleted) do
    expired_ids =
      from(e in table, where: e.timestamp < ^cutoff, select: e.id, limit: ^batch_size)
      |> put_query_prefix(schema)

    {count, _} =
      from(e in table, where: e.id in subquery(expired_ids))
      |> put_query_prefix(schema)
      |> SharedRepo.delete_all()

    case count do
      ^batch_size -> delete_batches(table, schema, cutoff, batch_size, deleted + count)
      _ -> deleted + count
    end
  end
end
