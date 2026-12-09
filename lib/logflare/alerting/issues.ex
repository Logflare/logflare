defmodule Logflare.Alerting.Issues do
  @moduledoc """
  Writes issue snapshots to `system.alert_issues` and status changes to
  `system.alert_issue_updates` with one transition statement in the issue store.

  A snapshot is written when an issue opens or its title, description, severity or category
  changes. An `opened` update record is written when an issue opens. All state is read from the
  issue store, so a restart does not create duplicates.
  """

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Alerting.Fingerprint
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Backends.Backend
  alias Logflare.Sources
  alias Logflare.User

  @doc """
  Returns the backend that holds the issues of the user: the default ingest ClickHouse or
  Postgres backend, or the single-tenant Postgres backend.
  """
  @spec issue_store(User.t()) :: Backend.t() | nil
  def issue_store(%User{id: user_id} = user) do
    user_id
    |> Backends.Cache.list_default_ingest_backends()
    |> Enum.find(&(&1.type in [:clickhouse, :postgres])) ||
      single_tenant_store(Backends.get_default_backend(user))
  end

  defp single_tenant_store(%Backend{type: :postgres} = backend), do: backend
  defp single_tenant_store(_backend), do: nil

  @doc """
  Wraps a check query so that it returns `fingerprint`, `project`, `title` and `description`.
  """
  @spec checked_sql(:ch_sql | :bq_sql | :pg_sql, AlertQuery.t(), String.t()) :: String.t()
  def checked_sql(dialect, %AlertQuery{} = alert, check_sql) do
    fingerprint = Fingerprint.sql(dialect, alert.rule_key, alert.group_by_keys)

    "SELECT #{fingerprint} AS fingerprint, #{text(dialect, "project")} AS project, " <>
      "#{text(dialect, alert.title_column)} AS title, " <>
      "#{text(dialect, alert.description_column)} AS description FROM (#{check_sql}) c"
  end

  defp text(_dialect, nil), do: "NULL"
  defp text(:ch_sql, column), do: "toString(`#{column}`)"
  defp text(:bq_sql, column), do: "cast(`#{column}` as string)"
  defp text(:pg_sql, column), do: ~s|"#{column}"::text|

  @doc """
  Runs the transition statement for the checked rows of the alert in the issue store.
  """
  @spec transition(Backend.t(), AlertQuery.t(), String.t(), list()) ::
          {:ok, %{String.t() => non_neg_integer()}} | {:error, term()}
  def transition(
        %Backend{type: :postgres} = backend,
        %AlertQuery{} = alert,
        checked_sql,
        checked_params \\ []
      ) do
    now = DateTime.utc_now()

    params = [
      alert.rule_key,
      alert.severity && Atom.to_string(alert.severity),
      alert.category,
      Ecto.UUID.generate(),
      DateTime.to_naive(now),
      DateTime.to_iso8601(now),
      DateTime.to_unix(now, :microsecond) | checked_params
    ]

    sql =
      pg_transition(
        pg_table(backend, alert.user_id, :alert_issues),
        pg_table(backend, alert.user_id, :alert_issue_updates),
        checked_sql
      )

    with {:ok, %QueryResult{rows: [counts]}} <-
           PostgresAdaptor.execute_query(backend, {sql, params}, []) do
      {:ok, counts}
    end
  end

  defp pg_table(backend, user_id, type) do
    table =
      [user_id: user_id, system_source_type: type]
      |> Sources.get_by()
      |> PostgresAdaptor.table_name()

    case backend.config[:schema] || backend.config["schema"] do
      nil -> table
      schema -> "#{schema}.#{table}"
    end
  end

  defp pg_transition(issues, updates, checked_sql) do
    """
    WITH checked AS (
      SELECT DISTINCT ON (fingerprint) fingerprint, project, title, description
      FROM (#{checked_sql}) c ORDER BY fingerprint
    ),
    latest AS (
      SELECT DISTINCT ON (body->>'fingerprint') body->>'fingerprint' AS fingerprint,
        body->>'title' AS title, body->>'description' AS description,
        body->>'severity' AS severity, body->>'category' AS category,
        body->>'first_seen' AS first_seen
      FROM #{issues} WHERE body->>'rule_key' = $1::text
      ORDER BY body->>'fingerprint', timestamp DESC
    ),
    changed AS (
      SELECT gen_random_uuid()::text AS id, c.*, l.fingerprint IS NULL AS opened,
        coalesce(l.first_seen, $6::text) AS first_seen
      FROM checked c LEFT JOIN latest l USING (fingerprint)
      WHERE l.fingerprint IS NULL
        OR (l.title, l.description, l.severity, l.category)
          IS DISTINCT FROM (c.title, c.description, $2::text, $3::text)
    ),
    snapshots AS (
      INSERT INTO #{issues} (id, event_message, timestamp, body)
      SELECT id, coalesce(title, ''), $5::timestamp, jsonb_build_object(
        'id', id, 'timestamp', $7::bigint, 'event_message', coalesce(title, ''),
        'project', project, 'fingerprint', fingerprint, 'rule_key', $1::text,
        'title', title, 'description', description, 'severity', $2::text,
        'category', $3::text, 'first_seen', first_seen, 'last_seen', $6::text)
      FROM changed RETURNING 1
    ),
    updates AS (
      INSERT INTO #{updates} (id, event_message, timestamp, body)
      SELECT id, 'opened', $5::timestamp, jsonb_build_object(
        'id', id, 'timestamp', $7::bigint, 'event_message', 'opened',
        'project', project, 'fingerprint', fingerprint, 'rule_key', $1::text,
        'change_type', 'opened', 'status', 'open', 'run_id', $4::text)
      FROM (SELECT gen_random_uuid()::text AS id, project, fingerprint FROM changed WHERE opened) u
      RETURNING 1
    )
    SELECT (SELECT count(*) FROM snapshots) AS snapshots, (SELECT count(*) FROM updates) AS opened
    """
  end
end
