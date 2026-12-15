defmodule Logflare.Alerting.Issues do
  @moduledoc """
  Ingests into `system.alerts` an issue snapshot (`kind: issue`) when a checked issue opens or
  changes, and an `opened` update (`kind: issue_update`) when it opens.
  """

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Alerting.Fingerprint
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Backends.Backend
  alias Logflare.Backends.QueryError
  alias Logflare.Endpoints
  alias Logflare.Sources
  alias Logflare.Sql
  alias Logflare.User

  @doc "Runs the check on the issue store, or on the check backend, and ingests changed issues."
  @spec run(AlertQuery.t()) :: {:ok, map()} | {:error, term()}
  def run(%AlertQuery{user: %User{} = user} = alert) do
    with %Backend{} = store <- issue_store(user) || {:error, :no_issue_store},
         {:ok, check_backend} <- fetch_check_backend(alert),
         :ok <- Sources.create_alerts_source(user.id),
         {:error, %QueryError{} = error} <- check(store, check_backend, alert) do
      {:error, error.description || Atom.to_string(error.kind)}
    end
  end

  defp fetch_check_backend(%AlertQuery{check_backend_id: nil}), do: {:ok, nil}

  defp fetch_check_backend(%AlertQuery{check_backend_id: id, user_id: user_id}) do
    with {:error, :not_found} <- Backends.fetch_backend_by(id: id, user_id: user_id),
         do: {:error, :check_backend_not_found}
  end

  defp check(store, check_backend, %AlertQuery{language: language, user: user} = alert) do
    if in_store?(store, check_backend, language) do
      with {:ok, sql} <- Sql.transform(language, alert.query, user),
           do: transition(store, alert, checked_sql(language, alert, sql))
    else
      query = {language, checked_sql(language, alert, alert.query)}

      with {:ok, %{rows: rows}} <-
             Endpoints.run_query_string(user, query,
               backend_id: check_backend && check_backend.id
             ),
           do: transition(store, alert, rows_sql(store), rows_params(store, rows))
    end
  end

  defp in_store?(%Backend{id: id}, %Backend{id: id}, _language), do: true
  defp in_store?(%Backend{type: :postgres}, nil, :pg_sql), do: true
  defp in_store?(%Backend{type: :clickhouse}, nil, :ch_sql), do: true
  defp in_store?(_store, _check_backend, _language), do: false

  defp rows_sql(%Backend{type: :postgres}),
    do:
      "SELECT * FROM jsonb_to_recordset($5::text::jsonb) " <>
        "AS c(fingerprint text, project text, title text, description text)"

  defp rows_sql(%Backend{type: :clickhouse}) do
    """
    SELECT tupleElement(r, 'fingerprint') AS fingerprint, tupleElement(r, 'project') AS project,
      tupleElement(r, 'title') AS title, tupleElement(r, 'description') AS description
    FROM (SELECT arrayJoin(JSONExtract({rows:String}, 'Array(Tuple(fingerprint String,
      project Nullable(String), title Nullable(String), description Nullable(String)))')) AS r)
    """
  end

  defp rows_params(%Backend{type: :postgres}, rows), do: [Jason.encode!(rows)]
  defp rows_params(%Backend{type: :clickhouse}, rows), do: %{"rows" => Jason.encode!(rows)}

  @doc "Returns the default ingest, or single-tenant, ClickHouse or Postgres backend."
  @spec issue_store(User.t()) :: Backend.t() | nil
  def issue_store(%User{} = user) do
    Enum.find(
      Backends.Cache.list_default_ingest_backends(user.id) ++ [Backends.get_default_backend(user)],
      &(&1.type in [:clickhouse, :postgres])
    )
  end

  @doc "Wraps a check to return `fingerprint`, `project`, `title` and `description`."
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

  @doc "Diffs checked rows against the latest snapshots and ingests the changed issues."
  @spec transition(Backend.t(), AlertQuery.t(), String.t(), list() | map()) ::
          {:ok, %{String.t() => non_neg_integer()}} | {:error, term()}
  def transition(%Backend{} = store, %AlertQuery{} = alert, checked_sql, checked_params \\ []) do
    source = Sources.get_by(user_id: alert.user_id, system_source_type: :alerts)
    now = DateTime.to_iso8601(DateTime.utc_now())

    with :ok <- Backends.start_for_ingest(source),
         {:ok, rows} <- changed(store, alert, source, now, checked_sql, checked_params),
         opened = Enum.filter(rows, &(&1["opened"] in [true, 1])),
         events = Enum.map(rows, &snapshot(alert, &1, now)) ++ opened_updates(alert, opened),
         {:ok, _} <- Backends.ingest_logs(events, source) do
      {:ok, %{"snapshots" => length(rows), "opened" => length(opened)}}
    end
  end

  defp snapshot(alert, row, now) do
    row
    |> Map.take(["fingerprint", "project", "title", "description", "first_seen"])
    |> Map.merge(%{
      "kind" => "issue",
      "event_message" => row["title"] || alert.rule_key,
      "rule_key" => alert.rule_key,
      "severity" => alert.severity && Atom.to_string(alert.severity),
      "category" => alert.category,
      "last_seen" => now
    })
  end

  defp opened_updates(alert, rows) do
    run_id = Ecto.UUID.generate()

    for row <- rows do
      %{
        "kind" => "issue_update",
        "event_message" => "opened",
        "project" => row["project"],
        "fingerprint" => row["fingerprint"],
        "rule_key" => alert.rule_key,
        "change_type" => "opened",
        "status" => "open",
        "run_id" => run_id
      }
    end
  end

  defp changed(%Backend{type: :postgres} = store, alert, source, now, checked_sql, params) do
    severity = alert.severity && Atom.to_string(alert.severity)
    params = [alert.rule_key, severity, alert.category, now | params]
    sql = pg_changed(pg_table(store, source), checked_sql)

    with {:ok, %QueryResult{rows: rows}} <-
           PostgresAdaptor.execute_query(store, {sql, params}, []),
         do: {:ok, rows}
  end

  defp changed(%Backend{type: :clickhouse} = store, alert, source, now, checked_sql, params) do
    params =
      Map.merge(Map.new(params), %{
        "source" => Atom.to_string(source.token),
        "rule_key" => alert.rule_key,
        "severity" => to_string(alert.severity),
        "category" => to_string(alert.category),
        "now" => now
      })

    table = ClickHouseAdaptor.clickhouse_ingest_table_name(store, :log)
    opts = [read_cluster: read_cluster(store)]

    with {:ok, {rows, _bytes}} <-
           ClickHouseAdaptor.execute_ch_query(store, ch_changed(table, checked_sql), params, opts),
         do: {:ok, rows}
  end

  defp read_cluster(%Backend{config: config}),
    do: config[:default_read_cluster] || List.first(Map.keys(config[:read_only_urls] || %{}))

  defp ch_changed(table, checked_sql) do
    """
    WITH checked AS (
      SELECT fingerprint, any(ifNull(project, '')) AS project, any(ifNull(title, '')) AS title,
        any(ifNull(description, '')) AS description
      FROM (#{checked_sql}) c GROUP BY fingerprint
    ),
    latest AS (
      SELECT log_attributes['fingerprint'] AS fingerprint,
        argMax(log_attributes['title'], timestamp) AS title,
        argMax(log_attributes['description'], timestamp) AS description,
        argMax(log_attributes['severity'], timestamp) AS severity,
        argMax(log_attributes['category'], timestamp) AS category,
        argMax(log_attributes['first_seen'], timestamp) AS first_seen
      FROM #{table}
      WHERE source_uuid = {source:String} AND log_attributes['kind'] = 'issue'
        AND log_attributes['rule_key'] = {rule_key:String}
      GROUP BY fingerprint
    )
    SELECT c.fingerprint AS fingerprint, c.project AS project, c.title AS title,
      c.description AS description, l.fingerprint = '' AS opened,
      if(opened, {now:String}, l.first_seen) AS first_seen
    FROM checked c LEFT JOIN latest l ON c.fingerprint = l.fingerprint
    WHERE opened OR (l.title, l.description, l.severity, l.category)
      != (c.title, c.description, {severity:String}, {category:String})
    """
  end

  defp pg_table(%Backend{config: %{schema: schema}}, source) when is_binary(schema),
    do: "#{schema}.#{PostgresAdaptor.table_name(source)}"

  defp pg_table(_backend, source), do: PostgresAdaptor.table_name(source)

  defp pg_changed(table, checked_sql) do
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
      FROM #{table} WHERE body->>'kind' = 'issue' AND body->>'rule_key' = $1::text
      ORDER BY body->>'fingerprint', timestamp DESC
    )
    SELECT c.*, l.fingerprint IS NULL AS opened, coalesce(l.first_seen, $4::text) AS first_seen
    FROM checked c LEFT JOIN latest l USING (fingerprint)
    WHERE l.fingerprint IS NULL
      OR (l.title, l.description, l.severity, l.category)
        IS DISTINCT FROM (c.title, c.description, $2::text, $3::text)
    """
  end
end
