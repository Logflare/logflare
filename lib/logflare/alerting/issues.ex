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
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Backends.Backend
  alias Logflare.Endpoints
  alias Logflare.Sources
  alias Logflare.Sql
  alias Logflare.User

  @doc """
  Runs the check of the alert and writes its issues to the issue store. A check on the issue
  store runs inside the transition statement; a check on another backend sends its rows in one
  batch. A failed check writes nothing.
  """
  @spec run(AlertQuery.t()) :: {:ok, map()} | {:error, term()}
  def run(%AlertQuery{user: %User{} = user} = alert) do
    with {:ok, store} <- fetch_issue_store(user),
         {:ok, check_backend} <- fetch_check_backend(alert) do
      :ok = Sources.create_alert_issue_sources(user.id)
      :ok = create_tables(store, user.id)
      check(store, check_backend, alert)
    end
  end

  defp fetch_issue_store(user) do
    case issue_store(user) do
      nil -> {:error, :no_issue_store}
      store -> {:ok, store}
    end
  end

  defp fetch_check_backend(%AlertQuery{check_backend_id: nil}), do: {:ok, nil}

  defp fetch_check_backend(%AlertQuery{check_backend_id: id, user_id: user_id}) do
    case Backends.fetch_backend_by(id: id, user_id: user_id) do
      {:ok, backend} -> {:ok, backend}
      {:error, :not_found} -> {:error, :check_backend_not_found}
    end
  end

  defp create_tables(%Backend{type: :postgres} = store, user_id) do
    for type <- [:alert_issues, :alert_issue_updates] do
      source = Sources.get_by(user_id: user_id, system_source_type: type)
      :ok = PostgresAdaptor.create_events_table({source, store})
    end

    :ok
  end

  defp create_tables(_store, _user_id), do: :ok

  defp check(store, check_backend, %AlertQuery{language: language} = alert) do
    if in_store?(store, check_backend, language) do
      with {:ok, sql} <- Sql.transform(language, alert.query, alert.user) do
        transition(store, alert, checked_sql(language, alert, sql))
      end
    else
      query = {language, checked_sql(language, alert, alert.query)}
      backend_id = check_backend && check_backend.id

      with {:ok, %{rows: rows}} <-
             Endpoints.run_query_string(alert.user, query, backend_id: backend_id) do
        transition_rows(store, alert, rows)
      end
    end
  end

  defp in_store?(%Backend{id: id}, %Backend{id: id}, _language), do: true
  defp in_store?(%Backend{type: :postgres}, nil, :pg_sql), do: true
  defp in_store?(%Backend{type: :clickhouse}, nil, :ch_sql), do: true
  defp in_store?(_store, _check_backend, _language), do: false

  defp transition_rows(_store, _alert, []), do: {:ok, %{}}

  defp transition_rows(%Backend{type: :postgres} = store, alert, rows) do
    sql =
      "SELECT * FROM jsonb_to_recordset($8::text::jsonb) " <>
        "AS c(fingerprint text, project text, title text, description text)"

    transition(store, alert, sql, [Jason.encode!(rows)])
  end

  defp transition_rows(%Backend{type: :clickhouse} = store, alert, rows) do
    sql = """
    SELECT tupleElement(r, 'fingerprint') AS fingerprint, tupleElement(r, 'project') AS project,
      tupleElement(r, 'title') AS title, tupleElement(r, 'description') AS description
    FROM (SELECT arrayJoin(JSONExtract({rows:String}, 'Array(Tuple(fingerprint String,
      project Nullable(String), title Nullable(String), description Nullable(String)))')) AS r)
    """

    transition(store, alert, sql, %{"rows" => Jason.encode!(rows)})
  end

  @doc """
  Returns the backend that holds the issues of the user: the default ingest ClickHouse or
  Postgres backend, or the single-tenant Postgres backend.
  """
  @spec issue_store(User.t()) :: Backend.t() | nil
  def issue_store(%User{} = user) do
    Enum.find(
      Backends.Cache.list_default_ingest_backends(user.id) ++ [Backends.get_default_backend(user)],
      &(&1.type in [:clickhouse, :postgres])
    )
  end

  defp issue_sources(user_id) do
    for type <- [:alert_issues, :alert_issue_updates],
        do: Sources.get_by(user_id: user_id, system_source_type: type)
  end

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
  @spec transition(Backend.t(), AlertQuery.t(), String.t(), list() | map()) ::
          {:ok, %{String.t() => non_neg_integer()}} | {:error, term()}
  def transition(backend, alert, checked_sql, checked_params \\ [])

  def transition(
        %Backend{type: :postgres} = backend,
        %AlertQuery{} = alert,
        checked_sql,
        checked_params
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

    [issues, updates] = for source <- issue_sources(alert.user_id), do: pg_table(backend, source)
    sql = pg_transition(issues, updates, checked_sql)

    with {:ok, %QueryResult{rows: [counts]}} <-
           PostgresAdaptor.execute_query(backend, {sql, params}, []) do
      {:ok, counts}
    end
  end

  def transition(
        %Backend{type: :clickhouse} = backend,
        %AlertQuery{} = alert,
        checked_sql,
        params
      ) do
    [issues, updates] =
      for source <- issue_sources(alert.user_id), do: Atom.to_string(source.token)

    table = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

    params =
      Map.merge(Map.new(params), %{
        "issues" => issues,
        "updates" => updates,
        "rule_key" => alert.rule_key,
        "severity" => to_string(alert.severity),
        "category" => to_string(alert.category),
        "run_id" => Ecto.UUID.generate(),
        "now" => DateTime.to_iso8601(DateTime.utc_now())
      })

    with {:ok, _} <-
           ClickHouseAdaptor.execute_ch_query(
             backend,
             ch_transition(table, checked_sql),
             params,
             []
           ),
         do: {:ok, %{}}
  end

  defp ch_transition(table, checked_sql) do
    """
    INSERT INTO #{table} (id, source_uuid, source_name, project, event_message, log_attributes, timestamp)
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
      WHERE source_uuid = {issues:String} AND log_attributes['rule_key'] = {rule_key:String}
      GROUP BY fingerprint
    ),
    changed AS (
      SELECT c.fingerprint AS fingerprint, c.project AS project, c.title AS title,
        c.description AS description, l.fingerprint = '' AS opened,
        if(opened, {now:String}, l.first_seen) AS first_seen
      FROM checked c LEFT JOIN latest l ON c.fingerprint = l.fingerprint
      WHERE opened OR (l.title, l.description, l.severity, l.category)
        != (c.title, c.description, {severity:String}, {category:String})
    )
    SELECT * FROM (
      SELECT generateUUIDv4(), {issues:String}, 'system.alert_issues', project, title,
        map('project', project, 'fingerprint', fingerprint, 'rule_key', {rule_key:String},
          'title', title, 'description', description, 'severity', {severity:String},
          'category', {category:String}, 'first_seen', first_seen, 'last_seen', {now:String}),
        parseDateTime64BestEffort({now:String}, 6)
      FROM changed
      UNION ALL
      SELECT generateUUIDv4(), {updates:String}, 'system.alert_issue_updates', project, 'opened',
        map('project', project, 'fingerprint', fingerprint, 'rule_key', {rule_key:String},
          'change_type', 'opened', 'status', 'open', 'run_id', {run_id:String}),
        parseDateTime64BestEffort({now:String}, 6)
      FROM changed WHERE opened
    )
    """
  end

  defp pg_table(%Backend{config: %{schema: schema}}, source) when is_binary(schema),
    do: "#{schema}.#{PostgresAdaptor.table_name(source)}"

  defp pg_table(_backend, source), do: PostgresAdaptor.table_name(source)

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
