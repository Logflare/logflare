defmodule Logflare.Alerting.IssuesTest do
  use Logflare.DataCase, async: false

  alias Logflare.Alerting
  alias Logflare.Alerting.Fingerprint
  alias Logflare.Alerting.Issues
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Endpoints
  alias Logflare.Sources

  setup do
    insert(:plan)
    user = insert(:user)
    repo = Application.get_env(:logflare, Logflare.Repo)

    url =
      "postgresql://#{repo[:username]}:#{repo[:password]}@#{repo[:hostname]}/#{repo[:database]}"

    backend = insert(:backend, user: user, type: :postgres, config: %{url: url, schema: nil})

    :ok = Sources.create_alert_issue_sources(user.id)

    for type <- [:alert_issues, :alert_issue_updates] do
      source = Sources.get_by(user_id: user.id, system_source_type: type)
      :ok = PostgresAdaptor.create_events_table({source, backend})
    end

    alert =
      insert(:alert,
        user: user,
        rule_key: "db.conns",
        group_by_keys: ["project", "function"],
        severity: :critical,
        category: "database",
        title_column: "title",
        description_column: "body"
      )

    %{user: user, backend: backend, alert: alert, url: url}
  end

  defp single_tenant(url) do
    env =
      Map.new(
        [:single_tenant, :postgres_backend_adapter],
        &{&1, Application.get_env(:logflare, &1)}
      )

    Application.put_env(:logflare, :single_tenant, true)
    Application.put_env(:logflare, :postgres_backend_adapter, url: url)

    on_exit(fn ->
      Enum.each(env, fn {key, value} -> Application.put_env(:logflare, key, value) end)
    end)
  end

  defp check(rows) do
    rows
    |> Enum.map_join(" UNION ALL ", fn {project, function, title} ->
      "SELECT '#{project}' AS project, '#{function}' AS function, '#{title}' AS title, 'd' AS body"
    end)
  end

  defp run(backend, alert, rows) do
    Issues.transition(backend, alert, Issues.checked_sql(:pg_sql, alert, check(rows)))
  end

  defp bodies(user, backend, type) do
    source = Sources.get_by(user_id: user.id, system_source_type: type)
    table = PostgresAdaptor.table_name(source)

    {:ok, %QueryResult{rows: rows}} =
      PostgresAdaptor.execute_query(
        backend,
        "SELECT body::text AS body FROM #{table} ORDER BY timestamp",
        []
      )

    Enum.map(rows, &Jason.decode!(&1["body"]))
  end

  test "transition/4 opens an issue per group", %{user: user, backend: backend, alert: alert} do
    assert {:ok, %{"snapshots" => 2, "opened" => 2}} =
             run(backend, alert, [{"p1", "f1", "Too many"}, {"p1", "f2", "Too many"}])

    fingerprint = Fingerprint.compute("db.conns", %{"project" => "p1", "function" => "f1"})

    assert [
             %{
               "fingerprint" => ^fingerprint,
               "project" => "p1",
               "rule_key" => "db.conns",
               "title" => "Too many",
               "description" => "d",
               "severity" => "critical",
               "category" => "database",
               "first_seen" => _,
               "last_seen" => _
             }
           ] =
             user
             |> bodies(backend, :alert_issues)
             |> Enum.filter(&(&1["fingerprint"] == fingerprint))

    assert [
             %{"change_type" => "opened", "status" => "open", "run_id" => _, "project" => "p1"},
             %{"change_type" => "opened", "status" => "open"}
           ] = bodies(user, backend, :alert_issue_updates)
  end

  test "transition/4 writes a snapshot only when content changes", %{
    user: user,
    backend: backend,
    alert: alert
  } do
    assert {:ok, %{"snapshots" => 1, "opened" => 1}} = run(backend, alert, [{"p1", "f1", "A"}])
    assert {:ok, %{"snapshots" => 0, "opened" => 0}} = run(backend, alert, [{"p1", "f1", "A"}])
    assert {:ok, %{"snapshots" => 1, "opened" => 0}} = run(backend, alert, [{"p1", "f1", "B"}])

    assert [first, second] = bodies(user, backend, :alert_issues)
    assert second["title"] == "B"
    assert second["first_seen"] == first["first_seen"]
  end

  test "transition/4 inserts both issue sources into the ClickHouse logs table", %{
    user: user,
    alert: alert
  } do
    backend = insert(:backend, user: user, type: :clickhouse)
    table = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)
    issues = Sources.get_by(user_id: user.id, system_source_type: :alert_issues)
    updates = Sources.get_by(user_id: user.id, system_source_type: :alert_issue_updates)

    expect(ClickHouseAdaptor, :execute_ch_query, fn ^backend, sql, params, [] ->
      assert sql =~ "INSERT INTO #{table} "
      assert sql =~ "FROM (SELECT 1) c"
      assert sql =~ "'system.alert_issues'"
      assert sql =~ "'system.alert_issue_updates'"
      assert sql =~ "FROM changed WHERE opened"

      assert %{
               "issues" => issues_uuid,
               "updates" => updates_uuid,
               "rule_key" => "db.conns",
               "severity" => "critical",
               "category" => "database",
               "run_id" => _,
               "now" => _
             } = params

      assert issues_uuid == Atom.to_string(issues.token)
      assert updates_uuid == Atom.to_string(updates.token)
      {:ok, {[], 0}}
    end)

    assert {:ok, %{}} = Issues.transition(backend, alert, "SELECT 1")
  end

  test "issue_store/1 returns nil without a ClickHouse or Postgres store", %{user: user} do
    assert Issues.issue_store(user) == nil
  end

  test "issue_store/1 returns the default ingest ClickHouse backend", %{user: user} do
    %{id: id} = insert(:backend, user: user, type: :clickhouse, default_ingest?: true)

    assert %{id: ^id} = Issues.issue_store(user)
  end

  test "issue_store/1 returns the single-tenant Postgres backend", %{user: user, url: url} do
    single_tenant(url)
    assert %{type: :postgres} = Issues.issue_store(user)
  end

  describe "run_alert/1 with an issue rule" do
    setup %{url: url} do
      single_tenant = Application.get_env(:logflare, :single_tenant)
      adapter = Application.get_env(:logflare, :postgres_backend_adapter)
      Application.put_env(:logflare, :single_tenant, true)
      Application.put_env(:logflare, :postgres_backend_adapter, url: url)

      on_exit(fn ->
        Application.put_env(:logflare, :single_tenant, single_tenant)
        Application.put_env(:logflare, :postgres_backend_adapter, adapter)
      end)
    end

    test "runs a check on the issue store inside the transition", %{alert: alert} do
      alert = %{alert | language: :pg_sql, query: check([{"p1", "f1", "Too many"}])}

      reject(Endpoints, :run_query_string, 3)

      assert {:ok, %{"snapshots" => 1, "opened" => 1}} = Alerting.run_alert(alert)
      assert {:ok, %{"snapshots" => 0, "opened" => 0}} = Alerting.run_alert(alert)
    end

    test "sends the rows of a check on another backend in one batch", %{user: user, alert: alert} do
      other = insert(:backend, user: user, type: :bigquery)
      alert = %{alert | language: :bq_sql, query: "select 1", check_backend_id: other.id}
      other_id = other.id

      expect(Endpoints, :run_query_string, fn _user, {:bq_sql, sql}, opts ->
        assert sql =~ "FROM (select 1) c"
        assert opts[:backend_id] == other_id

        {:ok,
         %{
           rows: [
             %{"fingerprint" => "fp", "project" => "p1", "title" => "t", "description" => "d"}
           ]
         }}
      end)

      assert {:ok, %{"snapshots" => 1, "opened" => 1}} = Alerting.run_alert(alert)
    end

    test "rejects a check backend of another user", %{alert: alert} do
      other = insert(:backend, user: insert(:user), type: :bigquery)

      reject(Endpoints, :run_query_string, 3)

      assert {:error, :check_backend_not_found} =
               Alerting.run_alert(%{alert | language: :bq_sql, check_backend_id: other.id})
    end

    test "a failed check writes nothing", %{alert: alert} do
      assert {:error, _} = Alerting.run_alert(%{alert | language: :pg_sql, query: "SELECT nope"})

      alert = %{alert | language: :pg_sql, query: check([{"p1", "f1", "Too many"}])}
      assert {:ok, %{"opened" => 1}} = Alerting.run_alert(alert)
    end
  end
end
