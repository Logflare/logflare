defmodule Logflare.Alerting.IssuesTest do
  use Logflare.DataCase, async: false

  alias Logflare.Alerting.Fingerprint
  alias Logflare.Alerting.Issues
  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Backends.Adaptor.QueryResult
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

    %{user: user, backend: backend, alert: alert}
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

  test "transition/4 writes nothing when issues are unchanged", %{backend: backend, alert: alert} do
    rows = [{"p1", "f1", "Too many"}]

    assert {:ok, %{"snapshots" => 1, "opened" => 1}} = run(backend, alert, rows)
    assert {:ok, %{"snapshots" => 0, "opened" => 0}} = run(backend, alert, rows)
  end

  test "transition/4 writes a snapshot when content changes", %{
    user: user,
    backend: backend,
    alert: alert
  } do
    {:ok, _} = run(backend, alert, [{"p1", "f1", "Too many"}])

    assert {:ok, %{"snapshots" => 1, "opened" => 0}} =
             run(backend, alert, [{"p1", "f1", "Way too many"}])

    assert [first, second] = bodies(user, backend, :alert_issues)
    assert second["title"] == "Way too many"
    assert second["first_seen"] == first["first_seen"]
  end

  test "issue_store/1 returns nil without a ClickHouse or Postgres store", %{user: user} do
    assert Issues.issue_store(user) == nil
  end

  test "issue_store/1 returns the default ingest ClickHouse backend", %{user: user} do
    %{id: id} = insert(:backend, user: user, type: :clickhouse, default_ingest?: true)

    assert %{id: ^id} = Issues.issue_store(user)
  end

  test "issue_store/1 returns the single-tenant Postgres backend", %{user: user} do
    single_tenant = Application.get_env(:logflare, :single_tenant)
    adapter = Application.get_env(:logflare, :postgres_backend_adapter)
    Application.put_env(:logflare, :single_tenant, true)
    Application.put_env(:logflare, :postgres_backend_adapter, url: "postgresql://localhost/db")

    on_exit(fn ->
      Application.put_env(:logflare, :single_tenant, single_tenant)
      Application.put_env(:logflare, :postgres_backend_adapter, adapter)
    end)

    assert %{type: :postgres} = Issues.issue_store(user)
  end
end
