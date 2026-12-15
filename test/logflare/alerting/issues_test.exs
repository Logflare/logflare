defmodule Logflare.Alerting.IssuesTest do
  use Logflare.DataCase, async: false

  import Logflare.ClickHouseMappedEvents, only: [build_mapped_log_event: 1]

  alias Logflare.Alerting
  alias Logflare.Alerting.Fingerprint
  alias Logflare.Alerting.Issues
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Endpoints
  alias Logflare.SingleTenant
  alias Logflare.Sources
  alias Logflare.TestUtils

  @rule [
    rule_key: "db.conns",
    group_by_keys: ["project", "function"],
    severity: :critical,
    category: "database",
    title_column: "title",
    description_column: "body"
  ]

  setup do
    start_supervised!(Logflare.SystemMetricsSup)
    :ok
  end

  defp check(rows) do
    Enum.map_join(rows, " UNION ALL ", fn {project, function, title} ->
      "SELECT '#{project}' AS project, '#{function}' AS function, '#{title}' AS title, 'd' AS body"
    end)
  end

  test "issue_store/1 returns the default ingest ClickHouse backend, else nil" do
    insert(:plan)
    assert Issues.issue_store(insert(:user)) == nil

    user = insert(:user)
    %{id: id} = insert(:backend, user: user, type: :clickhouse, default_ingest?: true)
    assert %{id: ^id} = Issues.issue_store(user)
  end

  describe "Postgres issue store" do
    TestUtils.setup_single_tenant(seed_user: true, backend_type: :postgres)

    setup do
      user = SingleTenant.get_default_user()
      :ok = Sources.create_alerts_source(user.id)
      alert = insert(:alert, [user: user, language: :pg_sql] ++ @rule)
      %{user: user, store: Issues.issue_store(user), alert: alert}
    end

    defp bodies(store, user, kind, count) do
      table =
        PostgresAdaptor.table_name(Sources.get_by(user_id: user.id, system_source_type: :alerts))

      sql = "SELECT body::text AS body FROM #{table} WHERE body->>'kind' = $1 ORDER BY timestamp"

      TestUtils.retry_assert(fn ->
        assert {:ok, %{rows: rows}} = PostgresAdaptor.execute_query(store, {sql, [kind]}, [])
        assert length(rows) == count
        Enum.map(rows, &Jason.decode!(&1["body"]))
      end)
    end

    test "transition/4 opens issues once and snapshots content changes", %{
      user: user,
      store: store,
      alert: alert
    } do
      run = &Issues.transition(store, alert, Issues.checked_sql(:pg_sql, alert, check(&1)))
      fingerprint = Fingerprint.compute("db.conns", %{"project" => "p1", "function" => "f1"})

      assert {:ok, %{"snapshots" => 2, "opened" => 2}} =
               run.([{"p1", "f1", "A"}, {"p1", "f2", "A"}])

      assert [%{"first_seen" => first_seen} = issue] =
               store
               |> bodies(user, "issue", 2)
               |> Enum.filter(&(&1["fingerprint"] == fingerprint))

      assert %{"title" => "A", "description" => "d", "severity" => "critical"} = issue
      assert [%{"change_type" => "opened"}, _] = bodies(store, user, "issue_update", 2)

      assert {:ok, %{"snapshots" => 0, "opened" => 0}} = run.([{"p1", "f1", "A"}])
      assert {:ok, %{"snapshots" => 1, "opened" => 0}} = run.([{"p1", "f1", "B"}])

      assert %{"title" => "B", "first_seen" => ^first_seen} =
               List.last(bodies(store, user, "issue", 3))
    end

    test "run_alert/1 runs an in-store check inside the read query", %{alert: alert} do
      reject(Endpoints, :run_query_string, 3)

      assert {:error, "invalid_query"} = Alerting.run_alert(%{alert | query: "SELECT nope"})

      assert {:ok, %{"opened" => 1}} =
               Alerting.run_alert(%{alert | query: check([{"p1", "f1", "A"}])})
    end

    test "run_alert/1 sends the rows of an owned check backend in one batch", %{
      user: user,
      alert: alert
    } do
      %{id: id} = insert(:backend, user: user, type: :bigquery)
      other = insert(:backend, user: insert(:user), type: :bigquery)
      alert = %{alert | language: :bq_sql}

      expect(Endpoints, :run_query_string, fn _user, {:bq_sql, _sql}, opts ->
        assert opts[:backend_id] == id
        {:ok, %{rows: [%{"fingerprint" => "fp", "project" => "p1", "title" => "t"}]}}
      end)

      assert {:ok, %{"opened" => 1}} = Alerting.run_alert(%{alert | check_backend_id: id})

      assert {:error, :check_backend_not_found} =
               Alerting.run_alert(%{alert | check_backend_id: other.id})
    end
  end

  describe "ClickHouse issue store" do
    setup do
      insert(:plan)
      user = insert(:user)
      {_source, store} = setup_clickhouse_test(user: user, default_ingest_backend?: true)
      start_supervised!({ClickHouseAdaptor, store})
      :ok = ClickHouseAdaptor.provision_ingest_tables(store)
      :ok = Sources.create_alerts_source(user.id)
      alert = insert(:alert, [user: user, language: :ch_sql] ++ @rule)
      %{user: user, store: store, alert: alert}
    end

    defp ch_events(store, count) do
      sql =
        "SELECT log_attributes FROM #{ClickHouseAdaptor.clickhouse_ingest_table_name(store, :log)} " <>
          "WHERE source_name = 'system.alerts' ORDER BY log_attributes['kind'], timestamp"

      TestUtils.retry_assert([duration: 15_000], fn ->
        assert {:ok, {rows, _}} = ClickHouseAdaptor.execute_ch_query(store, sql, %{}, [])
        assert length(rows) == count
        Enum.map(rows, & &1["log_attributes"])
      end)
    end

    test "transition/4 opens an issue once", %{store: store, alert: alert} do
      checked = Issues.checked_sql(:ch_sql, alert, check([{"p1", "f1", "A"}]))

      assert {:ok, %{"snapshots" => 1, "opened" => 1}} = Issues.transition(store, alert, checked)
      ch_events(store, 2)
      assert {:ok, %{"snapshots" => 0, "opened" => 0}} = Issues.transition(store, alert, checked)
    end

    test "transition/4 reads on a read-only cluster when configured", %{
      user: user,
      store: store,
      alert: alert
    } do
      config = %{read_only_urls: %{"ro" => "http://localhost:8123"}}
      {_source, ro_store} = setup_clickhouse_test(user: user, config: config)
      :ok = ClickHouseAdaptor.provision_ingest_tables(ro_store)
      checked = Issues.checked_sql(:ch_sql, alert, check([{"p1", "f1", "A"}]))
      pid = self()
      handler = fn _, _, meta, _ -> send(pid, {:read_cluster, meta.read_cluster}) end
      :telemetry.attach(pid, [:logflare, :clickhouse, :read_pool, :checkout], handler, nil)
      on_exit(fn -> :telemetry.detach(pid) end)

      for {backend, cluster} <- [{store, "(unlabeled)"}, {ro_store, "ro"}] do
        assert {:ok, _} = Issues.transition(backend, alert, checked)
        assert_received {:read_cluster, ^cluster}
      end
    end

    test "run_alert/1 opens issues from signals ingested into a source", %{
      user: user,
      store: store,
      alert: alert
    } do
      source = insert(:source, user: user, name: "postgres.logs")

      ingest = fn events ->
        events =
          for {project, message} <- events,
              do:
                build_mapped_log_event(
                  source: source,
                  message: message,
                  body: %{"project" => project}
                )

        :ok = ClickHouseAdaptor.insert_log_events(store, events, :log)
      end

      alert = %{
        alert
        | group_by_keys: ["project"],
          query: """
          SELECT project, count() AS errors, concat('Errors: ', toString(errors)) AS title,
            'Refused' AS body
          FROM #{ClickHouseAdaptor.clickhouse_ingest_table_name(store, :log)}
          WHERE source_uuid = '#{source.token}' AND event_message = 'refused'
          GROUP BY project HAVING errors >= 2
          """
      }

      fingerprint = Fingerprint.compute("db.conns", %{"project" => "p1"})
      ingest.([{"p1", "refused"}, {"p1", "refused"}, {"p1", "ok"}, {"p2", "refused"}])
      assert {:ok, %{"snapshots" => 1, "opened" => 1}} = Alerting.run_alert(alert)

      assert [
               %{
                 "fingerprint" => ^fingerprint,
                 "title" => "Errors: 2",
                 "first_seen" => first_seen
               },
               %{
                 "fingerprint" => ^fingerprint,
                 "kind" => "issue_update",
                 "change_type" => "opened"
               }
             ] = ch_events(store, 2)

      assert {:ok, %{"snapshots" => 0, "opened" => 0}} = Alerting.run_alert(alert)
      ingest.([{"p1", "refused"}, {"p2", "refused"}])
      assert {:ok, %{"snapshots" => 2, "opened" => 1}} = Alerting.run_alert(alert)

      assert [%{"first_seen" => ^first_seen}] =
               Enum.filter(ch_events(store, 5), &(&1["title"] == "Errors: 3"))
    end

    test "run_alert/1 ingests the rows of a check on another backend", %{
      user: user,
      store: store,
      alert: alert
    } do
      other = insert(:backend, user: user, type: :bigquery)

      expect(Endpoints, :run_query_string, fn _user, {:bq_sql, _sql}, _opts ->
        {:ok, %{rows: [%{"fingerprint" => "fp", "project" => nil, "title" => "t"}]}}
      end)

      assert {:ok, %{"opened" => 1}} =
               Alerting.run_alert(%{alert | language: :bq_sql, check_backend_id: other.id})

      assert [%{"kind" => "issue", "fingerprint" => "fp"}, _] = ch_events(store, 2)
    end
  end
end
