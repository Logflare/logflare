defmodule Logflare.Backends.Adaptor.ClickHouseAdaptor.SingleTenantIngestionTest do
  use Logflare.DataCase, async: false

  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ConnectionManager
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.Provisioner
  alias Logflare.SingleTenant
  alias Logflare.SystemMetrics.AllLogsLogged

  TestUtils.setup_single_tenant(
    backend_type: :clickhouse,
    seed_user: true,
    clickhouse_backend_adapter_opts: [
      url: "http://localhost:8123",
      database: "logflare_test",
      username: "logflare",
      password: "logflare",
      port: 8123
    ]
  )

  setup do
    insert(:plan, name: "Free")

    user = SingleTenant.get_default_user()
    source = insert(:source, user: user)
    backend = Logflare.Backends.get_default_backend(user)

    table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)
    assert table_name == "otel_logs_test"

    start_supervised!(AllLogsLogged)
    start_supervised!({ConnectionManager, backend})
    start_supervised!({ClickHouseAdaptor, backend})

    on_exit(fn -> cleanup_single_tenant_tables(backend) end)

    [source: source, backend: backend, table_name: table_name]
  end

  test "the pipeline consumes normally ingested events", %{
    source: source,
    backend: backend,
    table_name: table_name
  } do
    provisioner_pid = start_supervised!({Provisioner, backend.id})
    assert %{backend_id: 0, provisioned_hash: hash} = :sys.get_state(provisioner_pid)
    assert is_integer(hash)
    assert Process.alive?(provisioner_pid)

    message = "synthetic pipeline #{System.unique_integer([:positive])}"
    assert {:ok, 1} = Logflare.Backends.ingest_logs([%{"message" => message}], source)

    TestUtils.retry_assert([duration: 10_000], fn ->
      assert {:ok, {[%{"count" => 1}], _bytes}} =
               ClickHouseAdaptor.execute_ch_query(
                 backend,
                 "SELECT count(*) AS count FROM #{table_name} WHERE event_message = {message:String}",
                 %{message: message}
               )
    end)
  end

  defp cleanup_single_tenant_tables(backend) do
    {manager_pid, stop_manager?} =
      case ConnectionManager.start_link(backend) do
        {:ok, pid} ->
          Process.unlink(pid)
          {pid, true}

        {:error, {:already_started, pid}} ->
          {pid, false}
      end

    try do
      for table <- ~w(otel_logs_test otel_metrics_test otel_traces_test) do
        assert {:ok, _} =
                 ClickHouseAdaptor.execute_ch_query(backend, "DROP TABLE IF EXISTS #{table}")
      end
    after
      if stop_manager? and Process.alive?(manager_pid) do
        ConnectionManager.refresh_pool(backend)
        GenServer.stop(manager_pid)
      end
    end

    :ok
  end
end
