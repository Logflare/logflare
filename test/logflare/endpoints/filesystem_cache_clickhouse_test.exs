defmodule Logflare.Endpoints.FilesystemCacheClickHouseTest do
  use Logflare.DataCase

  alias Logflare.Endpoints

  @setting "read_from_filesystem_cache_if_exists_otherwise_bypass_cache"

  test "ClickHouse receives the resolved setting after parameter conversion and row limiting" do
    insert(:plan)
    user = insert(:user)
    {_source, backend} = setup_clickhouse_test(user: user)
    drop_clickhouse_tables_on_exit(backend)
    start_supervised!({ClickHouseAdaptor, backend})

    endpoint =
      insert(:endpoint,
        user: user,
        backend: backend,
        language: :ch_sql,
        max_limit: 1,
        query: "SELECT @from AS start_time, @to AS end_time",
        filesystem_cache_policy: %{
          "start_param" => "from",
          "end_param" => "to",
          "timestamp_format" => "unix_seconds",
          "bypass_fill_above_seconds" => 3600
        }
      )

    test_pid = self()

    stub(Ch, :query, fn pool, statement, params, opts ->
      send(test_pid, {:clickhouse_statement, statement})
      Mimic.call_original(Ch, :query, [pool, statement, params, opts])
    end)

    assert {:ok, %{rows: [%{"start_time" => "0", "end_time" => "7200"}]}} =
             Endpoints.run_query(endpoint, %{"from" => "0", "to" => "7200"})

    assert_received {:clickhouse_statement, statement}
    assert statement =~ ~r/#{@setting} = 1\b/

    assert {:ok, %{rows: [%{"start_time" => "0", "end_time" => "3600"}]}} =
             Endpoints.run_query(endpoint, %{"from" => "0", "to" => "3600"})

    assert_received {:clickhouse_statement, statement}
    refute statement =~ @setting
  end
end
