defmodule Logflare.Backends.Adaptor.ClickHouseAdaptor.ConnectionManagerTest do
  use Logflare.DataCase, async: false

  import ExUnit.CaptureLog

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ConnectionManager

  @resolve_interval :timer.seconds(1)
  @timeout_interval @resolve_interval * 2

  setup do
    insert(:plan, name: "Free")

    {_source, backend} = setup_clickhouse_test()

    [backend: backend]
  end

  describe "child_spec/1" do
    test "generates correct child spec for `Backend`", %{backend: backend} do
      child_spec = ConnectionManager.child_spec(backend)

      assert %{
               id: {ConnectionManager, backend_id, nil},
               start: {ConnectionManager, :start_link, [^backend, nil]}
             } = child_spec

      assert backend_id == backend.id
    end

    test "child specs have unique IDs for different backends" do
      backend1 = insert(:backend, type: :clickhouse)
      backend2 = insert(:backend, type: :clickhouse)

      child_spec1 = ConnectionManager.child_spec(backend1)
      child_spec2 = ConnectionManager.child_spec(backend2)

      assert child_spec1.id != child_spec2.id
      assert child_spec1.id == {ConnectionManager, backend1.id, nil}
      assert child_spec2.id == {ConnectionManager, backend2.id, nil}
    end

    test "child specs work with `Supervisor.start_link`", %{backend: backend} do
      child_spec = ConnectionManager.child_spec(backend)

      {:ok, sup} = Supervisor.start_link([child_spec], strategy: :one_for_one)

      children = Supervisor.which_children(sup)
      assert length(children) == 1

      [{child_id, child_pid, :worker, [ConnectionManager]}] = children
      assert child_id == {ConnectionManager, backend.id, nil}
      assert Process.alive?(child_pid)

      Supervisor.stop(sup)
    end
  end

  describe "connection manager lifecycle" do
    test "starts successfully when provided a backend", %{backend: backend} do
      {:ok, manager_pid} = ConnectionManager.start_link(backend)

      assert Process.alive?(manager_pid)
      refute ConnectionManager.pool_active?(backend)
    end
  end

  describe "process label" do
    test "an unlabeled manager carries the reserved unlabeled read cluster tag", %{
      backend: backend
    } do
      {:ok, manager_pid} = ConnectionManager.start_link(backend)

      assert :proc_lib.get_label(manager_pid) ==
               {:ch_read_pool_manager, backend.id, "(unlabeled)"}
    end

    test "a labeled manager carries its read cluster label", %{backend: backend} do
      {:ok, manager_pid} = ConnectionManager.start_link(backend, "reads-eu")

      assert :proc_lib.get_label(manager_pid) == {:ch_read_pool_manager, backend.id, "reads-eu"}
    end

    test "managers for the same backend are distinguishable by label", %{backend: backend} do
      {:ok, unlabeled_pid} = ConnectionManager.start_link(backend)
      {:ok, labeled_pid} = ConnectionManager.start_link(backend, "reads-eu")

      assert :proc_lib.get_label(unlabeled_pid) != :proc_lib.get_label(labeled_pid)
    end
  end

  describe "query pool connection management" do
    setup context do
      {:ok, _manager_pid} = ConnectionManager.start_link(context.backend)

      context
    end

    test "`ensure_pool_started` starts a new query pool", %{backend: backend} do
      refute ConnectionManager.pool_active?(backend)
      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert ConnectionManager.pool_active?(backend)
    end

    test "`ensure_pool_started` returns existing connection if already started", %{
      backend: backend
    } do
      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert ConnectionManager.pool_active?(backend)
    end

    test "`pool_active?` returns false for non-existent connection pools", %{
      backend: backend
    } do
      refute ConnectionManager.pool_active?(backend)
    end
  end

  describe "query activity tracking" do
    setup context do
      {:ok, _manager_pid} = ConnectionManager.start_link(context.backend)

      context
    end

    test "`notify_activity` updates activity timestamp", %{backend: backend} do
      assert :ok == ConnectionManager.notify_activity(backend)
    end
  end

  describe "connection pool lifecycle resolution" do
    setup context do
      config = Application.get_env(:logflare, ConnectionManager)
      Application.put_env(:logflare, ConnectionManager, resolve_interval: @resolve_interval)

      {:ok, _manager_pid} = ConnectionManager.start_link(context.backend)

      on_exit(fn -> Application.put_env(:logflare, ConnectionManager, config) end)

      context
    end

    test "updates activity timestamp when notified", %{backend: backend} do
      assert :ok == ConnectionManager.ensure_pool_started(backend)

      activity_before = ConnectionManager.get_last_activity(backend)

      Process.sleep(@timeout_interval)

      assert :ok == ConnectionManager.notify_activity(backend)

      activity_after = ConnectionManager.get_last_activity(backend)
      assert activity_after > activity_before
      assert ConnectionManager.pool_active?(backend)
    end

    test "initializes activity timestamp on resolve when not previously set", %{backend: backend} do
      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert ConnectionManager.pool_active?(backend)

      assert :ok == ConnectionManager.set_last_activity(backend, nil)

      Process.sleep(@timeout_interval)

      assert is_integer(ConnectionManager.get_last_activity(backend))
      assert ConnectionManager.pool_active?(backend)
    end

    test "stops pool after exceeding inactivity timeout", %{backend: backend} do
      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert ConnectionManager.pool_active?(backend)

      old_timestamp = System.system_time(:millisecond) - :timer.minutes(10)
      assert :ok == ConnectionManager.set_last_activity(backend, old_timestamp)

      Process.sleep(@timeout_interval)

      refute ConnectionManager.pool_active?(backend)
    end
  end

  describe "connection pool recycling" do
    setup context do
      config = Application.get_env(:logflare, ConnectionManager)

      Application.put_env(:logflare, ConnectionManager,
        resolve_interval: @resolve_interval,
        recycle_interval: 1
      )

      on_exit(fn -> Application.put_env(:logflare, ConnectionManager, config) end)

      {:ok, _manager_pid} = ConnectionManager.start_link(context.backend)

      context
    end

    test "`recycle_pool` returns an error when no pool is running", %{backend: backend} do
      refute ConnectionManager.pool_active?(backend)
      assert {:error, :no_pool} == ConnectionManager.recycle_pool(backend)
    end

    test "`recycle_pool` recycles connections without restarting the pool", %{backend: backend} do
      assert :ok == ConnectionManager.ensure_pool_started(backend)

      pool_pid = ConnectionManager.get_pool_pid(backend)
      scheduled_at = ConnectionManager.get_next_recycle_at(backend)

      assert is_pid(pool_pid)
      assert is_integer(scheduled_at)

      Process.sleep(10)

      assert :ok == ConnectionManager.recycle_pool(backend)

      assert ConnectionManager.get_pool_pid(backend) == pool_pid
      assert Process.alive?(pool_pid)
      assert ConnectionManager.get_next_recycle_at(backend) > scheduled_at
      assert ConnectionManager.pool_active?(backend)
    end

    test "the resolve loop recycles the pool once the recycle interval elapses", %{
      backend: backend
    } do
      assert :ok == ConnectionManager.ensure_pool_started(backend)

      pool_pid = ConnectionManager.get_pool_pid(backend)
      scheduled_at = ConnectionManager.get_next_recycle_at(backend)

      Process.sleep(@timeout_interval)

      assert ConnectionManager.get_pool_pid(backend) == pool_pid
      assert ConnectionManager.get_next_recycle_at(backend) > scheduled_at
      assert ConnectionManager.pool_active?(backend)
    end
  end

  describe "refresh_pool/2" do
    setup context do
      config = Application.get_env(:logflare, ConnectionManager)
      Application.put_env(:logflare, ConnectionManager, drain_check_interval: 10)
      on_exit(fn -> Application.put_env(:logflare, ConnectionManager, config) end)

      backend = save_backend_config!(context.backend, %{read_pool_size: 1})
      {:ok, _manager_pid} = ConnectionManager.start_link(backend)
      assert :ok == ConnectionManager.ensure_pool_started(backend)

      Map.merge(context, %{backend: backend, pool: ConnectionManager.get_pool_pid(backend)})
    end

    test "connections checked out across two option changes", %{backend: backend, pool: pool} do
      await_connected(pool, 1)
      first_holder = hold_connection(pool)
      backend = save_backend_config!(backend, %{read_pool_size: 2})

      for _applied <- 1..2, do: assert(:ok == ConnectionManager.refresh_pool(backend))

      assert %{nil => 2} == TestUtils.clickhouse_read_pool_sizes(backend)
      next_pool = ConnectionManager.get_pool_pid(backend)
      await_connected(next_pool, 2)
      second_holder = hold_connection(next_pool)

      backend = save_backend_config!(backend, %{read_pool_size: 3})
      assert :ok == ConnectionManager.refresh_pool(backend)

      pool_ref = Process.monitor(pool)
      next_pool_ref = Process.monitor(next_pool)
      send(first_holder, :release)
      send(second_holder, :release)

      assert_receive {:DOWN, ^pool_ref, :process, ^pool, :normal}, 1_000
      assert_receive {:DOWN, ^next_pool_ref, :process, ^next_pool, :normal}, 1_000
    end

    for {scenario, stall} <- [
          {"connection checked out past the drain budget", :checkout},
          {"draining pool that stops responding", :suspend}
        ] do
      @tag stall: stall
      test scenario, %{backend: backend, pool: pool, stall: stall} do
        Application.put_env(:logflare, ConnectionManager,
          drain_check_interval: 10,
          drain_budget: 200
        )

        pool_ref = Process.monitor(pool)
        stall_pool(pool, stall)
        backend = save_backend_config!(backend, %{read_pool_size: 2})

        assert :ok == ConnectionManager.refresh_pool(backend)
        Process.sleep(50)

        assert {:ok, next_pool} = ConnectionManager.fetch_pool(backend)
        assert {:ok, %Ch.Result{rows: [[1]]}} = Ch.query(next_pool, "SELECT 1")
        assert_receive {:DOWN, ^pool_ref, :process, ^pool, :killed}, 1_000
      end
    end

    test "draining pool that crashes", %{backend: backend, pool: pool} do
      holder = hold_connection(pool)
      backend = save_backend_config!(backend, %{read_pool_size: 2})
      assert :ok == ConnectionManager.refresh_pool(backend)
      assert {:ok, next_pool} = ConnectionManager.fetch_pool(backend)

      Process.exit(pool, :kill)
      send(holder, :release)

      TestUtils.retry_assert(fn -> refute Process.alive?(pool) end)
      assert {:ok, ^next_pool} = ConnectionManager.fetch_pool(backend)
      assert {:ok, %Ch.Result{rows: [[1]]}} = Ch.query(next_pool, "SELECT 1")
    end

    test "cache still holding the backend from before a read pool size change", %{
      backend: backend
    } do
      stub(Backends.Cache, :get_backend, fn _backend_id -> backend end)
      save_backend_config!(backend, %{read_pool_size: 2})

      assert :ok == ConnectionManager.refresh_pool(backend)
      assert :ok == ConnectionManager.ensure_pool_started(backend)

      assert %{nil => 2} == TestUtils.clickhouse_read_pool_sizes(backend)
    end

    for {scenario, read} <- [
          {"failing",
           quote(do: fn _id -> {:error, %DBConnection.ConnectionError{message: "down"}} end)},
          {"crashing", quote(do: fn _id -> raise "unexpected" end)}
        ] do
      test "primary database #{scenario} the backend read", %{backend: backend} do
        pool_pid = ConnectionManager.get_pool_pid(backend)
        save_backend_config!(backend, %{read_pool_size: 2})
        stub(Backends, :read_backend_from_primary, unquote(read))

        capture_log(fn -> assert :ok == ConnectionManager.refresh_pool(backend) end)

        assert ^pool_pid = ConnectionManager.get_pool_pid(backend)
        assert Process.alive?(pool_pid)
      end
    end

    test "query during a hanging backend read", %{backend: backend} do
      pool_pid = ConnectionManager.get_pool_pid(backend)
      save_backend_config!(backend, %{read_pool_size: 2})
      {refresh, reader} = start_hanging_refresh(backend)

      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert ^pool_pid = ConnectionManager.get_pool_pid(backend)

      send(reader, :resume)
      assert :ok == Task.await(refresh)
      assert %{nil => 2} == TestUtils.clickhouse_read_pool_sizes(backend)
    end

    test "pool stopped during a hanging backend read", %{backend: backend} do
      {refresh, reader} = start_hanging_refresh(backend)
      GenServer.stop(ConnectionManager.get_pool_pid(backend))

      send(reader, :resume)

      assert :ok == Task.await(refresh)
      refute ConnectionManager.pool_active?(backend)
    end

    test "pool restarted with a newer config during a hanging backend read", %{backend: backend} do
      save_backend_config!(backend, %{read_pool_size: 2})
      {refresh, reader} = start_hanging_refresh(backend)
      newer = save_backend_config!(backend, %{read_pool_size: 3})
      stub(Backends.Cache, :get_backend, fn _backend_id -> newer end)
      GenServer.stop(ConnectionManager.get_pool_pid(backend))
      assert :ok == ConnectionManager.ensure_pool_started(backend)
      pool_pid = ConnectionManager.get_pool_pid(backend)

      send(reader, :resume)

      assert :ok == Task.await(refresh)
      assert ^pool_pid = ConnectionManager.get_pool_pid(backend)
      assert %{nil => 3} == TestUtils.clickhouse_read_pool_sizes(backend)
    end

    test "backend whose batch size changed since the pool started", %{backend: backend} do
      pool_pid = ConnectionManager.get_pool_pid(backend)
      backend = save_backend_config!(backend, %{batch_size: 1_000})

      assert :ok == ConnectionManager.refresh_pool(backend)

      assert ^pool_pid = ConnectionManager.get_pool_pid(backend)
      assert Process.alive?(pool_pid)
    end
  end

  describe "query pool error handling" do
    setup do
      {_source, invalid_backend} =
        setup_clickhouse_test(
          config: %{
            url: "http://localhost",
            username: "invalid_user",
            password: "invalid_pass",
            port: 19_999
          }
        )

      [invalid_backend: invalid_backend]
    end

    test "handles invalid database configuration", %{invalid_backend: invalid_backend} do
      _manager_pid = start_supervised!({ConnectionManager, invalid_backend})

      case ConnectionManager.ensure_pool_started(invalid_backend) do
        :ok ->
          assert {:error, _reason} = ClickHouseAdaptor.test_connection(invalid_backend)

        {:error, _reason} ->
          refute ConnectionManager.pool_active?(invalid_backend)
      end
    end
  end

  describe "query pool credentials" do
    test "the pool authenticates with the dedicated query user when configured" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{query_user: "ch_reader", query_password: "reader_pa55"},
          cleanup?: false
        )

      assert {"ch_reader", "reader_pa55"} = start_pool_credentials(backend)
    end

    test "the pool falls back to the default credentials when no query user is configured", %{
      backend: backend
    } do
      assert {"logflare", "logflare"} = start_pool_credentials(backend)
    end

    test "the pool falls back to the default credentials when only query_user is configured" do
      {_source, backend} =
        setup_clickhouse_test(config: %{query_user: "ch_reader"}, cleanup?: false)

      assert {"logflare", "logflare"} = start_pool_credentials(backend)
    end
  end

  describe "read_host/2" do
    test "resolves the hostname for a labeled read cluster" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{read_only_urls: %{"api" => "https://api-read.local:8443"}}
        )

      assert ConnectionManager.read_host(backend, "api") == "api-read.local"
    end

    test "returns nil for a malformed read cluster URL" do
      {_source, backend} =
        setup_clickhouse_test(config: %{read_only_urls: %{"api" => "not-a-url"}})

      assert ConnectionManager.read_host(backend, "api") == nil
    end

    test "returns nil when no backend is given" do
      assert ConnectionManager.read_host(nil, "api") == nil
    end
  end

  describe "read_pool_size/2" do
    test "uses the backend-wide size for the unlabeled pool" do
      assert ConnectionManager.read_pool_size(%{read_pool_size: 25}, nil) == 25
    end

    test "uses the backend-wide size for the default read cluster" do
      config = %{
        read_pool_size: 25,
        labeled_read_pool_size: 9,
        default_read_cluster: "dashboard_logs"
      }

      assert ConnectionManager.read_pool_size(config, "dashboard_logs") == 25
    end

    test "uses the labeled size for a non-default read cluster" do
      config = %{
        read_pool_size: 25,
        labeled_read_pool_size: 9,
        default_read_cluster: "dashboard_logs"
      }

      assert ConnectionManager.read_pool_size(config, "api_free") == 9
    end

    test "uses the labeled size for every cluster when no default is set" do
      config = %{read_pool_size: 25, labeled_read_pool_size: 9}

      assert ConnectionManager.read_pool_size(config, "api_free") == 9
      assert ConnectionManager.read_pool_size(config, nil) == 25
    end

    test "falls back to the module defaults when nothing is configured" do
      assert ConnectionManager.read_pool_size(%{}, nil) == 50
      assert ConnectionManager.read_pool_size(%{}, "api_free") == 32
    end

    test "ignores the legacy pool_size field" do
      assert ConnectionManager.read_pool_size(%{pool_size: 100}, nil) == 50
    end

    test "ignores non positive integer values" do
      assert ConnectionManager.read_pool_size(%{read_pool_size: 0}, nil) == 50
      assert ConnectionManager.read_pool_size(%{read_pool_size: nil}, nil) == 50

      assert ConnectionManager.read_pool_size(%{labeled_read_pool_size: 0}, "api_free") == 32
    end
  end

  describe "connection listeners" do
    test "tags the legacy pool with the backend id and a nil label", %{backend: backend} do
      opts = capture_ch_opts(backend, nil)

      assert {[listener], {backend_id, nil}} = Keyword.fetch!(opts, :connection_listeners)
      assert listener == ConnectionManager.telemetry_listener_name()
      assert backend_id == backend.id
    end

    test "tags a labeled pool with its read cluster", %{backend: backend} do
      opts = capture_ch_opts(backend, "api_free")

      assert {[_listener], {_backend_id, "api_free"}} =
               Keyword.fetch!(opts, :connection_listeners)
    end

    test "a started pool emits tagged connect telemetry", %{backend: backend} do
      TestUtils.attach_forwarder([:db_connection, :connected])

      {:ok, _manager_pid} = ConnectionManager.start_link(backend)
      assert :ok == ConnectionManager.ensure_pool_started(backend)

      assert_receive {:telemetry_event, [:db_connection, :connected], %{count: 1},
                      %{tag: {backend_id, nil}}},
                     @timeout_interval

      assert backend_id == backend.id
    end

    test "a recycled pool emits tagged disconnect telemetry", %{backend: backend} do
      config = Application.get_env(:logflare, ConnectionManager)
      on_exit(fn -> Application.put_env(:logflare, ConnectionManager, config) end)
      Application.put_env(:logflare, ConnectionManager, recycle_spread: 1)

      {:ok, _manager_pid} = ConnectionManager.start_link(backend)
      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")

      TestUtils.attach_forwarder([:db_connection, :disconnected])

      assert :ok == ConnectionManager.recycle_pool(backend)

      assert {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 2 as test")

      assert_receive {:telemetry_event, [:db_connection, :disconnected], %{count: 1},
                      %{tag: {backend_id, nil}}},
                     @timeout_interval

      assert backend_id == backend.id
    end
  end

  defp hold_connection(pool) do
    test_pid = self()

    holder =
      spawn(fn ->
        DBConnection.run(pool, fn _conn ->
          send(test_pid, {:checked_out, self()})

          receive do
            :release -> :ok
          end
        end)
      end)

    assert_receive {:checked_out, ^holder}
    holder
  end

  defp await_connected(pool, pool_size) do
    TestUtils.retry_assert(fn ->
      assert [%{ready_conn_count: ^pool_size}] = DBConnection.get_connection_metrics(pool)
    end)
  end

  defp stall_pool(pool, :checkout) do
    holder = hold_connection(pool)
    on_exit(fn -> send(holder, :release) end)
  end

  defp stall_pool(pool, :suspend), do: :sys.suspend(pool)

  defp start_pool_credentials(backend) do
    opts = capture_ch_opts(backend, nil)

    {Keyword.fetch!(opts, :username), Keyword.fetch!(opts, :password)}
  end

  defp capture_ch_opts(backend, label) do
    test_pid = self()

    stub(Ch, :start_link, fn opts ->
      send(test_pid, {:ch_opts, opts})
      Agent.start_link(fn -> :ok end)
    end)

    {:ok, _manager_pid} = ConnectionManager.start_link(backend, label)
    assert :ok == ConnectionManager.ensure_pool_started(backend, label)

    assert_receive {:ch_opts, opts}

    opts
  end

  defp start_hanging_refresh(backend) do
    test_pid = self()
    read = &Mimic.call_original(Backends, :read_backend_from_primary, [&1])
    stub(Backends, :read_backend_from_primary, read)

    expect(Backends, :read_backend_from_primary, fn backend_id ->
      saved = read.(backend_id)
      send(test_pid, {:reading, self()})
      receive do: (:resume -> saved)
    end)

    refresh = Task.async(fn -> ConnectionManager.refresh_pool(backend) end)
    assert_receive {:reading, reader}, 5_000
    {refresh, reader}
  end
end
