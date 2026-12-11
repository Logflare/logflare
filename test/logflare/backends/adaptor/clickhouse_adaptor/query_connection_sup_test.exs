defmodule Logflare.Backends.Adaptor.ClickHouseAdaptor.QueryConnectionSupTest do
  use Logflare.DataCase, async: false

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ConnectionManager
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.QueryConnectionSup
  alias Logflare.Backends.Backend
  alias Logflare.ContextCache

  setup do
    insert(:plan, name: "Free")

    {_source, backend} = setup_clickhouse_test()

    [backend: backend]
  end

  describe "list_query_connection_managers/0" do
    test "lists managers for multiple backends", %{backend: backend} do
      {_source, other_backend} = setup_clickhouse_test()

      {:ok, manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      {:ok, other_manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(other_backend))

      managers = QueryConnectionSup.list_query_connection_managers()

      assert {backend.id, manager_pid} in managers
      assert {other_backend.id, other_manager_pid} in managers
    end

    test "does not include terminated managers", %{backend: backend} do
      {:ok, manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      assert {backend.id, manager_pid} in QueryConnectionSup.list_query_connection_managers()

      QueryConnectionSup.terminate_all()

      TestUtils.retry_assert(fn ->
        refute {backend.id, manager_pid} in QueryConnectionSup.list_query_connection_managers()
      end)
    end
  end

  describe "list_read_pools/0" do
    test "lists only backends with an active pool, per label", %{backend: backend} do
      {_source, other_backend} = setup_clickhouse_test()

      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "api"))

      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(other_backend))

      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert :ok == ConnectionManager.ensure_pool_started(backend, "api")

      default_pool = ConnectionManager.get_pool_pid(backend)
      api_pool = ConnectionManager.get_pool_pid(backend, "api")

      pools = QueryConnectionSup.list_read_pools()

      assert {backend.id, nil, default_pool, 50} in pools
      assert {backend.id, "api", api_pool, 32} in pools

      refute Enum.any?(pools, fn {backend_id, _label, _pid, _pool_size} ->
               backend_id == other_backend.id
             end)
    end

    test "reports the size each pool was started with" do
      {_source, backend} =
        setup_clickhouse_test(config: %{read_pool_size: 7, labeled_read_pool_size: 4})

      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "api"))

      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert :ok == ConnectionManager.ensure_pool_started(backend, "api")

      default_pool = ConnectionManager.get_pool_pid(backend)
      api_pool = ConnectionManager.get_pool_pid(backend, "api")
      pools = QueryConnectionSup.list_read_pools()

      assert {backend.id, nil, default_pool, 7} in pools
      assert {backend.id, "api", api_pool, 4} in pools
    end

    test "pool draining after a refresh", %{backend: backend} do
      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "api"))

      assert :ok == ConnectionManager.ensure_pool_started(backend, "api")
      api_pool = ConnectionManager.get_pool_pid(backend, "api")
      assert {backend.id, "api", api_pool, 32} in QueryConnectionSup.list_read_pools()

      :ok = GenServer.stop(api_pool)

      TestUtils.retry_assert(fn ->
        refute Enum.any?(QueryConnectionSup.list_read_pools(), fn {backend_id, _label, _pid,
                                                                   _pool_size} ->
                 backend_id == backend.id
               end)
      end)
    end
  end

  describe "telemetry listener" do
    test "supervises a named DBConnection telemetry listener" do
      listener_pid = Process.whereis(ConnectionManager.telemetry_listener_name())

      assert is_pid(listener_pid)
      assert Process.alive?(listener_pid)

      assert Enum.any?(Supervisor.which_children(QueryConnectionSup), fn
               {DBConnection.TelemetryListener, ^listener_pid, _type, _modules} -> true
               _child -> false
             end)
    end
  end

  describe "recycle_backend_local/1" do
    test "returns an error when no manager is running for the backend", %{backend: backend} do
      assert {:error, :no_manager} == QueryConnectionSup.recycle_backend_local(backend.id)
    end

    test "errors without an active pool, then recycles once one is started", %{backend: backend} do
      {:ok, _manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      assert {:error, :no_pool} == QueryConnectionSup.recycle_backend_local(backend.id)

      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert :ok == QueryConnectionSup.recycle_backend_local(backend.id)
      assert ConnectionManager.pool_active?(backend)
    end
  end

  describe "recycle_backend/1" do
    test "recycles the backend's pool on every node and returns per-node results", %{
      backend: backend
    } do
      {:ok, _manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      assert :ok == ConnectionManager.ensure_pool_started(backend)

      assert QueryConnectionSup.recycle_backend(backend) == %{Node.self() => :ok}
      assert ConnectionManager.pool_active?(backend)
    end

    test "does not touch other backends' pools", %{backend: backend} do
      {_source, other_backend} = setup_clickhouse_test()

      {:ok, _manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      {:ok, _other_manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(other_backend))

      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert :ok == ConnectionManager.ensure_pool_started(other_backend)

      other_scheduled_at = ConnectionManager.get_next_recycle_at(other_backend)

      assert QueryConnectionSup.recycle_backend(backend.id) == %{Node.self() => :ok}

      assert ConnectionManager.get_next_recycle_at(other_backend) == other_scheduled_at
    end
  end

  describe "refresh_backend_local/1" do
    test "no manager running", %{backend: backend} do
      assert :ok == QueryConnectionSup.refresh_backend_local(backend.id)
    end

    test "backend cached on this node", %{backend: backend} do
      cache_backend(%{backend | name: "cached"})

      assert :ok == QueryConnectionSup.refresh_backend_local(backend.id)

      assert %Backend{name: "cached"} = Backends.Cache.get_backend(backend.id)
    end

    test "backend saved with a new read pool size", %{backend: backend} do
      {:ok, _manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert ConnectionManager.pool_active?(backend)

      save_backend_config!(backend, %{read_pool_size: 2})
      assert :ok == QueryConnectionSup.refresh_backend_local(backend.id)

      assert %{nil => 2} == TestUtils.clickhouse_read_pool_sizes(backend)
    end

    test "cache still holding the backend from before a read pool size change", %{
      backend: backend
    } do
      {:ok, _manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      assert :ok == ConnectionManager.ensure_pool_started(backend)
      stub(Backends.Cache, :get_backend, fn _backend_id -> backend end)
      save_backend_config!(backend, %{read_pool_size: 2})

      assert :ok == QueryConnectionSup.refresh_backend_local(backend.id)
      assert :ok == ConnectionManager.ensure_pool_started(backend)

      assert %{nil => 2} == TestUtils.clickhouse_read_pool_sizes(backend)
    end

    test "backend saved with new batch limits", %{backend: backend} do
      {:ok, _manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      assert :ok == ConnectionManager.ensure_pool_started(backend)
      pool_pid = ConnectionManager.get_pool_pid(backend)
      save_backend_config!(backend, %{batch_size: 1_000, batch_timeout: 1_500})

      assert :ok == QueryConnectionSup.refresh_backend_local(backend.id)

      assert ^pool_pid = ConnectionManager.get_pool_pid(backend)
      assert Process.alive?(pool_pid)
    end
  end

  describe "refresh_backend/1" do
    test "backend cached on this node", %{backend: %Backend{name: name} = backend} do
      cache_backend(%{backend | name: "stale"})

      assert :ok == QueryConnectionSup.refresh_backend(backend)

      TestUtils.retry_assert(fn ->
        assert %Backend{name: ^name} = Backends.Cache.get_backend(backend.id)
      end)
    end

    test "backend saved with a new read pool size", %{backend: backend} do
      {:ok, _manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      assert :ok == ConnectionManager.ensure_pool_started(backend)

      save_backend_config!(backend, %{read_pool_size: 2})
      assert :ok == QueryConnectionSup.refresh_backend(backend)

      TestUtils.retry_assert(fn ->
        assert %{nil => 2} == TestUtils.clickhouse_read_pool_sizes(backend)
      end)
    end
  end

  describe "read pool refreshes delayed after reading an older config" do
    setup %{backend: backend} do
      stub(Logflare.Cluster.Utils, :rpc_multicast, fn mod, fun, args ->
        apply(mod, fun, args)
        :ok
      end)

      {:ok, manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      assert :ok == ConnectionManager.ensure_pool_started(backend)

      [manager_pid: manager_pid]
    end

    for {path, refresh} <- [
          {"runbook refresh_backend/1",
           quote(
             do: fn backend, config ->
               save_without_reading!(backend, config)
               QueryConnectionSup.refresh_backend(backend.id)
             end
           )},
          {"saved with update_backend/2",
           quote(
             do: fn backend, config ->
               {:ok, _updated} = Backends.update_backend(backend, %{config: config})
             end
           )}
        ] do
      test "via #{path}", %{backend: backend, manager_pid: manager_pid} do
        refresh = unquote(refresh)
        test_pid = self()
        read = &Mimic.call_original(Backends, :read_backend_from_primary, [&1])
        stub(Backends, :read_backend_from_primary, read)

        expect(Backends, :read_backend_from_primary, fn backend_id ->
          older = read.(backend_id)
          send(test_pid, {:read_older, self()})
          receive do: (:resume -> older)
        end)

        older_refresh = Task.async(fn -> refresh.(backend, %{read_pool_size: 2}) end)
        assert_receive {:read_older, older_reader}, 5_000

        newer_refresh =
          Task.async(fn ->
            refresh.(backend, %{read_pool_size: 3})
            ConnectionManager.ensure_pool_started(backend)
          end)

        TestUtils.retry_assert(fn ->
          assert not Process.alive?(newer_refresh.pid) or
                   waiting_for?(newer_refresh.pid, manager_pid)
        end)

        send(older_reader, :resume)
        Task.await_many([older_refresh, newer_refresh])

        TestUtils.retry_assert(fn ->
          assert %{nil => 3} == TestUtils.clickhouse_read_pool_sizes(backend)
        end)
      end
    end
  end

  describe "terminate_backend_local/1" do
    test "returns ok when no manager is running", %{backend: backend} do
      assert :ok == QueryConnectionSup.terminate_backend_local(backend.id)
    end

    test "terminates the backend's manager and pool", %{backend: backend} do
      {:ok, manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      assert :ok == ConnectionManager.ensure_pool_started(backend)

      assert :ok == QueryConnectionSup.terminate_backend_local(backend.id)

      refute Process.alive?(manager_pid)
      refute ConnectionManager.pool_active?(backend)

      TestUtils.retry_assert(fn ->
        refute {backend.id, manager_pid} in QueryConnectionSup.list_query_connection_managers()
      end)
    end
  end

  describe "terminate_backend/1" do
    test "terminates managers across the cluster", %{backend: backend} do
      {:ok, manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      assert :ok == QueryConnectionSup.terminate_backend(backend)

      TestUtils.retry_assert(fn ->
        refute Process.alive?(manager_pid)
      end)
    end
  end

  describe "label-aware read pools" do
    test "starts a distinct manager per label for the same backend", %{backend: backend} do
      {:ok, default_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      {:ok, api_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "api"))

      {:ok, mcp_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "mcp"))

      assert default_pid != api_pid
      assert api_pid != mcp_pid

      managers = QueryConnectionSup.list_query_connection_managers()

      assert {backend.id, default_pid} in managers
      assert {backend.id, api_pid} in managers
      assert {backend.id, mcp_pid} in managers
    end

    test "ensure_pool_started starts an independent pool per label", %{backend: backend} do
      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "api"))

      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "mcp"))

      assert :ok == ConnectionManager.ensure_pool_started(backend, "api")
      assert :ok == ConnectionManager.ensure_pool_started(backend, "mcp")

      api_pool = ConnectionManager.get_pool_pid(backend, "api")
      mcp_pool = ConnectionManager.get_pool_pid(backend, "mcp")

      assert is_pid(api_pool)
      assert is_pid(mcp_pool)
      assert api_pool != mcp_pool

      refute ConnectionManager.pool_active?(backend)
    end

    test "terminate_backend_local terminates managers for every label", %{backend: backend} do
      {:ok, default_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      {:ok, api_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "api"))

      {:ok, mcp_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "mcp"))

      assert :ok == QueryConnectionSup.terminate_backend_local(backend.id)

      TestUtils.retry_assert(fn ->
        refute Process.alive?(default_pid)
        refute Process.alive?(api_pid)
        refute Process.alive?(mcp_pid)
      end)
    end

    test "refresh_backend_local with a new labeled read pool size", %{backend: backend} do
      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "api"))

      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "mcp"))

      assert :ok == ConnectionManager.ensure_pool_started(backend, "api")
      assert :ok == ConnectionManager.ensure_pool_started(backend, "mcp")
      assert ConnectionManager.pool_active?(backend, "api")
      assert ConnectionManager.pool_active?(backend, "mcp")

      save_backend_config!(backend, %{labeled_read_pool_size: 2})
      assert :ok == QueryConnectionSup.refresh_backend_local(backend.id)

      assert %{"api" => 2, "mcp" => 2} == TestUtils.clickhouse_read_pool_sizes(backend)
    end

    test "recycle_backend_local recycles every label's pool", %{backend: backend} do
      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "api"))

      assert :ok == ConnectionManager.ensure_pool_started(backend, "api")
      assert :ok == QueryConnectionSup.recycle_backend_local(backend.id)
      assert ConnectionManager.pool_active?(backend, "api")
    end
  end

  defp save_without_reading!(backend, config_changes) do
    backend
    |> Backend.changeset(%{config: Map.merge(backend.config, config_changes)})
    |> Repo.update!()

    {:ok, _busted} = ContextCache.bust_keys([{Backends, backend.id}])
  end

  defp waiting_for?(pid, manager_pid) do
    case Process.info(pid, [:status, :monitors]) do
      [status: :waiting, monitors: monitors] -> {:process, manager_pid} in monitors
      _running_or_exited -> false
    end
  end

  defp cache_backend(%Backend{id: backend_id} = backend) do
    key = {:get_backend, [backend_id]}
    Backends.Cache.fetch(key, fn -> backend end)
    Backends.Cache.update(key, backend)
  end
end
