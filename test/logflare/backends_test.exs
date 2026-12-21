defmodule Logflare.BackendsTest do
  use Logflare.DataCase

  import ExUnit.CaptureLog
  import ExUnitProperties
  import StreamData

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ConnectionManager
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.Pipeline, as: ClickHousePipeline
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.QueryConnectionSup
  alias Logflare.Backends.Backend
  alias Logflare.Cluster.Utils, as: ClusterUtils
  alias Logflare.Backends.DynamicPipeline
  alias Logflare.Backends.IngestEventQueue
  alias Logflare.Backends.RecentInsertsCacher
  alias Logflare.Backends.Spool.DurableBuffer.Supervisor, as: SpoolDurableBufferSup
  alias Logflare.Backends.Spool.Queue.PubSub, as: SpoolQueueMod
  alias Logflare.Backends.Spool.Storage.GCS, as: SpoolStorageMod
  alias Logflare.Backends.Spool.Health
  alias Logflare.Backends.SourceRegistry
  alias Logflare.Backends.SourceSup
  alias Logflare.Backends.SourceSupWorker
  alias Logflare.ContextCache
  alias Logflare.KeyValues.CacheWarmer
  alias Logflare.KeyValues.KeyFilter
  alias Logflare.LogEvent
  alias Logflare.LogEvent.PipelineError
  alias Logflare.Logs.RejectedLogEvents
  alias Logflare.Logs.Validators.BigQuerySchemaChange
  alias Logflare.Lql
  alias Logflare.Lql.Rules.FilterRule
  alias Logflare.PubSubRates
  alias Logflare.Repo
  alias Logflare.Rules
  alias Logflare.Sources
  alias Logflare.Sources.Counters
  alias Logflare.Sources.Source
  alias Logflare.Sources.Source.BigQuery.Pipeline
  alias Logflare.Sources.Source.ChannelTopics
  alias Logflare.Sources.Source.Data
  alias Logflare.Sources.Source.RateCounterServer
  alias Logflare.Sources.Source.RateSampler
  alias Logflare.Sources.SourceRouter
  alias Logflare.SourceSchemas
  alias Logflare.SystemMetrics.AllLogsLogged
  alias Logflare.User

  setup do
    start_supervised!(AllLogsLogged)
    :ok
  end

  describe "encryption" do
    test "backend config is encrypted to the :config_encrypted field" do
      %{id: backend_id} = insert(:backend, config_encrypted: %{some_value: "testing"})

      assert %{config: nil, config_encrypted: encrypted} =
               Repo.one(
                 from b in "backends",
                   where: [id: ^backend_id],
                   select: [:config, :config_encrypted]
               )

      assert is_binary(encrypted)
    end
  end

  describe "Adaptor.consolidated_ingest?/1" do
    test "returns false for backends that do not implement the callback" do
      backend = %Backend{type: :webhook}
      refute Adaptor.consolidated_ingest?(backend)
    end

    test "returns false for bigquery backend" do
      backend = %Backend{type: :bigquery}
      refute Adaptor.consolidated_ingest?(backend)
    end

    test "returns false for postgres backend" do
      backend = %Backend{type: :postgres}
      refute Adaptor.consolidated_ingest?(backend)
    end

    test "returns false for s3 backend" do
      backend = %Backend{type: :s3}
      refute Adaptor.consolidated_ingest?(backend)
    end
  end

  describe "Adaptor lifecycle notifications" do
    test "are no-ops for adaptors without the callbacks" do
      assert :ok == Adaptor.on_backend_config_changed(%Backend{type: :webhook})
      assert :ok == Adaptor.on_backend_deleted(1, :webhook)
    end
  end

  describe "consolidated pipeline hooks" do
    setup do
      insert(:plan, name: "Free")
      user = insert(:user)

      [user: user]
    end

    test "create_backend/2 starts consolidated pipeline for clickhouse backend", %{user: user} do
      attrs = %{
        type: :clickhouse,
        name: "Test ClickHouse",
        config: %{
          url: "http://localhost",
          port: 8123,
          database: "test_db",
          username: "user",
          password: "pass"
        }
      }

      assert {:ok, backend} = Backends.create_backend(user, attrs)
      assert Backends.ConsolidatedSup.pipeline_running?(backend)

      Backends.ConsolidatedSup.stop_pipeline(backend)
    end

    test "create_backend/2 with other nodes in the cluster", %{user: user} do
      test_pid = self()

      stub(ClusterUtils, :rpc_multicast, fn mod, fun, args ->
        send(test_pid, {:multicast, {mod, fun, args}})
        :ok
      end)

      assert {:ok, %Backend{id: backend_id}} =
               Backends.create_backend(user, clickhouse_backend_attrs())

      assert_received {:multicast,
                       {Backends, :apply_backend_change_local,
                        [%Backend{id: ^backend_id}, %{pipelines: :start}]}}
    end

    test "create_backend/2 while the read replica lags", %{user: user} do
      stub_lagging_replica(:get_backend, fn [_backend_id] -> {:ok, nil} end)

      assert {:ok, %Backend{id: backend_id} = backend} =
               Backends.create_backend(user, clickhouse_backend_attrs())

      on_exit(fn -> Backends.ConsolidatedSup.stop_pipeline(backend_id) end)
      assert %Backend{id: ^backend_id} = Backends.Cache.get_backend(backend_id)
      assert Backends.ConsolidatedSup.pipeline_running?(backend)
    end

    test "create_backend/2 does not start pipeline for non-consolidated backend", %{user: user} do
      attrs = %{
        type: :webhook,
        name: "Test Webhook",
        config: %{url: "https://example.com"}
      }

      assert {:ok, backend} = Backends.create_backend(user, attrs)

      refute Backends.ConsolidatedSup.pipeline_running?(backend)
    end

    test "delete_backend/1 stops consolidated pipeline", %{user: user} do
      attrs = %{
        type: :clickhouse,
        name: "Test ClickHouse",
        config: %{
          url: "http://localhost",
          port: 8123,
          database: "test_db",
          username: "user",
          password: "pass"
        }
      }

      assert {:ok, backend} = Backends.create_backend(user, attrs)
      {_, pid} = List.keyfind(Backends.ConsolidatedSup.list_pipelines(), backend.id, 0)
      ref = Process.monitor(pid)

      assert {:ok, _} = Backends.delete_backend(backend)
      assert_receive {:DOWN, ^ref, :process, ^pid, _reason}
    end

    test "delete_user_backends/1 deletes the user's backends and stops their pipelines", %{
      user: user
    } do
      attrs = %{
        type: :clickhouse,
        name: "Test ClickHouse",
        config: %{
          url: "http://localhost",
          port: 8123,
          database: "test_db",
          username: "user",
          password: "pass"
        }
      }

      assert {:ok, backend} = Backends.create_backend(user, attrs)
      source = insert(:source, user: user)
      linked = insert(:backend, user: user, sources: [source])
      other = insert(:backend, user: insert(:user))

      {_, pid} = List.keyfind(Backends.ConsolidatedSup.list_pipelines(), backend.id, 0)
      ref = Process.monitor(pid)

      assert {2, _deleted} = Backends.delete_user_backends(user)

      refute Repo.reload(backend)
      refute Repo.reload(linked)
      assert Repo.reload(source)
      assert Repo.reload(other)
      assert_receive {:DOWN, ^ref, :process, ^pid, _}, 5_000
    end

    test "delete_backend/1 with other nodes in the cluster", %{user: user} do
      backend = insert(:backend, user: user, type: :webhook, config: %{url: "http://test.com"})
      backend_id = backend.id
      test_pid = self()

      stub(ClusterUtils, :rpc_multicast, fn mod, fun, args ->
        send(test_pid, {:multicast, {mod, fun, args}})
        :ok
      end)

      assert {:ok, _deleted} = Backends.delete_backend(backend)

      assert_received {:multicast,
                       {Backends, :apply_backend_deletion_local, [^backend_id, :webhook]}}
    end

    test "delete_user_backends/1 runs every backend's hooks when one raises", %{user: user} do
      [first, second] = insert_pair(:backend, user: user)
      test_pid = self()

      stub(Adaptor, :on_backend_deleted, fn
        id, _type when id == first.id -> raise "boom"
        id, _type -> send(test_pid, {:deleted, id})
      end)

      assert {2, _} = Backends.delete_user_backends(user)
      second_id = second.id
      assert_receive {:deleted, ^second_id}
    end

    test "update_backend/2 keeps consolidated pipeline running", %{user: user} do
      attrs = %{
        type: :clickhouse,
        name: "Test ClickHouse",
        config: %{
          url: "http://localhost",
          port: 8123,
          database: "test_db",
          username: "user",
          password: "pass"
        }
      }

      assert {:ok, backend} = Backends.create_backend(user, attrs)
      assert Backends.ConsolidatedSup.pipeline_running?(backend)

      assert {:ok, updated} = Backends.update_backend(backend, %{name: "Updated Name"})
      assert Backends.ConsolidatedSup.pipeline_running?(updated)

      Backends.ConsolidatedSup.stop_pipeline(updated)
    end

    test "update_backend/2 swaps pipelines in place when only batch limits change", %{
      user: user
    } do
      assert {:ok, backend} = Backends.create_backend(user, clickhouse_backend_attrs())
      adaptor_sup = TestUtils.consolidated_sup_pid(backend)
      pipeline_sup = Backends.via_backend(backend, ClickHousePipeline)
      [old_id] = DynamicPipeline.list_pipelines(pipeline_sup)

      config =
        Map.merge(clickhouse_backend_attrs().config, %{batch_size: 2_000, batch_timeout: 1_500})

      assert {:ok, _updated} = Backends.update_backend(backend, %{config: config})

      new_id =
        TestUtils.retry_assert([duration: 10_000], fn ->
          assert [new_id] = DynamicPipeline.list_pipelines(pipeline_sup)
          refute new_id == old_id
          new_id
        end)

      assert TestUtils.consolidated_sup_pid(backend) == adaptor_sup

      {:ok, %{start: {ClickHousePipeline, :start_link, [args]}}} =
        :supervisor.get_childspec(pipeline_sup, new_id)

      assert %{batch_size: 2_000, batch_timeout: 1_500} = Keyword.fetch!(args, :backend).config

      Backends.ConsolidatedSup.stop_pipeline(backend)
    end

    test "pipeline_swap_delay_ms/0 spreads swaps across 0..5 seconds" do
      delays = for _ <- 1..200, do: Backends.pipeline_swap_delay_ms()

      assert Enum.all?(delays, &(&1 in 0..5_000))
      assert length(Enum.uniq(delays)) > 1
    end

    test "update_backend/2 leaves the pipeline alone when only per-batch settings change", %{
      user: user
    } do
      assert {:ok, backend} = Backends.create_backend(user, clickhouse_backend_attrs())
      adaptor_sup = TestUtils.consolidated_sup_pid(backend)
      pipeline_sup = Backends.via_backend(backend, ClickHousePipeline)
      pipelines = DynamicPipeline.list_pipelines(pipeline_sup)

      config =
        Map.merge(clickhouse_backend_attrs().config, %{
          use_async_inserts_only: true,
          use_async_inserts_for_small_batches: true,
          async_insert_max_rows: 500,
          async_insert_busy_timeout_max_ms: 4_000,
          async_insert_max_data_size: 209_715_200,
          async_insert_cluster_url: "http://localhost:8124"
        })

      assert {:ok, _updated} = Backends.update_backend(backend, %{config: config})

      assert TestUtils.consolidated_sup_pid(backend) == adaptor_sup
      assert DynamicPipeline.list_pipelines(pipeline_sup) == pipelines

      Backends.ConsolidatedSup.stop_pipeline(backend)
    end

    for {key, value} <- [
          async_insert_busy_timeout_max_ms: 4_000,
          async_insert_max_data_size: 209_715_200
        ] do
      test "updating only #{key} preserves pipelines and loads after WAL cache invalidation", %{
        user: user
      } do
        assert {:ok, backend} = Backends.create_backend(user, clickhouse_backend_attrs())
        on_exit(fn -> Backends.ConsolidatedSup.stop_pipeline(backend) end)
        adaptor_sup = TestUtils.consolidated_sup_pid(backend)
        pipeline_sup = Backends.via_backend(backend, ClickHousePipeline)
        pipelines = DynamicPipeline.list_pipelines(pipeline_sup)
        Backends.Cache.get_backend(backend.id)

        assert {:ok, _updated} =
                 Backends.update_backend(backend, %{config: %{unquote(key) => unquote(value)}})

        assert TestUtils.consolidated_sup_pid(backend) == adaptor_sup
        assert DynamicPipeline.list_pipelines(pipeline_sup) == pipelines
        assert {:ok, _} = Logflare.ContextCache.bust_keys([{Backends, backend.id}])
        assert Backends.Cache.get_backend(backend.id).config[unquote(key)] == unquote(value)
      end
    end

    test "create_backend/2 starts the pipeline with the configured batch limits", %{user: user} do
      config =
        Map.merge(clickhouse_backend_attrs().config, %{batch_size: 2_000, batch_timeout: 1_500})

      attrs = %{clickhouse_backend_attrs() | config: config}

      assert {:ok, backend} = Backends.create_backend(user, attrs)

      assert %{batch_size: 2_000, batch_timeout: 1_500} =
               TestUtils.clickhouse_batcher_state(backend)

      Backends.ConsolidatedSup.stop_pipeline(backend)
    end

    test "disabling default ingest restarts the pipeline with the configured batch limits",
         %{user: user} do
      config =
        Map.merge(clickhouse_backend_attrs().config, %{batch_size: 2_000, batch_timeout: 1_500})

      attrs =
        clickhouse_backend_attrs()
        |> Map.put(:config, config)
        |> Map.put(:default_ingest?, true)

      assert {:ok, backend} = Backends.create_backend(user, attrs)
      assert {:ok, _updated} = Backends.update_backend(backend, %{default_ingest?: false})

      assert %{batch_size: 2_000, batch_timeout: 1_500} =
               TestUtils.clickhouse_batcher_state(backend)

      Backends.ConsolidatedSup.stop_pipeline(backend)
    end

    test "replace_pipelines_with_latest/1 uses limits saved while the swap waits for the coordinator",
         %{user: user} do
      config =
        Map.merge(clickhouse_backend_attrs().config, %{batch_size: 2_000, batch_timeout: 1_500})

      assert {:ok, backend} =
               Backends.create_backend(user, %{clickhouse_backend_attrs() | config: config})

      pipeline_sup = Backends.via_backend(backend, ClickHousePipeline)
      coordinator = DynamicPipeline.find_coordinator_name(pipeline_sup)
      :ok = :sys.suspend(coordinator)

      swap = Task.async(fn -> Backends.replace_pipelines_with_latest(backend.id) end)

      TestUtils.retry_assert(fn ->
        {:messages, messages} = Process.info(coordinator, :messages)
        assert Enum.any?(messages, &match?({:"$gen_call", _from, {:replace_pipelines, _}}, &1))
      end)

      {:ok, _saved} =
        backend
        |> Repo.reload!()
        |> Backend.changeset(%{config: %{config | batch_size: 3_000, batch_timeout: 2_500}})
        |> Repo.update()

      :ok = :sys.resume(coordinator)
      assert :ok = Task.await(swap, 30_000)

      TestUtils.retry_assert(fn ->
        assert [_pipeline] = DynamicPipeline.list_pipelines(pipeline_sup)
      end)

      assert %{batch_size: 3_000, batch_timeout: 2_500} =
               TestUtils.clickhouse_batcher_state(backend)

      Backends.ConsolidatedSup.stop_pipeline(backend)
    end

    for {scenario, config_changes} <- [
          {"unchanged config", %{}},
          {"changed runtime config", %{read_pool_size: 7}}
        ] do
      test "replace_pipelines_with_latest/1 for a backend saved with #{scenario}", %{user: user} do
        assert {:ok, backend} = Backends.create_backend(user, clickhouse_backend_attrs())
        on_exit(fn -> Backends.ConsolidatedSup.stop_pipeline(backend) end)
        pipeline_sup = Backends.via_backend(backend, ClickHousePipeline)
        pipelines = DynamicPipeline.list_pipelines(pipeline_sup)
        save_backend_config!(backend, unquote(Macro.escape(config_changes)))

        assert :ok = Backends.replace_pipelines_with_latest(backend.id)

        assert ^pipelines = DynamicPipeline.list_pipelines(pipeline_sup)
      end
    end

    test "replace_pipelines_with_latest/1 for a backend saved with a changed database", %{
      user: user
    } do
      assert {:ok, backend} = Backends.create_backend(user, clickhouse_backend_attrs())
      on_exit(fn -> Backends.ConsolidatedSup.stop_pipeline(backend) end)
      saved = save_backend_config!(backend, %{database: "other_db"})

      assert :ok = Backends.replace_pipelines_with_latest(backend.id)

      assert Adaptor.pipelines_current?(saved)
    end

    test "replace_pipelines_with_latest/1 is a no-op for a deleted backend" do
      assert :ok = Backends.replace_pipelines_with_latest(-1)
    end

    for {scenario, config_changes, current?} <- [
          {"unchanged config", %{}, true},
          {"changed runtime config", %{read_pool_size: 7}, true},
          {"a changed database", %{database: "other_db"}, false},
          {"changed batch limits", %{batch_size: 3_000, batch_timeout: 2_500}, false}
        ] do
      test "Adaptor.pipelines_current?/1 for a running backend saved with #{scenario}", %{
        user: user
      } do
        assert {:ok, backend} = Backends.create_backend(user, clickhouse_backend_attrs())
        on_exit(fn -> Backends.ConsolidatedSup.stop_pipeline(backend) end)
        saved = save_backend_config!(backend, unquote(Macro.escape(config_changes)))

        assert Adaptor.pipelines_current?(saved) == unquote(current?)
      end
    end

    test "Adaptor.pipelines_current?/1 for a backend without running pipelines", %{user: user} do
      assert {:ok, backend} = Backends.create_backend(user, clickhouse_backend_attrs())
      :ok = Backends.ConsolidatedSup.stop_pipeline(backend)
      saved = save_backend_config!(backend, %{batch_size: 3_000})

      assert Adaptor.pipelines_current?(saved)
      assert Adaptor.pipelines_current?(%Backend{type: :webhook})
    end

    test "update_backend/2 restarts the consolidated pipeline when other config changes", %{
      user: user
    } do
      assert {:ok, backend} = Backends.create_backend(user, clickhouse_backend_attrs())
      adaptor_sup = TestUtils.consolidated_sup_pid(backend)

      config = Map.put(clickhouse_backend_attrs().config, :database, "other_db")
      assert {:ok, updated} = Backends.update_backend(backend, %{config: config})

      refute TestUtils.consolidated_sup_pid(updated) == adaptor_sup

      Backends.ConsolidatedSup.stop_pipeline(updated)
    end
  end

  describe "clickhouse read pool hooks" do
    setup do
      insert(:plan, name: "Free")
      user = insert(:user)

      backend =
        insert(:backend,
          type: :clickhouse,
          user: user,
          config: %{
            url: "http://localhost:8123",
            port: 8123,
            database: "logflare_test",
            username: "logflare",
            password: "logflare"
          }
        )

      {:ok, manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert ConnectionManager.pool_active?(backend)

      [user: user, backend: backend, manager_pid: manager_pid]
    end

    test "update_backend/2 refreshes read pools when config changes", %{backend: backend} do
      assert {:ok, updated} =
               Backends.update_backend(backend, %{
                 config: %{
                   url: "http://localhost:8123",
                   port: 8123,
                   database: "logflare_test",
                   username: "logflare",
                   password: "logflare",
                   read_pool_size: 5
                 }
               })

      TestUtils.retry_assert(fn ->
        refute ConnectionManager.pool_active?(backend)
      end)

      Backends.ConsolidatedSup.stop_pipeline(updated)
    end

    for {scenario, attrs} <- [
          {"a new name", %{name: "Updated Name"}},
          {"new batch limits", %{config: %{batch_size: 1_000, batch_timeout: 1_500}}}
        ] do
      test "update_backend/2 with #{scenario}", %{backend: backend} do
        pool_pid = ConnectionManager.get_pool_pid(backend)

        assert {:ok, updated} = Backends.update_backend(backend, unquote(Macro.escape(attrs)))

        Process.sleep(200)
        assert ^pool_pid = ConnectionManager.get_pool_pid(backend)
        assert Process.alive?(pool_pid)

        Backends.ConsolidatedSup.stop_pipeline(updated)
      end
    end

    test "delete_backend/1 terminates read connection managers", %{
      backend: backend,
      manager_pid: manager_pid
    } do
      assert {:ok, _deleted} = Backends.delete_backend(backend)

      TestUtils.retry_assert(fn ->
        refute Process.alive?(manager_pid)
      end)
    end
  end

  describe "apply_backend_change_local/2" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user)
      backend = insert_webhook_backend(user, source)
      :ok = Backends.start_source_sup(source)
      on_exit(fn -> Backends.stop_source_sup(source) end)

      [user: user, source: source, backend: backend]
    end

    test "update_backend/2 with other nodes in the cluster", %{backend: backend, source: source} do
      test_pid = self()
      source_id = source.id

      stub(ClusterUtils, :rpc_multicast, fn mod, fun, args ->
        send(test_pid, {:multicast, {mod, fun, args}})
        :ok
      end)

      assert {:ok, _updated} =
               Backends.update_backend(backend, %{config: %{url: "http://other.com"}})

      assert_received {:multicast,
                       {Backends, :apply_backend_change_local,
                        [
                          %Backend{
                            config: %{url: "http://other.com"},
                            sources: [%Source{id: ^source_id}]
                          },
                          %{config_changed?: true}
                        ]}}
    end

    test "backend saved with a new config", %{backend: backend, source: source} do
      source_sup = source_sup_pid(source)

      saved =
        backend
        |> save_backend_config!(%{url: "http://other.com"})
        |> Backends.preload_sources()

      assert :ok =
               Backends.apply_backend_change_local(saved, %{
                 pipelines: :keep,
                 config_changed?: true,
                 cache: []
               })

      refute source_sup_pid(source) == source_sup
      assert {_pid, %Backend{config: %{url: "http://other.com"}}} = webhook_child(source)
    end

    test "linked source without a running source sup", %{user: user, backend: backend} do
      idle_source = insert(:source, user: user)
      {:ok, _source} = Backends.update_source_backends(idle_source, [backend])
      saved = Backends.preload_sources(backend)

      assert :ok =
               Backends.apply_backend_change_local(saved, %{
                 pipelines: :keep,
                 config_changed?: false,
                 cache: []
               })

      assert [] = Registry.lookup(SourceRegistry, {idle_source.id, SourceSup})
    end

    test "update_backend/2 while the read replica lags", %{backend: backend, source: source} do
      source_id = source.id
      stale_backends = Backends.list_backends(source_id: source_id)

      stub_lagging_replica(:list_backends, fn
        [[source_id: ^source_id]] -> {:ok, stale_backends}
        _args -> :error
      end)

      assert {:ok, _updated} =
               Backends.update_backend(backend, %{config: %{url: "http://other.com"}})

      assert {_pid, %Backend{config: %{url: "http://other.com"}}} = webhook_child(source)
    end

    test "update_backend/2 switching the type to a consolidated one", %{
      backend: backend,
      source: source
    } do
      %{config: config} = clickhouse_backend_attrs()

      assert {:ok, _updated} =
               Backends.update_backend(backend, %{type: :clickhouse, config: config})

      assert [] = backend_child_ids(Backends.via_source(source, SourceSup))
      Backends.ConsolidatedSup.stop_pipeline(backend.id)
    end
  end

  describe "apply_saved_backend_local/1 with a consolidated backend" do
    setup do
      insert(:plan, name: "Free")
      user = insert(:user)
      {:ok, backend} = Backends.create_backend(user, clickhouse_backend_attrs())
      on_exit(fn -> Backends.ConsolidatedSup.stop_pipeline(backend.id) end)

      [backend: backend]
    end

    for {scenario, config_changes} <- [
          {"unchanged config", %{}},
          {"changed runtime config", %{read_pool_size: 7}}
        ] do
      test "backend saved with #{scenario}", %{backend: backend} do
        adaptor_sup = TestUtils.consolidated_sup_pid(backend)
        pipeline_sup = Backends.via_backend(backend, ClickHousePipeline)
        pipelines = DynamicPipeline.list_pipelines(pipeline_sup)
        save_backend_config!(backend, unquote(Macro.escape(config_changes)))

        assert :ok = Backends.apply_saved_backend_local(backend.id)

        assert TestUtils.consolidated_sup_pid(backend) == adaptor_sup
        assert ^pipelines = DynamicPipeline.list_pipelines(pipeline_sup)
      end
    end

    test "backend saved with a changed database", %{backend: backend} do
      adaptor_sup = TestUtils.consolidated_sup_pid(backend)
      saved = save_backend_config!(backend, %{database: "other_db"})

      assert :ok = Backends.apply_saved_backend_local(backend.id)

      assert TestUtils.consolidated_sup_pid(backend) == adaptor_sup
      assert Adaptor.pipelines_current?(saved)
    end

    test "deleted backend", %{backend: backend} do
      adaptor_sup = TestUtils.consolidated_sup_pid(backend)
      Repo.delete!(backend)

      assert :ok = Backends.apply_saved_backend_local(backend.id)

      assert TestUtils.consolidated_sup_pid(backend) == adaptor_sup
    end

    test "stopped backend with default ingest enabled", %{backend: backend} do
      Backends.ConsolidatedSup.stop_pipeline(backend)
      backend |> Backend.changeset(%{default_ingest?: true}) |> Repo.update!()
      save_backend_config!(backend, %{batch_size: 2_000, batch_timeout: 1_500})

      assert :ok = Backends.apply_saved_backend_local(backend.id)

      assert %{batch_size: 2_000, batch_timeout: 1_500} =
               TestUtils.clickhouse_batcher_state(backend)
    end

    test "stopped backend with default ingest disabled", %{backend: backend} do
      Backends.ConsolidatedSup.stop_pipeline(backend)

      assert :ok = Backends.apply_saved_backend_local(backend.id)

      refute Backends.ConsolidatedSup.pipeline_running?(backend.id)
    end
  end

  describe "apply_saved_backend_local/1 with a running read pool" do
    setup do
      insert(:plan, name: "Free")
      user = insert(:user)

      backend =
        insert(:backend,
          type: :clickhouse,
          user: user,
          config: %{
            url: "http://localhost:8123",
            port: 8123,
            database: "logflare_test",
            username: "logflare",
            password: "logflare"
          }
        )

      {:ok, _manager_pid} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      assert :ok == ConnectionManager.ensure_pool_started(backend)

      [backend: backend]
    end

    for {scenario, config_changes} <- [
          {"unchanged config", %{}},
          {"new batch limits", %{batch_size: 1_000, batch_timeout: 1_500}}
        ] do
      test "backend saved with #{scenario}", %{backend: backend} do
        pool_pid = ConnectionManager.get_pool_pid(backend)
        save_backend_config!(backend, unquote(Macro.escape(config_changes)))

        assert :ok = Backends.apply_saved_backend_local(backend.id)

        assert ^pool_pid = ConnectionManager.get_pool_pid(backend)
      end
    end
  end

  describe "apply_saved_backend_local/1 with a non-consolidated backend" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user)
      :ok = Backends.start_source_sup(source)
      on_exit(fn -> Backends.stop_source_sup(source) end)

      [user: user, source: source]
    end

    test "backend linked to a running source", %{user: user, source: source} do
      source_sup = source_sup_pid(source)
      backend = insert_webhook_backend(user, source)

      assert :ok = Backends.apply_saved_backend_local(backend.id)

      refute source_sup_pid(source) == source_sup
      assert {_pid, %Backend{config: %{url: "http://test.com"}}} = webhook_child(source)
    end

    for {scenario, with_failing_primary} <- [
          {"failing the backend read", quote(do: &in_aborted_transaction/1)},
          {"pool without available connections", quote(do: &with_unavailable_primary/1)}
        ] do
      test "primary database #{scenario}", %{user: user, source: source} do
        source_sup = source_sup_pid(source)
        backend = insert_webhook_backend(user, source)
        apply = fn -> assert :ok = Backends.apply_saved_backend_local(backend.id) end

        log = capture_log(fn -> unquote(with_failing_primary).(apply) end)

        assert log =~ "Applying saved backend failed"
        assert ^source_sup = source_sup_pid(source)
      end
    end

    test "linked source without a running source sup", %{user: user} do
      idle_source = insert(:source, user: user)
      backend = insert_webhook_backend(user, idle_source)

      assert :ok = Backends.apply_saved_backend_local(backend.id)

      assert [] = Registry.lookup(SourceRegistry, {idle_source.id, SourceSup})
    end

    test "linked backend whose config changed", %{user: user, source: source} do
      backend = insert_webhook_backend(user, source)
      :ok = Backends.apply_saved_backend_local(backend.id)
      source_sup = source_sup_pid(source)
      save_backend_config!(backend, %{url: "http://other.com"})

      assert :ok = Backends.apply_saved_backend_local(backend.id)

      refute source_sup_pid(source) == source_sup
      assert {_pid, %Backend{config: %{url: "http://other.com"}}} = webhook_child(source)
    end

    test "linked backend whose config changed while the read replica lags", %{
      user: user,
      source: source
    } do
      backend = insert_webhook_backend(user, source)
      :ok = Backends.apply_saved_backend_local(backend.id)
      source_id = source.id
      stale_backends = Backends.list_backends(source_id: source_id)

      stub_lagging_replica(:list_backends, fn
        [[source_id: ^source_id]] -> {:ok, stale_backends}
        _args -> :error
      end)

      save_backend_config!(backend, %{url: "http://other.com"})

      assert :ok = Backends.apply_saved_backend_local(backend.id)

      assert {_pid, %Backend{config: %{url: "http://other.com"}}} = webhook_child(source)
    end

    test "linked sources whose source sups include one that exits when checked", %{
      user: user,
      source: source
    } do
      exiting_source = insert(:source, user: user)
      later_source = insert(:source, user: user)
      :ok = Backends.start_source_sup(later_source)
      on_exit(fn -> Backends.stop_source_sup(later_source) end)

      {:ok, _agent} =
        Agent.start(fn -> nil end, name: Backends.via_source(exiting_source, SourceSup))

      backend =
        insert(:backend,
          user: user,
          sources: [source, exiting_source, later_source],
          type: :webhook,
          config: %{url: "http://test.com"}
        )

      capture_log(fn ->
        assert :ok = Backends.apply_saved_backend_local(backend.id)
      end)

      for linked_source <- [source, later_source] do
        assert {_pid, %Backend{config: %{url: "http://test.com"}}} = webhook_child(linked_source)
      end
    end

    test "linked backend saved with an unchanged config", %{user: user, source: source} do
      backend = insert_webhook_backend(user, source)
      :ok = Backends.apply_saved_backend_local(backend.id)
      source_sup = source_sup_pid(source)
      {pid, _backend} = webhook_child(source)
      save_backend_config!(backend, %{})

      assert :ok = Backends.apply_saved_backend_local(backend.id)

      assert source_sup_pid(source) == source_sup
      assert {^pid, _backend} = webhook_child(source)
    end

    test "linked backend switched to a consolidated type", %{user: user, source: source} do
      backend = insert_webhook_backend(user, source)
      :ok = Backends.apply_saved_backend_local(backend.id)
      via = Backends.via_source(source, SourceSup)
      backend_id = backend.id
      assert [^backend_id] = backend_child_ids(via)

      backend
      |> Ecto.Changeset.change(
        type: :clickhouse,
        config_encrypted: clickhouse_backend_attrs().config
      )
      |> Repo.update!()

      assert :ok = Backends.apply_saved_backend_local(backend.id)

      assert [] = backend_child_ids(via)
      Backends.ConsolidatedSup.stop_pipeline(backend.id)
    end

    test "cached backend matching the saved row", %{user: user, source: source} do
      backend = insert_webhook_backend(user, source)
      :ok = Backends.apply_saved_backend_local(backend.id)
      source_backends = Backends.Cache.list_backends(source_id: source.id)

      assert :ok = Backends.apply_saved_backend_local(backend.id)

      assert {:ok, {:cached, ^source_backends}} =
               Cachex.get(Backends.Cache, {:list_backends, [[source_id: source.id]]})
    end

    test "cached backend older than the saved row", %{user: user, source: source} do
      backend = insert_webhook_backend(user, source)
      :ok = Backends.apply_saved_backend_local(backend.id)
      _source_backends = Backends.Cache.list_backends(source_id: source.id)

      backend
      |> Backend.changeset(%{config: %{url: "http://other.com"}})
      |> Repo.update!()

      assert :ok = Backends.apply_saved_backend_local(backend.id)

      assert {:ok, %Backend{config: %{url: "http://other.com"}}} =
               Backends.Cache.peek_backend(backend.id)

      assert [%Backend{config: %{url: "http://other.com"}}] =
               Backends.Cache.list_backends(source_id: source.id)
    end
  end

  describe "concurrent applies on one node" do
    setup do
      insert(:plan)
      user = insert(:user)
      test_pid = self()

      stub(Adaptor, :on_backend_config_changed, fn %Backend{id: id} ->
        send(test_pid, {:entered, id, self()})

        receive do
          :go -> :ok
        end
      end)

      [backend: insert(:backend, user: user), other: insert(:backend, user: user)]
    end

    for {scenario, second_apply} <- [
          {"saved backend", quote(do: &Backends.apply_saved_backend_local(&1.id))},
          {"multicast backend",
           quote do
             fn backend ->
               backend
               |> Backends.preload_sources()
               |> Backends.apply_backend_change_local(%{
                 pipelines: :keep,
                 config_changed?: true,
                 cache: []
               })
             end
           end}
        ] do
      test "#{scenario} applied while another apply of the backend runs", %{backend: backend} do
        %{id: id} = backend
        start_apply!(fn -> Backends.apply_saved_backend_local(id) end)
        assert_receive {:entered, ^id, first}

        start_apply!(fn -> unquote(second_apply).(backend) end)
        refute_receive {:entered, ^id, _second}, 100

        send(first, :go)
        assert_receive {:entered, ^id, second}
        send(second, :go)
      end
    end

    test "backend applied while an apply of another backend runs", %{
      backend: %{id: id},
      other: %{id: other_id}
    } do
      start_apply!(fn -> Backends.apply_saved_backend_local(id) end)
      assert_receive {:entered, ^id, first}

      start_apply!(fn -> Backends.apply_saved_backend_local(other_id) end)

      assert_receive {:entered, ^other_id, second}
      Enum.each([first, second], &send(&1, :go))
    end

    test "backend applied after its wait for another apply of it timed out", %{
      backend: %{id: id}
    } do
      stub(Registry, :lock, &Mimic.call_original(Registry, :lock, [&1, &2, &3]))

      expect(Registry, :lock, fn registry, key, _fun ->
        exit({:timeout, {GenServer, :call, [registry, {:lock, key}, 5_000]}})
      end)

      start_apply!(fn -> Backends.apply_saved_backend_local(id) end)

      assert_receive {:entered, ^id, apply}
      send(apply, :go)
    end

    test "backend applied after a running apply of it was killed", %{backend: %{id: id}} do
      start_apply!(fn -> Backends.apply_saved_backend_local(id) end)
      assert_receive {:entered, ^id, first}
      start_apply!(fn -> Backends.apply_saved_backend_local(id) end)

      Process.exit(first, :kill)

      assert_receive {:entered, ^id, second}
      send(second, :go)
    end
  end

  describe "typecast_config_string_map_to_atom_map/1" do
    test "sets consolidated_ingest? virtual field based on adaptor callback" do
      backend = insert(:backend, type: :webhook, config: %{url: "https://example.com"})

      result = Backends.typecast_config_string_map_to_atom_map(backend)

      assert result.consolidated_ingest? == false
    end

    test "returns nil for nil input" do
      assert Backends.typecast_config_string_map_to_atom_map(nil) == nil
    end
  end

  describe "read_backend_from_primary/1" do
    test "a saved backend" do
      %Backend{id: backend_id} = insert(:backend, type: :webhook, config: %{url: "https://x.io"})

      assert {:ok, %Backend{id: ^backend_id, config: %{url: "https://x.io"}}} =
               Backends.read_backend_from_primary(backend_id)
    end

    test "a missing backend" do
      assert {:ok, nil} = Backends.read_backend_from_primary(-1)
    end
  end

  describe "list_saved_backend_ids_from_primary/2" do
    setup do
      now = NaiveDateTime.utc_now(:second)

      ids =
        for minutes_ago <- [10, 1, 0], into: %{} do
          backend = insert(:backend, updated_at: NaiveDateTime.add(now, -minutes_ago, :minute))
          {minutes_ago, backend.id}
        end

      [now: now, ids: ids]
    end

    for {limit, expected} <- [{10, [0, 1]}, {1, [0]}] do
      test "backends saved within the last 5 minutes, limited to #{limit}", %{now: now, ids: ids} do
        since = NaiveDateTime.add(now, -5, :minute)
        expected = Enum.map(unquote(expected), &Map.fetch!(ids, &1))

        assert {:ok, ^expected} =
                 Backends.list_saved_backend_ids_from_primary(since, unquote(limit))
      end
    end
  end

  describe "get_default_backend/1" do
    test "defaults dataset_id even when bigquery_project_id is set but bigquery_dataset_id is nil" do
      user = insert(:user, bigquery_project_id: "some-project", bigquery_dataset_id: nil)

      assert %Backend{
               type: :bigquery,
               config: %{project_id: "some-project", dataset_id: dataset_id}
             } = Backends.get_default_backend(user)

      refute is_nil(dataset_id)
      assert dataset_id == User.generate_bq_dataset_id(user.id)
    end

    test "defaults project_id even when bigquery_dataset_id is set but bigquery_project_id is nil" do
      user = insert(:user, bigquery_project_id: nil, bigquery_dataset_id: "some_dataset")

      assert %Backend{
               type: :bigquery,
               config: %{project_id: project_id, dataset_id: "some_dataset"}
             } = Backends.get_default_backend(user)

      refute is_nil(project_id)
      assert project_id == User.bq_project_id()
    end

    test "uses user-configured project_id and dataset_id when both are set" do
      user =
        insert(:user, bigquery_project_id: "some-project", bigquery_dataset_id: "some_dataset")

      assert %Backend{
               type: :bigquery,
               config: %{project_id: "some-project", dataset_id: "some_dataset"}
             } = Backends.get_default_backend(user)
    end
  end

  describe "backend management" do
    setup do
      # Stub SSRF resolution so tests aren't sensitive to whether a fixture
      # hostname (e.g. "some.url") happens to resolve in the test environment.
      Mimic.stub(Logflare.Utils.SSRF, :safe_resolve, fn _ -> {:ok, {1, 2, 3, 4}} end)
      user = insert(:user)
      [source: insert(:source, user_id: user.id), user: user]
    end

    test "list_backends/1 with metadata" do
      backend = insert(:backend, metadata: %{some: "data", value: true, other: false})

      assert [result] =
               Backends.list_backends(metadata: %{some: "data", value: "true", other: false})

      assert result.id == backend.id
    end

    test "list_backends/1 with default_ingest filter", %{user: user} do
      backend1 =
        insert(:backend,
          user: user,
          type: :bigquery,
          config: %{project_id: "test", dataset_id: "test"},
          default_ingest?: true
        )

      _backend2 =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "http://test.com"},
          default_ingest?: false
        )

      backend3 =
        insert(:backend,
          user: user,
          type: :postgres,
          config: %{url: "postgres://test"},
          default_ingest?: true
        )

      results = Backends.list_backends(default_ingest?: true, user_id: user.id)
      assert length(results) == 2

      result_ids = Enum.map(results, & &1.id) |> Enum.sort()
      expected_ids = [backend1.id, backend3.id] |> Enum.sort()
      assert result_ids == expected_ids

      assert Enum.all?(results, &(&1.default_ingest? == true))
    end

    test "list_backends/1 with default_ingest and source_id filters", %{
      source: source,
      user: user
    } do
      backend1 =
        insert(:backend,
          user: user,
          type: :bigquery,
          config: %{project_id: "test", dataset_id: "test"},
          default_ingest?: true
        )

      backend2 =
        insert(:backend,
          user: user,
          type: :clickhouse,
          config: %{url: "http://ch", database: "test", port: 8123},
          default_ingest?: true
        )

      backend3 =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "http://test.com"},
          default_ingest?: false
        )

      backend4 =
        insert(:backend,
          user: user,
          type: :postgres,
          config: %{url: "postgres://test"},
          default_ingest?: true
        )

      assert {:ok, _} = Backends.update_source_backends(source, [backend1, backend2, backend3])

      results = Backends.list_backends(source_id: source.id, default_ingest?: true)
      assert length(results) == 2

      result_ids = Enum.map(results, & &1.id) |> Enum.sort()
      expected_ids = [backend1.id, backend2.id] |> Enum.sort()
      assert result_ids == expected_ids

      refute backend4.id in result_ids
    end

    test "list_backends/1 with alerts queries", %{user: user} do
      backend = insert(:backend, user: user)
      insert(:alert, user: user, backends: [backend])

      assert [%{alert_queries: [_]}] =
               Backends.list_backends(user_id: user.id) |> Backends.preload_alerts()
    end

    test "list_backends/1 with `has_sources_or_rules` filter includes backends with sources", %{
      source: source,
      user: user
    } do
      backend_with_source =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "http://with-source.com"},
          sources: [source]
        )

      backend_without_source =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "http://without-source.com"}
        )

      results = Backends.list_backends(has_sources_or_rules: true, user_id: user.id)
      result_ids = Enum.map(results, & &1.id)

      assert backend_with_source.id in result_ids
      refute backend_without_source.id in result_ids
    end

    test "list_backends/1 with `has_sources_or_rules` filter includes backends with drain rules",
         %{
           source: source,
           user: user
         } do
      backend_with_rule =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "http://with-rule.com"}
        )

      backend_without_anything =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "http://without-anything.com"}
        )

      insert(:rule, source: source, backend: backend_with_rule, lql_string: "testing")

      results = Backends.list_backends(has_sources_or_rules: true, user_id: user.id)
      result_ids = Enum.map(results, & &1.id)

      assert backend_with_rule.id in result_ids
      refute backend_without_anything.id in result_ids
    end

    test "list_backends/1 with `has_sources_or_rules` filter includes backends with both sources and rules",
         %{
           source: source,
           user: user
         } do
      other_source = insert(:source, user: user)

      backend_with_both =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "http://with-both.com"},
          sources: [source]
        )

      insert(:rule, source: other_source, backend: backend_with_both, lql_string: "testing")

      results = Backends.list_backends(has_sources_or_rules: true, user_id: user.id)
      result_ids = Enum.map(results, & &1.id)

      assert backend_with_both.id in result_ids
      assert Enum.count(result_ids, &(&1 == backend_with_both.id)) == 1
    end

    test "list_backends/1 by user access", %{user: user} do
      team_user = insert(:team_user, email: user.email)

      %Backend{id: backend_id} = insert(:backend, user: user)
      %Backend{id: other_backend_id} = insert(:backend, user: team_user.team.user)
      %Backend{id: forbidden_backend_id} = insert(:backend, user: build(:user))

      backend_ids =
        Backends.list_backends_by_user_access(user)
        |> Enum.map(& &1.id)

      assert backend_id in backend_ids
      assert other_backend_id in backend_ids
      refute forbidden_backend_id in backend_ids
    end

    test "list_backends_by_user_access/2 filters team backends with sources or rules", %{
      user: user
    } do
      team_user = insert(:team_user, email: user.email)
      owner = team_user.team.user
      source = insert(:source, user: owner)

      backend_with_source = insert(:backend, user: owner, sources: [source])
      backend_with_rule = insert(:backend, user: owner)
      backend_with_both = insert(:backend, user: owner, sources: [source])
      backend_without_sources_or_rules = insert(:backend, user: owner)
      insert(:rule, source: source, backend: backend_with_rule, lql_string: "testing")
      insert(:rule, source: source, backend: backend_with_both, lql_string: "testing")

      backend_ids =
        Backends.list_backends_by_user_access(user, has_sources_or_rules: true)
        |> Enum.map(& &1.id)

      assert backend_with_source.id in backend_ids
      assert backend_with_rule.id in backend_ids
      assert backend_with_both.id in backend_ids
      assert Enum.count(backend_ids, &(&1 == backend_with_both.id)) == 1
      refute backend_without_sources_or_rules.id in backend_ids
    end

    test "get_backend_by_user_access/2" do
      owner = insert(:user)
      team_user = insert(:team_user, email: owner.email)
      %Backend{id: backend_id} = insert(:backend, user: owner)
      %Backend{id: other_backend_id} = insert(:backend, user: team_user.team.user)
      %Backend{id: forbidden_backend_id} = insert(:backend, user: build(:user))

      assert %Backend{id: ^backend_id} =
               Backends.get_backend_by_user_access(owner, backend_id)

      assert %Backend{id: ^backend_id} =
               Backends.get_backend_by_user_access(team_user, backend_id)

      assert %Backend{id: ^other_backend_id} =
               Backends.get_backend_by_user_access(team_user, other_backend_id)

      assert nil == Backends.get_backend_by_user_access(owner, forbidden_backend_id)
      assert nil == Backends.get_backend_by_user_access(team_user, forbidden_backend_id)
    end

    test "fetch_latest_timestamp/1 without SourceSup returns 0", %{source: source} do
      assert 0 == Backends.fetch_latest_timestamp(source)
    end

    test "create backend", %{user: user} do
      assert {:ok, %Backend{}} =
               Backends.create_backend(user, %{
                 name: "some name",
                 type: :webhook,
                 config: %{url: "http://some.url"}
               })

      assert {:error, %Ecto.Changeset{}} =
               Backends.create_backend(user, %{name: "123", type: :other, config: %{}})

      assert {:error, %Ecto.Changeset{}} =
               Backends.create_backend(user, %{name: "123", type: :webhook, config: nil})

      # config validations
      assert {:error, %Ecto.Changeset{}} =
               Backends.create_backend(user, %{type: :postgres, config: %{url: nil}})
    end

    test "delete backend" do
      backend = insert(:backend)
      assert {:ok, %Backend{}} = Backends.delete_backend(backend)
      assert Backends.get_backend(backend.id) == nil
    end

    test "delete backend with rules" do
      user = insert(:user)
      source = insert(:source, user: user)
      insert(:rule, source: source)
      backend = insert(:backend, user: user)
      assert {:ok, %Backend{}} = Backends.delete_backend(backend)
      assert Backends.get_backend(backend.id) == nil
    end

    test "can attach multiple backends to a source", %{source: source} do
      [backend1, backend2] = insert_pair(:backend)
      assert [] = Backends.list_backends(source_id: source.id)
      assert {:ok, %Source{}} = Backends.update_source_backends(source, [backend1, backend2])
      assert [_, _] = Backends.list_backends(source_id: source.id)

      # removal
      assert {:ok, %Source{}} = Backends.update_source_backends(source, [])
      assert [] = Backends.list_backends(source_id: source.id)
    end

    test "can attach/remove multiple alerts to a backend", %{user: user} do
      [alert1, _] = alerts = insert_pair(:alert, user: user)
      backend = insert(:backend, user: user)
      # addition
      assert {:ok, %Backend{} = backend} =
               Backends.update_backend(backend, %{alert_queries: alerts})

      assert [%{alert_queries: [_, _]}] =
               Backends.list_backends(user_id: user.id) |> Backends.preload_alerts()

      # removal
      assert {:ok, %Backend{} = backend} =
               Backends.update_backend(backend, %{alert_queries: [alert1]})

      assert %Backend{alert_queries: [_]} = Backends.preload_alerts(backend)
    end

    test "update backend config correctly", %{user: user} do
      assert {:ok, backend} =
               Backends.create_backend(user, %{
                 name: "some name",
                 type: :webhook,
                 config: %{url: "http://example.com"}
               })

      assert {:error, %Ecto.Changeset{}} =
               Backends.create_backend(user, %{
                 type: :webhook,
                 config: nil
               })

      assert {:ok,
              %Backend{
                config: %{
                  url: "http://changed.com"
                }
              }} = Backends.update_backend(backend, %{config: %{url: "http://changed.com"}})

      assert {:error, %Ecto.Changeset{}} =
               Backends.update_backend(backend, %{config: %{url: nil}})

      # unchanged
      assert %Backend{config: %{url: "http" <> _}} = Backends.get_backend(backend.id)
    end

    test "partial config update preserves existing fields", %{user: user} do
      assert {:ok, backend} =
               Backends.create_backend(user, %{
                 name: "some name",
                 type: :webhook,
                 config: %{url: "http://example.com", gzip: true}
               })

      assert {:ok, updated} = Backends.update_backend(backend, %{config: %{gzip: false}})
      assert updated.config.url == "http://example.com"
      assert updated.config.gzip == false
    end

    test "partial config update with string keys", %{user: user} do
      assert {:ok, backend} =
               Backends.create_backend(user, %{
                 name: "some name",
                 type: :webhook,
                 config: %{url: "http://example.com", gzip: true}
               })

      assert {:ok, updated} = Backends.update_backend(backend, %{config: %{"gzip" => false}})
      assert updated.config.url == "http://example.com"
      assert updated.config.gzip == false
    end
  end

  describe "update_backend/2 with default_ingest?" do
    setup do
      stub(ClusterUtils, :rpc_multicast, fn mod, fun, args ->
        apply(mod, fun, args)
        :ok
      end)

      insert(:plan)
      user = insert(:user)
      clickhouse_config = %{url: "http://localhost", database: "test", port: 8123}

      backend =
        insert(:backend,
          user: user,
          type: :clickhouse,
          default_ingest?: false,
          config: clickhouse_config
        )

      {:ok, user: user, backend: backend, config: clickhouse_config}
    end

    test "enables default ingest without a source_id", %{backend: backend} do
      assert {:ok, %Backend{default_ingest?: true}} =
               Backends.update_backend(backend, %{default_ingest?: true})

      assert [] = Sources.list_sources(backend_id: backend.id)
    end

    test "rejects a second default ingest backend of the same type for the same account", %{
      user: user,
      backend: backend,
      config: config
    } do
      assert {:ok, _} = Backends.update_backend(backend, %{default_ingest?: true})
      other = insert(:backend, user: user, type: :clickhouse, config: config)

      assert {:error, changeset} = Backends.update_backend(other, %{default_ingest?: true})

      assert "another backend of this type is already the default ingest backend for this account" in errors_on(
               changeset
             ).default_ingest?
    end

    test "allows the same type to be default in a different account", %{
      backend: backend,
      config: config
    } do
      other_user = insert(:user)
      assert {:ok, _} = Backends.update_backend(backend, %{default_ingest?: true})

      other = insert(:backend, user: other_user, type: :clickhouse, config: config)

      assert {:ok, %Backend{default_ingest?: true}} =
               Backends.update_backend(other, %{default_ingest?: true})
    end

    test "disabling default ingest keeps explicit links", %{
      user: user,
      backend: backend
    } do
      source = insert(:source, user: user)
      assert {:ok, _} = Backends.update_source_backends(source, [backend])
      assert {:ok, _} = Backends.update_backend(backend, %{default_ingest?: true})

      assert {:ok, %Backend{default_ingest?: false}} =
               Backends.update_backend(backend, %{default_ingest?: false})

      assert [%Backend{id: id}] =
               Sources.get(source.id) |> Sources.preload_backends() |> Map.get(:backends)

      assert id == backend.id
    end

    test "toggling the flag refreshes the cached account lookup in both directions", %{
      user: user,
      backend: backend
    } do
      assert [] = Backends.Cache.list_default_ingest_backends(user.id)
      assert {:ok, backend} = Backends.update_backend(backend, %{default_ingest?: true})

      assert [%Backend{id: id}] = Backends.Cache.list_default_ingest_backends(user.id)
      assert id == backend.id

      assert {:ok, _} = Backends.update_backend(backend, %{default_ingest?: false})
      assert [] = Backends.Cache.list_default_ingest_backends(user.id)
    end

    test "default flag change in a rolled-back transaction", %{backend: backend} do
      reject(&ClusterUtils.rpc_multicast/3)

      assert {:error, :cancelled} =
               Repo.transact(fn ->
                 assert {:ok, _} = Backends.update_backend(backend, %{default_ingest?: true})
                 Repo.rollback(:cancelled)
               end)
    end

    test "a consolidated default flag change refreshes the account lookup without per-source work",
         %{user: user, backend: backend} do
      source = insert(:source, user: user, default_ingest_backend_enabled?: true)
      start_supervised!({SourceSup, source})
      reject(&SourceSup.start_backend_child/2)
      reject(&SourceSup.stop_backend_child/2)

      assert {:ok, _} = Backends.update_backend(backend, %{default_ingest?: true})

      assert [%Backend{id: id}] = Backends.Cache.list_default_ingest_backends(user.id)
      assert id == backend.id
    end

    test "refreshing the account lookup starts the default's consolidated pipeline", %{
      user: user,
      backend: backend
    } do
      backend = backend |> Ecto.Changeset.change(default_ingest?: true) |> Repo.update!()
      Backends.ConsolidatedSup.stop_pipeline(backend)
      refute Backends.ConsolidatedSup.pipeline_running?(backend)

      assert :ok = Backends.refresh_default_ingest_backends_cache(user.id)

      assert Backends.ConsolidatedSup.pipeline_running?(backend)
      assert [%Backend{id: id}] = Backends.Cache.list_default_ingest_backends(user.id)
      assert id == backend.id

      Backends.ConsolidatedSup.stop_pipeline(backend)
    end

    test "refreshing after a disable clears the account lookup without starting a pipeline", %{
      user: user,
      backend: backend
    } do
      Backends.ConsolidatedSup.stop_pipeline(backend)
      stale = [%{backend | name: "stale"}]
      key = {:list_default_ingest_backends, [user.id]}
      assert ^stale = Backends.Cache.fetch(key, fn -> stale end)

      assert :ok = Backends.refresh_default_ingest_backends_cache(user.id)

      assert [] = Backends.Cache.list_default_ingest_backends(user.id)
      refute Backends.ConsolidatedSup.pipeline_running?(backend)
    end

    test "deleting a default backend refreshes the cached account lookup", %{
      user: user,
      backend: backend
    } do
      assert {:ok, backend} = Backends.update_backend(backend, %{default_ingest?: true})
      assert [%Backend{}] = Backends.Cache.list_default_ingest_backends(user.id)

      assert {:ok, _deleted} = Backends.delete_backend(backend)
      assert [] = Backends.Cache.list_default_ingest_backends(user.id)
    end
  end

  describe "__LF_ONLY_DEFAULT_BACKENDS dispatch" do
    setup do
      stub(ClusterUtils, :rpc_multicast, fn mod, fun, args ->
        apply(mod, fun, args)
        :ok
      end)

      insert(:plan)
      user = insert(:user)
      config = %{url: "http://localhost", database: "test", port: 8123}

      default =
        insert(:backend, user: user, type: :clickhouse, config: config, default_ingest?: true)

      linked = insert(:backend, user: user, type: :clickhouse, config: config)

      source =
        insert(:source,
          user: user,
          default_ingest_backend_enabled?: true,
          labels: "__LF_ONLY_DEFAULT_BACKENDS=excluded_by_user_config"
        )

      {:ok, _} = Backends.update_source_backends(source, [linked])

      pid = self()

      stub(IngestEventQueue, :add_to_table, fn key, events ->
        send(pid, {:queued, key, Enum.map(events, & &1.body["event_message"])})
        :ok
      end)

      {:ok, source: source, default: default, linked: linked}
    end

    test "direct ingestion keeps going after an attached backend fails", %{
      source: source,
      default: default,
      linked: linked
    } do
      failing = {:consolidated, default.id}
      later = {:consolidated, linked.id}
      pid = self()

      stub(IngestEventQueue, :add_to_table, fn key, _events ->
        send(pid, {:attempted, key})
        if key == failing, do: {:error, :not_initialized}, else: :ok
      end)

      assert {:ok, 1} = Backends.ingest_logs([%{"message" => "plain"}], source)
      assert_received {:attempted, {_, nil}}
      assert_received {:attempted, ^failing}
      assert_received {:attempted, ^later}
      assert {:ok, 1} = Counters.get_inserts(source.token)
    end

    test "a partial sink handoff counts and broadcasts the accepted copy before returning an error",
         %{source: source, default: default, linked: linked} do
      failing = {:consolidated, default.id}
      later = {:consolidated, linked.id}

      expect(IngestEventQueue, :add_to_table, 3, fn
        {_, nil}, _ -> :ok
        ^failing, _ -> {:error, :not_initialized}
        ^later, _ -> :ok
      end)

      expect(ChannelTopics, :broadcast_new, fn [%LogEvent{via_rule_id: 1}] -> :ok end)
      routed = %{build(:log_event, source: source) | via_rule_id: 1}
      assert {:error, :partial_delivery} = Backends.ingest_logs([routed], source)
      assert {:ok, 1} = Counters.get_inserts(source.token)
      assert {:ok, %{inserts_since_init: 1}} = AllLogsLogged.all_metrics(:total_logs_logged)
    end

    test "spool retries a partial handoff after attempting both directive groups", %{
      source: source,
      default: default,
      linked: linked
    } do
      failing = {:consolidated, default.id}
      later = {:consolidated, linked.id}
      pid = self()

      stub(IngestEventQueue, :add_to_table, fn key, [event] ->
        flagged? = event.body["excluded_by_user_config"]
        send(pid, {:attempted, key, flagged?})
        if key == failing and flagged?, do: {:error, :not_initialized}, else: :ok
      end)

      records =
        for flagged? <- [true, false] do
          now = System.system_time(:microsecond)

          %{
            id: Ecto.UUID.generate(),
            event_type: :log,
            ingested_at: now,
            body: %{"timestamp" => now, "excluded_by_user_config" => flagged?}
          }
        end

      assert {:error, :source_unavailable} = Backends.dispatch_from_spool(records, source)
      assert_received {:attempted, ^failing, true}
      assert_received {:attempted, ^failing, false}
      assert_received {:attempted, ^later, false}
      refute_received {:attempted, ^later, true}
    end

    test "system handoff failure still stops dispatch before attached backends", %{source: source} do
      expect(IngestEventQueue, :add_to_table, fn {_, nil}, _ -> {:error, :not_initialized} end)
      reject(&ChannelTopics.broadcast_new/1)

      assert {:error, :source_unavailable} = Backends.ingest_logs([%{"message" => "x"}], source)
      assert {:ok, 0} = Counters.get_inserts(source.token)
      assert {:ok, %{inserts_since_init: 0}} = AllLogsLogged.all_metrics(:total_logs_logged)
    end

    test "flagged events skip linked backends that are not default", %{
      source: source,
      default: default,
      linked: linked
    } do
      le = build(:log_event, source: source, message: "flagged", excluded_by_user_config: true)

      Backends.ingest_logs([le], source)

      default_key = {:consolidated, default.id}
      assert_received {:queued, {_, nil}, ["flagged"]}
      assert_received {:queued, ^default_key, ["flagged"]}
      linked_id = linked.id
      refute_received {:queued, {:consolidated, ^linked_id}, _}
    end

    test "unflagged and string flagged events still reach linked backends", %{
      source: source,
      linked: linked
    } do
      unflagged = build(:log_event, source: source, message: "plain")

      string_flag =
        build(:log_event, source: source, message: "string", excluded_by_user_config: "true")

      Backends.ingest_logs([unflagged, string_flag], source)

      linked_id = linked.id
      assert_received {:queued, {:consolidated, ^linked_id}, ["string", "plain"]}
    end
  end

  describe "list_default_ingest_backends/1 and list_dispatch_backends/1" do
    setup do
      stub(ClusterUtils, :rpc_multicast, fn mod, fun, args ->
        apply(mod, fun, args)
        :ok
      end)

      insert(:plan)
      user = insert(:user)
      config = %{url: "http://localhost", database: "test", port: 8123}

      default =
        insert(:backend, user: user, type: :clickhouse, config: config, default_ingest?: true)

      {:ok, user: user, default: default, config: config}
    end

    test "list_default_ingest_backends/1 returns the flagged backends with typecast config", %{
      user: user,
      default: default
    } do
      assert [%Backend{id: id, config: %{url: "http://localhost"}}] =
               Backends.list_default_ingest_backends(user.id)

      assert id == default.id
      assert Backends.list_default_ingest_backends(insert(:user).id) == []
    end

    test "flagged backends without a consolidated pipeline are ignored", %{
      user: user,
      default: default
    } do
      insert(:backend,
        user: user,
        type: :s3,
        default_ingest?: true,
        config: %{
          access_key_id: "key",
          secret_access_key: "secret",
          s3_bucket: "bucket",
          storage_region: "us-east-1"
        }
      )

      source = insert(:source, user: user, default_ingest_backend_enabled?: true)

      assert [%Backend{id: id}] = Backends.list_default_ingest_backends(user.id)
      assert id == default.id
      assert [%Backend{id: ^id}] = Backends.list_dispatch_backends(source)
    end

    test "opted-in source dispatches to the default backend without an explicit link", %{
      user: user,
      default: default
    } do
      source = insert(:source, user: user, default_ingest_backend_enabled?: true)

      assert [%Backend{id: id}] = Backends.list_dispatch_backends(source)
      assert id == default.id
    end

    test "bulk opt in and out only needs the source cache bust to change dispatch", %{
      user: user,
      default: default
    } do
      source = insert(:source, user: user, default_ingest_backend_enabled?: false)
      reject(&SourceSup.start_backend_child/2)
      reject(&SourceSup.stop_backend_child/2)

      assert [] = source.id |> Sources.Cache.get_by_id() |> Backends.list_dispatch_backends()

      assert {:ok, 1} = Sources.set_default_ingest_opt_in(user.id, true)

      assert [%Backend{id: id}] =
               source.id |> Sources.Cache.get_by_id() |> Backends.list_dispatch_backends()

      assert id == default.id

      assert {:ok, 1} = Sources.set_default_ingest_opt_in(user.id, false)
      assert [] = source.id |> Sources.Cache.get_by_id() |> Backends.list_dispatch_backends()
    end

    test "a stale opted-out struct follows the cached opted-in source", %{
      user: user,
      default: default
    } do
      source = insert(:source, user: user, default_ingest_backend_enabled?: true)
      stale = %{source | default_ingest_backend_enabled?: false}

      assert [%Backend{id: id}] = Backends.list_dispatch_backends(stale)
      assert id == default.id
    end

    test "opted-out source only dispatches to explicit links", %{user: user} do
      source = insert(:source, user: user, default_ingest_backend_enabled?: false)

      webhook =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "http://test.com"},
          sources: [source]
        )

      assert [%Backend{id: id}] = Backends.list_dispatch_backends(source)
      assert id == webhook.id
    end

    test "an explicit link to the default backend is not duplicated", %{
      user: user,
      default: default
    } do
      source = insert(:source, user: user, default_ingest_backend_enabled?: true)
      assert {:ok, _} = Backends.update_source_backends(source, [default])

      assert [%Backend{id: id}] = Backends.list_dispatch_backends(source)
      assert id == default.id
    end

    test "another account's default backend is never included", %{config: config} do
      other_user = insert(:user)
      insert(:backend, user: other_user, type: :clickhouse, config: config, default_ingest?: true)
      lonely_user = insert(:user)
      source = insert(:source, user: lonely_user, default_ingest_backend_enabled?: true)

      assert [] = Backends.list_dispatch_backends(source)
    end

    test "explicit links and the default backend are combined", %{user: user, default: default} do
      source = insert(:source, user: user, default_ingest_backend_enabled?: true)

      webhook =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "http://test.com"},
          sources: [source]
        )

      ids = source |> Backends.list_dispatch_backends() |> Enum.map(& &1.id) |> Enum.sort()
      assert ids == Enum.sort([default.id, webhook.id])
    end
  end

  describe "one default ingest backend per account and type" do
    @message "another backend of this type is already the default ingest backend for this account"

    setup do
      insert(:plan)
      user = insert(:user)
      config = %{url: "http://localhost", database: "test", port: 8123}

      existing =
        insert(:backend, user: user, type: :clickhouse, default_ingest?: true, config: config)

      {:ok, user: user, existing: existing, config: config}
    end

    test "create_backend/2 returns a changeset error for a second default of the same type", %{
      user: user,
      config: config
    } do
      assert {:error, changeset} =
               Backends.create_backend(user, %{
                 name: "second",
                 type: :clickhouse,
                 config: config,
                 default_ingest?: true
               })

      assert @message in errors_on(changeset).default_ingest?
    end

    test "update_backend/2 returns a changeset error when enabling a second default", %{
      user: user,
      config: config
    } do
      second =
        insert(:backend, user: user, type: :clickhouse, default_ingest?: false, config: config)

      source = insert(:source, user: user, default_ingest_backend_enabled?: true)

      assert {:error, changeset} =
               Backends.update_backend(second, %{
                 default_ingest?: true,
                 source_id: to_string(source.id)
               })

      assert @message in errors_on(changeset).default_ingest?
    end

    test "a default of the same type for a different user is allowed", %{config: config} do
      other = insert(:user)

      assert {:ok, %Backend{default_ingest?: true}} =
               Backends.create_backend(other, %{
                 name: "other user default",
                 type: :clickhouse,
                 config: config,
                 default_ingest?: true
               })
    end
  end

  describe "SourceSup readiness" do
    setup :set_mimic_global

    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user_id: user.id)
      on_exit(fn -> Backends.stop_source_sup(source) end)
      {:ok, source: source}
    end

    test "a registered SourceSup is not started until its children are up", %{source: source} do
      {first, sup_pid} = start_with_blocked_children(source)

      assert [{^sup_pid, nil}] = Registry.lookup(SourceRegistry, {source.id, SourceSup})
      refute Backends.source_sup_started?(source)

      second = Task.async(fn -> Backends.ensure_source_sup_started(source) end)
      refute Task.yield(second, 200)

      send(sup_pid, :release)

      assert :ok = Task.await(first)
      assert :ok = Task.await(second)
      assert Backends.source_sup_started?(source)
    end

    test "a backend attached during the start gets its child", %{source: source} do
      backend = insert(:backend)
      {first, sup_pid} = start_with_blocked_children(source)

      attach = Task.async(fn -> Backends.update_source_backends(source, [backend]) end)
      refute Task.yield(attach, 200)

      send(sup_pid, :release)

      assert :ok = Task.await(first)
      assert {:ok, _source} = Task.await(attach)
      assert SourceSup.backend_child_started?(backend.id, source.id)
    end

    test "a backend detached during the start loses its child", %{source: source} do
      backend = insert(:backend)
      {:ok, source} = Backends.update_source_backends(source, [backend])
      {first, sup_pid} = start_with_blocked_children(source)

      detach = Task.async(fn -> Backends.update_source_backends(source, []) end)
      refute Task.yield(detach, 200)

      send(sup_pid, :release)

      assert :ok = Task.await(first)
      assert {:ok, _source} = Task.await(detach)
      refute SourceSup.backend_child_started?(backend.id, source.id)
    end
  end

  describe "SourceSup management" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user_id: user.id)
      {:ok, source: source, user: user}
    end

    test "ensure_source_sup_started/1", %{source: source} do
      assert :ok = Backends.ensure_source_sup_started(source)
    end

    test "child_spec/1 starts the SourceSup with the source id only", %{source: source} do
      source_id = source.id

      assert %{id: {SourceSup, ^source_id}, start: {SourceSup, :start_link, [^source_id]}} =
               SourceSup.child_spec(source)
    end

    test "start_source_sup/1 returns not_found for a deleted source", %{source: source} do
      Repo.delete!(source)
      stub(SourceSup, :prefetch, fn _source -> :ok end)

      assert {:error, :not_found} = Backends.start_source_sup(source)
      refute Backends.source_sup_started?(source)
    end

    test "start_for_ingest/1 returns source_not_found for a deleted source", %{source: source} do
      Repo.delete!(source)
      stub(SourceSup, :prefetch, fn _source -> :ok end)

      assert {:error, :source_not_found} = Backends.start_for_ingest(source)
    end

    test "start_for_ingest/1 returns source_unavailable when the start fails", %{source: source} do
      stub_failing_child_spec()

      capture_log(fn ->
        assert {:error, :source_unavailable} = Backends.start_for_ingest(source)
      end)
    end

    test "concurrent ensure_source_sup_started/1 calls start a stopped SourceSup once", %{
      source: source
    } do
      test_pid = self()

      stub(SourceSup, :child_spec, fn received_source ->
        send(test_pid, :start_child)
        call_original(SourceSup, :child_spec, [received_source])
      end)

      results =
        1..1_000
        |> Enum.map(fn _ -> Task.async(fn -> Backends.ensure_source_sup_started(source) end) end)
        |> Task.await_many(30_000)

      assert Enum.all?(results, &(&1 == :ok))
      assert Backends.source_sup_started?(source)
      assert_received :start_child
      refute_received :start_child
    end

    test "ensure_source_sup_started/1 returns start_timeout when the partition does not answer",
         %{source: source} do
      Application.put_env(:logflare, :source_sup_start_timeout, 100)
      on_exit(fn -> Application.delete_env(:logflare, :source_sup_start_timeout) end)

      stub(SourceSup, :child_spec, fn received_source ->
        %{
          call_original(SourceSup, :child_spec, [received_source])
          | start: {Process, :sleep, [300]}
        }
      end)

      log =
        capture_log(fn ->
          assert {:error, :start_timeout} = Backends.ensure_source_sup_started(source)
        end)

      assert log =~ "SourceSup start timed out after 100ms"
      refute Backends.source_sup_started?(source)
    end

    test "ensure_source_sup_started/1 returns and logs the error when the start fails", %{
      source: source
    } do
      stub(SourceSup, :child_spec, fn received_source ->
        %{
          call_original(SourceSup, :child_spec, [received_source])
          | start: {Function, :identity, [{:error, :boom}]}
        }
      end)

      log =
        capture_log(fn ->
          assert {:error, :boom} = Backends.ensure_source_sup_started(source)
        end)

      assert log =~ "SourceSup start failed: :boom"
      refute Backends.source_sup_started?(source)
    end

    test "ensure_source_sup_started/1 sends only the source id to the Cachex courier", %{
      source: source,
      user: user
    } do
      sink = insert(:source, user: user)
      for _ <- 1..200, do: insert(:rule, source: source, sink: sink.token)
      source = Repo.preload(source, :rules, force: true)
      assert :erlang.external_size(source) > 100_000

      courier =
        Backends.SourceSupStarts
        |> Supervisor.which_children()
        |> Enum.find_value(fn
          {Cachex.Services.Courier, pid, _type, _modules} -> pid
          _child -> nil
        end)

      :erlang.trace(courier, true, [:receive])
      assert :ok = Backends.ensure_source_sup_started(source)
      :erlang.trace(courier, false, [:receive])

      sizes = collect_dispatch_sizes(courier, [])
      assert [_ | _] = sizes
      assert Enum.max(sizes) < 10_000
    end

    test "ensure_source_sup_started/1 returns start_timeout when the source lookup does not return",
         %{source: source} do
      Application.put_env(:logflare, :source_sup_start_timeout, 100)
      on_exit(fn -> Application.delete_env(:logflare, :source_sup_start_timeout) end)
      stub(Sources.Cache, :get_by_id_or_primary, fn _id -> Process.sleep(:infinity) end)

      log =
        capture_log(fn ->
          assert {:error, :start_timeout} = Backends.ensure_source_sup_started(source)
        end)

      assert log =~ "SourceSup start timed out after 100ms"
      refute Backends.source_sup_started?(source)
    end

    test "start_source_sup/1 returns start_timeout when prefetch does not return", %{
      source: source
    } do
      Application.put_env(:logflare, :source_sup_start_timeout, 100)
      on_exit(fn -> Application.delete_env(:logflare, :source_sup_start_timeout) end)
      stub(SourceSup, :prefetch, fn _source -> Process.sleep(:infinity) end)

      capture_log(fn ->
        assert {:error, :start_timeout} = Backends.start_source_sup(source)
      end)

      refute Backends.source_sup_started?(source)
    end

    test "ingest_logs/4 writes nothing and returns source_unavailable when the start fails", %{
      source: source
    } do
      stub_failing_child_spec()
      reject(IngestEventQueue, :add_to_table, 2)

      assert {:error, :source_unavailable} = Backends.ingest_logs([%{"message" => "x"}], source)
    end

    test "dispatch_from_spool/3 writes nothing and returns source_unavailable when the start fails",
         %{source: source} do
      stub_failing_child_spec()
      reject(IngestEventQueue, :add_to_table, 2)

      assert {:error, :source_unavailable} =
               Backends.dispatch_from_spool([%{"message" => "x"}], source)
    end

    test "start_source_sup/1 starts a source when the cache holds nil for it", %{source: source} do
      {:ok, true} = Cachex.put(Sources.Cache, {:get_by, [[id: source.id]]}, {:cached, nil})
      assert Sources.Cache.get_by_id(source.id) == nil

      assert :ok = Backends.start_source_sup(source)
      assert Backends.source_sup_started?(source)
      assert %Source{} = Sources.Cache.get_by_id(source.id)
    end

    test "start_source_sup/1 leaves no EXIT message in a caller that traps exits", %{
      source: source
    } do
      Process.flag(:trap_exit, true)

      assert :ok = Backends.start_source_sup(source)
      refute_receive {:EXIT, _pid, _reason}, 100
    end

    test "prefetch/1 warms the cache keys read during initial startup", %{source: source} do
      source = Sources.get(source.id)
      source_schema = insert(:source_schema, source: source)

      caches = [
        Logflare.Backends.Cache,
        Logflare.Billing.Cache,
        Logflare.Rules.Cache,
        Logflare.SourceSchemas.Cache,
        Logflare.Sources.Cache,
        Logflare.Users.Cache
      ]

      for cache <- caches, do: Cachex.clear(cache)
      for cache <- caches, do: assert({:ok, 0} = Cachex.size(cache))

      assert :ok = SourceSup.prefetch(source)

      source_id = source.id
      source_schema_id = source_schema.id
      user_id = source.user_id

      assert {:ok, {:cached, _rules_tree}} =
               Cachex.get(Logflare.Rules.Cache, {:rules_tree_by_source_id, [source_id]})

      assert {:ok, {:cached, []}} =
               Cachex.get(Logflare.Backends.Cache, {:list_backends, [[source_id: source_id]]})

      assert {:ok, {:cached, []}} =
               Cachex.get(Logflare.Backends.Cache, {
                 :list_backends,
                 [[rules_source_id: source_id]]
               })

      assert {:ok, {:cached, %Source{id: ^source_id}}} =
               Cachex.get(Logflare.Sources.Cache, {:get_by, [[id: source_id]]})

      assert {:ok, {:cached, %User{id: ^user_id}}} =
               Cachex.get(Logflare.Users.Cache, {:get, [user_id]})

      assert {:ok, {:cached, %{}}} =
               Cachex.get(Logflare.Billing.Cache, {:get_plan_by_user, [user_id]})

      assert {:ok, {:cached, %{id: ^source_schema_id}}} =
               Cachex.get(Logflare.SourceSchemas.Cache, {
                 :get_source_schema_by,
                 [[source_id: source_id]]
               })
    end

    test "prefetch/1 includes the default backend before filtering consolidated backends", %{
      source: source
    } do
      stub(Backends, :get_default_backend, fn _user ->
        %Backend{type: :bigquery, consolidated_ingest?: true}
      end)

      Cachex.clear(Logflare.SourceSchemas.Cache)

      assert :ok = SourceSup.prefetch(source)

      assert {:ok, {:cached, nil}} =
               Cachex.get(Logflare.SourceSchemas.Cache, {
                 :get_source_schema_by,
                 [[source_id: source.id]]
               })
    end

    test "prefetch/1 skips schemas when no BigQuery backend starts", %{source: source} do
      stub(Logflare.SingleTenant, :single_tenant?, fn -> true end)
      stub(Logflare.SingleTenant, :postgres_backend?, fn -> true end)
      stub(Logflare.SingleTenant, :postgres_backend_adapter_opts, fn -> [url: "ecto://"] end)
      Cachex.clear(Logflare.SourceSchemas.Cache)

      assert :ok = SourceSup.prefetch(source)

      assert {:ok, nil} =
               Cachex.get(Logflare.SourceSchemas.Cache, {
                 :get_source_schema_by,
                 [[source_id: source.id]]
               })
    end

    test "start_source_sup/1 prefetches before starting", %{source: source} do
      expect(SourceSup, :prefetch, fn received_source ->
        assert received_source.id == source.id
        :ok
      end)

      assert :ok = Backends.start_source_sup(source)
    end

    test "start_source_sup/1 skips prefetch but still delegates when already started", %{
      source: source
    } do
      start_supervised!({SourceSup, source})
      reject(&SourceSup.prefetch/1)

      expect(SourceSup, :child_spec, fn received_source ->
        call_original(SourceSup, :child_spec, [received_source])
      end)

      assert {:error, :already_started} = Backends.start_source_sup(source)
    end

    test "on attach to source, update SourceSup", %{source: source} do
      [backend1, backend2] = insert_pair(:backend)
      start_supervised!({SourceSup, source})
      via = Backends.via_source(source, SourceSup)
      prev_length = Supervisor.which_children(via) |> length()
      assert {:ok, _} = Backends.update_source_backends(source, [backend1, backend2])

      new_length = Supervisor.which_children(via) |> length()
      assert new_length > prev_length

      # removal
      assert {:ok, _} = Backends.update_source_backends(source, [])
      assert Supervisor.which_children(via) |> length() < new_length
    end

    test "SourceSup source-backends get resolved by SourceSupWorker", %{source: source} do
      rule_backend = insert(:backend)
      start_supervised!({SourceSup, source})
      via = Backends.via_source(source, SourceSup)
      prev_length = Supervisor.which_children(via) |> length()
      # two source-backends from attached
      insert_pair(:backend, sources: [source])
      # one source-backend from rules
      insert_pair(:rule, source: source, backend: rule_backend)

      # start an out-of-tree SourceSupWorker
      start_supervised({SourceSupWorker, [source: source, interval: 100]})

      TestUtils.retry_assert(fn ->
        new_length = Supervisor.which_children(via) |> length()
        assert new_length - prev_length == 3
      end)

      Logflare.Repo.delete_all(Logflare.Rules.Rule)
      Logflare.Repo.delete_all(Logflare.Backends.SourcesBackend)
      Logflare.Repo.delete_all(Logflare.Backends.Backend)

      # removal
      TestUtils.retry_assert(fn ->
        assert Supervisor.which_children(via) |> length() == prev_length
      end)
    end

    test "attached backend switched to a consolidated type", %{source: source} do
      [switched, kept] = insert_pair(:backend, sources: [source])
      start_supervised!({SourceSup, source})
      via = Backends.via_source(source, SourceSup)
      assert MapSet.new(backend_child_ids(via)) == MapSet.new([switched.id, kept.id])

      switched
      |> Ecto.Changeset.change(
        type: :clickhouse,
        config_encrypted: clickhouse_backend_attrs().config
      )
      |> Repo.update!()

      Backends.clear_list_backends_cache(source.id)
      start_supervised!({SourceSupWorker, [source: source, interval: 100]})
      kept_id = kept.id

      TestUtils.retry_assert(fn ->
        assert [^kept_id] = backend_child_ids(via)
      end)
    end

    test "source_sup_started?/1, lookup/2", %{source: source} do
      assert false == Backends.source_sup_started?(source)
      start_supervised!({SourceSup, source})
      assert true == Backends.source_sup_started?(source)
    end

    test "start_source_sup/1, stop_source_sup/1, restart_source_sup/1", %{source: source} do
      assert :ok = Backends.start_source_sup(source)
      assert {:error, :already_started} = Backends.start_source_sup(source)

      assert :ok = Backends.stop_source_sup(source)
      assert {:error, :not_started} = Backends.stop_source_sup(source)

      assert {:error, :not_started} = Backends.restart_source_sup(source)
      assert :ok = Backends.start_source_sup(source)
      assert :ok = Backends.restart_source_sup(source)
    end

    test "stop_backend_child/2 stops only requested backend children", %{
      source: source,
      user: user
    } do
      # Start two distinct backend children so each lifecycle can be tracked independently.
      backend_ids =
        for backend_name <- ["first", "second"] do
          insert(:backend,
            name: "#{backend_name} webhook",
            user: user,
            sources: [source],
            type: :webhook,
            config: %{url: "https://#{backend_name}.example.com"}
          ).id
        end

      Backends.clear_list_backends_cache(source.id)
      start_supervised!({SourceSup, source})

      children = fn ->
        source
        |> Backends.via_source(SourceSup)
        |> Supervisor.which_children()
        |> Enum.map(fn {child_id, pid, _type, _modules} when is_pid(pid) -> {child_id, pid} end)
      end

      backend_children = fn children ->
        for {{_mod, _source_id, backend_id}, pid} <- children, backend_id in backend_ids do
          {backend_id, pid}
        end
      end

      prev_children = children.()

      assert [
               {first_backend_id, first_backend_pid},
               {second_backend_id, second_backend_pid}
             ] = backend_children.(prev_children)

      # An unknown backend ID must leave every existing child running with the same PID.
      unknown_backend_id = Enum.max(backend_ids) + 1
      assert {:error, :not_found} = SourceSup.stop_backend_child(source, unknown_backend_id)
      assert children.() == prev_children
      assert Process.alive?(first_backend_pid)
      assert Process.alive?(second_backend_pid)

      # Stopping the second backend must leave the first running with the same PID.
      assert :ok = SourceSup.stop_backend_child(source, second_backend_id)
      assert [{^first_backend_id, ^first_backend_pid}] = backend_children.(children.())
      assert Process.alive?(first_backend_pid)
      refute Process.alive?(second_backend_pid)

      # The first backend remains independently stoppable after the second is removed.
      assert :ok = SourceSup.stop_backend_child(source, first_backend_id)
      assert [] = backend_children.(children.())
      refute Process.alive?(first_backend_pid)
      refute Process.alive?(second_backend_pid)
    end

    test "rules_child_started? when SourceSup already started", %{source: source} do
      rule_backend = insert(:backend)
      rule = insert(:rule, source: source, backend: rule_backend)
      refute SourceSup.rule_child_started?(rule)
      start_supervised!({SourceSup, source})

      TestUtils.retry_assert(fn ->
        assert SourceSup.rule_child_started?(rule)
      end)
    end

    test "starts a non-shared default backend for the source", %{
      source: source,
      user: user
    } do
      default_backend = insert(:backend, type: :webhook, user: user)
      default_backend = Backends.get_backend(default_backend.id)

      stub(Backends, :get_default_backend, fn %User{id: user_id} when user_id == user.id ->
        default_backend
      end)

      start_supervised!({SourceSup, source})

      assert SourceSup.backend_child_started?(default_backend.id, source.id)
    end

    test "SourceSup filters out consolidated backends", %{source: source, user: user} do
      consolidated_backend =
        insert(:backend,
          type: :webhook,
          config: %{url: "https://consolidated.example.com"},
          user: user,
          sources: [source]
        )

      non_consolidated_backend =
        insert(:backend,
          type: :webhook,
          config: %{url: "https://non-consolidated.example.com"},
          user: user,
          sources: [source]
        )

      Mimic.stub(Logflare.Backends.Adaptor, :consolidated_ingest?, fn
        %{id: id} when id == consolidated_backend.id -> true
        _ -> false
      end)

      Backends.clear_list_backends_cache(source.id)

      start_supervised!({SourceSup, source})

      via = Backends.via_source(source, SourceSup)

      children =
        Supervisor.which_children(via)
        |> Enum.filter(fn
          {{_mod, _source_id, bid}, _pid, _type, _sup} when is_integer(bid) -> true
          _ -> false
        end)

      child_backend_ids = Enum.map(children, fn {{_mod, _sid, bid}, _, _, _} -> bid end)

      assert non_consolidated_backend.id in child_backend_ids
      refute consolidated_backend.id in child_backend_ids
    end

    test "start_backend_child skips consolidated backends", %{source: source, user: user} do
      backend =
        insert(:backend,
          type: :webhook,
          config: %{url: "https://example.com"},
          user: user
        )

      Mimic.stub(Logflare.Backends.Adaptor, :consolidated_ingest?, fn
        %{id: id} when id == backend.id -> true
        _ -> false
      end)

      backend = Backends.get_backend(backend.id)
      assert backend.consolidated_ingest? == true

      start_supervised!({SourceSup, source})

      assert :noop = SourceSup.start_backend_child(source, backend)
    end

    test "start_backend_child_by_id/2 warns when both backend and source are missing" do
      stub(Backends.Cache, :get_backend, fn _id -> nil end)
      stub(Sources.Cache, :get_by_id, fn _id -> nil end)

      log =
        capture_log([level: :warning], fn ->
          assert :noop = SourceSup.start_backend_child_by_id(1, 1)
        end)

      assert log =~ "Cannot start rule backend child: backend and source not found"
    end

    test "SourceSupWorker check warns on a rule whose backend is missing from cache", %{
      source: source,
      user: user
    } do
      backend = insert(:backend, user: user)
      insert(:rule, source: source, backend: backend)
      start_supervised!({SourceSup, source})
      stub(Backends.Cache, :get_backend, fn _id -> nil end)
      state = %{source_id: source.id, interval: :timer.minutes(10)}

      log =
        capture_log([level: :warning], fn ->
          assert {:noreply, ^state} = SourceSupWorker.handle_info(:check, state)
        end)

      assert log =~ "Cannot start rule backend child: backend not found"
    end

    test "stop_rule_child/1 stops the rule child when its backend is missing from cache", %{
      source: source,
      user: user
    } do
      backend = insert(:backend, user: user)
      rule = insert(:rule, source: source, backend: backend)
      start_supervised!({SourceSup, source})
      assert SourceSup.rule_child_started?(rule)
      stub(Backends.Cache, :get_backend, fn _id -> nil end)

      assert :ok = SourceSup.stop_rule_child(rule)
      refute SourceSup.rule_child_started?(rule)
    end
  end

  describe "ingestion" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user_id: user.id)
      start_supervised!({SourceSup, source})

      rate_counter = GenServer.whereis(Backends.via_source(source, RateCounterServer))
      assert source.token == :sys.get_state(rate_counter)

      {:ok, source: source}
    end

    test "correctly retains the 100 items", %{source: source} do
      events = for _n <- 1..305, do: build(:log_event, source: source, some: "event")
      assert {:ok, 305} = Backends.ingest_logs(events, source)

      TestUtils.retry_assert(fn ->
        cached = Backends.list_recent_logs(source)
        assert length(cached) == 100
        cached = Backends.list_recent_logs_local(source)
        assert length(cached) == 100
      end)
    end

    test "bug: more than 100 items with dynamic pipelines", %{source: source} do
      events = for _n <- 1..305, do: build(:log_event, source: source, some: "event")
      # manually increase count of the dynamic pipielines
      name = Backends.via_source(source.id, Pipeline, nil)
      DynamicPipeline.add_pipeline(name)
      assert {:ok, 305} = Backends.ingest_logs(events, source)

      TestUtils.retry_assert(fn ->
        cached = Backends.list_recent_logs(source)
        assert length(cached) == 100
        cached = Backends.list_recent_logs_local(source)
        assert length(cached) == 100
      end)
    end

    test "caches latest timestamp correctly", %{source: source} do
      assert Backends.fetch_latest_timestamp(source) == 0
      le = build(:log_event, source: source, some: "event")
      assert {:ok, _} = Backends.ingest_logs([le], source)
      assert {:ok, 1} = Counters.get_inserts(source.token)

      # RecentInsertsCacher bridges Counters.increment/2 (called by ingest_logs)
      # → Counters.increment_source_changed_at_unix_ts/2 (read by
      # fetch_latest_timestamp/1). Trigger it synchronously so the test doesn't
      # depend on the cacher's timer.
      cacher = GenServer.whereis(Backends.via_source(source, RecentInsertsCacher))
      TestUtils.send_and_wait_for_handling(cacher, :do_cache)

      assert Counters.get_inserts_since_boot(source.token) == 1
      assert Backends.fetch_latest_timestamp(source) != 0
    end

    test "ingest_logs/2 applies key values and then drop fields before queueing", %{
      source: source
    } do
      source = with_kv_and_drop_fields(source)
      pid = self()

      stub(IngestEventQueue, :add_to_table, fn _key, events ->
        send(pid, {:queued, events})
        :ok
      end)

      assert {:ok, 1} = Backends.ingest_logs([%{"service" => "router", "msg" => "x"}], source)

      assert_receive {:queued, [%LogEvent{body: body}]}
      assert body["enriched"] == %{"org_id" => "acme"}
      refute Map.has_key?(body, "service")
    end

    test "dispatch_from_spool/3 applies key values and then drop fields before queueing", %{
      source: source
    } do
      source = with_kv_and_drop_fields(source)
      pid = self()

      stub(IngestEventQueue, :add_to_table, fn _key, events ->
        send(pid, {:queued, events})
        :ok
      end)

      record = %{
        "id" => Ecto.UUID.generate(),
        "body" => %{"service" => "router", "timestamp" => System.system_time(:microsecond)},
        "event_type" => "log",
        "ingested_at" => DateTime.to_iso8601(DateTime.utc_now())
      }

      assert {:ok, 1} = Backends.dispatch_from_spool([record], source)

      assert_receive {:queued, [%LogEvent{body: body}]}
      assert body["enriched"] == %{"org_id" => "acme"}
      refute Map.has_key?(body, "service")
    end

    test "ingest_logs/2 counts and returns only the events a drop LQL on a copied field keeps",
         %{source: source} do
      source =
        %{
          source
          | transform_copy_fields: "service:routing.service",
            drop_lql_string: "routing.service:router",
            drop_lql_filters: [
              %FilterRule{path: "routing.service", operator: :=, value: "router", modifiers: %{}}
            ]
        }
        |> Source.parse_copy_fields_config()

      pid = self()

      stub(IngestEventQueue, :add_to_table, fn _key, events ->
        send(pid, {:queued, events})
        :ok
      end)

      assert {:ok, 1} =
               Backends.ingest_logs([%{"service" => "router"}, %{"service" => "other"}], source)

      assert_receive {:queued, [%LogEvent{body: body}]}
      assert body["service"] == "other"
      assert {:ok, 1} = Counters.get_inserts(source.token)
    end

    test "ingest_logs/2 returns validation errors found at dispatch", %{source: source} do
      enable_schema_validation(source, %{"service" => :string})

      assert {:error, [message]} = Backends.ingest_logs([%{"service" => %{"a" => 1}}], source)
      assert message =~ "service"
    end

    test "dispatch_from_spool/3 records events that fail validation as rejected", %{
      source: source
    } do
      enable_schema_validation(source, %{"service" => :string})
      on_exit(fn -> RejectedLogEvents.delete_by_source(source) end)

      record = %{
        "id" => Ecto.UUID.generate(),
        "body" => %{"service" => %{"a" => 1}, "timestamp" => System.system_time(:microsecond)},
        "event_type" => "log",
        "ingested_at" => DateTime.to_iso8601(DateTime.utc_now())
      }

      assert {:ok, 1} = Backends.dispatch_from_spool([record], source)

      assert [%LogEvent{valid: false, id: id}] = RejectedLogEvents.get_by_source(source)
      assert id == record["id"]
    end

    test "dispatch_from_spool/3 counts no inserts, the producer counted them when it spooled them",
         %{source: source} do
      enable_schema_validation(source, %{"service" => :string})
      on_exit(fn -> RejectedLogEvents.delete_by_source(source) end)

      records =
        for service <- [%{"a" => 1}, "router"] do
          %{
            "id" => Ecto.UUID.generate(),
            "body" => %{"service" => service, "timestamp" => System.system_time(:microsecond)},
            "event_type" => "log",
            "ingested_at" => DateTime.to_iso8601(DateTime.utc_now())
          }
        end

      assert {:ok, 2} = Backends.dispatch_from_spool(records, source)
      assert {:ok, 0} = Counters.get_inserts(source.token)
    end

    defp enable_schema_validation(source, schema_flat_map) do
      config = Application.get_env(:logflare, BigQuerySchemaChange, [])
      Application.put_env(:logflare, BigQuerySchemaChange, Keyword.put(config, :enabled, true))
      on_exit(fn -> Application.put_env(:logflare, BigQuerySchemaChange, config) end)

      {:ok, _} =
        SourceSchemas.create_or_update_source_schema(source, %{
          bigquery_schema: TestUtils.default_bq_schema(),
          schema_flat_map: schema_flat_map
        })

      {:ok, _} = Cachex.clear(SourceSchemas.Cache)
    end

    defp with_kv_and_drop_fields(source) do
      insert(:key_value,
        user: Repo.get!(User, source.user_id),
        key: "router",
        value: %{"org_id" => "acme"}
      )

      {:ok, _} = CacheWarmer.rebuild_filter()
      on_exit(&KeyFilter.clear/0)

      %{source | transform_key_values: "service:enriched", transform_drop_fields: "service"}
      |> Source.parse_key_values_config()
      |> Source.parse_drop_fields_config()
    end

    defp fill_queue_over_limit(table_key) do
      events = build_queue_saturation_events(Backends.max_buffer_queue_len() + 500)
      IngestEventQueue.add_to_table(table_key, events)
    end

    defp fill_consolidated_queue(backend, count) do
      table_key = {:consolidated, backend.id, self()}
      IngestEventQueue.upsert_tid(table_key)
      IngestEventQueue.add_to_table(table_key, build_queue_saturation_events(count))
    end

    test "any_ingest_queue_over_limit?/1 is false when no queues exist for the source", %{
      source: source
    } do
      refute Backends.any_ingest_queue_over_limit?(source.id)
    end

    test "any_ingest_queue_over_limit?/1 is true when the system default (nil) queue is over the limit",
         %{source: source} do
      table_key = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(table_key)

      fill_queue_over_limit(table_key)

      assert Backends.any_ingest_queue_over_limit?(source.id)
    end

    test "any_ingest_queue_over_limit?/1 is true for a backend that is not flagged default_ingest?",
         %{source: source} do
      user = Repo.get(User, source.user_id)

      backend =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "http://example.com"},
          default_ingest?: false
        )

      {:ok, _} = Backends.update_source_backends(source, [backend])

      table_key = {source.id, backend.id, self()}
      IngestEventQueue.upsert_tid(table_key)

      fill_queue_over_limit(table_key)

      assert Backends.any_ingest_queue_over_limit?(source.id)
    end

    test "any_ingest_queue_over_limit?/1 is true when a linked consolidated backend's shared queue is over the consolidated limit",
         %{source: source} do
      stub(IngestEventQueue, :max_consolidated_queue_size, fn -> 50 end)
      user = Repo.get(User, source.user_id)
      backend = insert(:backend, user: user, type: :clickhouse, default_ingest?: false)
      {:ok, _} = Backends.update_source_backends(source, [backend])

      fill_consolidated_queue(backend, 51)

      assert Backends.any_ingest_queue_over_limit?(source.id)
    end

    test "any_ingest_queue_over_limit?/1 checks a consolidated queue against the consolidated limit, not the per-source one",
         %{source: source} do
      user = Repo.get(User, source.user_id)
      backend = insert(:backend, user: user, type: :clickhouse, default_ingest?: false)
      {:ok, _} = Backends.update_source_backends(source, [backend])

      fill_consolidated_queue(backend, Backends.max_buffer_queue_len() + 500)

      refute Backends.any_ingest_queue_over_limit?(source.id)
    end

    test "any_ingest_queue_over_limit?/1 is true for an opted-in source when the unlinked account default's consolidated queue is over the limit",
         %{source: source} do
      stub(IngestEventQueue, :max_consolidated_queue_size, fn -> 50 end)
      user = Repo.get(User, source.user_id)
      opted_in = insert(:source, user: user, default_ingest_backend_enabled?: true)
      backend = insert(:backend, user: user, type: :clickhouse, default_ingest?: true)

      fill_consolidated_queue(backend, 51)

      assert Backends.any_ingest_queue_over_limit?(opted_in.id)
    end

    test "any_ingest_queue_over_limit?/1 is false when the source lookup cannot reach the database",
         %{source: source} do
      stub(Sources.Cache, :get_by_id, fn _id -> {:error, :database_unavailable} end)

      refute Backends.any_ingest_queue_over_limit?(source.id)
    end

    test "any_ingest_queue_over_limit?/1 is false when the backend lookup cannot reach the database",
         %{source: source} do
      stub(Backends.Cache, :list_backends, fn _arg -> {:error, :database_unavailable} end)

      refute Backends.any_ingest_queue_over_limit?(source.id)
    end

    test "any_ingest_queue_over_limit?/1 is false when an uncached source's backend lookup cannot reach the database" do
      stub(Sources.Cache, :get_by_id, fn _id -> nil end)
      stub(Backends.Cache, :list_backends, fn _arg -> {:error, :database_unavailable} end)

      refute Backends.any_ingest_queue_over_limit?(999_999_999)
    end

    test "fetch_dispatch_backends/1 returns the source's linked backends", %{source: source} do
      user = Repo.get(User, source.user_id)
      backend = insert(:backend, user: user, type: :webhook, config: %{url: "http://example.com"})
      {:ok, _} = Backends.update_source_backends(source, [backend])

      assert {:ok, [%Backend{id: backend_id}]} = Backends.fetch_dispatch_backends(source)
      assert backend_id == backend.id
    end

    test "fetch_dispatch_backends/1 returns an error when a lookup cannot reach the database", %{
      source: source
    } do
      stub(Backends.Cache, :list_backends, fn _arg -> {:error, :database_unavailable} end)

      assert {:error, :database_unavailable} = Backends.fetch_dispatch_backends(source)
    end

    test "fetch_dispatch_backends/1 returns an error when the cached source lookup cannot reach the database",
         %{source: source} do
      stub(Sources.Cache, :get_by_id, fn _id -> {:error, :database_unavailable} end)

      assert {:error, :database_unavailable} = Backends.fetch_dispatch_backends(source)
    end

    test "list_dispatch_backends/1 raises a connection error when a lookup cannot reach the database",
         %{source: source} do
      stub(Backends.Cache, :list_backends, fn _arg -> {:error, :database_unavailable} end)

      assert_raise DBConnection.ConnectionError, fn -> Backends.list_dispatch_backends(source) end
    end

    test "any_ingest_queue_over_limit?/1 ignores the account default's consolidated queue for an opted-out source",
         %{source: source} do
      stub(IngestEventQueue, :max_consolidated_queue_size, fn -> 50 end)
      user = Repo.get(User, source.user_id)
      backend = insert(:backend, user: user, type: :clickhouse, default_ingest?: true)

      fill_consolidated_queue(backend, 51)

      refute Backends.any_ingest_queue_over_limit?(source.id)
    end

    test "any_ingest_queue_over_limit?/1 is false when queues exist but are under the limit", %{
      source: source
    } do
      table_key = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(table_key)

      for _ <- 1..100 do
        le = build(:log_event)
        IngestEventQueue.add_to_table(table_key, [le])
      end

      refute Backends.any_ingest_queue_over_limit?(source.id)
    end

    test "cache_estimated_buffer_lens/1 will cache all queue information", %{
      source: %{id: source_id} = source
    } do
      assert {:ok,
              %{
                len: 0,
                queues: [_, _]
              }} = Backends.cache_local_buffer_lens(source_id)

      events = for _n <- 1..5, do: build(:log_event, source: source, some: "event")
      assert {:ok, 5} = Backends.ingest_logs(events, source)

      assert {:ok,
              %{
                len: 5,
                queues: [_, _]
              }} = Backends.cache_local_buffer_lens(source_id)
    end

    test "emits telemetry events for backend ingestion", %{source: source} do
      user = source.user_id |> then(&Repo.get(User, &1))
      backend = insert(:backend, user: user, type: :postgres)
      source = Sources.preload_backends(source)
      {:ok, source} = Backends.update_source_backends(source, [backend])

      TestUtils.attach_forwarder([:logflare, :backends, :ingest, :dispatch])

      log_count = 119

      events = for _n <- 1..log_count, do: build(:log_event, source: source)
      assert {:ok, ^log_count} = Backends.ingest_logs(events, source)

      # for specific backend
      assert_receive {:telemetry_event, [:logflare, :backends, :ingest, :dispatch],
                      %{count: ^log_count}, %{backend_type: :postgres}}

      # for system default
      assert_receive {:telemetry_event, [:logflare, :backends, :ingest, :dispatch],
                      %{count: ^log_count}, %{backend_type: :bigquery}}

      # for direct dispatch, including the path used by backend-routing rules
      assert {:ok, ^log_count} = Backends.ingest_logs(events, source, backend)

      assert_receive {:telemetry_event, [:logflare, :backends, :ingest, :dispatch],
                      %{count: ^log_count}, %{backend_type: :postgres}}
    end

    test "emits count telemetry for direct consolidated backend ingestion", %{source: source} do
      user = Repo.get(User, source.user_id)

      backend =
        :backend
        |> insert(user: user, type: :clickhouse)
        |> Map.merge(%{consolidated_ingest?: true, config: %{max_event_age_hours: 0}})

      queue_key = {:consolidated, backend.id}
      IngestEventQueue.upsert_tid({:consolidated, backend.id, nil})
      TestUtils.attach_forwarder([:logflare, :backends, :ingest, :dispatch])

      log_count = 3
      events = for _n <- 1..log_count, do: build(:log_event, source: source)

      assert {:ok, ^log_count} = Backends.ingest_logs(events, source, backend)
      assert {:ok, queued_events} = IngestEventQueue.fetch_events(queue_key, log_count + 1)
      assert Enum.sort(Enum.map(queued_events, & &1.id)) == Enum.sort(Enum.map(events, & &1.id))

      assert_receive {:telemetry_event, [:logflare, :backends, :ingest, :dispatch],
                      %{count: ^log_count}, %{backend_type: :clickhouse}}
    end
  end

  describe "single-tenant ClickHouse default backend" do
    TestUtils.setup_single_tenant(backend_type: :clickhouse)

    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user)
      backend = Backends.get_default_backend(user)

      [backend: backend, source: source]
    end

    test "does not start ingestion separately for each source", %{
      backend: backend,
      source: source
    } do
      start_supervised!({SourceSup, source})

      refute SourceSup.backend_child_started?(backend.id, source.id)
    end

    test "returns a retryable error before the shared backend starts", %{source: source} do
      {:ok, _} = Registry.register(Logflare.Backends.SourceRegistry, {source.id, SourceSup}, nil)

      assert {:error, :source_unavailable} =
               Backends.ingest_client_logs([%{"message" => "early"}], source)
    end

    test "buffers events before producers start and when they reach capacity", %{
      source: source,
      backend: backend
    } do
      {:ok, _} = Registry.register(Logflare.Backends.SourceRegistry, {source.id, SourceSup}, nil)
      {:ok, _} = ClickHouseAdaptor.init(backend)
      startup = {:consolidated, backend.id, nil}
      assert {:ok, 1} = Backends.ingest_logs([%{"message" => "early"}], source)
      assert IngestEventQueue.total_pending(startup) == 1

      {:ok, tid} = IngestEventQueue.upsert_tid({:consolidated, backend.id, self()})

      for id <- 1..IngestEventQueue.max_consolidated_queue_size(),
          do: :ets.insert(tid, {id, :pending})

      assert {:ok, 1} = Backends.ingest_client_logs([%{"message" => "overflow"}], source)
      assert IngestEventQueue.total_pending(startup) == 2
    end

    test "keeps one copy per source when a rule routes to the same queue", %{
      source: source,
      backend: backend
    } do
      sink = insert(:source, user_id: source.user_id, custom_event_message_keys: "metadata.tag")
      rule = insert(:rule, lql_string: "testing", sink: sink.token, source_id: source.id)
      source = Repo.preload(source, :rules, force: true)

      for id <- [source.id, sink.id] do
        {:ok, _} = Registry.register(Logflare.Backends.SourceRegistry, {id, SourceSup}, nil)
      end

      key = {:consolidated, backend.id}
      IngestEventQueue.upsert_tid({:consolidated, backend.id, nil})
      id = Ecto.UUID.generate()
      event = %{"id" => id, "message" => "testing original", "metadata" => %{"tag" => "routed"}}
      assert {:ok, 1} = Backends.ingest_client_logs([event], source)
      assert IngestEventQueue.total_pending(key) == 2
      assert {:ok, [_, _] = events} = IngestEventQueue.fetch_events(key, 10)
      [original, copy] = Enum.sort_by(events, & &1.source_id)
      assert original.id == id and copy.id == id
      assert original.source_uuid == source.token and original.source_name == source.name
      assert original.body["event_message"] == "testing original"
      assert copy.source_id == sink.id and copy.via_rule_id == rule.id
      assert copy.source_uuid == sink.token and copy.source_name == sink.name
      assert copy.body["event_message"] =~ "routed"
      :ok = IngestEventQueue.delete(key, copy)
      assert IngestEventQueue.total_pending(key) == 1
    end

    test "sends events only to shared queue", %{
      backend: backend,
      source: source
    } do
      {:ok, _} = Registry.register(Logflare.Backends.SourceRegistry, {source.id, SourceSup}, nil)
      IngestEventQueue.upsert_tid({:consolidated, backend.id, nil})
      IngestEventQueue.upsert_tid({source.id, nil, nil})

      assert {:ok, 1} = Backends.ingest_logs([build(:log_event, source: source)], source)

      assert {:ok, [_]} = IngestEventQueue.fetch_events({:consolidated, backend.id}, 10)

      assert {:ok, []} = IngestEventQueue.fetch_events({source.id, nil}, 10)
    end

    test "the default-only directive keeps flagged events on the shared ClickHouse queue", %{
      backend: backend,
      source: source
    } do
      source = %{source | labels: "__LF_ONLY_DEFAULT_BACKENDS=default_only"}

      linked =
        insert(:backend,
          type: :clickhouse,
          user_id: source.user_id,
          sources: [source],
          config: %{url: "http://localhost", database: "test", port: 8123}
        )

      IngestEventQueue.upsert_tid({:consolidated, backend.id, nil})
      IngestEventQueue.upsert_tid({:consolidated, linked.id, nil})
      IngestEventQueue.upsert_tid({source.id, nil, nil})

      flagged = build(:log_event, source: source, message: "flagged", default_only: true)
      plain = build(:log_event, source: source, message: "plain")

      assert {:ok, 2} = Backends.ingest_logs([flagged, plain], source)

      assert {:ok, shared} = IngestEventQueue.fetch_events({:consolidated, backend.id}, 10)
      assert Enum.sort(Enum.map(shared, & &1.id)) == Enum.sort([flagged.id, plain.id])
      assert {:ok, [linked_event]} = IngestEventQueue.fetch_events({:consolidated, linked.id}, 10)
      assert linked_event.id == plain.id
      assert {:ok, []} = IngestEventQueue.fetch_events({source.id, nil}, 10)
    end

    test "checks only shared queue for overflow", %{
      backend: backend,
      source: source
    } do
      stub(IngestEventQueue, :max_consolidated_queue_size, fn -> 50 end)
      legacy_table_key = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(legacy_table_key)
      fill_queue_over_limit(legacy_table_key)

      refute Backends.any_ingest_queue_over_limit?(source.id)

      consolidated_table_key = {:consolidated, backend.id, self()}
      IngestEventQueue.upsert_tid(consolidated_table_key)
      IngestEventQueue.add_to_table(consolidated_table_key, build_queue_saturation_events(50))

      refute Backends.any_ingest_queue_over_limit?(source.id)

      IngestEventQueue.add_to_table(consolidated_table_key, build_queue_saturation_events(1))

      assert Backends.any_ingest_queue_over_limit?(source.id)
    end
  end

  describe "ingest filters" do
    setup do
      insert(:plan)
      [user: insert(:user)]
    end

    test "drop filter", %{user: user} do
      {:ok, lql_filters} = Lql.Parser.parse("testing", TestUtils.default_bq_schema())

      source =
        insert(:source, user: user, drop_lql_string: "testing", drop_lql_filters: lql_filters)

      start_supervised!({SourceSup, source})

      TestUtils.attach_forwarder([:logflare, :logs, :ingest_logs, :drop_lql])

      le = build(:log_event, message: "testing 123", source: source)

      assert {:ok, 0} = Backends.ingest_logs([le], source)
      assert [] = Backends.list_recent_logs_local(source)

      source_id = source.id
      source_token = source.token

      assert_receive {:telemetry_event, [:logflare, :logs, :ingest_logs, :drop_lql], %{count: 1},
                      %{source_id: ^source_id, source_token: ^source_token}}
    end

    test "emits rejected telemetry for events with pipeline_error", %{user: user} do
      source = insert(:source, user: user)

      TestUtils.attach_forwarder([:logflare, :logs, :ingest_logs, :rejected])

      le = %LogEvent{
        source_id: source.id,
        source_uuid: source.token,
        body: %{"message" => "bad event"},
        valid: false,
        pipeline_error: %PipelineError{
          stage: "test",
          type: "test",
          message: "test rejection"
        }
      }

      assert {:error, ["test rejection"]} = Backends.ingest_logs([le], source)

      source_id = source.id
      source_token = source.token

      assert_receive {:telemetry_event, [:logflare, :logs, :ingest_logs, :rejected], %{count: 1},
                      %{source_id: ^source_id, source_token: ^source_token}}
    end

    test "aggregates per-outcome counts into a single telemetry event per batch", %{user: user} do
      {:ok, lql_filters} = Lql.Parser.parse("testing", TestUtils.default_bq_schema())

      source =
        insert(:source, user: user, drop_lql_string: "testing", drop_lql_filters: lql_filters)

      start_supervised!({SourceSup, source})

      TestUtils.attach_forwarder([:logflare, :logs, :ingest_logs, :drop_lql])

      events =
        for _ <- 1..3, do: build(:log_event, message: "testing 123", source: source)

      assert {:ok, 0} = Backends.ingest_logs(events, source)

      source_id = source.id
      source_token = source.token

      assert_receive {:telemetry_event, [:logflare, :logs, :ingest_logs, :drop_lql], %{count: 3},
                      %{source_id: ^source_id, source_token: ^source_token}}

      refute_receive {:telemetry_event, [:logflare, :logs, :ingest_logs, :drop_lql], _, _}
    end

    test "route to source with lql", %{user: user} do
      [source, target] = insert_pair(:source, user: user)
      insert(:rule, lql_string: "testing", sink: target.token, source_id: source.id)
      source = Logflare.Repo.preload(source, :rules, force: true)
      start_supervised!({SourceSup, source}, id: :source)
      start_supervised!({SourceSup, target}, id: :target)

      assert {:ok, 2} =
               Backends.ingest_logs(
                 [
                   %{"message" => "some another"},
                   %{"message" => "some testing 123"}
                 ],
                 source
               )

      TestUtils.retry_assert(fn ->
        # 2 events
        assert Backends.list_recent_logs_local(source) |> length() == 2
        # 1 events
        assert Backends.list_recent_logs_local(target) |> length() == 1
      end)
    end

    test "routed events get the sink's drop filter and custom event message", %{user: user} do
      {:ok, drop_filters} = Lql.Parser.parse("secret", TestUtils.default_bq_schema())
      source = insert(:source, user: user)

      target =
        insert(:source,
          user: user,
          drop_lql_string: "secret",
          drop_lql_filters: drop_filters,
          custom_event_message_keys: "metadata.tag"
        )

      insert(:rule, lql_string: "testing", sink: target.token, source_id: source.id)
      source = Repo.preload(source, :rules, force: true)
      start_supervised!({SourceSup, source}, id: :source)
      start_supervised!({SourceSup, target}, id: :target)

      assert {:ok, 2} =
               Backends.ingest_logs(
                 [
                   %{"message" => "testing secret"},
                   %{"message" => "testing 123", "metadata" => %{"tag" => "routed"}}
                 ],
                 source
               )

      TestUtils.retry_assert(fn ->
        assert Backends.list_recent_logs_local(source) |> length() == 2
        assert [%LogEvent{body: body}] = Backends.list_recent_logs_local(target)
        assert body["event_message"] =~ "routed"
      end)
    end

    test "routing depth is max 1 level (duplicate)", %{user: user} do
      [source, target] = insert_pair(:source, user: user)
      other_target = insert(:source, user: user)
      insert(:rule, lql_string: "testing", sink: target.token, source_id: source.id)
      insert(:rule, lql_string: "testing", sink: other_target.token, source_id: target.id)
      source = source |> Repo.preload(:rules, force: true)
      start_supervised!({SourceSup, source}, id: :source)
      start_supervised!({SourceSup, target}, id: :target)
      start_supervised!({SourceSup, other_target}, id: :other_target)

      assert {:ok, 1} = Backends.ingest_logs([%{"event_message" => "testing 123"}], source)

      TestUtils.retry_assert(fn ->
        assert Backends.list_recent_logs_local(source) |> length() == 1
        assert Backends.list_recent_logs_local(target) |> length() == 1
        assert Backends.list_recent_logs_local(other_target) |> length() == 0
      end)
    end

    test "routing depth is max 1 level", %{user: user} do
      [source, target] = insert_pair(:source, user: user)
      other_target = insert(:source, user: user)
      insert(:rule, lql_string: "testing", sink: target.token, source_id: source.id)
      insert(:rule, lql_string: "testing", sink: other_target.token, source_id: target.id)
      source = source |> Repo.preload(:rules, force: true)
      start_supervised!({SourceSup, source}, id: :source)
      start_supervised!({SourceSup, target}, id: :target)
      start_supervised!({SourceSup, other_target}, id: :other_target)

      assert {:ok, 1} = Backends.ingest_logs([%{"event_message" => "testing 123"}], source)

      TestUtils.retry_assert(fn ->
        # 1 events
        assert Backends.list_recent_logs_local(source) |> length() == 1
        # 1 events
        assert Backends.list_recent_logs_local(target) |> length() == 1
        # 0 events
        assert Backends.list_recent_logs_local(other_target) |> length() == 0
      end)
    end

    test "list_recent_logs_local returns empty for consolidated backends", %{user: user} do
      source = insert(:source, user: user)

      backend =
        insert(:backend, type: :webhook, config: %{url: "https://example.com"}, user: user)

      Mimic.stub(Logflare.Backends.Adaptor, :consolidated_ingest?, fn
        %{id: id} when id == backend.id -> true
        _ -> false
      end)

      consolidated_key = {:consolidated, backend.id, self()}
      Backends.IngestEventQueue.upsert_tid(consolidated_key)

      events = for _ <- 1..5, do: build(:log_event, source: source)
      Backends.IngestEventQueue.add_to_table(consolidated_key, events)

      assert [] = Backends.list_recent_logs_local(source, backend)
    end

    test "dispatch_to_backends routes consolidated backend to {:consolidated, backend_id} key", %{
      user: user
    } do
      source = insert(:source, user: user)

      backend =
        insert(:backend, type: :webhook, config: %{url: "https://example.com"}, user: user)

      Mimic.stub(Logflare.Backends.Adaptor, :consolidated_ingest?, fn
        %{id: id} when id == backend.id -> true
        _ -> false
      end)

      backend = Backends.get_backend(backend.id)
      assert backend.consolidated_ingest? == true

      IngestEventQueue.upsert_tid({:consolidated, backend.id, nil})

      events = [build(:log_event, source: source, message: "consolidated test")]
      assert {:ok, 1} = Backends.ingest_logs(events, source, backend)

      {:ok, queued_events} = IngestEventQueue.fetch_events({:consolidated, backend.id}, 10)
      assert length(queued_events) == 1
      assert hd(queued_events).body["event_message"] == "consolidated test"
    end

    test "dispatch_to_backends routes non-consolidated backend to {source_id, backend_id} key", %{
      user: user
    } do
      source = insert(:source, user: user)

      backend =
        insert(:backend, type: :webhook, config: %{url: "https://example.com"}, user: user)

      backend = Backends.get_backend(backend.id)
      assert backend.consolidated_ingest? == false

      IngestEventQueue.upsert_tid({source.id, backend.id, nil})

      events = [build(:log_event, source: source, message: "standard test")]
      assert {:ok, 1} = Backends.ingest_logs(events, source, backend)

      {:ok, queued_events} = IngestEventQueue.fetch_events({source.id, backend.id}, 10)
      assert length(queued_events) == 1
      assert hd(queued_events).body["event_message"] == "standard test"
    end

    test "dispatch_to_backends with nil backend routes consolidated to {:consolidated, backend_id}",
         %{user: user} do
      source = insert(:source, user: user)

      backend =
        insert(:backend,
          type: :webhook,
          config: %{url: "https://example.com"},
          user: user,
          sources: [source]
        )

      Mimic.stub(Logflare.Backends.Adaptor, :consolidated_ingest?, fn
        %{id: id} when id == backend.id -> true
        _ -> false
      end)

      Backends.clear_list_backends_cache(source.id)

      IngestEventQueue.upsert_tid({:consolidated, backend.id, nil})
      IngestEventQueue.upsert_tid({source.id, nil, nil})

      events = [build(:log_event, source: source, message: "multi dispatch test")]
      assert {:ok, 1} = Backends.ingest_logs(events, source)

      {:ok, consolidated_events} = IngestEventQueue.fetch_events({:consolidated, backend.id}, 10)
      assert length(consolidated_events) == 1

      {:ok, system_events} = IngestEventQueue.fetch_events({source.id, nil}, 10)
      assert length(system_events) == 1

      [consolidated_event] = consolidated_events
      [system_event] = system_events

      assert consolidated_event.accounted_bytes ==
               LogEvent.body_byte_size(consolidated_event.body)

      assert consolidated_event.batch_bytes == :erlang.external_size(consolidated_event.body)
      assert system_event.accounted_bytes == consolidated_event.accounted_bytes
      assert system_event.batch_bytes == consolidated_event.batch_bytes
    end

    test "dispatch_to_backends with nil backend reaches the account default backend with no explicit link",
         %{user: user} do
      source = insert(:source, user: user, default_ingest_backend_enabled?: true)
      start_supervised!({SourceSup, source})

      backend =
        insert(:backend,
          type: :clickhouse,
          config: %{url: "http://localhost", database: "test", port: 8123},
          user: user,
          default_ingest?: true
        )

      Backends.refresh_default_ingest_backends_cache(user.id)
      IngestEventQueue.upsert_tid({:consolidated, backend.id, nil})
      IngestEventQueue.upsert_tid({source.id, nil, nil})

      events = [build(:log_event, source: source, message: "auto opt-in")]
      assert {:ok, 1} = Backends.ingest_logs(events, source)

      {:ok, queued} = IngestEventQueue.fetch_events({:consolidated, backend.id}, 10)
      assert [%{body: %{"event_message" => "auto opt-in"}}] = queued
    end

    test "dispatch_to_backends with nil backend skips the default backend for an opted-out source",
         %{user: user} do
      source = insert(:source, user: user, default_ingest_backend_enabled?: false)
      start_supervised!({SourceSup, source})

      backend =
        insert(:backend,
          type: :clickhouse,
          config: %{url: "http://localhost", database: "test", port: 8123},
          user: user,
          default_ingest?: true
        )

      Backends.refresh_default_ingest_backends_cache(user.id)
      IngestEventQueue.upsert_tid({:consolidated, backend.id, nil})
      IngestEventQueue.upsert_tid({source.id, nil, nil})

      events = [build(:log_event, source: source, message: "opted out")]
      assert {:ok, 1} = Backends.ingest_logs(events, source)

      assert {:ok, []} = IngestEventQueue.fetch_events({:consolidated, backend.id}, 10)
    end

    test "dispatch_to_backends stops reaching the default backend once the flag is disabled",
         %{user: user} do
      stub(ClusterUtils, :rpc_multicast, fn mod, fun, args ->
        apply(mod, fun, args)
        :ok
      end)

      source = insert(:source, user: user, default_ingest_backend_enabled?: true)
      start_supervised!({SourceSup, source})

      backend =
        insert(:backend,
          type: :clickhouse,
          config: %{url: "http://localhost", database: "test", port: 8123},
          user: user,
          default_ingest?: true
        )

      backend_id = backend.id
      pid = self()
      Backends.refresh_default_ingest_backends_cache(user.id)
      IngestEventQueue.upsert_tid({source.id, nil, nil})

      stub(IngestEventQueue, :add_to_table, fn
        {:consolidated, ^backend_id}, _batch ->
          send(pid, :consolidated_dispatch)
          :ok

        key, batch ->
          call_original(IngestEventQueue, :add_to_table, [key, batch])
      end)

      assert {:ok, 1} = Backends.ingest_logs([build(:log_event, source: source)], source)
      assert_received :consolidated_dispatch

      assert {:ok, _updated} = Backends.update_backend(backend, %{default_ingest?: false})
      assert [] = Backends.list_dispatch_backends(source)

      stub(IngestEventQueue, :add_to_table, fn
        {:consolidated, ^backend_id}, _batch -> flunk("dispatched to the disabled default")
        key, batch -> call_original(IngestEventQueue, :add_to_table, [key, batch])
      end)

      stub(IngestEventQueue, :add_to_table, fn
        {:consolidated, ^backend_id}, _batch, _opts -> flunk("dispatched to the disabled default")
        key, batch, opts -> call_original(IngestEventQueue, :add_to_table, [key, batch, opts])
      end)

      assert {:ok, 1} = Backends.ingest_logs([build(:log_event, source: source)], source)
      refute_received :consolidated_dispatch
    end

    test "route to backend", %{user: user} do
      pid = self()
      ref = make_ref()

      Backends.Adaptor.WebhookAdaptor.Client
      |> expect(:send, 1, fn opts ->
        if length(opts[:body]) == 1 do
          send(pid, ref)
        else
          raise "ingesting more than 1 event"
        end

        {:ok, %Tesla.Env{}}
      end)

      source = insert(:source, user: user)

      backend =
        insert(:backend,
          type: :webhook,
          config: %{url: "https://some-url.com"},
          user: user
        )

      insert(:rule, lql_string: "testing", backend: backend, source_id: source.id)
      source = source |> Repo.preload(:rules, force: true)
      start_supervised!({SourceSup, source}, id: :source)

      assert {:ok, 2} =
               Backends.ingest_logs(
                 [%{"event_message" => "testing 123"}, %{"event_message" => "not rounted"}],
                 source
               )

      TestUtils.retry_assert(fn ->
        assert_received ^ref
      end)
    end

    test "cascade delete for rules on backend deletion", %{user: user} do
      source = insert(:source, user: user)

      backend =
        insert(:backend,
          type: :webhook,
          config: %{url: "https://some-url.com"},
          user: user
        )

      rule = insert(:rule, lql_string: "testing", backend: backend, source_id: source.id)
      Repo.delete(backend)
      refute Rules.get_rule(rule.id)
    end

    test "cascade delete for rules on source deletion", %{user: user} do
      source = insert(:source, user: user)

      backend =
        insert(:backend,
          type: :webhook,
          config: %{url: "https://some-url.com"},
          user: user
        )

      rule = insert(:rule, lql_string: "testing", backend: backend, source_id: source.id)
      Repo.delete(source)
      refute Rules.get_rule(rule.id)
    end
  end

  describe "handle_resolve_count/3" do
    test "resolve_count will increase counts when queue size is above threshold" do
      check all pipeline_count <- integer(0..100),
                queue_size <- integer(505..10_000),
                avg_rate <- integer(100..10_000),
                last <- member_of([nil, NaiveDateTime.utc_now()]) do
        state = %{
          pipeline_count: pipeline_count,
          max_pipelines: 101,
          last_count_increase: last,
          last_count_decrease: last
        }

        desired =
          Backends.handle_resolve_count(
            state,
            %{
              {1, 2, nil} => 0,
              {1, 2, make_ref()} => queue_size
            },
            avg_rate
          )

        assert desired > pipeline_count
      end
    end

    test "resolve_count will increase counts when startup queue is non-empty" do
      check all pipeline_count <- integer(0..100),
                queue_size <- integer(1..250),
                startup_queue_size <- integer(5000..10_000),
                avg_rate <- integer(100..10_000),
                last <- member_of([nil, NaiveDateTime.utc_now()]) do
        state = %{
          pipeline_count: pipeline_count,
          max_pipelines: 101,
          last_count_increase: last,
          last_count_decrease: last
        }

        desired =
          Backends.handle_resolve_count(
            state,
            %{
              {1, 2, nil} => startup_queue_size,
              {1, 2, make_ref()} => queue_size
            },
            avg_rate
          )

        assert desired - pipeline_count > 5
      end
    end

    test "resolve_count increases startup queue by 1 if less than 500 " do
      check all pipeline_count <- constant(0),
                startup_queue_size <- integer(1..444),
                avg_rate <- integer(1..500) do
        state = %{
          pipeline_count: pipeline_count,
          max_pipelines: 101,
          last_count_increase: NaiveDateTime.utc_now(),
          last_count_decrease: NaiveDateTime.utc_now()
        }

        desired =
          Backends.handle_resolve_count(
            state,
            %{
              {1, 2, nil} => startup_queue_size
            },
            avg_rate
          )

        assert desired - pipeline_count == 1
      end
    end

    test "resolve_count will decrease counts" do
      check all pipeline_count <- integer(2..100),
                queue_size <- integer(0..49),
                startup_queue_size <- constant(0),
                avg_rate <- integer(0..10_000),
                since <- integer(71..100) do
        state = %{
          pipeline_count: pipeline_count,
          max_pipelines: 101,
          last_count_increase: NaiveDateTime.utc_now(),
          last_count_decrease: NaiveDateTime.utc_now() |> NaiveDateTime.add(-since)
        }

        desired =
          Backends.handle_resolve_count(
            state,
            %{
              {1, 2, nil} => startup_queue_size,
              {1, 2, make_ref()} => queue_size
            },
            avg_rate
          )

        assert desired < pipeline_count
        assert desired != 0
      end
    end

    test "resolve_count scale to zero" do
      check all pipeline_count <- constant(1),
                queue_size <- constant(0),
                startup_queue_size <- constant(0),
                avg_rate <- constant(0),
                since <- integer(360..1000) do
        state = %{
          pipeline_count: pipeline_count,
          max_pipelines: 101,
          last_count_increase: NaiveDateTime.utc_now(),
          last_count_decrease: NaiveDateTime.utc_now() |> NaiveDateTime.add(-since)
        }

        desired =
          Backends.handle_resolve_count(
            state,
            %{
              {1, 2, nil} => startup_queue_size,
              {1, 2, make_ref()} => queue_size
            },
            avg_rate
          )

        assert desired < pipeline_count
        assert desired == 0
      end
    end
  end

  describe "ingestion with backend" do
    setup :set_mimic_global

    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user_id: user.id)

      insert(:backend,
        type: :webhook,
        sources: [source],
        config: %{url: "https://some-url.com"}
      )

      start_supervised!({SourceSup, source})
      {:ok, source: source}
    end

    test "backends receive dispatched log events", %{source: source} do
      pid = self()
      ref = make_ref()

      Backends.Adaptor.WebhookAdaptor.Client
      |> expect(:send, fn opts ->
        [event] = opts[:body]
        send(pid, {ref, event})
      end)

      event = build(:log_event, source: source, message: "some event")
      assert {:ok, 1} = Backends.ingest_logs([event], source)

      TestUtils.retry_assert(fn ->
        assert_received {^ref, %{"event_message" => "some event"}}
      end)
    end
  end

  describe "benchmarks" do
    setup do
      insert(:plan)
      start_supervised!(BencheeAsync.Reporter)

      GoogleApi.BigQuery.V2.Api.Tabledata
      |> stub(:bigquery_tabledata_insert_all, fn _conn,
                                                 _project_id,
                                                 _dataset_id,
                                                 _table_name,
                                                 _opts ->
        BencheeAsync.Reporter.record()
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      user = insert(:user)
      [user: user]
    end

    # This benchmarks two areas:
    # - transformation of params to log events
    @tag :benchmark
    @tag :skip
    test "BQ - Backend ingestion", %{user: user} do
      [_source1, source2] = insert_pair(:source, user: user, rules: [])
      start_supervised!({SourceSup, source2})

      batch =
        for _i <- 1..150 do
          %{"message" => "some message"}
        end

      BencheeAsync.run(
        %{
          "SourceSup BQ with Backends.ingest_logs/2" => fn ->
            Backends.ingest_logs(batch, source2)
          end
        },
        time: 3,
        warmup: 1,
        print: [configuration: false],
        # use extended_statistics to view units of work done
        formatters: [{Benchee.Formatters.Console, extended_statistics: true}]
      )
    end

    # This benchmarks two areas:
    # - rules dispatching, with and without any rules
    @tag :benchmark
    @tag :skip
    test "backend rules routing benchmarking", %{user: user} do
      backend = insert(:backend, user: user)
      [source1, source2] = insert_pair(:source, user: user, rules: [])

      for _ <- 1..250 do
        insert(:rule, source: source2, backend: backend, lql_string: "message")
      end

      source2 = Sources.preload_defaults(source2)

      start_supervised!({SourceSup, source1}, id: :no_rules)
      start_supervised!({SourceSup, source2}, id: :with_rules)

      batch1 =
        for _i <- 1..250 do
          build(:log_event, source: source1, message: "some message")
        end

      batch2 =
        for _i <- 1..250 do
          build(:log_event, source: source2, message: "some message")
        end

      Benchee.run(
        %{
          "with rules" => fn ->
            SourceRouter.route_to_sinks_and_ingest(batch1, source1)
          end,
          "100 rules" => fn ->
            SourceRouter.route_to_sinks_and_ingest(batch2, source2)
          end
        },
        time: 3,
        warmup: 1,
        print: [configuration: false],
        # use extended_statistics to view units of work done
        formatters: [{Benchee.Formatters.Console, extended_statistics: true}]
      )
    end
  end

  @tag :benchmark
  @tag timeout: :infinity
  @tag :skip
  # benchmark results:
  # using the buffers cache results in >5899.70x higher ips for 50k inputs
  # memory usage is 3.4x higher without cache
  # reductions is 3455x higher without cache
  test "local_pending_buffer_len" do
    user = insert(:user)
    source = insert(:source, user: user)
    backend = insert(:backend, user: user)
    {:ok, tid} = IngestEventQueue.upsert_tid({source.id, backend.id, nil})
    sb = {source.id, backend.id}

    Benchee.run(
      %{
        "with cache" => fn {_input, _resource} ->
          Backends.cached_local_pending_buffer_len(source, backend)
        end
      },
      inputs: %{
        "50k" => for(_ <- 1..50_000, do: build(:log_event)),
        "10k" => for(_ <- 1..10_000, do: build(:log_event)),
        "1k" => for(_ <- 1..1_000, do: build(:log_event))
      },
      # insert the batch
      before_scenario: fn input ->
        :ets.delete_all_objects(tid)
        IngestEventQueue.add_to_table(sb, input)

        PubSubRates.Cache.cache_buffers(source.id, backend.id, %{
          Node.self() => %{len: length(input)}
        })

        {input, nil}
      end,
      time: 3,
      warmup: 1,
      memory_time: 3,
      reduction_time: 3,
      print: [configuration: false]
    )
  end

  describe "ingest_logs/2 event timestamp filtering" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user)
      start_supervised!({SourceSup, source})

      rate_counter = GenServer.whereis(Backends.via_source(source, RateCounterServer))
      assert source.token == :sys.get_state(rate_counter)

      {:ok, source: source}
    end

    test "accepts events older than 24 hours", %{source: source} do
      TestUtils.attach_forwarder([:logflare, :logs, :ingest_logs, :drop_stale])

      now_us = System.system_time(:microsecond)

      params = [
        %{"message" => "old event", "timestamp" => now_us - 25 * 3_600 * 1_000_000},
        %{"message" => "very old event", "timestamp" => now_us - 500 * 3_600 * 1_000_000}
      ]

      assert {:ok, 2} = Backends.ingest_logs(params, source)

      refute_receive {:telemetry_event, [:logflare, :logs, :ingest_logs, :drop_stale], _, _}
    end

    test "counts events older than 24 hours toward the source insert count", %{source: source} do
      old_timestamp = System.system_time(:microsecond) - 25 * 3_600 * 1_000_000
      before_count = Data.get_node_inserts(source.token)

      params = [
        %{"message" => "old event 1", "timestamp" => old_timestamp},
        %{"message" => "old event 2", "timestamp" => old_timestamp}
      ]

      assert {:ok, 2} = Backends.ingest_logs(params, source)
      assert Data.get_node_inserts(source.token) == before_count + 2
    end

    test "drops events more than 1 hour in the future", %{source: source} do
      TestUtils.attach_forwarder([:logflare, :logs, :ingest_logs, :drop_future])

      now_us = System.system_time(:microsecond)
      future_timestamp = now_us + 2 * 3_600 * 1_000_000

      params = [%{"message" => "future event", "timestamp" => future_timestamp}]

      assert {:ok, 0} = Backends.ingest_logs(params, source)

      source_id = source.id
      source_token = source.token

      assert_receive {:telemetry_event, [:logflare, :logs, :ingest_logs, :drop_future],
                      %{count: 1}, %{source_id: ^source_id, source_token: ^source_token}}
    end

    test "accepts events within valid time range", %{source: source} do
      now_us = System.system_time(:microsecond)

      params = [
        %{"message" => "current event", "timestamp" => now_us},
        %{"message" => "recent past", "timestamp" => now_us - 1 * 3_600 * 1_000_000},
        %{"message" => "near future", "timestamp" => now_us + 30 * 60 * 1_000_000}
      ]

      assert {:ok, 3} = Backends.ingest_logs(params, source)
    end

    test "drops only future timestamps from a mixed batch", %{source: source} do
      now_us = System.system_time(:microsecond)

      params = [
        %{"message" => "valid now", "timestamp" => now_us},
        %{"message" => "old", "timestamp" => now_us - 25 * 3_600 * 1_000_000},
        %{"message" => "too future", "timestamp" => now_us + 2 * 3_600 * 1_000_000},
        %{"message" => "valid past", "timestamp" => now_us - 15 * 3_600 * 1_000_000}
      ]

      assert {:ok, 3} = Backends.ingest_logs(params, source)
    end

    test "tallies future drops within a single batch", %{source: source} do
      TestUtils.attach_forwarder([:logflare, :logs, :ingest_logs, :drop_stale])
      TestUtils.attach_forwarder([:logflare, :logs, :ingest_logs, :drop_future])

      now_us = System.system_time(:microsecond)
      future_timestamp = now_us + 2 * 3_600 * 1_000_000

      params = [
        %{"message" => "valid now", "timestamp" => now_us},
        %{"message" => "old", "timestamp" => now_us - 73 * 3_600 * 1_000_000},
        %{"message" => "too future 1", "timestamp" => future_timestamp},
        %{"message" => "too future 2", "timestamp" => future_timestamp}
      ]

      assert {:ok, 2} = Backends.ingest_logs(params, source)

      source_id = source.id
      source_token = source.token

      assert_receive {:telemetry_event, [:logflare, :logs, :ingest_logs, :drop_future],
                      %{count: 2}, %{source_id: ^source_id, source_token: ^source_token}}

      refute_receive {:telemetry_event, [:logflare, :logs, :ingest_logs, :drop_future], _, _}
      refute_receive {:telemetry_event, [:logflare, :logs, :ingest_logs, :drop_stale], _, _}
    end

    test "accepts events at exact boundary (1 hour in future)", %{source: source} do
      now_us = System.system_time(:microsecond)
      boundary_timestamp = now_us + 59 * 60 * 1_000_000

      params = [%{"message" => "boundary event", "timestamp" => boundary_timestamp}]

      assert {:ok, 1} = Backends.ingest_logs(params, source)
    end

    test "handles batch where all events are filtered out", %{source: source} do
      now_us = System.system_time(:microsecond)

      params = [
        %{"message" => "future event 1", "timestamp" => now_us + 2 * 3_600 * 1_000_000},
        %{"message" => "future event 2", "timestamp" => now_us + 100 * 3_600 * 1_000_000}
      ]

      assert {:ok, 0} = Backends.ingest_logs(params, source)
    end

    test "logs consolidated warning with structured metadata when events are filtered", %{
      source: source
    } do
      now_us = System.system_time(:microsecond)

      params = [
        %{"message" => "valid event", "timestamp" => now_us},
        %{"message" => "future event 1", "timestamp" => now_us + 2 * 3_600 * 1_000_000},
        %{"message" => "future event 2", "timestamp" => now_us + 100 * 3_600 * 1_000_000}
      ]

      log =
        capture_log([level: :warning], fn ->
          assert {:ok, 1} = Backends.ingest_logs(params, source)
        end)

      assert log =~ "Dropping 2 of 3 event(s): timestamps more than 1h in the future"
    end

    test "does not log when no events are filtered", %{source: source} do
      now_us = System.system_time(:microsecond)

      params = [
        %{"message" => "valid event 1", "timestamp" => now_us},
        %{"message" => "valid event 2", "timestamp" => now_us - 1 * 3_600 * 1_000_000},
        %{"message" => "old event", "timestamp" => now_us - 500 * 3_600 * 1_000_000}
      ]

      log =
        capture_log(fn ->
          assert {:ok, 3} = Backends.ingest_logs(params, source)
        end)

      refute log =~ "Dropping"
      refute log =~ "timestamps more than"
    end
  end

  describe "ingest_logs/3 per-source spooling gate" do
    # Needed for tests in this block that stub SpoolStorageMod/SpoolQueueMod
    # directly — RotatingWal's Worker commits from its own process, not this
    # test's, so a private-mode stub wouldn't be visible to it.
    setup :set_mimic_global

    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user, enable_spooling: false)
      start_supervised!({SourceSup, source})

      prev_spool_config = Application.get_env(:logflare, :spool)

      on_exit(fn ->
        if prev_spool_config do
          Application.put_env(:logflare, :spool, prev_spool_config)
        else
          Application.delete_env(:logflare, :spool)
        end
      end)

      # A real DurableBuffer instance (RotatingWal wrapping Cloud), with
      # stubbed storage/queue mods, backs every test below —
      # dispatch_to_spool_producer/1 routes straight into it. Short
      # flush_delay_ms/wal_max_rotation_interval_ms keep the blocking-append
      # test fast.
      wal_dir =
        Path.join(
          System.tmp_dir!(),
          "backends_test_spool_wal_#{System.unique_integer([:positive])}"
        )

      File.mkdir_p!(wal_dir)
      on_exit(fn -> File.rm_rf!(wal_dir) end)

      stub(SpoolStorageMod, :put, fn _b, key, _body, _opts -> {:ok, key} end)
      stub(SpoolQueueMod, :publish, fn _ref, _body -> :ok end)

      Application.put_env(:logflare, :spool,
        mode: :disable,
        buffer: :wal,
        partitions: 1,
        flush_delay_ms: 10,
        wal_max_rotation_interval_ms: 10,
        max_commit_attempts: 1,
        retry_delay_ms: 1,
        bucket: "test-bucket",
        storage_mod: SpoolStorageMod,
        queue_mod: SpoolQueueMod,
        wal_dir: wal_dir
      )

      start_supervised!(SpoolDurableBufferSup)

      # The supervisor waits for partitions, but their linked committers may still upload.
      # DurableBuffer has no public committer lookup, so read their PIDs here and wait
      # for them before cleanup removes WAL files and mocks.
      committers =
        Enum.map(SpoolDurableBufferSup.partitions(), fn partition ->
          :sys.get_state(partition).committer
        end)

      on_exit(fn ->
        Enum.each(committers, fn committer ->
          ref = Process.monitor(committer)
          assert_receive {:DOWN, ^ref, :process, ^committer, _reason}, to_timeout(second: 5)
        end)
      end)

      {:ok, source: source}
    end

    defp merge_spool_config!(overrides) do
      config = Application.get_env(:logflare, :spool, [])
      Application.put_env(:logflare, :spool, Keyword.merge(config, overrides))
    end

    defp pending_entry_count do
      [partition_pid] = SpoolDurableBufferSup.partitions()
      :sys.get_state(partition_pid).pending_count
    end

    test "in :both mode, does not dispatch to the spool producer when source.enable_spooling is false, for client ingestion",
         %{source: source} do
      Application.put_env(:logflare, :spool, mode: :both)

      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]
      assert {:ok, 1} = Backends.ingest_client_logs(params, source)

      assert pending_entry_count() == 0
    end

    test "in :both mode, dispatches to the spool producer when force_spooling is true, even if source.enable_spooling is false",
         %{source: source} do
      # source.enable_spooling is false (the setup default)
      stop_supervised!(SpoolDurableBufferSup)
      test_pid = self()

      Application.put_env(:logflare, :spool,
        mode: :both,
        force_spooling: true,
        buffer: :mem,
        partitions: 1,
        bucket: "test-bucket",
        storage_mod: SpoolStorageMod,
        queue_mod: SpoolQueueMod
      )

      stub(SpoolStorageMod, :put, fn _b, key, _body, _opts ->
        send(test_pid, :put_called)
        {:ok, key}
      end)

      start_supervised!(SpoolDurableBufferSup)

      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]
      assert {:ok, 1} = Backends.ingest_client_logs(params, source)

      assert_receive :put_called, 1000
      assert pending_entry_count() == 0
    end

    test "in :producer mode, dispatches to the spool producer for every source, regardless of source.enable_spooling",
         %{source: source} do
      # source.enable_spooling is false (the setup default)
      stop_supervised!(SpoolDurableBufferSup)
      test_pid = self()

      Application.put_env(:logflare, :spool,
        mode: :producer,
        buffer: :mem,
        partitions: 1,
        bucket: "test-bucket",
        storage_mod: SpoolStorageMod,
        queue_mod: SpoolQueueMod
      )

      stub(SpoolStorageMod, :put, fn _b, key, _body, _opts ->
        send(test_pid, :put_called)
        {:ok, key}
      end)

      start_supervised!(SpoolDurableBufferSup)

      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]
      assert {:ok, 1} = Backends.ingest_client_logs(params, source)

      assert_receive :put_called, 1000
    end

    test "in :producer mode, does not spool an empty batch when every event is filtered out (e.g. all future-dropped)",
         %{source: source} do
      merge_spool_config!(mode: :producer)

      now_us = System.system_time(:microsecond)
      future_timestamp = now_us + 2 * 3_600 * 1_000_000
      params = [%{"message" => "too future", "timestamp" => future_timestamp}]

      assert {:ok, 0} = Backends.ingest_client_logs(params, source)

      assert pending_entry_count() == 0
    end

    test "in :producer mode, counts the spooled events at ingest, since the API rate limiter reads this node's counter",
         %{source: source} do
      merge_spool_config!(mode: :producer)

      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]

      assert {:ok, 1} = Backends.ingest_client_logs(params, source)
      assert {:ok, 1} = Counters.get_inserts(source.token)
    end

    test "in :producer mode, does not count or spool an event the drop LQL filter matches", %{
      source: source
    } do
      merge_spool_config!(mode: :producer)

      source = %{
        source
        | drop_lql_string: "m.level:error",
          drop_lql_filters: [
            %FilterRule{path: "metadata.level", operator: :=, value: "error", modifiers: %{}}
          ]
      }

      now = System.system_time(:microsecond)

      params = [
        %{"message" => "keep", "metadata" => %{"level" => "info"}, "timestamp" => now},
        %{"message" => "drop", "metadata" => %{"level" => "error"}, "timestamp" => now}
      ]

      assert {:ok, 1} = Backends.ingest_client_logs(params, source)
      assert {:ok, 1} = Counters.get_inserts(source.token)
    end

    test "in :both mode, does not dispatch to the spool producer once :wal mode's disk health is unhealthy, even if everything else is enabled",
         %{source: source} do
      Application.put_env(:logflare, :spool,
        mode: :both,
        buffer: :wal,
        max_spool_health_failures: 1
      )

      Health.report_failure!(:disk)
      on_exit(fn -> Health.report_recovery!(:disk) end)

      source = %{source | enable_spooling: true}
      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]
      assert {:ok, 1} = Backends.ingest_client_logs(params, source)

      assert pending_entry_count() == 0
    end

    test "in :both mode, does not dispatch to the spool producer once :wal mode's upload health is unhealthy either — a locally-absorbing WAL still isn't reaching its durable home",
         %{source: source} do
      Application.put_env(:logflare, :spool,
        mode: :both,
        buffer: :wal,
        max_spool_health_failures: 1
      )

      Health.report_failure!(:upload)
      on_exit(fn -> Health.report_recovery!(:upload) end)

      source = %{source | enable_spooling: true}
      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]
      assert {:ok, 1} = Backends.ingest_client_logs(params, source)

      assert pending_entry_count() == 0
    end

    test "in :both mode, does not dispatch to the spool producer once :mem mode's upload health is unhealthy",
         %{source: source} do
      Application.put_env(:logflare, :spool,
        mode: :both,
        buffer: :mem,
        max_spool_health_failures: 1
      )

      Health.report_failure!(:upload)
      on_exit(fn -> Health.report_recovery!(:upload) end)

      source = %{source | enable_spooling: true}
      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]
      assert {:ok, 1} = Backends.ingest_client_logs(params, source)

      assert pending_entry_count() == 0
    end

    test "in :both mode, an unhealthy disk does not gate :mem mode dispatch — the disk scope is meaningless there",
         %{source: source} do
      stop_supervised!(SpoolDurableBufferSup)
      test_pid = self()

      Application.put_env(:logflare, :spool,
        mode: :both,
        buffer: :mem,
        partitions: 1,
        bucket: "test-bucket",
        storage_mod: SpoolStorageMod,
        queue_mod: SpoolQueueMod,
        max_spool_health_failures: 1
      )

      stub(SpoolStorageMod, :put, fn _b, key, _body, _opts ->
        send(test_pid, :put_called)
        {:ok, key}
      end)

      start_supervised!(SpoolDurableBufferSup)

      Health.report_failure!(:disk)
      on_exit(fn -> Health.report_recovery!(:disk) end)

      source = %{source | enable_spooling: true}
      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]
      assert {:ok, 1} = Backends.ingest_client_logs(params, source)

      assert_receive :put_called, 1000
    end

    test "in :producer mode, still attempts spool dispatch even when spool health is flagged unhealthy",
         %{source: source} do
      # SpoolHealth is a symptom tracker in :producer mode, not a pre-check
      # gate — there's no working fallback to divert to (see
      # dispatch_logs/4), so only the write's actual outcome decides
      # whether the request fails.
      stop_supervised!(SpoolDurableBufferSup)
      test_pid = self()

      Application.put_env(:logflare, :spool,
        mode: :producer,
        buffer: :mem,
        partitions: 1,
        bucket: "test-bucket",
        storage_mod: SpoolStorageMod,
        queue_mod: SpoolQueueMod,
        max_spool_health_failures: 1
      )

      stub(SpoolStorageMod, :put, fn _b, key, _body, _opts ->
        send(test_pid, :put_called)
        {:ok, key}
      end)

      start_supervised!(SpoolDurableBufferSup)

      Health.report_failure!(:upload)
      on_exit(fn -> Health.report_recovery!(:upload) end)

      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]
      assert {:ok, 1} = Backends.ingest_client_logs(params, source)

      assert_receive :put_called, 1000
    end

    test "in :both mode, falls back to normal dispatch when no spool partition is registered (e.g. the subtree crashed and is mid-restart)",
         %{source: source} do
      # Simulates the only window this can actually happen in — see
      # dispatch_to_spool_producer/1's caller — by stopping the buffer and
      # not restarting it, so DurableBuffer's via-tuple lookup for it
      # resolves to no live process.
      stop_supervised!(SpoolDurableBufferSup)

      merge_spool_config!(mode: :both)

      source = %{source | enable_spooling: true}
      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]

      assert {:ok, 1} = Backends.ingest_client_logs(params, source)
    end

    test "in :producer mode, fails the request when no spool partition is registered, instead of falling back to a dispatch path with no backend adaptors to receive it",
         %{source: source} do
      stop_supervised!(SpoolDurableBufferSup)

      merge_spool_config!(mode: :producer)

      source = %{source | enable_spooling: true}
      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]

      assert {:error, :spool_unavailable} = Backends.ingest_client_logs(params, source)
    end

    test "in :both mode, falls back to normal dispatch and logs an error when the spool commit itself fails (e.g. GCS unavailable)",
         %{source: source} do
      # blocking: true so the commit failure — not just a local WAL write —
      # is what dispatch_to_spool_producer/1 sees. :mem buffer specifically:
      # WAL mode's local fsync always succeeds regardless of the (async,
      # separately shipped) upload outcome, so only :mem mode can surface
      # this failure synchronously through append/3.
      stop_supervised!(SpoolDurableBufferSup)

      Application.put_env(:logflare, :spool,
        mode: :both,
        buffer: :mem,
        blocking: true,
        partitions: 1,
        max_commit_attempts: 1,
        retry_delay_ms: 1,
        bucket: "test-bucket",
        storage_mod: SpoolStorageMod,
        queue_mod: SpoolQueueMod
      )

      stub(SpoolStorageMod, :put, fn _b, _k, _body, _opts -> {:error, :timeout} end)

      start_supervised!(SpoolDurableBufferSup)

      source = %{source | enable_spooling: true}
      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]

      log =
        capture_log(fn ->
          assert {:ok, 1} = Backends.ingest_client_logs(params, source)
        end)

      assert log =~ "spool dispatch failed"
    end

    test "in :producer mode, fails the request and logs an error when the spool commit itself fails (e.g. GCS unavailable)",
         %{source: source} do
      stop_supervised!(SpoolDurableBufferSup)

      Application.put_env(:logflare, :spool,
        mode: :producer,
        buffer: :mem,
        blocking: true,
        partitions: 1,
        max_commit_attempts: 1,
        retry_delay_ms: 1,
        bucket: "test-bucket",
        storage_mod: SpoolStorageMod,
        queue_mod: SpoolQueueMod
      )

      stub(SpoolStorageMod, :put, fn _b, _k, _body, _opts -> {:error, :timeout} end)

      start_supervised!(SpoolDurableBufferSup)

      source = %{source | enable_spooling: true}
      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]

      log =
        capture_log(fn ->
          assert {:error, :spool_unavailable} = Backends.ingest_client_logs(params, source)
        end)

      assert log =~ "spool dispatch failed"
    end

    test "does not dispatch to the spool producer for client ingestion when the global mode is off, even if source.enable_spooling is true",
         %{source: source} do
      Application.put_env(:logflare, :spool, mode: :disable)

      source = %{source | enable_spooling: true}
      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]
      assert {:ok, 1} = Backends.ingest_client_logs(params, source)

      assert pending_entry_count() == 0
    end

    test "in :both mode, dispatches to the spool producer only when the global mode, source.enable_spooling, permit client spooling",
         %{source: source} do
      # :mem buffer, restarted with its own observable stub — proving the
      # segment reached storage doesn't depend on WAL rotation timing, and
      # storage_mod is baked into the backend at start time so observing a
      # specific call needs a fresh instance.
      stop_supervised!(SpoolDurableBufferSup)
      test_pid = self()

      Application.put_env(:logflare, :spool,
        mode: :both,
        buffer: :mem,
        partitions: 1,
        bucket: "test-bucket",
        storage_mod: SpoolStorageMod,
        queue_mod: SpoolQueueMod
      )

      stub(SpoolStorageMod, :put, fn _b, key, _body, _opts ->
        send(test_pid, :put_called)
        {:ok, key}
      end)

      start_supervised!(SpoolDurableBufferSup)

      source = %{source | enable_spooling: true}
      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]
      assert {:ok, 1} = Backends.ingest_client_logs(params, source)

      # Proves the segment actually reached the spool buffer and got
      # committed to storage before ingest_logs/4 returned (:mem mode
      # commits directly, no rotation to wait on).
      assert_receive :put_called, 1000

      assert pending_entry_count() == 0
    end

    test "blocks until the segment is durably written to the local WAL",
         %{source: source} do
      merge_spool_config!(mode: :producer)

      source = %{source | enable_spooling: true}
      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]

      # ingest_logs/4 blocks on DurableBuffer.append/3, which only replies
      # once the segment has been written and fsynced to the local WAL — so
      # this succeeding at all proves that happened.
      assert {:ok, 1} = Backends.ingest_client_logs(params, source)
    end

    test "does not dispatch to the spool producer on internal routing, even if the global mode and source.enable_spooling are true",
         %{source: source} do
      Application.put_env(:logflare, :spool, mode: :producer)

      source = %{source | enable_spooling: true}
      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]
      assert {:ok, 1} = Backends.ingest_logs(params, source)

      assert pending_entry_count() == 0
    end

    test "in :both mode, does not dispatch to the spool producer when the event already has a via_rule_id, for client ingestion",
         %{source: source} do
      Application.put_env(:logflare, :spool, mode: :both)

      source = %{source | enable_spooling: true}
      le = build(:log_event, source: source)
      le = %{le | via_rule_id: 123}

      assert {:ok, 1} = Backends.ingest_client_logs([le], source)

      assert pending_entry_count() == 0
    end

    test "in :producer mode, dispatches to the spool producer even when the event already has a via_rule_id",
         %{source: source} do
      stop_supervised!(SpoolDurableBufferSup)
      test_pid = self()

      Application.put_env(:logflare, :spool,
        mode: :producer,
        buffer: :mem,
        partitions: 1,
        bucket: "test-bucket",
        storage_mod: SpoolStorageMod,
        queue_mod: SpoolQueueMod
      )

      stub(SpoolStorageMod, :put, fn _b, key, _body, _opts ->
        send(test_pid, :put_called)
        {:ok, key}
      end)

      start_supervised!(SpoolDurableBufferSup)

      source = %{source | enable_spooling: true}
      le = build(:log_event, source: source)
      le = %{le | via_rule_id: 123}

      assert {:ok, 1} = Backends.ingest_client_logs([le], source)

      assert_receive :put_called, 1000
    end
  end

  describe "maybe_broadcast_and_route/2 broadcast rate gating" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user)
      start_supervised!({SourceSup, source})
      [source: source]
    end

    test "broadcasts while the source's local rate stays below the ceiling", %{source: source} do
      test_pid = self()
      stub(ChannelTopics, :broadcast_new, fn events -> send(test_pid, {:broadcast, events}) end)

      params = [%{"message" => "hello", "timestamp" => System.system_time(:microsecond)}]
      assert {:ok, 1} = Backends.ingest_logs(params, source)

      assert_received {:broadcast, [_event]}
      refute_received {:broadcast, _}
      assert {:ok, 1} = Counters.get_inserts(source.token)
      assert {:ok, %{inserts_since_init: 1}} = AllLogsLogged.all_metrics(:total_logs_logged)
    end

    test "suppresses broadcasts once the source's local rate reaches the ceiling", %{
      source: source
    } do
      test_pid = self()
      stub(ChannelTopics, :broadcast_new, fn events -> send(test_pid, {:broadcast, events}) end)

      RateSampler.bump(source.token, 100)

      # Large batch: makes a coincidental pass under a probabilistic sampler
      # (rather than this hard cutoff) astronomically unlikely.
      now_us = System.system_time(:microsecond)
      params = for _ <- 1..1_000, do: %{"message" => "hello", "timestamp" => now_us}
      assert {:ok, 1_000} = Backends.ingest_logs(params, source)

      refute_receive {:broadcast, _events}
    end
  end

  defp collect_dispatch_sizes(courier, sizes) do
    receive do
      {:trace, ^courier, :receive, {:"$gen_call", _from, {:dispatch, _, _, _, _}} = message} ->
        collect_dispatch_sizes(courier, [:erlang.external_size(message) | sizes])

      {:trace, ^courier, :receive, _message} ->
        collect_dispatch_sizes(courier, sizes)
    after
      0 -> sizes
    end
  end

  defp start_with_blocked_children(source) do
    test_pid = self()

    stub(RateCounterServer, :start_link, fn args ->
      send(test_pid, {:children_starting, self()})

      receive do
        :release -> call_original(RateCounterServer, :start_link, [args])
      end
    end)

    task = Task.async(fn -> Backends.ensure_source_sup_started(source) end)
    assert_receive {:children_starting, sup_pid}, 5_000
    {task, sup_pid}
  end

  defp stub_failing_child_spec do
    stub(SourceSup, :child_spec, fn received_source ->
      %{
        call_original(SourceSup, :child_spec, [received_source])
        | start: {Function, :identity, [{:error, :boom}]}
      }
    end)
  end

  defp insert_webhook_backend(user, source) do
    insert(:backend,
      user: user,
      sources: [source],
      type: :webhook,
      config: %{url: "http://test.com"}
    )
  end

  defp source_sup_pid(source) do
    TestUtils.retry_assert(fn ->
      assert [{pid, _}] = Registry.lookup(SourceRegistry, {source.id, SourceSup})
      pid
    end)
  end

  defp webhook_child(source) do
    source_sup = source_sup_pid(source)

    [{child_id, pid}] =
      for {{Backends.Adaptor.WebhookAdaptor, _, _} = child_id, pid, _type, _mods} <-
            Supervisor.which_children(source_sup),
          do: {child_id, pid}

    {:ok, %{start: {_mod, _fun, [{_source, backend}]}}} =
      :supervisor.get_childspec(source_sup, child_id)

    {pid, backend}
  end

  defp backend_child_ids(source_sup) do
    for {{_mod, _source_id, backend_id}, _pid, _type, _mods} <-
          Supervisor.which_children(source_sup),
        is_integer(backend_id),
        do: backend_id
  end

  defp with_unavailable_primary(fun) do
    stub(Repo, :with_primary, fn _fun ->
      exit({:noproc, {DBConnection.Holder, :checkout, [Repo, [self()], []]}})
    end)

    fun.()
  end

  defp in_aborted_transaction(fun) do
    Repo.transaction(fn ->
      {:error, _division_by_zero} = Repo.query("SELECT 1 / 0")
      fun.()
      Repo.rollback(:aborted)
    end)
  end

  defp stub_lagging_replica(fun, stale_result) do
    stub(ContextCache, :apply_fun, &apply_fun_lagging(fun, stale_result, &1, &2, &3))
  end

  defp apply_fun_lagging(fun, stale_result, context, cache_fun, args) do
    with Backends <- context,
         {^fun, _arity} <- cache_fun,
         {:ok, stale} <- stale_result.(args) do
      ContextCache.cache_name(Backends).fetch({fun, args}, fn -> stale end)
    else
      _fresh -> Mimic.call_original(ContextCache, :apply_fun, [context, cache_fun, args])
    end
  end

  defp start_apply!(apply) do
    start_supervised!(Supervisor.child_spec({Task, apply}, id: make_ref()))
  end

  defp clickhouse_backend_attrs do
    %{
      type: :clickhouse,
      name: "Test ClickHouse",
      config: %{
        url: "http://localhost",
        port: 8123,
        database: "test_db",
        username: "user",
        password: "pass"
      }
    }
  end

  describe "add_alert_query/3 and remove_alert_query/3" do
    setup do
      user = insert(:user)
      [user: user, backend: insert(:backend, user: user, type: :incidentio)]
    end

    test "change one dependent alert and keep the others", %{user: user, backend: backend} do
      kept = insert(:alert, user: user, backends: [backend])
      alert = insert(:alert, user: user)

      assert :ok = Backends.add_alert_query(backend, alert)
      assert :ok = Backends.add_alert_query(backend, alert)
      assert dependent_alert_ids(backend) == Enum.sort([kept.id, alert.id])

      assert :ok = Backends.remove_alert_query(backend, alert)
      assert dependent_alert_ids(backend) == [kept.id]
    end

    test "return an error when the backend no longer exists", %{user: user, backend: backend} do
      alert = insert(:alert, user: user)
      Repo.delete!(backend)

      for result <- [
            Backends.add_alert_query(backend, alert),
            Backends.remove_alert_query(backend, alert)
          ] do
        assert {:error, %Ecto.Changeset{errors: [base: {"Backend no longer exists", []}]}} =
                 result
      end
    end

    test "add returns an error when the alert no longer exists", %{user: user, backend: backend} do
      alert = insert(:alert, user: user)
      Repo.delete!(alert)

      assert {:error, %Ecto.Changeset{errors: [base: {"Alert no longer exists", []}]}} =
               Backends.add_alert_query(backend, alert)

      assert dependent_alert_ids(backend) == []
    end

    test "remove returns an error for an alert that is not a dependent", %{
      user: user,
      backend: backend
    } do
      kept = insert(:alert, user: user, backends: [backend])
      managed = insert(:alert, user: user, managed_by: "logflare-iac")

      assert {:error, %Ecto.Changeset{errors: [base: {"Alert not found on this backend", []}]}} =
               Backends.remove_alert_query(backend, managed, guard_managed: true)

      assert dependent_alert_ids(backend) == [kept.id]
    end

    test "guard_managed checks the locked alert; without it the change works", %{
      user: user,
      backend: backend
    } do
      alert = insert(:alert, user: user, backends: [backend])
      other = insert(:alert, user: user)

      for managed <- [alert, other] do
        Repo.update!(
          Ecto.Changeset.change(managed,
            managed_by: "logflare-iac",
            managed_by_url: "https://github.com/acme/infra"
          )
        )
      end

      lock = %{managed_by: "logflare-iac", managed_by_url: "https://github.com/acme/infra"}

      assert {:error, {:managed, ^lock}} =
               Backends.remove_alert_query(backend, alert, guard_managed: true)

      assert {:error, {:managed, ^lock}} =
               Backends.add_alert_query(backend, other, guard_managed: true)

      assert dependent_alert_ids(backend) == [alert.id]

      assert :ok = Backends.add_alert_query(backend, other)
      assert :ok = Backends.remove_alert_query(backend, alert)
      assert dependent_alert_ids(backend) == [other.id]
    end
  end

  defp dependent_alert_ids(backend) do
    backend.id
    |> Backends.get_backend()
    |> Backends.preload_alerts()
    |> Map.get(:alert_queries)
    |> Enum.map(& &1.id)
    |> Enum.sort()
  end
end
