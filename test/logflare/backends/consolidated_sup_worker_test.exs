defmodule Logflare.Backends.ConsolidatedSupWorkerTest do
  use Logflare.DataCase, async: false

  import Ecto.Query
  import Mimic

  alias Logflare.Backends
  alias Logflare.Backends.ConsolidatedSup
  alias Logflare.Backends.ConsolidatedSupWorker
  alias Logflare.Repo
  alias Logflare.SingleTenant

  setup :set_mimic_global

  describe "ConsolidatedSupWorker" do
    setup do
      insert(:plan, name: "Free")

      {_source, backend} = setup_clickhouse_test()

      worker = start_supervised!({ConsolidatedSupWorker, [interval: 100]})
      # Let the startup check finish, so it cannot restart the pipeline stopped below.
      :sys.get_state(worker)

      on_exit(fn ->
        ConsolidatedSup.stop_pipeline(backend.id)
      end)

      ConsolidatedSup.stop_pipeline(backend)

      [backend: backend]
    end

    test "starts pipeline for consolidated backend on check", %{backend: backend} do
      refute ConsolidatedSup.pipeline_running?(backend)

      TestUtils.retry_assert(fn ->
        assert ConsolidatedSup.pipeline_running?(backend)
      end)
    end

    test "starts a pipeline for a default ingest backend with no linked sources", %{
      backend: backend
    } do
      {:ok, _} = Backends.update_backend(backend, %{default_ingest?: true})

      Repo.delete_all(from(sb in "sources_backends", where: sb.backend_id == ^backend.id))

      ConsolidatedSup.stop_pipeline(backend)

      TestUtils.retry_assert(fn ->
        assert ConsolidatedSup.pipeline_running?(backend)
      end)
    end

    test "does not start duplicate pipelines", %{backend: backend} do
      case ConsolidatedSup.start_pipeline(backend) do
        {:ok, _pid} -> :ok
        {:error, {:already_started, _}} -> :ok
      end

      assert ConsolidatedSup.pipeline_running?(backend)
      initial_count = ConsolidatedSup.count_pipelines()

      TestUtils.retry_assert(fn ->
        assert ConsolidatedSup.count_pipelines() == initial_count
      end)
    end
  end

  describe "startup check" do
    setup do
      insert(:plan, name: "Free")
      {_source, backend} = setup_clickhouse_test()
      ConsolidatedSup.stop_pipeline(backend)

      on_exit(fn ->
        ConsolidatedSup.stop_pipeline(backend.id)
        :persistent_term.erase({ConsolidatedSupWorker, :ready?})
      end)

      [backend: backend]
    end

    test "starts pipelines at once, then reports ready", %{backend: backend} do
      refute ConsolidatedSup.pipeline_running?(backend)

      worker = start_supervised!({ConsolidatedSupWorker, [interval: :timer.minutes(5)]})
      :sys.get_state(worker)

      assert ConsolidatedSup.pipeline_running?(backend)
      assert ConsolidatedSupWorker.ready?()
    end

    test "is not ready while the check is still running", %{backend: backend} do
      test_pid = self()

      stub(Backends, :list_backends, fn _opts ->
        send(test_pid, {:checking, self()})

        receive do
          :continue -> [backend]
        end
      end)

      worker = start_supervised!({ConsolidatedSupWorker, [interval: :timer.minutes(5)]})
      assert_receive {:checking, ^worker}, 1_000
      refute ConsolidatedSupWorker.ready?()

      send(worker, :continue)
      :sys.get_state(worker)
      assert ConsolidatedSupWorker.ready?()
    end

    test "survives an unavailable database and retries before the normal interval", %{
      backend: backend
    } do
      test_pid = self()
      {:ok, available} = Agent.start_link(fn -> false end)

      stub(Backends, :list_backends, fn _opts ->
        send(test_pid, :checked)
        if Agent.get(available, & &1), do: [backend], else: raise("database down")
      end)

      worker = start_supervised!({ConsolidatedSupWorker, [interval: :timer.minutes(5)]})
      assert_receive :checked, 1_000
      :sys.get_state(worker)
      refute ConsolidatedSupWorker.ready?()

      Agent.update(available, fn _ -> true end)
      assert_receive :checked, 3_000
      :sys.get_state(worker)

      assert Process.whereis(ConsolidatedSupWorker) == worker
      assert ConsolidatedSupWorker.ready?()
      assert ConsolidatedSup.pipeline_running?(backend)
    end

    test "one backend that cannot start does not block the others or readiness", %{
      backend: backend
    } do
      broken = %{backend | id: backend.id + 1_000_000}

      stub(Backends, :list_backends, fn _opts -> [broken, backend] end)

      stub(Backends.Cache, :get_backend, fn id ->
        if id == broken.id, do: raise("bad backend"), else: backend
      end)

      worker = start_supervised!({ConsolidatedSupWorker, [interval: :timer.minutes(5)]})
      :sys.get_state(worker)

      assert ConsolidatedSup.pipeline_running?(backend)
      assert ConsolidatedSupWorker.ready?()
    end
  end

  describe "ConsolidatedSupWorker orphan cleanup" do
    setup do
      insert(:plan, name: "Free")
      user = insert(:user)

      {:ok, backend} =
        Logflare.Backends.create_backend(user, %{
          type: :clickhouse,
          name: "Orphan Test Backend",
          config: %{
            url: "http://localhost",
            port: 8123,
            database: "test_db",
            username: "user",
            password: "pass"
          }
        })

      on_exit(fn ->
        ConsolidatedSup.stop_pipeline(backend.id)
      end)

      [backend: backend, user: user]
    end

    test "stops orphaned pipeline when backend is deleted", %{backend: backend} do
      assert ConsolidatedSup.pipeline_running?(backend)

      assert {:ok, _} = Logflare.Backends.delete_backend(backend)

      refute ConsolidatedSup.pipeline_running?(backend.id)
    end
  end

  describe "ConsolidatedSupWorker single-tenant default" do
    TestUtils.setup_single_tenant(seed_user: true, backend_type: :clickhouse)

    test "starts the synthetic consolidated backend without sources or rules" do
      backend = SingleTenant.get_default_clickhouse_backend()
      assert backend.id == 0

      on_exit(fn -> ConsolidatedSup.stop_pipeline(backend.id) end)

      refute ConsolidatedSup.pipeline_running?(backend.id)
      worker = start_supervised!({ConsolidatedSupWorker, [interval: 10_000]})

      send(worker, :check)

      TestUtils.retry_assert(fn ->
        assert ConsolidatedSup.pipeline_running?(backend.id)
      end)

      assert Backends.list_backends(user_id: backend.user_id) == []
    end
  end
end
