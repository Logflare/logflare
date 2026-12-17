defmodule Logflare.Backends.Spool.MemoryMonitorTest do
  use Logflare.DataCase, async: false

  alias Logflare.Backends
  alias Logflare.Backends.IngestEventQueue
  alias Logflare.Backends.Spool.MemoryMonitor
  alias Logflare.Sources
  alias Logflare.TestUtils

  setup do
    prev_spool_config = Application.get_env(:logflare, :spool)

    on_exit(fn ->
      if prev_spool_config do
        Application.put_env(:logflare, :spool, prev_spool_config)
      else
        Application.delete_env(:logflare, :spool)
      end
    end)

    :ok
  end

  test "throttled?/0 is true once the configured percent thresholds are exceeded" do
    Application.put_env(:logflare, :spool,
      spool_memory_limit_percent: 0.0,
      spool_max_ets_percent: 0.0
    )

    start_supervised!(MemoryMonitor)
    :sys.get_state(MemoryMonitor)

    assert MemoryMonitor.throttled?() == true
  end

  test "throttled?/0 is false when comfortably under the configured percent thresholds" do
    Application.put_env(:logflare, :spool,
      spool_memory_limit_percent: 1.0,
      spool_max_ets_percent: 1.0
    )

    start_supervised!(MemoryMonitor)
    :sys.get_state(MemoryMonitor)

    assert MemoryMonitor.throttled?() == false
  end

  test "falls back to live stats before the ETS cache is available" do
    Application.put_env(:logflare, :spool,
      spool_memory_limit_percent: 0.0,
      spool_max_ets_percent: 0.0
    )

    assert :ets.whereis(MemoryMonitor) == :undefined
    assert MemoryMonitor.throttled?()
    refute MemoryMonitor.consumer_throttled?()
    assert MemoryMonitor.stats().throttled?
  end

  test "caches refreshed stats in ETS" do
    Application.put_env(:logflare, :spool,
      spool_memory_limit_percent: 1.0,
      spool_max_ets_percent: 1.0
    )

    start_supervised!(MemoryMonitor)
    :sys.get_state(MemoryMonitor)

    assert [{:stats, false, false, stats}] = :ets.lookup(MemoryMonitor, :stats)
    assert stats == MemoryMonitor.stats()
  end

  test "periodically refreshes cached memory pressure without an explicit message" do
    Application.put_env(:logflare, :spool,
      spool_memory_limit_percent: 1.0,
      spool_max_ets_percent: 1.0
    )

    start_supervised!(MemoryMonitor)
    :sys.get_state(MemoryMonitor)
    assert MemoryMonitor.throttled?() == false

    Application.put_env(:logflare, :spool,
      spool_memory_limit_percent: 0.0,
      spool_max_ets_percent: 0.0
    )

    TestUtils.retry_assert([duration: 1_500, sleep: 25], fn ->
      assert MemoryMonitor.throttled?() == true
    end)
  end

  test "refresh/0 emits a [:logflare, :backends, :spool, :throttled] telemetry event on every refresh" do
    TestUtils.attach_forwarder([:logflare, :backends, :spool, :throttled])

    Application.put_env(:logflare, :spool,
      spool_memory_limit_percent: 0.0,
      spool_max_ets_percent: 0.0
    )

    start_supervised!(MemoryMonitor)

    assert_receive {:telemetry_event, [:logflare, :backends, :spool, :throttled],
                    %{
                      throttled: 1,
                      total_percent: total_percent,
                      ets_percent: ets_percent,
                      consumer_throttled: consumer_throttled
                    }, %{}},
                   1000

    assert is_float(total_percent)
    assert is_float(ets_percent)
    assert consumer_throttled in [0, 1]
  end

  describe "consumer_throttled?/0" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user)
      table_key = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(table_key)

      Application.put_env(:logflare, :spool,
        spool_memory_limit_percent: 1.0,
        spool_max_ets_percent: 1.0
      )

      pid = start_supervised!(MemoryMonitor)
      :sys.get_state(pid)

      {:ok, user: user, source: source, table_key: table_key, pid: pid}
    end

    defp force_refresh(pid) do
      TestUtils.send_and_wait_for_handling(pid, :refresh)
    end

    defp fill_queue(table_key) do
      events = build_queue_saturation_events(Backends.max_buffer_queue_len() + 500)
      IngestEventQueue.add_to_table(table_key, events)
    end

    test "is true once a registered source's destination buffer is full", %{
      source: source,
      table_key: table_key,
      pid: pid
    } do
      assert MemoryMonitor.consumer_throttled?() == false

      fill_queue(table_key)

      MemoryMonitor.register_source(source.id)
      force_refresh(pid)

      assert MemoryMonitor.consumer_throttled?() == true
    end

    test "goes back to false once the registered source's buffer drains", %{
      source: source,
      table_key: table_key,
      pid: pid
    } do
      fill_queue(table_key)

      MemoryMonitor.register_source(source.id)
      force_refresh(pid)
      assert MemoryMonitor.consumer_throttled?() == true

      IngestEventQueue.truncate_table(table_key, :pending, 0)
      force_refresh(pid)

      assert MemoryMonitor.consumer_throttled?() == false
    end

    test "an unregistered source's backlog does not affect consumer_throttled?/0", %{
      table_key: table_key,
      pid: pid
    } do
      fill_queue(table_key)

      # never registered
      force_refresh(pid)

      assert MemoryMonitor.consumer_throttled?() == false
    end

    test "a source that no longer resolves does not throttle or crash the refresh cycle", %{
      pid: pid
    } do
      MemoryMonitor.register_source(999_999_999)
      force_refresh(pid)

      assert MemoryMonitor.consumer_throttled?() == false
      assert Process.alive?(pid)
    end

    test "registering the same source repeatedly is idempotent and keeps it watched", %{
      source: source,
      table_key: table_key,
      pid: pid
    } do
      MemoryMonitor.register_source(source.id)
      MemoryMonitor.register_source(source.id)
      MemoryMonitor.register_source(source.id)

      fill_queue(table_key)

      force_refresh(pid)

      assert MemoryMonitor.consumer_throttled?() == true
    end

    test "detects backlog on a backend that isn't flagged as default-ingest", %{
      user: user,
      source: source,
      pid: pid
    } do
      # This is the exact bug the earlier cached_local_pending_buffer_full?/1
      # based check missed: it only ever looks at the system default (nil)
      # queue plus backends explicitly flagged default_ingest?: true — a
      # perfectly normal, non-default-ingest backend (e.g. a webhook) can be
      # completely backlogged and it would report "not full" regardless.
      backend =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "http://example.com"},
          default_ingest?: false
        )

      {:ok, _source} = Backends.update_source_backends(source, [backend])

      {queue_owner, backend_id} =
        Backends.ingest_queue_key(source, Backends.get_backend(backend.id))

      backend_table_key = {queue_owner, backend_id, self()}
      IngestEventQueue.upsert_tid(backend_table_key)

      fill_queue(backend_table_key)

      MemoryMonitor.register_source(source.id)
      force_refresh(pid)

      assert MemoryMonitor.consumer_throttled?() == true
    end
  end

  describe "report_database_unavailable/0" do
    setup :set_mimic_global

    setup do
      Application.put_env(:logflare, :spool,
        spool_memory_limit_percent: 1.0,
        spool_max_ets_percent: 1.0
      )

      pid = start_supervised!(MemoryMonitor)
      :sys.get_state(pid)

      {:ok, pid: pid}
    end

    test "throttles the consumer until a database probe succeeds", %{pid: pid} do
      stub(Repo, :query, fn "SELECT 1", [], _opts ->
        {:error, DBConnection.ConnectionError.exception("connection not available")}
      end)

      refute MemoryMonitor.consumer_throttled?()

      MemoryMonitor.report_database_unavailable()
      :sys.get_state(pid)

      assert MemoryMonitor.consumer_throttled?()
      assert MemoryMonitor.stats().database_unavailable?

      TestUtils.send_and_wait_for_handling(pid, :refresh)
      assert MemoryMonitor.consumer_throttled?()

      stub(Repo, :query, fn "SELECT 1", [], _opts -> {:ok, %Postgrex.Result{rows: [[1]]}} end)
      TestUtils.send_and_wait_for_handling(pid, :refresh)

      refute MemoryMonitor.consumer_throttled?()
      refute MemoryMonitor.stats().database_unavailable?
    end

    test "does not probe the database while it is available", %{pid: pid} do
      reject(Repo, :query, 3)

      TestUtils.send_and_wait_for_handling(pid, :refresh)

      refute MemoryMonitor.stats().database_unavailable?
    end

    test "a registered source whose lookup cannot reach the database does not crash the refresh cycle",
         %{pid: pid} do
      stub(Sources.Cache, :get_by_id, fn _id -> {:error, :database_unavailable} end)

      MemoryMonitor.register_source(999_999_998)
      TestUtils.send_and_wait_for_handling(pid, :refresh)

      assert Process.alive?(pid)
      assert GenServer.whereis(MemoryMonitor) == pid
      refute MemoryMonitor.consumer_throttled?()
    end

    test "is a no-op when the monitor is not started" do
      stop_supervised!(MemoryMonitor)

      assert MemoryMonitor.report_database_unavailable() == :ok
    end
  end
end
