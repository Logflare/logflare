defmodule Logflare.Backends.DynamicPipelineTest do
  use Logflare.DataCase

  alias Logflare.Backends.DynamicPipeline
  alias Logflare.Backends
  alias Logflare.Sources.Source.BigQuery.Pipeline
  alias Logflare.PipelinesTest.StubPipeline
  alias Logflare.Backends.IngestEventQueue
  alias Logflare.Backends.Spool.Queue.PubSub, as: QueueMod
  alias Logflare.Backends.Spool.SpoolAck

  import ExUnit.CaptureLog

  setup do
    insert(:plan)
    user = insert(:user)
    source = insert(:source, user: user)

    backend = insert(:backend, type: :bigquery)

    # create the startup queue
    IngestEventQueue.upsert_tid({source.id, backend.id, nil})

    [
      name: Backends.via_source(source, :some_mod, backend),
      pipeline_args: [
        source: source,
        backend: backend
      ]
    ]
  end

  test "add_pipeline/1 can scale up pipelines", %{name: name, pipeline_args: pipeline_args} do
    start_supervised!(
      {DynamicPipeline,
       name: name, pipeline: Pipeline, pipeline_args: pipeline_args, max_pipelines: 1}
    )

    assert DynamicPipeline.pipeline_count(name) == 0
    assert {:ok, 1, new_name} = DynamicPipeline.add_pipeline(name)
    assert DynamicPipeline.pipeline_count(name) == 1
    assert is_tuple(new_name)
    # upper limit
    assert {:error, :max_pipelines} = DynamicPipeline.add_pipeline(name)
  end

  test "remove_pipeline/1 can scale down pipelines", %{name: name, pipeline_args: pipeline_args} do
    start_supervised!(
      {DynamicPipeline,
       name: name, pipeline: Pipeline, pipeline_args: pipeline_args, min_pipelines: 1}
    )

    assert DynamicPipeline.pipeline_count(name) == 1
    assert {:ok, 2, _} = DynamicPipeline.add_pipeline(name)
    assert {:ok, :draining, removed_id} = DynamicPipeline.remove_pipeline(name)

    # removal is asynchronous -- wait for the scheduled termination to land
    TestUtils.retry_assert(fn ->
      assert DynamicPipeline.pipeline_count(name) == 1
    end)

    assert DynamicPipeline.whereis(removed_id) == nil
    # lower limit
    assert {:error, :min_pipelines} = DynamicPipeline.remove_pipeline(name)
    assert DynamicPipeline.pipeline_count(name) == 1
  end

  test "remove_pipeline/1 respects min_pipelines against a shard still draining from a prior call",
       %{name: name, pipeline_args: pipeline_args} do
    start_supervised!(
      {DynamicPipeline,
       name: name, pipeline: Pipeline, pipeline_args: pipeline_args, min_pipelines: 1}
    )

    assert {:ok, 2, _} = DynamicPipeline.add_pipeline(name)

    assert {:ok, :draining, _first_id} = DynamicPipeline.remove_pipeline(name)

    # `pipeline_count/1` still reports 2 here -- the first shard hasn't actually
    # terminated yet -- so this call must not proceed as if a second shard were
    # still safely removable.
    assert {:error, :min_pipelines} = DynamicPipeline.remove_pipeline(name)

    TestUtils.retry_assert(fn ->
      assert DynamicPipeline.pipeline_count(name) == 1
    end)
  end

  test "remove_pipeline/1 migrates a shard's pending events to a surviving shard instead of destroying them",
       %{name: name, pipeline_args: pipeline_args} do
    start_supervised!(
      {DynamicPipeline,
       name: name, pipeline: Pipeline, pipeline_args: pipeline_args, min_pipelines: 1}
    )

    source = Keyword.fetch!(pipeline_args, :source)
    backend = Keyword.fetch!(pipeline_args, :backend)

    assert {:ok, 2, _} = DynamicPipeline.add_pipeline(name)
    assert {:ok, 3, _} = DynamicPipeline.add_pipeline(name)

    shard_producers =
      for id <- DynamicPipeline.list_pipelines(name) do
        producer_pid = id |> Broadway.producer_names() |> hd() |> GenServer.whereis()
        sid_bid_pid = {source.id, backend.id, producer_pid}
        le = build(:log_event, source: source)
        assert :ok = IngestEventQueue.add_to_table(sid_bid_pid, [le])
        assert IngestEventQueue.total_pending(sid_bid_pid) == 1
        {id, sid_bid_pid}
      end

    assert IngestEventQueue.total_pending({source.id, backend.id}) == 3

    assert {:ok, :draining, removed_id} = DynamicPipeline.remove_pipeline(name)

    {_id, removed_sid_bid_pid} =
      Enum.find(shard_producers, fn {id, _key} -> id == removed_id end)

    # removal is asynchronous -- wait for the scheduled termination to land
    TestUtils.retry_assert(fn ->
      refute Process.alive?(elem(removed_sid_bid_pid, 2))
    end)

    # The removed shard's own ETS table is gone -- destroyed along with its
    # process -- but its pending event was moved to a surviving shard first,
    # not lost.
    assert IngestEventQueue.total_pending(removed_sid_bid_pid) == {:error, :not_initialized}
    assert IngestEventQueue.total_pending({source.id, backend.id}) == 3

    surviving = for {id, sid_bid_pid} <- shard_producers, id != removed_id, do: sid_bid_pid
    assert Enum.all?(surviving, fn key -> Process.alive?(elem(key, 2)) end)
    assert surviving |> Enum.map(&IngestEventQueue.total_pending/1) |> Enum.sum() == 3
  end

  describe ":shutdown option" do
    test "defaults pipeline children to a 5 second shutdown", %{
      name: name,
      pipeline_args: pipeline_args
    } do
      start_supervised!(
        {DynamicPipeline,
         name: name, pipeline: Pipeline, pipeline_args: pipeline_args, min_pipelines: 1}
      )

      [id] = DynamicPipeline.list_pipelines(name)
      assert {:ok, %{shutdown: 5_000}} = :supervisor.get_childspec(name, id)
    end

    test "applies to initial and added pipeline children", %{
      name: name,
      pipeline_args: pipeline_args
    } do
      start_supervised!(
        {DynamicPipeline,
         name: name,
         pipeline: Pipeline,
         pipeline_args: pipeline_args,
         min_pipelines: 1,
         shutdown: 30_000}
      )

      assert {:ok, 2, _added_id} = DynamicPipeline.add_pipeline(name)

      for id <- DynamicPipeline.list_pipelines(name) do
        assert {:ok, %{shutdown: 30_000}} = :supervisor.get_childspec(name, id)
      end
    end
  end

  describe ":pipeline_args option" do
    test "function", %{name: name, pipeline_args: pipeline_args} do
      start_supervised!(
        {DynamicPipeline,
         name: name, pipeline: Pipeline, pipeline_args: fn -> pipeline_args end, min_pipelines: 1}
      )

      assert %{pipeline_args: ^pipeline_args} = DynamicPipeline.get_state(name)
      assert [id] = DynamicPipeline.list_pipelines(name)
      assert started_backend(name, id) == Keyword.fetch!(pipeline_args, :backend)
    end

    test "function returning nil", %{name: name} do
      assert {:ok, :undefined} =
               start_supervised(
                 {DynamicPipeline,
                  name: name, pipeline: Pipeline, pipeline_args: fn -> nil end, min_pipelines: 1}
               )

      assert DynamicPipeline.whereis(name) == nil
    end
  end

  describe "replace_pipelines/2" do
    setup %{name: name, pipeline_args: pipeline_args} do
      stub(IngestEventQueue, :pop_pending_pointers, fn _key, _n -> {:ok, [], nil} end)

      start_supervised!(
        {DynamicPipeline,
         name: name,
         pipeline: Pipeline,
         pipeline_args: pipeline_args,
         min_pipelines: 1,
         max_pipelines: 1}
      )

      source = Keyword.fetch!(pipeline_args, :source)
      backend = Keyword.fetch!(pipeline_args, :backend)
      [old_id] = DynamicPipeline.list_pipelines(name)

      [
        source: source,
        backend: backend,
        old_id: old_id,
        old_key: {source.id, backend.id, producer_pid(old_id)}
      ]
    end

    test "swaps pipelines for ones started with the new args without losing pending events",
         %{name: name, pipeline_args: pipeline_args, source: source, backend: backend} = ctx do
      sid_bid = {source.id, backend.id}
      assert :ok = IngestEventQueue.add_to_table(ctx.old_key, [build(:log_event, source: source)])

      new_args = Keyword.put(pipeline_args, :backend, %{backend | name: "replaced"})
      assert :ok = DynamicPipeline.replace_pipelines(name, new_args)

      assert :ok = IngestEventQueue.add_to_table(sid_bid, [build(:log_event, source: source)])
      assert IngestEventQueue.total_pending(ctx.old_key) == 1

      new_id =
        TestUtils.retry_assert(fn ->
          refute Process.alive?(elem(ctx.old_key, 2))
          assert [new_id] = DynamicPipeline.list_pipelines(name)
          new_id
        end)

      refute new_id == ctx.old_id
      assert DynamicPipeline.get_state(name).pipeline_args == new_args
      assert %{name: "replaced"} = started_backend(name, new_id)

      assert IngestEventQueue.total_pending({source.id, backend.id, producer_pid(new_id)}) == 2
      assert IngestEventQueue.total_pending(sid_bid) == 2
    end

    test "keeps pending events when called twice in a row",
         %{name: name, pipeline_args: pipeline_args, source: source, backend: backend} = ctx do
      assert :ok = IngestEventQueue.add_to_table(ctx.old_key, [build(:log_event, source: source)])

      for backend_name <- ["first", "second"] do
        new_args = Keyword.put(pipeline_args, :backend, %{backend | name: backend_name})
        assert :ok = DynamicPipeline.replace_pipelines(name, new_args)
      end

      TestUtils.retry_assert(fn ->
        assert [_new_id] = DynamicPipeline.list_pipelines(name)
      end)

      assert IngestEventQueue.total_pending({source.id, backend.id}) == 1
    end

    test "resolves args from a function when the swap runs",
         %{name: name, pipeline_args: pipeline_args, backend: backend} = ctx do
      new_args = Keyword.put(pipeline_args, :backend, %{backend | name: "resolved"})

      assert :ok = DynamicPipeline.replace_pipelines(name, fn -> new_args end)

      TestUtils.retry_assert(fn ->
        refute Process.alive?(elem(ctx.old_key, 2))
      end)

      assert DynamicPipeline.get_state(name).pipeline_args == new_args
    end

    test "skips the swap when the args function returns nil", %{name: name} = ctx do
      assert :ok = DynamicPipeline.replace_pipelines(name, fn -> nil end)

      assert DynamicPipeline.list_pipelines(name) == [ctx.old_id]
      refute IngestEventQueue.draining?(ctx.old_key)
    end

    test "args every pipeline was started with",
         %{name: name, pipeline_args: pipeline_args, old_id: old_id} = ctx do
      assert :ok = DynamicPipeline.replace_pipelines(name, pipeline_args)

      assert [^old_id] = DynamicPipeline.list_pipelines(name)
      refute IngestEventQueue.draining?(ctx.old_key)
    end

    for {scenario, restart_coordinator?} <- [
          {"until a later scaling check", false},
          {"followed by a coordinator restart", true}
        ] do
      test "replacement that fails to start #{scenario}",
           %{name: name, pipeline_args: pipeline_args, backend: backend, old_id: old_id} = ctx do
        stub(Broadway, :start_link, fn _module, _opts -> {:error, :boom} end)
        new_args = Keyword.put(pipeline_args, :backend, %{backend | name: "replaced"})

        capture_log(fn ->
          assert {:error, [{^old_id, :boom}]} = DynamicPipeline.replace_pipelines(name, new_args)
        end)

        assert [^old_id] = DynamicPipeline.list_pipelines(name)
        refute IngestEventQueue.draining?(ctx.old_key)
        assert %{pipeline_args: ^new_args} = DynamicPipeline.get_state(name)

        if unquote(restart_coordinator?), do: restart_coordinator(name)
        stub(Broadway, :start_link, &call_original(Broadway, :start_link, [&1, &2]))

        TestUtils.retry_assert(fn ->
          refute Process.alive?(elem(ctx.old_key, 2))
          assert [new_id] = DynamicPipeline.list_pipelines(name)
          assert %{name: "replaced"} = started_backend(name, new_id)
        end)
      end
    end
  end

  test "remove_pipeline/1 does not bump or ack SpoolAck when migrating a shard's pending events",
       %{name: name, pipeline_args: pipeline_args} do
    start_supervised!(
      {DynamicPipeline,
       name: name, pipeline: Pipeline, pipeline_args: pipeline_args, min_pipelines: 1}
    )

    source = Keyword.fetch!(pipeline_args, :source)
    backend = Keyword.fetch!(pipeline_args, :backend)

    assert {:ok, 2, _} = DynamicPipeline.add_pipeline(name)

    shards =
      for id <- DynamicPipeline.list_pipelines(name) do
        producer_pid = id |> Broadway.producer_names() |> hd() |> GenServer.whereis()
        sid_bid_pid = {source.id, backend.id, producer_pid}
        handle = "spool-handle-#{System.unique_integer([:positive])}"
        SpoolAck.register(handle, QueueMod, "queue-url")
        on_exit(fn -> :ets.delete(:spool_ack, handle) end)
        le = %{build(:log_event, source: source) | spool_handle: handle}
        assert :ok = IngestEventQueue.add_to_table(sid_bid_pid, [le])
        {id, sid_bid_pid, handle}
      end

    assert {:ok, :draining, removed_id} = DynamicPipeline.remove_pipeline(name)

    {_id, removed_key, removed_handle} =
      Enum.find(shards, fn {id, _key, _handle} -> id == removed_id end)

    {_id, surviving_key, surviving_handle} =
      Enum.find(shards, fn {id, _key, _handle} -> id != removed_id end)

    # removal is asynchronous -- wait for the scheduled termination to land
    TestUtils.retry_assert(fn ->
      refute Process.alive?(elem(removed_key, 2))
    end)

    # The migration itself must be invisible to SpoolAck -- no extra bump, no
    # premature ack -- for both the migrated pointer and the one already on
    # the surviving shard.
    assert {:ok, %{count: 1, queue_mod: QueueMod, queue_url: "queue-url"}} =
             SpoolAck.lookup(removed_handle)

    assert {:ok, %{count: 1, queue_mod: QueueMod, queue_url: "queue-url"}} =
             SpoolAck.lookup(surviving_handle)

    assert IngestEventQueue.total_pending(surviving_key) == 2
  end

  test "remove_pipeline/1 migrates to a live shard or startup queue despite stale mapper entries",
       %{name: name, pipeline_args: pipeline_args} do
    stub(IngestEventQueue, :pop_pending_pointers, fn _key, _n -> {:ok, [], nil} end)

    start_supervised!(
      {DynamicPipeline,
       name: name,
       pipeline: Pipeline,
       pipeline_args: pipeline_args,
       initial_count: 1,
       resolve_interval: 60_000}
    )

    source = Keyword.fetch!(pipeline_args, :source)
    backend = Keyword.fetch!(pipeline_args, :backend)

    assert {:ok, 2, _} = DynamicPipeline.add_pipeline(name)

    shard_producers =
      for id <- DynamicPipeline.list_pipelines(name) do
        producer_pid = id |> Broadway.producer_names() |> hd() |> GenServer.whereis()
        sid_bid_pid = {source.id, backend.id, producer_pid}
        le = build(:log_event, source: source)
        assert :ok = IngestEventQueue.add_to_table(sid_bid_pid, [le])
        {id, sid_bid_pid}
      end

    test_pid = self()

    stale_pid =
      spawn(fn ->
        table_key = {source.id, backend.id, self()}
        {:ok, _tid} = IngestEventQueue.upsert_tid(table_key)
        send(test_pid, :ready)
        Process.sleep(:infinity)
      end)

    stale_ref = Process.monitor(stale_pid)
    assert_receive :ready
    Process.exit(stale_pid, :kill)
    assert_receive {:DOWN, ^stale_ref, :process, ^stale_pid, :killed}

    assert IngestEventQueue.total_pending({source.id, backend.id}) == 2

    assert {:ok, :draining, removed_id} = DynamicPipeline.remove_pipeline(name)

    {_id, removed_sid_bid_pid} =
      Enum.find(shard_producers, fn {id, _key} -> id == removed_id end)

    TestUtils.retry_assert(fn ->
      refute Process.alive?(elem(removed_sid_bid_pid, 2))
    end)

    assert IngestEventQueue.total_pending({source.id, backend.id}) == 2

    {surviving_id, surviving_sid_bid_pid} =
      Enum.find(shard_producers, fn {id, _key} -> id != removed_id end)

    assert IngestEventQueue.total_pending(surviving_sid_bid_pid) == 2
    assert {:ok, :draining, ^surviving_id} = DynamicPipeline.remove_pipeline(name)

    TestUtils.retry_assert(fn ->
      assert DynamicPipeline.pipeline_count(name) == 0
    end)

    assert IngestEventQueue.total_pending({source.id, backend.id, nil}) == 2
  end

  test ":initial_count will determine number of pipelines at the start",
       %{name: name, pipeline_args: pipeline_args} do
    start_supervised!(
      {DynamicPipeline,
       name: name,
       pipeline: Pipeline,
       pipeline_args: pipeline_args,
       initial_count: 5,
       max_pipelines: 11,
       resolve_count: fn _state ->
         6
       end,
       resolve_interval: 100}
    )

    TestUtils.retry_assert(fn ->
      assert DynamicPipeline.pipeline_count(name) == 5
    end)

    TestUtils.retry_assert(fn ->
      assert DynamicPipeline.pipeline_count(name) == 6
    end)
  end

  test ":resolve_count and :resolve_interval option will determine number of pipelines to start periodically",
       %{name: name, pipeline_args: pipeline_args} do
    pid = spawn(&TestUtils.wait_for_stop/0)

    start_supervised!(
      {DynamicPipeline,
       name: name,
       pipeline: Pipeline,
       pipeline_args: pipeline_args,
       max_pipelines: 11,
       resolve_count: fn state ->
         assert is_map_key(state, :last_count_increase)
         assert is_map_key(state, :last_count_decrease)

         if Process.alive?(pid) do
           5
         else
           10
         end
       end,
       resolve_interval: 100}
    )

    TestUtils.retry_assert(fn ->
      assert DynamicPipeline.pipeline_count(name) == 0
    end)

    TestUtils.retry_assert(fn ->
      assert DynamicPipeline.pipeline_count(name) == 5
    end)

    ref = Process.monitor(pid)
    send(pid, :stop)
    assert_receive {:DOWN, ^ref, :process, ^pid, :normal}

    TestUtils.retry_assert(fn ->
      assert DynamicPipeline.pipeline_count(name) == 10
    end)
  end

  test "a failing resolve_count keeps an empty pipeline at zero",
       %{name: name, pipeline_args: pipeline_args} do
    assert capture_log(fn ->
             pid =
               start_supervised!(
                 {DynamicPipeline,
                  name: name,
                  pipeline: Pipeline,
                  pipeline_args: pipeline_args,
                  resolve_count: fn _state ->
                    raise "some error"
                  end,
                  resolve_interval: 100}
               )

             coordinator = DynamicPipeline.find_coordinator_name(name)
             TestUtils.send_and_wait_for_handling(coordinator, :check)
             assert Process.alive?(pid)
             assert DynamicPipeline.pipeline_count(name) == 0
           end) =~ "some error"
  end

  test "starts a shard and acks the startup event when the resolver raises", %{
    name: name,
    pipeline_args: pipeline_args
  } do
    source = pipeline_args[:source]
    startup_key = {source.id, pipeline_args[:backend].id, nil}
    event = build(:log_event, source: source)
    handle = "startup-#{event.id}"
    parent = self()

    stub(QueueMod, :ack, fn _url, acked_handle ->
      send(parent, {:acked, acked_handle})
      :ok
    end)

    assert :ok = SpoolAck.register(handle, QueueMod, "queue-url")
    on_exit(fn -> :ets.delete(:spool_ack, handle) end)

    expect(Logflare.Google.BigQuery, :stream_batch!, fn _, _ ->
      send(parent, :delivered)
      {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
    end)

    start_supervised!(
      {DynamicPipeline,
       name: name,
       pipeline: Pipeline,
       pipeline_args: pipeline_args,
       min_pipelines: 0,
       resolve_interval: 30_000,
       resolve_count: fn _ -> raise "resolver unavailable" end}
    )

    assert DynamicPipeline.pipeline_count(name) == 0
    assert :ok = IngestEventQueue.add_to_table(startup_key, [%{event | spool_handle: handle}])
    assert IngestEventQueue.total_pending(startup_key) == 1

    coordinator = DynamicPipeline.find_coordinator_name(name)
    TestUtils.send_and_wait_for_handling(coordinator, :check)

    assert DynamicPipeline.pipeline_count(name) == 1
    assert_receive :delivered, 4_000
    assert_receive {:acked, ^handle}, 1_000
    assert IngestEventQueue.total_pending(startup_key) == 0
  end

  test "pulls events from startup queue with bigquery pipeline", %{
    name: name,
    pipeline_args: pipeline_args
  } do
    pid = self()
    ref = make_ref()

    Logflare.Google.BigQuery
    |> expect(:stream_batch!, fn _, _ ->
      send(pid, ref)
      {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
    end)

    source = pipeline_args[:source]
    backend = pipeline_args[:backend]

    le = build(:log_event, source: source)
    IngestEventQueue.upsert_tid({source.id, backend.id, nil})
    IngestEventQueue.add_to_table({source.id, backend.id, nil}, [le])

    start_supervised!(
      {DynamicPipeline,
       name: name, pipeline: Pipeline, pipeline_args: pipeline_args, min_pipelines: 1}
    )

    assert_receive ^ref, 2_000
  end

  test "whereis/1", %{name: name, pipeline_args: pipeline_args} do
    pid =
      start_link_supervised!(
        {DynamicPipeline, name: name, pipeline: StubPipeline, pipeline_args: pipeline_args}
      )

    assert DynamicPipeline.whereis(name) == pid
  end

  test "trace increases and decreases of pipelines",
       %{name: name, pipeline_args: pipeline_args} do
    ref_increment =
      :telemetry_test.attach_event_handlers(self(), [
        [:logflare, :backends, :dynamic_pipeline, :increment]
      ])

    ref_decrement =
      :telemetry_test.attach_event_handlers(self(), [
        [:logflare, :backends, :dynamic_pipeline, :decrement]
      ])

    pid = spawn(&TestUtils.wait_for_stop/0)

    start_supervised!(
      {DynamicPipeline,
       name: name,
       pipeline: Pipeline,
       pipeline_args: pipeline_args,
       max_pipelines: 11,
       resolve_count: fn state ->
         assert is_map_key(state, :last_count_increase)
         assert is_map_key(state, :last_count_decrease)

         if Process.alive?(pid) do
           10
         else
           5
         end
       end,
       resolve_interval: 100}
    )

    TestUtils.retry_assert(fn ->
      assert DynamicPipeline.pipeline_count(name) == 0
    end)

    TestUtils.retry_assert(fn ->
      assert DynamicPipeline.pipeline_count(name) == 10
    end)

    ref = Process.monitor(pid)
    send(pid, :stop)
    assert_receive {:DOWN, ^ref, :process, ^pid, :normal}

    TestUtils.retry_assert(fn ->
      assert DynamicPipeline.pipeline_count(name) == 5
    end)

    source_id = pipeline_args[:source].id
    source_token = pipeline_args[:source].token
    backend_id = pipeline_args[:backend].id
    backend_token = pipeline_args[:backend].token
    backend_type = pipeline_args[:backend].type

    assert_received {[:logflare, :backends, :dynamic_pipeline, :increment], ^ref_increment,
                     %{error_count: 0, success_count: 10, from_pipeline_count: 0},
                     %{
                       source_id: ^source_id,
                       source_token: ^source_token,
                       backend_id: ^backend_id,
                       backend_token: ^backend_token,
                       backend_type: ^backend_type
                     }}

    assert_received {[:logflare, :backends, :dynamic_pipeline, :decrement], ^ref_decrement,
                     %{error_count: 0, success_count: 5, from_pipeline_count: 10},
                     %{
                       source_id: ^source_id,
                       source_token: ^source_token,
                       backend_id: ^backend_id,
                       backend_token: ^backend_token,
                       backend_type: ^backend_type
                     }}
  end

  defp producer_pid(pipeline_id) do
    pipeline_id |> Broadway.producer_names() |> hd() |> GenServer.whereis()
  end

  defp restart_coordinator(name) do
    coordinator = DynamicPipeline.find_coordinator_name(name)
    monitor_ref = Process.monitor(coordinator)
    Process.exit(coordinator, :kill)
    assert_receive {:DOWN, ^monitor_ref, :process, _pid, :killed}

    TestUtils.retry_assert(fn ->
      assert restarted = DynamicPipeline.find_coordinator_name(name)
      assert is_pid(restarted) and restarted != coordinator
    end)
  end

  defp started_backend(name, pipeline_id) do
    {:ok, %{start: {Pipeline, :start_link, [started_args]}}} =
      :supervisor.get_childspec(name, pipeline_id)

    Keyword.fetch!(started_args, :backend)
  end
end
