defmodule Logflare.BigQuery.PipelineTelemetryTest do
  use ExUnit.Case, async: true

  import Mimic

  alias Logflare.Backends.Backend
  alias Logflare.Sources.Source
  alias Logflare.Sources.Source.BigQuery.Pipeline
  alias Logflare.TestUtils

  setup :verify_on_exit!

  test "configures BigQuery telemetry tags" do
    source = %Source{id: 101}
    backend = %Backend{id: 301, type: :bigquery}

    TestUtils.assert_broadway_telemetry_tags(%{backend_type: :bigquery}, fn ->
      Pipeline.start_link(
        name: :bigquery_telemetry_tags_test,
        source: source,
        backend: backend,
        pipeline_ref: make_ref()
      )
    end)
  end
end

defmodule Logflare.BigQuery.PipelineTest do
  @moduledoc false
  use Logflare.DataCase
  use ExUnitProperties

  import ExUnit.CaptureLog

  alias Broadway.Message
  alias GoogleApi.BigQuery.V2.Model.TableDataInsertAllRequestRows
  alias Logflare.Backends
  alias Logflare.Backends.AdaptorSupervisor
  alias Logflare.Backends.Backend
  alias Logflare.Backends.IngestEventQueue
  alias Logflare.Backends.IngestEventQueue.LogEventPointer
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Backends.Spool.Queue.PubSub, as: QueueMod
  alias Logflare.Backends.Spool.SpoolAck
  alias Logflare.LogEvent
  alias Logflare.Repo
  alias Logflare.Sources.Source.BigQuery.Pipeline
  alias Logflare.Sources.Source.BigQuery.Schema
  alias Logflare.Sources.Source.BigQuery.SchemaMetrics
  alias Logflare.Sources.Source.RateSampler
  alias Logflare.User

  @pipeline_name :test_pipeline

  describe "pipeline" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user_id: user.id)
      {:ok, source: source}
    end

    test "ack will requeue failed events", %{source: source} do
      sid_bid_pid = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(sid_bid_pid)
      le = build(:log_event)
      IngestEventQueue.add_to_table(sid_bid_pid, [le])

      # simulate the producer claiming the event
      {:ok, [pointer], _tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, 1)

      ref = {sid_bid_pid, %{max_retries: 1}}
      message = Pipeline.transform(pointer, ref: ref)
      {mod, ref, _data} = message.acknowledger
      assert IngestEventQueue.total_pending(sid_bid_pid) == 0

      mod.ack(ref, [], [message])
      # event is looked up, deleted from the generation it failed in, and re-added
      # via add_to_table/3 (fresh generation, fresh round-robin pick) with
      # incremented retries — the only registered queue here is its own, so it lands
      # right back in the same table
      assert IngestEventQueue.total_pending(sid_bid_pid) == 1

      {:ok, [requeued], _tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, 1)
      assert requeued.retries == 1
    end

    test "ack acks the old pointer's spool handle when successfully requeuing a retriable event",
         %{source: source} do
      Mimic.set_mimic_global()
      handle = "spool-handle-#{System.unique_integer([:positive])}"
      SpoolAck.register(handle, QueueMod, "queue-url")

      sid_bid_pid = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(sid_bid_pid)
      le = %{build(:log_event, source: source) | spool_handle: handle}
      IngestEventQueue.add_to_table(sid_bid_pid, [le])

      {:ok, [pointer], _tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, 1)

      assert {:ok, %{count: count_before}} = SpoolAck.lookup(handle)

      ref = {sid_bid_pid, %{max_retries: 1}}
      message = Pipeline.transform(pointer, ref: ref)
      {mod, ref, _data} = message.acknowledger

      mod.ack(ref, [], [message])

      # the old pointer's unit is acked, and the requeued replacement bumps a
      # fresh one of its own -- net count is unchanged, not leaked upward
      assert {:ok, %{count: count_after}} = SpoolAck.lookup(handle)
      assert count_after == count_before
    end

    test "ack emits telemetry and logs a warning when a retriable event's generation is already gone",
         %{source: source} do
      sid_bid_pid = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(sid_bid_pid)
      le = build(:log_event)
      IngestEventQueue.add_to_table(sid_bid_pid, [le])

      {:ok, [pointer], _tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, 1)

      # simulate GenerationJanitor dropping the generation before the retry's own
      # lookup — same race covered for pop_pending/2, but here on the requeue path
      queues_key = Tuple.delete_at(sid_bid_pid, 2)
      assert [{gen_tid, _created_at}] = IngestEventQueue.list_generations(queues_key)
      :ok = IngestEventQueue.drop_generation(queues_key, gen_tid)

      event = [:logflare, :ingest_event_queue, :requeue_lookup_miss]
      ref = :telemetry_test.attach_event_handlers(self(), [event])
      on_exit(fn -> :telemetry.detach(ref) end)

      ack_ref = {sid_bid_pid, %{max_retries: 1}}
      message = Pipeline.transform(pointer, ref: ack_ref)
      {mod, ack_ref, _data} = message.acknowledger

      log =
        capture_log(fn ->
          mod.ack(ack_ref, [], [message])
        end)

      assert log =~ "Dropped 1 BigQuery event(s) during retry requeue"

      assert_receive {^event, ^ref, %{count: 1},
                      %{source_id: sid, backend_id: nil, backend_type: :bigquery}}

      assert sid == source.id

      # nothing left to requeue — the event was already gone at lookup time
      assert IngestEventQueue.total_pending(sid_bid_pid) == 0
    end

    test "ack does not ack the pointer's spool handle when a retriable event's generation is already gone",
         %{source: source} do
      Mimic.set_mimic_global()
      handle = "spool-handle-#{System.unique_integer([:positive])}"
      SpoolAck.register(handle, QueueMod, "queue-url")

      test_pid = self()
      stub(QueueMod, :ack, fn url, h -> send(test_pid, {:acked, url, h}) end)

      sid_bid_pid = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(sid_bid_pid)
      le = %{build(:log_event, source: source) | spool_handle: handle}
      IngestEventQueue.add_to_table(sid_bid_pid, [le])

      {:ok, [pointer], _tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, 1)

      # simulate GenerationJanitor dropping the generation before retry lookup
      queues_key = Tuple.delete_at(sid_bid_pid, 2)
      assert [{gen_tid, _created_at}] = IngestEventQueue.list_generations(queues_key)
      :ok = IngestEventQueue.drop_generation(queues_key, gen_tid)

      ack_ref = {sid_bid_pid, %{max_retries: 1}}
      message = Pipeline.transform(pointer, ref: ack_ref)
      {mod, ack_ref, _data} = message.acknowledger

      capture_log(fn -> mod.ack(ack_ref, [], [message]) end)

      refute_receive {:acked, "queue-url", ^handle}

      assert {:ok, %{count: 1, queue_mod: QueueMod, queue_url: "queue-url"}} =
               SpoolAck.lookup(handle)
    end

    test "ack will not requeue failed events that have exhausted retries", %{source: source} do
      sid_bid_pid = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(sid_bid_pid)
      le = build(:log_event)
      IngestEventQueue.add_to_table(sid_bid_pid, [le])

      {:ok, [pointer], _tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, 1)
      pointer = %{pointer | retries: 1}

      ref = {sid_bid_pid, %{max_retries: 1}}
      message = Pipeline.transform(pointer, ref: ref)
      {mod, ref, _data} = message.acknowledger

      mod.ack(ref, [], [message])

      # Event is NOT requeued (retries == max_retries); its event row is deleted
      # from the generation store since nothing will ever ack it
      assert IngestEventQueue.total_pending(sid_bid_pid) == 0
      assert IngestEventQueue.lookup_event(pointer.tid, pointer.gen_event_id) == nil
    end

    test "ack acks the pointer's spool handle on success, performing the real queue ack once its count reaches zero",
         %{source: source} do
      Mimic.set_mimic_global()
      handle = "spool-handle-#{System.unique_integer([:positive])}"
      SpoolAck.register(handle, QueueMod, "queue-url")

      test_pid = self()
      stub(QueueMod, :ack, fn url, h -> send(test_pid, {:acked, url, h}) end)

      sid_bid_pid = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(sid_bid_pid)
      le = %{build(:log_event, source: source) | spool_handle: handle}
      IngestEventQueue.add_to_table(sid_bid_pid, [le])

      {:ok, [pointer], _tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, 1)

      ref = {sid_bid_pid, %{max_retries: 0}}
      message = Pipeline.transform(pointer, ref: ref)
      {mod, ref, _} = message.acknowledger

      mod.ack(ref, [message], [])

      assert_receive {:acked, "queue-url", ^handle}
      assert SpoolAck.lookup(handle) == :error
    end

    test "ack acks the pointer's spool handle when dropped after exhausting retries", %{
      source: source
    } do
      Mimic.set_mimic_global()
      handle = "spool-handle-#{System.unique_integer([:positive])}"
      SpoolAck.register(handle, QueueMod, "queue-url")

      test_pid = self()
      stub(QueueMod, :ack, fn url, h -> send(test_pid, {:acked, url, h}) end)

      sid_bid_pid = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(sid_bid_pid)
      le = %{build(:log_event, source: source) | spool_handle: handle}
      IngestEventQueue.add_to_table(sid_bid_pid, [le])

      {:ok, [pointer], _tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, 1)
      pointer = %{pointer | retries: 1}

      ref = {sid_bid_pid, %{max_retries: 1}}
      message = Pipeline.transform(pointer, ref: ref)
      {mod, ref, _data} = message.acknowledger

      capture_log(fn -> mod.ack(ref, [], [message]) end)

      assert_receive {:acked, "queue-url", ^handle}
      assert SpoolAck.lookup(handle) == :error
    end

    test "a nil spool handle (an event that never came from the spool) is untouched by ack", %{
      source: source
    } do
      sid_bid_pid = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(sid_bid_pid)
      le = build(:log_event, source: source)
      IngestEventQueue.add_to_table(sid_bid_pid, [le])

      {:ok, [pointer], _tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, 1)

      ref = {sid_bid_pid, %{max_retries: 0}}
      message = Pipeline.transform(pointer, ref: ref)
      {mod, ref, _} = message.acknowledger

      # No SpoolAck.register/3 call for anything here -- if ack tried to touch
      # a real handle, this would crash instead of silently no-op'ing.
      mod.ack(ref, [message], [])

      assert IngestEventQueue.lookup_event(pointer.tid, pointer.gen_event_id) == nil
    end

    test "ack deletes the generation-store row immediately but records an independent copy into the recent-events cache",
         %{source: source} do
      sid_bid_pid = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(sid_bid_pid)
      le = build(:log_event, source: source)
      IngestEventQueue.add_to_table(sid_bid_pid, [le])

      {:ok, [pointer], _tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, 1)

      ref = {sid_bid_pid, %{max_retries: 0}}
      message = Pipeline.transform(pointer, ref: ref)
      {mod, ref, _} = message.acknowledger

      mod.ack(ref, [message], [])

      # the generation-store row is gone immediately — the recent-events cache holds
      # an independent copy instead, so it stays visible even after the originating
      # generation is later rotated out and dropped by GenerationJanitor
      assert IngestEventQueue.lookup_event(pointer.tid, pointer.gen_event_id) == nil
      assert IngestEventQueue.list_recent_events({source.id, nil}, 10) == [le]
    end

    test "ack skips the recent-events cache when the ingest rate is high, but still deletes",
         %{source: source} do
      stub(Logflare.Sources, :get_source_metrics_for_ingest, fn _ -> %{avg: 200} end)

      sid_bid_pid = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(sid_bid_pid)
      le = build(:log_event, source: source)
      IngestEventQueue.add_to_table(sid_bid_pid, [le])

      {:ok, [pointer], _tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, 1)

      ref = {sid_bid_pid, %{max_retries: 0}}
      message = Pipeline.transform(pointer, ref: ref)
      {mod, ref, _} = message.acknowledger

      mod.ack(ref, [message], [])

      assert IngestEventQueue.lookup_event(pointer.tid, pointer.gen_event_id) == nil
      assert IngestEventQueue.list_recent_events({source.id, nil}, 10) == []
    end

    test "ack skips the recent-events cache (but still deletes) when the source no longer resolves",
         %{source: source} do
      sid_bid_pid = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(sid_bid_pid)
      le = build(:log_event, source: source)
      IngestEventQueue.add_to_table(sid_bid_pid, [le])

      {:ok, [pointer], _tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, 1)

      deleted_source_id = source.id
      Logflare.Repo.delete!(source)

      ref = {{deleted_source_id, nil, nil}, %{max_retries: 0}}
      message = Pipeline.transform(pointer, ref: ref)
      {mod, ref, _} = message.acknowledger

      mod.ack(ref, [message], [])

      assert IngestEventQueue.lookup_event(pointer.tid, pointer.gen_event_id) == nil
      assert IngestEventQueue.list_recent_events({deleted_source_id, nil}, 10) == []
    end

    test "ack skips the recent-events cache (but still deletes) for an explicit, non-default backend",
         %{source: source} do
      backend = insert(:backend, user_id: source.user_id, type: :bigquery)
      sid_bid_pid = {source.id, backend.id, self()}
      IngestEventQueue.upsert_tid(sid_bid_pid)
      le = build(:log_event, source: source)
      IngestEventQueue.add_to_table(sid_bid_pid, [le])

      {:ok, [pointer], _tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, 1)

      ref = {sid_bid_pid, %{max_retries: 0}}
      message = Pipeline.transform(pointer, ref: ref)
      {mod, ref, _} = message.acknowledger

      mod.ack(ref, [message], [])

      # ack still deletes the generation-store row as normal — only the recent-events
      # write is skipped, since list_recent_logs_local/2 hardcodes {source_id, nil} and
      # would never read a row recorded under this explicit backend_id anyway
      assert IngestEventQueue.lookup_event(pointer.tid, pointer.gen_event_id) == nil
      assert IngestEventQueue.list_recent_events({source.id, backend.id}, 10) == []
      assert IngestEventQueue.list_recent_events({source.id, nil}, 10) == []
    end

    test "ack decrements each producer's in-flight count without requiring grouped messages", %{
      source: source
    } do
      backend = insert(:backend, user_id: source.user_id, type: :bigquery)
      ack_ref = {{source.id, backend.id, self()}, %{max_retries: 0}}
      generation_tid = :ets.new(:bq_ack_in_flight, [:set])
      first_ref = :atomics.new(1, signed: false)
      second_ref = :atomics.new(1, signed: false)
      :atomics.put(first_ref, 1, 2)
      :atomics.put(second_ref, 1, 2)

      messages =
        build_ack_messages(
          ack_ref,
          generation_tid,
          [first_ref, first_ref, second_ref, nil, second_ref]
        )

      Pipeline.ack(ack_ref, messages, [])

      assert :atomics.get(first_ref, 1) == 0
      assert :atomics.get(second_ref, 1) == 0
    end

    test "ack decrements in-flight counts for failed messages", %{source: source} do
      backend = insert(:backend, user_id: source.user_id, type: :bigquery)
      ack_ref = {{source.id, backend.id, self()}, %{max_retries: 0}}
      generation_tid = :ets.new(:bq_failed_ack_in_flight, [:set])
      in_flight_ref = :atomics.new(1, signed: false)
      :atomics.put(in_flight_ref, 1, 2)
      messages = build_ack_messages(ack_ref, generation_tid, [in_flight_ref, in_flight_ref])

      capture_log(fn -> Pipeline.ack(ack_ref, [], messages) end)

      assert :atomics.get(in_flight_ref, 1) == 0
    end

    test "handle_batch emits ingest telemetry with resolved labels when source has labels", %{
      source: source
    } do
      source = insert(:source, user_id: source.user_id, labels: "lvl=m.level")
      context = bq_context(source)
      batch_info = %Broadway.BatchInfo{batcher: :bq, batch_key: :bq, size: 1, trigger: :flush}

      stub(Logflare.Google.BigQuery, :stream_batch!, fn _ctx, _rows ->
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      le =
        build(:log_event, source: source, metadata: %{"level" => "error"})
        |> LogEvent.cache_sizes()

      {messages, _tid} = setup_queue(source, [le])
      assert hd(messages).data.size == :erlang.external_size(le.body)

      test_pid = self()
      handler = "test-ingest-labels-#{inspect(make_ref())}"

      :telemetry.attach(
        handler,
        [:logflare, :backends, :ingest],
        fn _event, measurements, metadata, _ ->
          send(test_pid, {:ingest, measurements, metadata})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      Pipeline.handle_batch(:bq, messages, batch_info, context)

      assert_receive {:ingest, %{ingested_bytes: bytes}, metadata}
      assert bytes == le.accounted_bytes
      assert bytes == LogEvent.body_byte_size(le.body)
      assert bytes < hd(messages).data.size
      # labels resolved from the event body, no per-event ETS lookup in ack
      assert metadata["lvl"] == "error"
    end

    test "handle_batch emits ingest telemetry with no labels when source has none", %{
      source: source
    } do
      context = bq_context(source)
      batch_info = %Broadway.BatchInfo{batcher: :bq, batch_key: :bq, size: 1, trigger: :flush}

      stub(Logflare.Google.BigQuery, :stream_batch!, fn _ctx, _rows ->
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      le = %{build(:log_event, source: source) | accounted_bytes: nil, batch_bytes: nil}
      {messages, _tid} = setup_queue(source, [le])

      test_pid = self()
      handler = "test-ingest-nolabels-#{inspect(make_ref())}"

      :telemetry.attach(
        handler,
        [:logflare, :backends, :ingest],
        fn _event, measurements, metadata, _ ->
          send(test_pid, {:ingest, measurements, metadata})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      Pipeline.handle_batch(:bq, messages, batch_info, context)

      source_id = source.id
      assert_receive {:ingest, %{ingested_bytes: bytes}, %{"source_id" => ^source_id}}
      assert bytes == LogEvent.body_byte_size(le.body)
      assert bytes < hd(messages).data.size
    end

    test "handle_batch counts events flagged by the exclude bytes directive as excluded_bytes", %{
      source: source
    } do
      source =
        insert(:source,
          user_id: source.user_id,
          labels: "__LF_MONITORING_EXCLUDE_BYTES=excluded_by_user_config,lvl=m.level"
        )

      context = bq_context(source)
      batch_info = %Broadway.BatchInfo{batcher: :bq, batch_key: :bq, size: 3, trigger: :flush}

      stub(Logflare.Google.BigQuery, :stream_batch!, fn _ctx, _rows ->
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      flagged =
        build(:log_event,
          source: source,
          message: "flagged",
          excluded_by_user_config: true,
          metadata: %{"level" => "info"}
        )

      unflagged =
        build(:log_event, source: source, message: "unflagged", metadata: %{"level" => "info"})

      string_flag =
        build(:log_event,
          source: source,
          message: "string flag",
          excluded_by_user_config: "true",
          metadata: %{"level" => "info"}
        )

      events = Enum.map([flagged, unflagged, string_flag], &LogEvent.cache_sizes/1)
      {messages, _tid} = setup_queue(source, events)
      attach_ingest_handler()

      Pipeline.handle_batch(:bq, messages, batch_info, context)

      [flagged_bytes, unflagged_bytes, string_bytes] =
        Enum.map(events, &LogEvent.accounted_byte_size/1)

      received =
        for _ <- events do
          assert_receive {:ingest, measurements, metadata}
          {measurements, metadata}
        end

      assert Enum.sort(Enum.map(received, &elem(&1, 0))) ==
               Enum.sort([
                 %{ingested_bytes: 0, excluded_bytes: flagged_bytes},
                 %{ingested_bytes: unflagged_bytes, excluded_bytes: 0},
                 %{ingested_bytes: string_bytes, excluded_bytes: 0}
               ])

      assert [metadata] = received |> Enum.map(&elem(&1, 1)) |> Enum.uniq()
      assert metadata["lvl"] == "info"
      refute Map.has_key?(metadata, "__LF_MONITORING_EXCLUDE_BYTES")
    end

    test "handle_batch treats nested label paths through non-map values as missing", %{
      source: source
    } do
      source =
        insert(:source,
          user_id: source.user_id,
          labels: "__LF_MONITORING_EXCLUDE_BYTES=m.flags.excluded,lvl=m.level"
        )

      context = bq_context(source)
      batch_info = %Broadway.BatchInfo{batcher: :bq, batch_key: :bq, size: 4, trigger: :flush}

      stub(Logflare.Google.BigQuery, :stream_batch!, fn _ctx, _rows ->
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      events =
        [
          %{"flags" => %{"excluded" => true}, "level" => "info"},
          %{"flags" => "excluded", "level" => "info"},
          %{"flags" => [1, 2], "level" => "info"},
          %{"flags" => 3, "level" => "info"}
        ]
        |> Enum.map(&build(:log_event, source: source, metadata: &1))
        |> Enum.map(&LogEvent.cache_sizes/1)

      {messages, _tid} = setup_queue(source, events)
      attach_ingest_handler()

      assert [_ | _] = acked = Pipeline.handle_batch(:bq, messages, batch_info, context)
      assert Enum.all?(acked, &(&1.status == :ok))

      [flagged_bytes | ingested] = Enum.map(events, &LogEvent.accounted_byte_size/1)

      received =
        for _ <- events do
          assert_receive {:ingest, measurements, metadata}
          {measurements, metadata}
        end

      assert Enum.sort(Enum.map(received, &elem(&1, 0))) ==
               Enum.sort([
                 %{ingested_bytes: 0, excluded_bytes: flagged_bytes}
                 | Enum.map(ingested, &%{ingested_bytes: &1, excluded_bytes: 0})
               ])

      assert [%{"lvl" => "info"}] = received |> Enum.map(&elem(&1, 1)) |> Enum.uniq()
    end

    test "handle_batch counts every event as ingested_bytes without the exclude bytes directive",
         %{source: source} do
      source = insert(:source, user_id: source.user_id, labels: "flag=excluded_by_user_config")
      context = bq_context(source)
      batch_info = %Broadway.BatchInfo{batcher: :bq, batch_key: :bq, size: 1, trigger: :flush}

      stub(Logflare.Google.BigQuery, :stream_batch!, fn _ctx, _rows ->
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      le =
        build(:log_event, source: source, excluded_by_user_config: true)
        |> LogEvent.cache_sizes()

      {messages, _tid} = setup_queue(source, [le])
      attach_ingest_handler()

      Pipeline.handle_batch(:bq, messages, batch_info, context)

      bytes = LogEvent.accounted_byte_size(le)
      assert_receive {:ingest, %{ingested_bytes: ^bytes, excluded_bytes: 0}, metadata}
      assert metadata["flag"] == true
    end

    test "handle_batch leaves every __LF_ directive label out of the ingest metadata", %{
      source: source
    } do
      source =
        insert(:source,
          user_id: source.user_id,
          labels: "__LF_ONLY_DEFAULT_BACKENDS=excluded_by_user_config,lvl=m.level"
        )

      context = bq_context(source)
      batch_info = %Broadway.BatchInfo{batcher: :bq, batch_key: :bq, size: 1, trigger: :flush}

      stub(Logflare.Google.BigQuery, :stream_batch!, fn _ctx, _rows ->
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      le =
        build(:log_event,
          source: source,
          excluded_by_user_config: true,
          metadata: %{"level" => "info"}
        )
        |> LogEvent.cache_sizes()

      {messages, _tid} = setup_queue(source, [le])
      attach_ingest_handler()

      Pipeline.handle_batch(:bq, messages, batch_info, context)

      bytes = LogEvent.accounted_byte_size(le)
      assert_receive {:ingest, %{ingested_bytes: ^bytes, excluded_bytes: 0}, metadata}
      assert metadata["lvl"] == "info"
      refute Map.has_key?(metadata, "__LF_ONLY_DEFAULT_BACKENDS")
    end

    test "le_to_bq_row/1 generates TableDataInsertAllRequestRows struct correctly", %{
      source: source
    } do
      datetime = DateTime.utc_now()

      le =
        LogEvent.make(
          %{
            "event_message" => "valid",
            "top_level" => "top",
            "project" => "my-project",
            "metadata" => %{"a" => "nested"},
            "timestamp" => datetime |> DateTime.to_unix(:microsecond)
          },
          %{source: source}
        )

      id = le.id

      assert %TableDataInsertAllRequestRows{
               insertId: ^id,
               json: %{
                 "event_message" => "valid",
                 "top_level" => "top",
                 "timestamp" => ^datetime,
                 "metadata" => [%{"a" => "nested"}],
                 "id" => ^id,
                 "project" => "my-project"
               }
             } = Pipeline.le_to_bq_row(le)
    end
  end

  describe "le_to_bq_row/1 OpenTelemetry timestamp conversion" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user_id: user.id)
      {:ok, source: source}
    end

    @start_ns System.system_time(:nanosecond)
    @end_ns System.system_time(:nanosecond) + 1_000_000

    defp make_le(source, attrs) do
      build(:log_event, [source: source, message: "test"] ++ attrs)
    end

    defp bq_json(le), do: Pipeline.le_to_bq_row(le).json

    test "converts OTel timestamps from nanoseconds to microseconds", %{source: source} do
      json =
        make_le(source,
          resource: %{"service.name" => "svc"},
          scope: %{"name" => "scope"},
          start_time: @start_ns,
          end_time: @end_ns
        )
        |> bq_json()

      assert %DateTime{} = json["end_time"]
      assert %DateTime{} = json["start_time"]
    end

    test "converts only start_time when end_time is missing", %{source: source} do
      json =
        make_le(source,
          resource: %{"service.name" => "svc"},
          scope: %{"name" => "scope"},
          start_time: @start_ns
        )
        |> bq_json()

      assert is_nil(json["end_time"])
      assert %DateTime{} = json["start_time"]
    end

    test "does not convert timestamps without both resource and scope", %{source: source} do
      for attrs <- [
            [
              scope: %{"name" => "scope"}
            ],
            [
              resource: %{"service.name" => "svc"}
            ]
          ],
          attrs = attrs ++ [start_time: @start_ns, end_time: @end_ns] do
        json = make_le(source, attrs) |> bq_json()
        # should not be converted to microseconds
        refute match?(%DateTime{}, json["start_time"])
        refute match?(%DateTime{}, json["end_time"])
      end
    end
  end

  describe "disconnect_backend_and_email" do
    setup do
      insert(:plan)

      user =
        insert(:user,
          bigquery_project_id: "my-byob-project",
          bigquery_dataset_id: "my_dataset",
          bigquery_dataset_location: "US"
        )

      source = insert(:source, user_id: user.id)

      {:ok, user: user, source: source}
    end

    test "resets BQ settings on free tier streaming error", %{user: user, source: source} do
      error_body =
        Jason.encode!(%{
          "error" => %{
            "message" =>
              "Access Denied: BigQuery BigQuery: Streaming insert is not allowed in the free tier"
          }
        })

      stub(Logflare.Google.BigQuery, :stream_batch!, fn _context, _rows ->
        {:error, %Tesla.Env{body: error_body}}
      end)

      expect(Logflare.Sources.Source.Supervisor, :reset_all_user_sources, fn _user -> :ok end)
      expect(Logflare.Mailer, :deliver, fn _email -> {:ok, %{}} end)

      context = %{
        source_token: source.token,
        user_id: user.id,
        system_source: false,
        bigquery_project_id: user.bigquery_project_id,
        bigquery_dataset_id: user.bigquery_dataset_id
      }

      log =
        capture_log([level: :warning], fn ->
          Pipeline.stream_batch(context, [build(:log_event, source: source)])
        end)

      assert log =~ "user audit: BigQuery backend auto-disconnect triggered"
      assert log =~ "user audit: BigQuery backend auto-disconnected"

      updated_user = Repo.get!(User, user.id)
      assert is_nil(updated_user.bigquery_project_id)
      assert is_nil(updated_user.bigquery_dataset_id)
      assert is_nil(updated_user.bigquery_dataset_location)
      assert updated_user.bigquery_processed_bytes_limit == 10_000_000_000
    end

    test "resets BQ settings on project not enabled error", %{user: user, source: source} do
      error_body =
        Jason.encode!(%{
          "error" => %{
            "message" => "The project my-byob-project has not enabled BigQuery."
          }
        })

      stub(Logflare.Google.BigQuery, :stream_batch!, fn _context, _rows ->
        {:error, %Tesla.Env{body: error_body}}
      end)

      expect(Logflare.Sources.Source.Supervisor, :reset_all_user_sources, fn _user -> :ok end)
      expect(Logflare.Mailer, :deliver, fn _email -> {:ok, %{}} end)

      context = %{
        source_token: source.token,
        user_id: user.id,
        system_source: false,
        bigquery_project_id: user.bigquery_project_id,
        bigquery_dataset_id: user.bigquery_dataset_id
      }

      log =
        capture_log([level: :warning], fn ->
          Pipeline.stream_batch(context, [build(:log_event, source: source)])
        end)

      assert log =~ "user audit: BigQuery backend auto-disconnect triggered"
      assert log =~ "user audit: BigQuery backend auto-disconnected"

      updated_user = Repo.get!(User, user.id)
      assert is_nil(updated_user.bigquery_project_id)
      assert is_nil(updated_user.bigquery_dataset_id)
      assert is_nil(updated_user.bigquery_dataset_location)
    end

    test "does not reset BQ settings on other errors", %{user: user, source: source} do
      error_body =
        Jason.encode!(%{
          "error" => %{"message" => "Some transient error"}
        })

      stub(Logflare.Google.BigQuery, :stream_batch!, fn _context, _rows ->
        {:error, %Tesla.Env{body: error_body}}
      end)

      context = %{
        source_token: source.token,
        user_id: user.id,
        system_source: false,
        bigquery_project_id: user.bigquery_project_id,
        bigquery_dataset_id: user.bigquery_dataset_id
      }

      capture_log([level: :warning], fn ->
        Pipeline.stream_batch(context, [])
      end)

      updated_user = Repo.get!(User, user.id)
      assert updated_user.bigquery_project_id == "my-byob-project"
      assert updated_user.bigquery_dataset_id == "my_dataset"
      assert updated_user.bigquery_dataset_location == "US"
    end
  end

  describe "benchmarks" do
    setup do
      start_supervised!(BencheeAsync.Reporter)

      GoogleApi.BigQuery.V2.Api.Tabledata
      |> stub(:bigquery_tabledata_insert_all, fn _conn,
                                                 _project_id,
                                                 _dataset_id,
                                                 _table_name,
                                                 opts ->
        :timer.sleep(10)
        rows = Map.get(opts[:body], :rows)
        BencheeAsync.Reporter.record(length(rows))
        # simulate some latency
        # :timer.sleep(100)
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user, lock_schema: true)
      args = [source: source, backend: Backends.get_default_backend(user), name: @pipeline_name]
      le = build(:log_event, source: source)

      start_supervised!(
        {AdaptorSupervisor,
         {source, %Backend{type: :bigquery, config: %{project_id: nil, dataset_id: nil}}}}
      )

      batch =
        for _i <- 1..250 do
          %Broadway.Message{
            data: le,
            acknowledger: {__MODULE__, :ack_id, :ack_data}
          }
        end

      [batch: batch, args: args]
    end

    for {processors, batchers} <- [
          # {4, 4}, #264k, 33k/proc
          # {4, 6}, #368k, 36.8k/proc
          # 472k, 39k/proc
          # {4, 8},
          # 559k, 39k/proc
          # {4, 10},
          # {4, 12},
          # {4, 14},
          # 527.75k
          {4, 16},
          # {6, 6},
          # {6, 8},
          # {6, 10},
          # {6, 12},
          # {6, 14},
          # {6, 16},
          # {8, 8},
          # 515.25k-539.00k
          {8, 12},
          # 696.75k-778.75k
          {8, 16}
          # {12, 12}, #544.50
          # {12, 16}, #855.75k
        ] do
      @tag :benchmark
      test "#{processors}-#{batchers}", %{args: args, batch: batch, test: name} do
        start_supervised!(%{
          id: :something,
          start:
            {Pipeline, :start_link,
             [
               args,
               [
                 processors: [default: [concurrency: unquote(processors)]],
                 batchers: [
                   bq: [
                     concurrency: unquote(batchers),
                     batch_size: 250,
                     batch_timeout: 1_500
                   ]
                 ]
               ]
             ]}
        })

        run_pipeline_benchmark(name, batch)
      end
    end
  end

  describe "handle_batch/4" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user_id: user.id)

      context = %{
        source_id: source.id,
        source_token: source.token,
        backend_id: nil,
        bigquery_project_id: nil,
        bigquery_dataset_id: nil,
        user_id: user.id,
        system_source: false
      }

      batch_info = %Broadway.BatchInfo{batcher: :bq, batch_key: :bq, size: 1, trigger: :flush}

      {:ok, source: source, context: context, batch_info: batch_info}
    end

    defp setup_queue(source, events) do
      sid_bid_pid = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(sid_bid_pid)
      IngestEventQueue.add_to_table(sid_bid_pid, events)
      {:ok, pointers, tid} = IngestEventQueue.pop_pending_pointers(sid_bid_pid, length(events))

      messages =
        Enum.map(pointers, fn pointer ->
          %Message{data: pointer, acknowledger: {Pipeline, :ack_id, :ack_data}}
        end)

      {messages, tid}
    end

    defp attach_ingest_handler do
      test_pid = self()
      handler = "test-ingest-#{inspect(make_ref())}"

      :telemetry.attach(
        handler,
        [:logflare, :backends, :ingest],
        fn _event, measurements, metadata, _ ->
          send(test_pid, {:ingest, measurements, metadata})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)
    end

    defp bq_context(source) do
      %{
        source_id: source.id,
        source_token: source.token,
        backend_id: nil,
        bigquery_project_id: nil,
        bigquery_dataset_id: nil,
        user_id: source.user_id,
        system_source: false
      }
    end

    test "passes the pointer through unchanged, with correct size", %{
      source: source,
      context: context,
      batch_info: batch_info
    } do
      stub(Logflare.Google.BigQuery, :stream_batch!, fn _ctx, _rows ->
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      le = build(:log_event, source: source)
      {[message], _queue_tid} = setup_queue(source, [le])
      pointer = message.data

      [result] = Pipeline.handle_batch(:bq, [message], batch_info, context)

      assert result.data == pointer
      assert %LogEventPointer{id: id, size: size} = pointer
      assert id == le.id
      assert is_integer(size) and size > 0
    end

    test "bumps the BQ-specific schema-check rate by the batch size, not per event", %{
      source: source,
      context: context
    } do
      stub(Logflare.Google.BigQuery, :stream_batch!, fn _ctx, _rows ->
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      events = for _ <- 1..5, do: build(:log_event, source: source)
      {messages, _queue_tid} = setup_queue(source, events)
      batch_info = %Broadway.BatchInfo{batcher: :bq, batch_key: :bq, size: 5, trigger: :flush}

      assert RateSampler.rate({source.token, :bq_schema_check}) == 0.0

      Pipeline.handle_batch(:bq, messages, batch_info, context)

      assert RateSampler.rate({source.token, :bq_schema_check}) > 0.0
    end

    test "excludes missing IDs and emits telemetry", %{
      source: source,
      context: context,
      batch_info: batch_info
    } do
      stub(Logflare.Google.BigQuery, :stream_batch!, fn _ctx, _rows ->
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      le = build(:log_event, source: source)
      {[message], _queue_tid} = setup_queue(source, [le])
      pointer = message.data

      # Delete the event from the generation store so the id cannot be resolved
      :ets.delete(pointer.tid, pointer.gen_event_id)

      ref = make_ref()

      :telemetry.attach(
        "test-missing-#{inspect(ref)}",
        [:logflare, :ingest_event_queue, :missing_ids],
        fn _event, %{count: n}, _meta, pid -> send(pid, {:missing, n}) end,
        self()
      )

      [result_msg] = Pipeline.handle_batch(:bq, [message], batch_info, context)

      # Missing message is returned as failed (not dropped) so Broadway can ack it
      assert {:failed, "missing from ETS"} = result_msg.status
      assert result_msg.data == pointer
      assert_receive {:missing, 1}

      :telemetry.detach("test-missing-#{inspect(ref)}")
    end

    test "sends all events in a single stream_batch! call when under size limit", %{
      source: source,
      context: context,
      batch_info: batch_info
    } do
      les = for _ <- 1..3, do: build(:log_event, source: source)
      {messages, _tid} = setup_queue(source, les)

      expect(Logflare.Google.BigQuery, :stream_batch!, 1, fn _ctx, rows ->
        assert length(rows) == 3
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      Pipeline.handle_batch(:bq, messages, batch_info, context)
    end

    test "calls stream_batch! with resolved log events", %{
      source: source,
      context: context,
      batch_info: batch_info
    } do
      le = build(:log_event, source: source)
      {messages, _tid} = setup_queue(source, [le])

      expect(Logflare.Google.BigQuery, :stream_batch!, 1, fn _ctx, rows ->
        ids = Enum.map(rows, & &1.insertId)
        assert le.id in ids
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      Pipeline.handle_batch(:bq, messages, batch_info, context)
    end

    test "calls insert_log_events_via_storage_write_api on storage write path", %{
      source: source,
      batch_info: batch_info
    } do
      source = insert(:source, user_id: source.user_id, bq_storage_write_api: true)

      context = %{
        source_id: source.id,
        source_token: source.token,
        backend_id: nil,
        bigquery_project_id: nil,
        bigquery_dataset_id: nil,
        user_id: source.user_id,
        system_source: false
      }

      le = build(:log_event, source: source)
      {messages, _tid} = setup_queue(source, [le])

      expect(BigQueryAdaptor, :insert_log_events_via_storage_write_api, 1, fn log_events, _opts ->
        ids = Enum.map(log_events, & &1.id)
        assert le.id in ids
        :ok
      end)

      Pipeline.handle_batch(:bq, messages, batch_info, context)
    end

    test "uses storage write api when the column is nil and the flag is enabled", %{
      source: source,
      batch_info: batch_info
    } do
      source = insert(:source, user_id: source.user_id, bq_storage_write_api: nil)
      context = handle_batch_context(source)
      rollout_identifier = to_string(source.id)

      stub(Logflare.Utils, :flag, fn
        "BigqueryStorageWriteApi", ^rollout_identifier -> true
        _feature, _identifier -> false
      end)

      le = build(:log_event, source: source)
      {messages, _tid} = setup_queue(source, [le])

      expect(BigQueryAdaptor, :insert_log_events_via_storage_write_api, 1, fn _log_events,
                                                                              _opts ->
        :ok
      end)

      event = [:logflare, :backends, :pipeline, :handle_batch]
      ref = :telemetry_test.attach_event_handlers(self(), [event])
      on_exit(fn -> :telemetry.detach(ref) end)

      Pipeline.handle_batch(:bq, messages, batch_info, context)

      assert_received {^event, ^ref, _measurements,
                       %{insert_method: :bq_storage_write, insert_method_source: :flag}}
    end

    test "a raising flag lookup falls back to streaming inserts", %{
      source: source,
      batch_info: batch_info
    } do
      source = insert(:source, user_id: source.user_id, bq_storage_write_api: nil)
      context = handle_batch_context(source)

      stub(Logflare.Utils, :flag, fn
        "BigqueryStorageWriteApi", _identifier -> raise "configcat is down"
        _feature, _identifier -> false
      end)

      le = build(:log_event, source: source)
      {messages, _tid} = setup_queue(source, [le])

      reject(&BigQueryAdaptor.insert_log_events_via_storage_write_api/2)

      expect(Logflare.Google.BigQuery, :stream_batch!, 1, fn _ctx, _rows ->
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      log = capture_log(fn -> Pipeline.handle_batch(:bq, messages, batch_info, context) end)

      assert log =~ "BigqueryStorageWriteApi flag lookup failed"
    end

    test "column set to false forces streaming inserts even when the flag is enabled", %{
      source: source,
      batch_info: batch_info
    } do
      source = insert(:source, user_id: source.user_id, bq_storage_write_api: false)
      context = handle_batch_context(source)

      stub(Logflare.Utils, :flag, fn
        "BigqueryStorageWriteApi", _identifier -> true
        _feature, _identifier -> false
      end)

      le = build(:log_event, source: source)
      {messages, _tid} = setup_queue(source, [le])

      reject(&BigQueryAdaptor.insert_log_events_via_storage_write_api/2)

      expect(Logflare.Google.BigQuery, :stream_batch!, 1, fn _ctx, _rows ->
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      event = [:logflare, :backends, :pipeline, :handle_batch]
      ref = :telemetry_test.attach_event_handlers(self(), [event])
      on_exit(fn -> :telemetry.detach(ref) end)

      Pipeline.handle_batch(:bq, messages, batch_info, context)

      assert_received {^event, ^ref, _measurements,
                       %{insert_method: :bq_streaming_insert, insert_method_source: :column}}
    end

    defp handle_batch_context(source) do
      %{
        source_id: source.id,
        source_token: source.token,
        backend_id: nil,
        bigquery_project_id: nil,
        bigquery_dataset_id: nil,
        user_id: source.user_id,
        system_source: false
      }
    end
  end

  describe "process_data/3" do
    setup do
      insert(:plan)
      user = insert(:user)
      [user: user, context: %{backend_id: nil}]
    end

    test "skips schema update when the passed source has lock_schema set", %{
      user: user,
      context: context
    } do
      source = insert(:source, user_id: user.id, lock_schema: true)
      le = build(:log_event, source: source)

      # the lock decision must come from the threaded source, not a per-event re-fetch
      reject(&Schema.update/3)

      assert ^le = Pipeline.process_data(le, context, source)
    end

    test "runs schema update using the passed source when not locked", %{
      user: user,
      context: context
    } do
      source = insert(:source, user_id: user.id, lock_schema: false)
      le = build(:log_event, source: source)
      test_pid = self()

      expect(Schema, :update, fn _via, ^le, ^source ->
        send(test_pid, :schema_updated)
        :ok
      end)

      SchemaMetrics.reset()
      handler_id = "pipeline-schema-sample-#{System.unique_integer()}"

      :telemetry.attach(
        handler_id,
        [:logflare, :bigquery, :schema, :report],
        fn _, counts, _, pid ->
          send(pid, {:sample_counts, counts})
        end,
        self()
      )

      on_exit(fn -> :telemetry.detach(handler_id) end)

      assert ^le = Pipeline.process_data(le, context, source)
      assert_received :schema_updated
      assert :ok = SchemaMetrics.report()
      assert_receive {:sample_counts, %{samples_selected: 1, samples_selected_zero_rate: 1}}
    end

    test "caps pending sampled updates across processor calls", %{
      user: user,
      context: context
    } do
      source = insert(:source, user_id: user.id, lock_schema: false)
      schema_name = Backends.via_source(source, {Schema, nil})

      schema_pid =
        start_supervised!(
          {Schema,
           [
             source: source,
             max_pending_samples: 1,
             plan: %{limit_source_fields_limit: 500},
             bigquery_project_id: "some-id",
             bigquery_dataset_id: "some-id",
             name: schema_name
           ]}
        )

      :ok = :sys.suspend(schema_pid)
      on_exit(fn -> if Process.alive?(schema_pid), do: :sys.resume(schema_pid) end)

      le = build(:log_event, source: source)

      le =
        %{le | body: %{"event_message" => "test", "id" => le.id, "timestamp" => 0}}

      assert ^le = Pipeline.process_data(le, context, source)
      assert ^le = Pipeline.process_data(le, context, source)

      {:via, Registry, {registry, key}} = schema_name
      assert [{^schema_pid, {:schema_admission, counter, 1}}] = Registry.lookup(registry, key)
      assert Schema.pending_update_slots(counter) == 1
      assert {:message_queue_len, 1} = Process.info(schema_pid, :message_queue_len)
    end

    test "does not crash when the passed source is nil", %{context: context} do
      le = build(:log_event)
      reject(&Schema.update/3)

      assert ^le = Pipeline.process_data(le, context, nil)
    end

    test "always runs the schema update when the source has no schema yet, regardless of rate",
         %{user: user, context: context} do
      source = insert(:source, user_id: user.id, lock_schema: false)
      le = build(:log_event, source: source)
      test_pid = self()

      RateSampler.bump({source.token, :bq_schema_check}, 100_000)

      expect(Schema, :update, fn _via, ^le, ^source ->
        send(test_pid, :schema_updated)
        :ok
      end)

      assert ^le = Pipeline.process_data(le, context, source)
      assert_received :schema_updated
    end

    test "samples against the BQ-specific rate once a schema exists, not the dispatch rate", %{
      user: user,
      context: context
    } do
      source = insert(:source, user_id: user.id, lock_schema: false)
      insert(:source_schema, source: source)
      le = build(:log_event, source: source)
      test_pid = self()

      RateSampler.bump(source.token, 100_000)

      expect(Schema, :update, fn _via, ^le, ^source ->
        send(test_pid, :schema_updated)
        :ok
      end)

      assert ^le = Pipeline.process_data(le, context, source)
      assert_received :schema_updated
    end

    test "a high BQ processing rate suppresses most schema checks once a schema exists", %{
      user: user,
      context: context
    } do
      source = insert(:source, user_id: user.id, lock_schema: false)
      insert(:source_schema, source: source)
      test_pid = self()

      RateSampler.bump({source.token, :bq_schema_check}, 100_000)
      stub(Schema, :update, fn _via, _le, _source -> send(test_pid, :schema_updated) end)

      for _ <- 1..200 do
        le = build(:log_event, source: source)
        Pipeline.process_data(le, context, source)
      end

      updated_count =
        Enum.count(1..200, fn _ ->
          receive do
            :schema_updated -> true
          after
            0 -> false
          end
        end)

      assert updated_count < 20,
             "expected sampling to suppress most checks, got #{updated_count}/200"
    end
  end

  defp build_ack_messages(ack_ref, generation_tid, in_flight_refs) do
    in_flight_refs
    |> Enum.with_index()
    |> Enum.map(fn {in_flight_ref, index} ->
      pointer = %LogEventPointer{
        id: index,
        tid: generation_tid,
        gen_event_id: make_ref(),
        queue_tid: generation_tid,
        size: 1,
        retries: 0,
        event_type: :log,
        day_bucket: 0
      }

      %Message{
        data: pointer,
        acknowledger: {Pipeline, ack_ref, %{in_flight_ref: in_flight_ref}}
      }
    end)
  end

  defp run_pipeline_benchmark(name, batch) do
    BencheeAsync.run(
      %{
        inspect(name) => fn ->
          Broadway.push_messages(@pipeline_name, batch)
        end
      },
      time: 3,
      warmup: 1,
      print: [configuration: false],
      # use extended_statistics to view units of work done
      formatters: [{Benchee.Formatters.Console, extended_statistics: true}]
    )

    :timer.sleep(1000)
  end

  def ack(_ack_ref, _successful, _failed) do
  end
end
