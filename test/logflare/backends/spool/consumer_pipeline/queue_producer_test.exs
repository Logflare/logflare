defmodule Logflare.Backends.Spool.ConsumerPipeline.QueueProducerTest do
  use ExUnit.Case, async: false

  import Mimic

  alias Broadway.Message
  alias Logflare.Backends
  alias Logflare.Backends.ConsolidatedSupWorker
  alias Logflare.Backends.Spool.ConsumerPipeline
  alias Logflare.Backends.Spool.ConsumerPipeline.QueueProducer
  alias Logflare.Backends.Spool.Encoder
  alias Logflare.Backends.Spool.MemoryMonitor
  alias Logflare.Backends.Spool.Queue.PubSub, as: QueueMod
  alias Logflare.Backends.Spool.SpoolAck
  alias Logflare.Backends.Spool.Storage.GCS, as: StorageMod
  alias Logflare.KeyValues.CacheWarmer
  alias Logflare.Readiness
  alias Logflare.Repo
  alias Logflare.TestUtils

  setup :set_mimic_global

  setup context do
    unless context[:metadata_probe], do: stub(Repo, :metadata_pools_available?, fn _ -> true end)
    stub(CacheWarmer, :ready?, fn -> true end)

    original = Application.get_env(:logflare, :spool)

    on_exit(fn ->
      if original do
        Application.put_env(:logflare, :spool, original)
      else
        Application.delete_env(:logflare, :spool)
      end
    end)

    # MemoryMonitor publishes stats through a node-global named ETS table.
    # Start a fresh, explicitly non-throttled monitor for every test so the
    # queue producer has a known baseline; throttled!/0 overrides it as needed.
    Application.put_env(:logflare, :spool,
      spool_memory_limit_percent: 1.0,
      spool_max_ets_percent: 1.0
    )

    start_supervised!(MemoryMonitor)
    :sys.get_state(MemoryMonitor)

    :ok
  end

  defp start_producer(opts \\ []) do
    defaults = [
      queue_url: "projects/p/subscriptions/s",
      bucket: "test-bucket",
      storage_mod: StorageMod,
      queue_mod: QueueMod
    ]

    start_supervised!({QueueProducer, Keyword.merge(defaults, opts)})
  end

  defp queue_message(handle, file_key) do
    %{id: handle, body: Jason.encode!(%{"file_key" => file_key})}
  end

  defp etf_body(records), do: :erlang.term_to_binary(records)

  # A spool file is one or more length+CRC32-framed segments (see
  # DurableBuffer.WAL), each prefixed with a 4-byte event-count header (see
  # Encoder) before framing — this wraps a plain, uncompressed etf body as
  # the single-segment file most tests below need. The count value itself
  # doesn't matter to these tests, so it's a fixed placeholder. The one
  # compressed-content test builds its frame explicitly instead, since
  # compression has to happen before framing, not after.
  defp encode_segment(payload) do
    {iodata, _size} = DurableBuffer.WAL.encode(<<0::32-big, payload::binary>>)
    IO.iodata_to_binary(iodata)
  end

  defp framed_etf_body(records), do: encode_segment(etf_body(records))

  # Frames each segment, concatenates them, then compresses the whole thing once.
  defp compressed_file_body(segment_bodies) do
    segment_bodies
    |> Enum.map(&encode_segment/1)
    |> IO.iodata_to_binary()
    |> Encoder.compress_binary()
  end

  # Flips a bit in a frame's CRC so it fails validation without changing its length.
  defp corrupt_crc(<<len::32-big, crc::32-big, payload::binary>>) do
    <<len::32-big, Bitwise.bxor(crc, 1)::32-big, payload::binary>>
  end

  # This producer emits one raw, still-encoded segment per Broadway item —
  # content parsing (binary_to_term) now happens downstream in
  # ConsumerPipeline.handle_message/3 — so tests that care about a file's
  # actual contents decode the emitted segments themselves.
  defp segment_records(%{segment: segment}), do: :erlang.binary_to_term(segment)

  defp emitted_ids(events) do
    events
    |> Enum.flat_map(&segment_records/1)
    |> Enum.map(& &1["id"])
  end

  # Cross-process mutable queue: both the producer and its background
  # prefetch Task call queue_mod.receive concurrently.
  defp stub_queue(messages) do
    {:ok, agent} = Agent.start_link(fn -> messages end)

    stub(QueueMod, :receive, fn _url, _opts ->
      Agent.get_and_update(agent, fn
        [] -> {{:ok, []}, []}
        [msg | rest] -> {{:ok, [msg]}, rest}
      end)
    end)

    agent
  end

  defp stub_ack_nack(test_pid) do
    stub(QueueMod, :ack, fn _url, handle ->
      send(test_pid, {:acked, handle})
      :ok
    end)

    stub(QueueMod, :nack, fn _url, handle ->
      send(test_pid, {:nacked, handle})
      :ok
    end)
  end

  # Confirms the producer registered `handle` and bumped it once per segment
  # (defaults to 1, the common single-segment case).
  defp assert_spool_ack_registered(handle, segment_count \\ 1) do
    assert {:ok,
            %{
              count: ^segment_count,
              queue_mod: QueueMod,
              queue_url: "projects/p/subscriptions/s",
              object: {StorageMod, _bucket, _file_key}
            }} = SpoolAck.lookup(handle)
  end

  # contents: %{file_key => body} | %{file_key => :raise} | %{file_key => {:error, reason}}
  # `:raise` simulates a crashing download (e.g. an uncaught exception during
  # a prefetch) — safe_fetch_next's rescue always loses the queue handle for
  # these, so they never reach the nack/no-handle branch with a real handle.
  # `{:error, reason}` simulates a normal (non-crashing) failed download —
  # this is the only path that preserves the handle for nack telemetry.
  defp stub_storage(contents) do
    stub(StorageMod, :get, fn _bucket, key ->
      case Map.fetch(contents, key) do
        {:ok, :raise} -> raise "boom: #{key}"
        {:ok, {:error, _reason} = error} -> error
        {:ok, body} -> {:ok, body}
        :error -> {:error, :not_found}
      end
    end)
  end

  # MemoryMonitor is a shared, globally-named singleton — the file's own
  # `setup` block already starts one instance per test (non-throttled by
  # default). These helpers mutate config and wait for THAT SAME instance's
  # own ~1s refresh timer to pick up the change; they must not try to start
  # a second one (would fail with {:already_started, _}).
  defp throttled! do
    Application.put_env(:logflare, :spool,
      spool_memory_limit_percent: 0.0,
      spool_max_ets_percent: 0.0
    )

    TestUtils.send_and_wait_for_handling(MemoryMonitor, :refresh)
    assert MemoryMonitor.throttled?() == true
  end

  defp not_throttled! do
    Application.put_env(:logflare, :spool,
      spool_memory_limit_percent: 1.0,
      spool_max_ets_percent: 1.0
    )

    TestUtils.send_and_wait_for_handling(MemoryMonitor, :refresh)
    assert MemoryMonitor.throttled?() == false
  end

  defp count_messages_within(tag, total_ms) do
    deadline = System.monotonic_time(:millisecond) + total_ms
    do_count_messages(tag, deadline, 0)
  end

  defp do_count_messages(tag, deadline, acc) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      acc
    else
      receive do
        ^tag -> do_count_messages(tag, deadline, acc + 1)
      after
        remaining -> acc
      end
    end
  end

  describe "happy path" do
    test "registers the spool object so SpoolAck can delete it after the final ack" do
      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/a.v3.etf")])
      stub_storage(%{"0/a.v3.etf" => framed_etf_body([%{"id" => "e1"}])})

      pid = start_producer()
      GenStage.stream([{pid, max_demand: 10}]) |> Enum.take(1)

      assert {:ok,
              %{count: _count, queue_mod: QueueMod, object: {StorageMod, bucket, "0/a.v3.etf"}}} =
               SpoolAck.lookup("h1")

      assert is_binary(bucket)
    end

    test "streams segments from a file, registers the handle with SpoolAck, and never acks it directly" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :queue, :receive])
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :storage, :get])

      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/a.v3.etf")])
      stub_storage(%{"0/a.v3.etf" => framed_etf_body([%{"id" => "e1"}, %{"id" => "e2"}])})

      pid = start_producer()

      # One framed segment holding both records — the producer emits it raw,
      # as a single Broadway item, without parsing it.
      events =
        GenStage.stream([{pid, max_demand: 10}])
        |> Enum.take(1)

      assert emitted_ids(events) == ["e1", "e2"]

      # Draining every segment is no longer this producer's cue to ack —
      # SpoolAck owns that now, once real processing completes (see its own
      # test suite). This producer's only remaining job is registering the
      # handle so SpoolAck knows how to ack it later.
      refute_receive {:acked, "h1"}, 300
      assert_spool_ack_registered("h1")

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :queue, :receive],
                      %{count: 1}, %{result: :ok}}

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :storage, :get],
                      %{bytes: bytes, segment_count: 1}, %{result: :ok}}

      assert bytes > 0
    end

    test "streams segments from a zstd-compressed .etf.zst file" do
      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/a.v3.etf.zst")])

      body = compressed_file_body([etf_body([%{"id" => "e1"}, %{"id" => "e2"}])])
      stub_storage(%{"0/a.v3.etf.zst" => body})

      pid = start_producer()

      events =
        GenStage.stream([{pid, max_demand: 10}])
        |> Enum.take(1)

      assert emitted_ids(events) == ["e1", "e2"]
      refute_receive {:acked, "h1"}, 300
      assert_spool_ack_registered("h1")
    end

    test "emits one Broadway item per segment" do
      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/a.v3.etf")])

      body =
        [
          :erlang.term_to_binary([%{"id" => "e1"}]),
          :erlang.term_to_binary([%{"id" => "e2"}, %{"id" => "e3"}])
        ]
        |> Enum.map(&encode_segment/1)
        |> IO.iodata_to_binary()

      stub_storage(%{"0/a.v3.etf" => body})

      pid = start_producer()

      events =
        GenStage.stream([{pid, max_demand: 10}])
        |> Enum.take(2)

      assert emitted_ids(events) == ["e1", "e2", "e3"]
      refute_receive {:acked, "h1"}, 300
      assert_spool_ack_registered("h1", 2)
    end

    test "streams every segment from a file with multiple raw segments compressed once as a whole (group commit)" do
      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/a.v3.etf.zst")])

      segment_1 = etf_body([%{"id" => "e1"}, %{"id" => "e2"}])
      segment_2 = etf_body([%{"id" => "e3"}])
      segment_3 = etf_body([%{"id" => "e4"}, %{"id" => "e5"}, %{"id" => "e6"}])

      body = compressed_file_body([segment_1, segment_2, segment_3])

      stub_storage(%{"0/a.v3.etf.zst" => body})

      pid = start_producer()

      events =
        GenStage.stream([{pid, max_demand: 10}])
        |> Enum.take(3)

      assert emitted_ids(events) == ["e1", "e2", "e3", "e4", "e5", "e6"]
      refute_receive {:acked, "h1"}, 300
      assert_spool_ack_registered("h1", 3)
    end

    test "streams every segment from a file with multiple uncompressed segments (group commit)" do
      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/a.v3.etf")])

      body =
        [
          etf_body([%{"id" => "e1"}]),
          etf_body([%{"id" => "e2"}, %{"id" => "e3"}])
        ]
        |> Enum.map(&encode_segment/1)
        |> IO.iodata_to_binary()

      stub_storage(%{"0/a.v3.etf" => body})

      pid = start_producer()

      events =
        GenStage.stream([{pid, max_demand: 10}])
        |> Enum.take(2)

      assert emitted_ids(events) == ["e1", "e2", "e3"]
      refute_receive {:acked, "h1"}, 300
      assert_spool_ack_registered("h1", 2)
    end
  end

  describe "legacy (pre-versioning) file handling" do
    # Legacy decoding (a file with no ".vN." tag at all, from the
    # pre-framing main-branch producer) has been removed — no code path
    # attempts to decode one anymore. This confirms a legacy-tagged key now
    # takes the same route as a not-yet-understood future version: nacked
    # (redelivered) rather than decoded or dropped.
    test "a legacy (unversioned) file_key is nacked as unsupported, not decoded" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :queue, :nack])
      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/legacy.etf")])
      stub_storage(%{"0/legacy.etf" => etf_body([%{"id" => "e1"}])})

      pid = start_producer()
      Task.async(fn -> GenStage.stream([{pid, max_demand: 1}]) |> Enum.take(1) end)

      assert_receive {:nacked, "h1"}, 2000
      refute_receive {:acked, "h1"}

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :queue, :nack], %{},
                      %{reason: :unsupported_version}}
    end
  end

  describe "throttling (memory pressure)" do
    test "schedules a fallback poll instead of dropping the trigger when throttled" do
      throttled!()
      stub_queue([])

      pid = start_producer()
      Task.async(fn -> GenStage.stream([{pid, max_demand: 1}]) |> Enum.take(1) end)

      TestUtils.retry_assert(fn ->
        poll_timer = :sys.get_state(pid).state.poll_timer
        refute is_nil(poll_timer)
        assert Process.read_timer(poll_timer)
      end)
    end

    test "recovers automatically once memory pressure drops, without any new demand arriving" do
      throttled!()

      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/a.v3.etf")])
      stub_storage(%{"0/a.v3.etf" => framed_etf_body([%{"id" => "e1"}])})

      pid = start_producer()

      # Subscribes once and sends its one-time demand — no further demand will
      # ever be sent, so recovery must come entirely from the producer's own
      # internal retry, not from an externally-triggered handle_demand call.
      task = Task.async(fn -> GenStage.stream([{pid, max_demand: 10}]) |> Enum.take(1) end)

      refute Task.yield(task, 200)

      not_throttled!()

      assert {:ok, [_segment] = events} = Task.yield(task, 2000)
      assert emitted_ids(events) == ["e1"]
    end
  end

  describe "throttling (consumer backlog)" do
    test "schedules a fallback poll instead of dropping the trigger when consumer_throttled" do
      stub(MemoryMonitor, :consumer_throttled?, fn -> true end)
      stub_queue([])

      pid = start_producer()
      Task.async(fn -> GenStage.stream([{pid, max_demand: 1}]) |> Enum.take(1) end)

      TestUtils.retry_assert(fn ->
        poll_timer = :sys.get_state(pid).state.poll_timer
        refute is_nil(poll_timer)
        assert Process.read_timer(poll_timer)
      end)
    end

    test "recovers automatically once consumer backlog clears, without any new demand arriving" do
      stub(MemoryMonitor, :consumer_throttled?, fn -> true end)

      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/a.v3.etf")])
      stub_storage(%{"0/a.v3.etf" => framed_etf_body([%{"id" => "e1"}])})

      pid = start_producer()

      # Subscribes once and sends its one-time demand — no further demand will
      # ever be sent, so recovery must come entirely from the producer's own
      # internal retry, not from an externally-triggered handle_demand call.
      task = Task.async(fn -> GenStage.stream([{pid, max_demand: 10}]) |> Enum.take(1) end)

      refute Task.yield(task, 200)

      stub(MemoryMonitor, :consumer_throttled?, fn -> false end)

      assert {:ok, [_segment] = events} = Task.yield(task, 2000)
      assert emitted_ids(events) == ["e1"]
    end
  end

  describe "consolidated pipeline admission" do
    test "does not receive until the consolidated pipelines have been started" do
      test_pid = self()
      {:ok, ready} = Agent.start_link(fn -> false end)

      stub(ConsolidatedSupWorker, :ready?, fn ->
        send(test_pid, :readiness_checked)
        Agent.get(ready, & &1)
      end)

      listen_for_receives()

      # Two checks prove that the producer keeps polling rather than giving up.
      assert_receive :readiness_checked, 1_000
      assert_receive :readiness_checked, 2_000
      refute_received :queue_received

      Agent.update(ready, fn _ -> true end)
      assert_receive :queue_received, 3_000
    end
  end

  describe "key-value cache admission" do
    test "does not receive until the key-value cache is ready" do
      test_pid = self()
      {:ok, ready} = Agent.start_link(fn -> false end)

      stub(CacheWarmer, :ready?, fn ->
        send(test_pid, :readiness_checked)
        Agent.get(ready, & &1)
      end)

      listen_for_receives()

      assert_receive :readiness_checked, 1_000
      assert_receive :readiness_checked, 2_000
      refute_received :queue_received

      Agent.update(ready, fn _ -> true end)
      assert_receive :queue_received, 3_000
    end

    test "a ready key-value cache does not bypass the consolidated pipeline check" do
      test_pid = self()

      stub(ConsolidatedSupWorker, :ready?, fn ->
        send(test_pid, :readiness_checked)
        false
      end)

      listen_for_receives()

      assert_receive :readiness_checked, 1_000
      assert_receive :readiness_checked, 2_000
      refute_received :queue_received
    end
  end

  describe "metadata admission" do
    @describetag :metadata_probe

    test "does not receive at startup until both primary and replica pools are available" do
      replicas = Application.fetch_env!(:logflare, :read_replicas)
      on_exit(fn -> Application.put_env(:logflare, :read_replicas, replicas) end)
      Application.put_env(:logflare, :read_replicas, [:spool_test_replica])
      test_pid = self()
      {:ok, replica_available} = Agent.start_link(fn -> false end)

      stub(Repo, :query, fn "SELECT 1", [], _opts ->
        pool = Repo.get_dynamic_repo()
        send(test_pid, {:probe, pool})

        if pool == Repo or Agent.get(replica_available, & &1),
          do: {:ok, :probe},
          else: {:error, :down}
      end)

      stub(QueueMod, :receive, fn _url, _opts ->
        send(test_pid, :queue_received)
        {:ok, []}
      end)

      start_producer() |> poll_with_demand()

      assert_receive {:probe, Repo}, 1_000
      assert_receive {:probe, :spool_test_replica}, 1_000
      refute_receive :queue_received

      Agent.update(replica_available, fn _ -> true end)
      assert_receive :queue_received, 3_000
    end

    test "a newer failure invalidates a successful probe, even during a blocked backlog scan" do
      test_pid = self()

      stub(Repo, :metadata_pools_available?, fn _timeout ->
        send(test_pid, {:probe_started, self()})

        receive do
          :return_success -> true
        end
      end)

      stub(Backends, :any_ingest_queue_over_limit?, fn _source_id ->
        send(test_pid, {:backlog_scan, self()})

        receive do
          :release_backlog_scan -> false
        end
      end)

      MemoryMonitor.register_source(123)
      send(MemoryMonitor, :refresh)
      assert_receive {:backlog_scan, scanner}

      try do
        producer = listen_for_receives()
        assert_receive {:probe_started, first}, 1_000
        QueueProducer.require_probe(:sys.get_state(producer).state.in_flight_ref)
        send(first, :return_success)

        assert_receive {:probe_started, second}, 2_000
        refute_received :queue_received
        send(second, :return_success)
        assert_receive :queue_received, 1_000
      after
        stub(Backends, :any_ingest_queue_over_limit?, fn _id -> false end)
        send(scanner, :release_backlog_scan)
        :sys.get_state(scanner)
      end
    end

    test "kills a stalled checkout and retries without fresh demand" do
      test_pid = self()

      stub(Repo, :metadata_pools_available?, fn _timeout ->
        send(test_pid, {:blocked, self()})

        receive do
          :never -> true
        end
      end)

      listen_for_receives()
      assert_receive {:blocked, task}, 1_000
      monitor = Process.monitor(task)
      stub(Repo, :metadata_pools_available?, fn _timeout -> true end)
      assert_receive {:DOWN, ^monitor, :process, ^task, :killed}, 2_000
      assert_receive :queue_received, 2_000
    end

    test "checks once on startup, then only after failure" do
      test_pid = self()

      stub(Repo, :metadata_pools_available?, fn _timeout ->
        send(test_pid, :probed)
        true
      end)

      producer = listen_for_receives()
      assert_receive :probed, 1_000
      assert_receive :queue_received, 1_000
      assert_receive :queue_received, 2_000
      refute_received :probed
      ref = :sys.get_state(producer).state.in_flight_ref

      failed = %Message{
        data: [],
        acknowledger: {ConsumerPipeline, :noop, %{in_flight_ref: ref}},
        status: {:failed, :dispatch_error}
      }

      ConsumerPipeline.ack(:noop, [], [failed])
      assert_receive :probed, 2_000
      assert_receive :queue_received, 1_000
    end
  end

  defp listen_for_receives do
    test_pid = self()

    stub(QueueMod, :receive, fn _url, _opts ->
      send(test_pid, :queue_received)
      {:ok, []}
    end)

    start_producer() |> poll_with_demand()
  end

  # A poll that runs before any demand arrives does nothing, and the next one is a full
  # interval away. Messages from one process arrive in order, so subscribing and asking
  # from here guarantees that this poll sees the demand.
  defp poll_with_demand(producer) do
    from = {self(), make_ref()}
    send(producer, {:"$gen_producer", from, {:subscribe, nil, [max_demand: 1]}})
    send(producer, {:"$gen_producer", from, {:ask, 1}})
    send(producer, :poll)
    producer
  end

  describe "source registration" do
    # MemoryMonitor.register_source/1 is no longer called from this producer at
    # all — it can't be, since nothing here parses a segment to find a
    # source_id anymore. Registration moved to
    # ConsumerPipeline.handle_message/3 (covered in consumer_pipeline_test.exs);
    # this just pins down that the producer stays out of it.
    test "the producer never registers sources itself — that moved downstream with parsing" do
      test_pid = self()
      stub(MemoryMonitor, :register_source, fn sid -> send(test_pid, {:registered, sid}) end)

      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/a.v3.etf")])

      stub_storage(%{
        "0/a.v3.etf" =>
          framed_etf_body([
            %{"id" => "e1", "source_id" => 1},
            %{"id" => "e2", "source_id" => 2}
          ])
      })

      pid = start_producer()

      events =
        GenStage.stream([{pid, max_demand: 10}])
        |> Enum.take(1)

      assert emitted_ids(events) == ["e1", "e2"]
      refute_receive {:registered, _}
    end
  end

  describe "max_in_flight byte budget" do
    test "emits the first oversized segment (so it can never wedge the producer), then holds back the rest until in-flight capacity frees up" do
      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/a.v3.etf")])

      # Three segments, each individually larger than the 1-byte budget below.
      body =
        [
          etf_body([%{"id" => "e1"}]),
          etf_body([%{"id" => "e2"}]),
          etf_body([%{"id" => "e3"}])
        ]
        |> Enum.map(&encode_segment/1)
        |> IO.iodata_to_binary()

      stub_storage(%{"0/a.v3.etf" => body})

      pid = start_producer(max_in_flight: 1)

      [first] = GenStage.stream([{pid, max_demand: 10}]) |> Enum.take(1)
      assert emitted_ids([first]) == ["e1"]

      # Nothing decrements the in-flight counter yet (GenStage.stream/1 isn't
      # this pipeline's real Acknowledger), so the budget stays fully spent —
      # the remaining segments must not be emitted, and the file must not be
      # acked as exhausted, however many poll cycles pass.
      refute_receive {:acked, "h1"}, 300

      # Freeing capacity (simulating what the real Acknowledger does) lets
      # exactly one more segment through — that segment alone immediately
      # re-exhausts the tiny 1-byte budget, so this has to happen once per
      # remaining segment, not just once for all of them.
      in_flight_ref = :sys.get_state(pid).state.in_flight_ref
      :atomics.sub(in_flight_ref, 1, byte_size(first.segment))
      [second] = GenStage.stream([{pid, max_demand: 10}]) |> Enum.take(1)
      assert emitted_ids([second]) == ["e2"]

      refute_receive {:acked, "h1"}, 300

      :atomics.sub(in_flight_ref, 1, byte_size(second.segment))
      [third] = GenStage.stream([{pid, max_demand: 10}]) |> Enum.take(1)
      assert emitted_ids([third]) == ["e3"]
      refute_receive {:acked, "h1"}, 300
      assert_spool_ack_registered("h1", 3)
    end

    test "an :infinity budget (the default) emits every segment without capping" do
      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/a.v3.etf")])

      body =
        [
          etf_body([%{"id" => "e1"}]),
          etf_body([%{"id" => "e2"}]),
          etf_body([%{"id" => "e3"}])
        ]
        |> Enum.map(&encode_segment/1)
        |> IO.iodata_to_binary()

      stub_storage(%{"0/a.v3.etf" => body})

      pid = start_producer()

      events =
        GenStage.stream([{pid, max_demand: 10}])
        |> Enum.take(3)

      assert emitted_ids(events) == ["e1", "e2", "e3"]
      refute_receive {:acked, "h1"}, 300
      assert_spool_ack_registered("h1", 3)
    end
  end

  describe "poll loop de-duplication" do
    test "queue polling frequency stays bounded regardless of the number of concurrently-demanding consumers" do
      test_pid = self()

      stub(QueueMod, :receive, fn _url, _opts ->
        send(test_pid, :queue_receive_called)
        {:ok, []}
      end)

      pid = start_producer()

      tasks =
        for _ <- 1..5 do
          Task.async(fn -> GenStage.stream([{pid, max_demand: 1}]) |> Enum.take(1) end)
        end

      # Empty results back off from @min_empty_backoff_ms (100ms) up to
      # @max_empty_backoff_ms (1000ms), doubling each time: ~100, 200, 400,
      # 800, 1000, 1000... so a healthy, de-duplicated producer sees on the
      # order of 5-6 receive calls in a 2500ms window of sustained empty
      # results, regardless of how many consumers are asking for demand. If
      # every concurrent handle_demand call spawned its own poll chain (the
      # pre-fix bug), 5 subscribers would each independently drive that same
      # backoff schedule, and the call count would grow roughly with
      # subscriber_count * expected_count instead of staying flat.
      call_count = count_messages_within(:queue_receive_called, 2500)

      assert call_count <= 8

      Enum.each(tasks, &Task.shutdown(&1, :brutal_kill))
    end
  end

  describe "prefetch task crash resilience" do
    test "a crashing prefetch does not permanently stall the producer" do
      stub_ack_nack(self())

      stub_queue([
        queue_message("h1", "0/a.v3.etf"),
        queue_message("h2", "0/b.etf"),
        queue_message("h3", "0/c.v3.etf")
      ])

      stub_storage(%{
        "0/a.v3.etf" => framed_etf_body([%{"id" => "e1"}]),
        "0/b.etf" => :raise,
        "0/c.v3.etf" => framed_etf_body([%{"id" => "e3"}])
      })

      pid = start_producer()

      # File A streams fine. Its background prefetch (file B) crashes during
      # download — pre-fix, this left state.prefetch stuck at :running forever
      # and the producer never advanced to file C. Recovery from the crash
      # happens on the next scheduled poll (~1s), single continuous subscription
      # throughout so we're not resetting demand bookkeeping mid-test.
      events =
        GenStage.stream([{pid, max_demand: 10}])
        |> Enum.take(2)

      assert emitted_ids(events) == ["e1", "e3"]
      refute_receive {:acked, "h1"}, 300
      assert_spool_ack_registered("h1")
    end

    test "a crashing blocking fetch does not kill the producer process" do
      stub_ack_nack(self())

      stub_queue([
        queue_message("h1", "0/bad.etf"),
        queue_message("h2", "0/good.v3.etf")
      ])

      stub_storage(%{
        "0/bad.etf" => :raise,
        "0/good.v3.etf" => framed_etf_body([%{"id" => "e1"}])
      })

      pid = start_producer()
      ref = Process.monitor(pid)

      # Cold start: no current file, no prefetch — this fetch happens on the
      # synchronous/blocking path, not inside a Task. Pre-fix, the raise here
      # would propagate out of handle_info(:poll) and crash the GenStage process.
      events =
        GenStage.stream([{pid, max_demand: 10}])
        |> Enum.take(1)

      assert emitted_ids(events) == ["e1"]
      refute_received {:DOWN, ^ref, :process, ^pid, _reason}
    end
  end

  describe "ack telemetry reasons" do
    test "acks with reason: :stale_file and emits storage.get with result: :error when the file is missing (404)" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :queue, :ack])
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :storage, :get])

      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/missing.etf")])
      # stub_storage/1 returns {:error, :not_found} for any file_key not in the map.
      stub_storage(%{})

      pid = start_producer()
      Task.async(fn -> GenStage.stream([{pid, max_demand: 1}]) |> Enum.take(1) end)

      assert_receive {:acked, "h1"}, 2000

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :queue, :ack], %{},
                      %{reason: :stale_file}}

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :storage, :get],
                      %{bytes: 0, segment_count: 0}, %{result: :error}}
    end

    test "acks with reason: :no_file_key when the queue message body has no file_key" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :queue, :ack])

      stub_ack_nack(self())
      stub_queue([%{id: "h1", body: Jason.encode!(%{"not_file_key" => "oops"})}])

      pid = start_producer()
      Task.async(fn -> GenStage.stream([{pid, max_demand: 1}]) |> Enum.take(1) end)

      assert_receive {:acked, "h1"}, 2000

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :queue, :ack], %{},
                      %{reason: :no_file_key}}
    end

    # Content that passes CRC but isn't valid ETF is no longer a whole-file
    # decode_error here: this producer never parses segment content, so the
    # poison is emitted as-is and isolated to its own Broadway message by
    # ConsumerPipeline.handle_message/3 (covered in consumer_pipeline_test.exs).
    # The file itself still acks normally.
    test "emits an unparseable segment as-is, not decode_error, and does not ack it directly" do
      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/corrupt.v3.etf")])
      # Well-formed bytes for storage.get and a valid frame, but not a valid
      # Erlang external term.
      stub_storage(%{"0/corrupt.v3.etf" => encode_segment("this is not valid etf")})

      pid = start_producer()

      events =
        GenStage.stream([{pid, max_demand: 10}])
        |> Enum.take(1)

      assert events == [%{segment: "this is not valid etf", handle: "h1"}]

      refute_receive {:acked, "h1"}, 300
      assert_spool_ack_registered("h1")
    end

    test "acks with reason: :decode_error when the downloaded .zst content is not valid zstd" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :queue, :ack])

      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/corrupt.v3.etf.zst")])
      stub_storage(%{"0/corrupt.v3.etf.zst" => encode_segment("not zstd data")})

      pid = start_producer()
      Task.async(fn -> GenStage.stream([{pid, max_demand: 1}]) |> Enum.take(1) end)

      assert_receive {:acked, "h1"}, 2000

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :queue, :ack], %{},
                      %{reason: :decode_error}}
    end

    test "a file whose only segment has a corrupt CRC acks as decode_error, nothing recovered" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :queue, :ack])

      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/corrupt.v3.etf")])
      good_frame = encode_segment("hello\n")
      <<len::32-big, crc::32-big, _payload::binary>> = good_frame
      tampered = <<len::32-big, crc::32-big, "TAMPER"::binary>>
      stub_storage(%{"0/corrupt.v3.etf" => tampered})

      pid = start_producer()
      Task.async(fn -> GenStage.stream([{pid, max_demand: 1}]) |> Enum.take(1) end)

      assert_receive {:acked, "h1"}, 2000

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :queue, :ack], %{},
                      %{reason: :decode_error}}
    end

    test "a corrupt segment recovers everything before it, but nothing after" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :queue, :ack])

      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/mixed.v3.etf.zst")])

      good_segment_1 = etf_body([%{"id" => "e1"}])
      good_segment_2 = etf_body([%{"id" => "e2"}])

      corrupt_frame =
        "not the right length or crc for anything" |> encode_segment() |> corrupt_crc()

      raw =
        [
          encode_segment(good_segment_1),
          corrupt_frame,
          encode_segment(good_segment_2)
        ]
        |> IO.iodata_to_binary()

      body = :ezstd.compress(raw, 3)
      stub_storage(%{"0/mixed.v3.etf.zst" => body})

      pid = start_producer()

      # Once a frame's own length can't be trusted (CRC mismatch), there's no
      # reliable way to know where the next frame starts — so decoding stops
      # there rather than guessing. Only the segment before the corruption is
      # recovered.
      events =
        GenStage.stream([{pid, max_demand: 10}])
        |> Enum.take(1)

      assert emitted_ids(events) == ["e1"]
      refute_receive {:acked, "h1"}, 300
      assert_spool_ack_registered("h1")
    end

    test "nacks (not acks) a file tagged with a version newer than this build understands" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :queue, :nack])

      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/future.v99.etf")])
      stub_storage(%{"0/future.v99.etf" => framed_etf_body([%{"id" => "e1"}])})

      pid = start_producer()
      Task.async(fn -> GenStage.stream([{pid, max_demand: 1}]) |> Enum.take(1) end)

      # Not corruption — this build just doesn't know how to read it yet, so
      # it's left for a node that does instead of being destroyed.
      assert_receive {:nacked, "h1"}, 2000
      refute_receive {:acked, "h1"}

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :queue, :nack], %{},
                      %{reason: :unsupported_version}}
    end
  end

  describe "ack/nack result telemetry" do
    test "reports result: :error when the underlying queue ack call itself fails" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :queue, :ack])

      stub(QueueMod, :ack, fn _url, _handle -> {:error, :throttled} end)
      stub_queue([queue_message("h1", "0/missing.etf")])
      stub_storage(%{})

      pid = start_producer()
      Task.async(fn -> GenStage.stream([{pid, max_demand: 1}]) |> Enum.take(1) end)

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :queue, :ack], %{},
                      %{reason: :stale_file, result: :error}},
                     2000
    end

    test "reports result: :error when the underlying queue nack call itself fails" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :queue, :nack])

      stub(QueueMod, :nack, fn _url, _handle -> {:error, :throttled} end)
      stub_queue([queue_message("h1", "0/broken.etf")])
      stub_storage(%{"0/broken.etf" => {:error, :network_error}})

      pid = start_producer()
      Task.async(fn -> GenStage.stream([{pid, max_demand: 1}]) |> Enum.take(1) end)

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :queue, :nack], %{},
                      %{reason: :prefetch_failed, result: :error}},
                     2000
    end
  end

  describe "nack telemetry reasons" do
    # Note: an exception-based failure (storage_mod.get raising, exercised in
    # "prefetch task crash resilience" above) always loses the queue handle in
    # safe_fetch_next's rescue, so it can never reach the nack/telemetry branch
    # (`if handle do ... end` is always false there). Only a *normal* {:error,
    # reason} return preserves the handle — this test uses that path.
    #
    # Fetching always happens via the background prefetch Task now (there's no
    # separate blocking cold-start fetch path anymore), so :fetch_failed as a
    # distinct reason no longer exists — every normal download failure reports
    # :prefetch_failed, cold start or not.
    test "nacks with reason: :prefetch_failed on a normal (non-raising) download error during prefetch" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :queue, :nack])

      stub_ack_nack(self())

      stub_queue([
        queue_message("h1", "0/a.v3.etf"),
        queue_message("h2", "0/broken.etf")
      ])

      stub_storage(%{
        "0/a.v3.etf" => framed_etf_body([%{"id" => "e1"}]),
        "0/broken.etf" => {:error, :network_error}
      })

      pid = start_producer()

      # File A streams fine; its background prefetch (file B) fails normally
      # (not an exception) while A is still being consumed.
      events =
        GenStage.stream([{pid, max_demand: 10}])
        |> Enum.take(1)

      assert emitted_ids(events) == ["e1"]

      assert_receive {:nacked, "h2"}, 2000

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :queue, :nack], %{},
                      %{reason: :prefetch_failed}}
    end
  end

  describe "draining" do
    defp draining_state(overrides) do
      Map.merge(
        %{
          queue_url: "q",
          queue_mod: QueueMod,
          current: nil,
          prefetch: nil,
          demand: 5,
          draining: false
        },
        overrides
      )
    end

    test "neither acks nor nacks an already-exhausted current file (SpoolAck owns its fate from here)" do
      stub_ack_nack(self())

      state = draining_state(%{current: %{handle: "h1", segments: []}})

      assert {:noreply, [], new_state} = QueueProducer.prepare_for_draining(state)

      refute_receive {:acked, "h1"}
      refute_receive {:nacked, "h1"}
      assert new_state.draining == true
      assert new_state.demand == 0
      assert new_state.current == nil
    end

    test "nacks a not-yet-exhausted current file instead of risking emission with no live consumer" do
      stub_ack_nack(self())

      state =
        draining_state(%{
          current: %{handle: "h1", segments: [etf_body([%{"id" => "e1"}])]}
        })

      assert {:noreply, [], new_state} = QueueProducer.prepare_for_draining(state)

      assert_receive {:nacked, "h1"}
      refute_receive {:acked, "h1"}
      assert new_state.current == nil
    end

    test "nacks an already-landed prefetch result rather than letting it be loaded and emitted" do
      stub_ack_nack(self())

      state =
        draining_state(%{
          prefetch: {:ready, {:ok, "h2", [etf_body([%{"id" => "e2"}])], "0/b.etf"}}
        })

      assert {:noreply, [], new_state} = QueueProducer.prepare_for_draining(state)

      assert_receive {:nacked, "h2"}
      assert new_state.prefetch == nil
    end

    test "handle_demand/2 and handle_info(:poll, _) are frozen no-ops once draining" do
      state = draining_state(%{draining: true, demand: 0})

      assert QueueProducer.handle_demand(10, state) == {:noreply, [], state}
      assert QueueProducer.handle_info(:poll, state) == {:noreply, [], state}
    end

    test "a prefetch already :running when draining begins is nacked once it lands, not emitted, even with a live subscriber already registered" do
      test_pid = self()

      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/a.v3.etf")])

      # Blocks until released, so the background prefetch Task started by
      # maybe_start_prefetch/1 is still genuinely :running when
      # prepare_for_draining/1 fires below — this is production ordering
      # (subscribe with real demand first, drain later), the reverse of what
      # the original version of this test exercised.
      stub(StorageMod, :get, fn _bucket, _key ->
        send(test_pid, {:storage_get_called, self()})

        receive do
          :proceed -> {:ok, framed_etf_body([%{"id" => "e1"}])}
        end
      end)

      pid = start_producer()

      task = Task.async(fn -> GenStage.stream([{pid, max_demand: 10}]) |> Enum.take(1) end)

      assert_receive {:storage_get_called, prefetch_task_pid}, 2000

      TestUtils.retry_assert(fn ->
        assert :sys.get_state(pid).state.prefetch == :running
      end)

      :sys.replace_state(pid, fn gen_stage_state ->
        {:noreply, [], new_module_state} =
          QueueProducer.prepare_for_draining(gen_stage_state.state)

        %{gen_stage_state | state: new_module_state}
      end)

      assert :sys.get_state(pid).state.draining == true

      # Only now does the prefetch's download actually complete, landing
      # {:prefetch_result, {:ok, "h1", _}} after draining has already begun.
      send(prefetch_task_pid, :proceed)

      assert_receive {:nacked, "h1"}, 2000
      refute_received {:acked, "h1"}
      refute Task.yield(task, 300)

      Task.shutdown(task, :brutal_kill)
    end

    test "a prefetch whose producer is already dead by the time it lands settles (nacks) the handle directly, instead of leaving it stuck until the queue's own visibility timeout" do
      test_pid = self()

      stub_ack_nack(self())
      stub_queue([queue_message("h1", "0/a.v3.etf")])

      # Blocks until released, so the producer can be killed while this
      # fetch is still genuinely in flight — the scenario djwhitt flagged as
      # non-blocking on the PR: Task.start/1 is unlinked, so without the
      # parent-monitor in maybe_start_prefetch/1, this result would be sent
      # to a dead pid and silently dropped.
      stub(StorageMod, :get, fn _bucket, _key ->
        send(test_pid, {:storage_get_called, self()})

        receive do
          :proceed -> {:ok, framed_etf_body([%{"id" => "e1"}])}
        end
      end)

      pid = start_producer()

      # Seed demand directly rather than subscribing a real consumer — this
      # test is about the producer-death race in the prefetch Task, not
      # about consumer-side subscription behavior.
      :sys.replace_state(pid, fn gen_stage_state ->
        put_in(gen_stage_state.state.demand, 1)
      end)

      send(pid, :poll)

      assert_receive {:storage_get_called, prefetch_task_pid}, 2000

      ref = Process.monitor(pid)
      Process.exit(pid, :kill)
      assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, 2000

      # Only now does the prefetch's download actually complete — well
      # after its parent producer is fully, verifiably dead.
      send(prefetch_task_pid, :proceed)

      assert_receive {:nacked, "h1"}, 2000
      refute_received {:acked, "h1"}
    end
  end

  describe "stop_receiving" do
    test "a replacement producer does not fetch even when there is demand during shutdown" do
      parent = self()

      stub(QueueMod, :receive, fn _url, _opts ->
        send(parent, :receive_called)
        {:ok, []}
      end)

      Readiness.begin_draining()

      on_exit(fn ->
        Readiness.initialize()
        Readiness.mark_ready()
      end)

      replacement = start_producer()
      :sys.replace_state(replacement, fn stage -> put_in(stage.state.demand, 1) end)
      send(replacement, :poll)

      assert QueueProducer.drained?(replacement)
      refute_receive :receive_called
    end

    defp producer_state(overrides) do
      {:producer, state} =
        QueueProducer.init(
          queue_url: "q",
          bucket: "test-bucket",
          storage_mod: StorageMod,
          queue_mod: QueueMod
        )

      Map.merge(state, overrides)
    end

    defp stopped_state(overrides) do
      {:reply, :ok, [], state} =
        QueueProducer.handle_call(:stop_receiving, {self(), make_ref()}, producer_state(%{}))

      Map.merge(state, overrides)
    end

    test "stops intake without waiting for the prefetch nack, keeping the current file" do
      test_pid = self()

      stub(QueueMod, :nack, fn "q", "h2" ->
        send(test_pid, {:nack_started, self()})

        receive do
          :release_nack -> :ok
        end
      end)

      current = %{handle: "h1", segments: [etf_body([%{"id" => "e1"}])]}

      state =
        producer_state(%{
          current: current,
          prefetch: {:ready, {:ok, "h2", [etf_body([%{"id" => "e2"}])], "0/b.etf"}}
        })

      assert {:reply, :ok, [], new_state} =
               QueueProducer.handle_call(:stop_receiving, {self(), make_ref()}, state)

      assert_receive {:nack_started, worker}
      assert {:settling, ^worker, _ref} = new_state.prefetch
      assert new_state.current == current
      refute new_state.receiving

      assert {:reply, false, [], _} =
               QueueProducer.handle_call(:drained?, self(), %{new_state | current: nil})

      send(worker, :release_nack)
      assert settle(new_state).prefetch == nil
    end

    test "keeps emitting the current file's segments but starts no new fetch" do
      test_pid = self()

      stub(QueueMod, :receive, fn _url, _opts ->
        send(test_pid, :receive_called)
        {:ok, []}
      end)

      state =
        stopped_state(%{
          current: %{handle: "h1", segments: [etf_body([%{"id" => "e1"}])]},
          demand: 5
        })

      assert {:noreply, [event], new_state} = QueueProducer.handle_info(:poll, state)

      assert segment_records(event) == [%{"id" => "e1"}]
      assert new_state.prefetch == nil
      refute_receive :receive_called, 200
    end

    test "nacks a prefetch that lands after receiving stopped instead of loading it" do
      stub_ack_nack(self())

      ok_state = stopped_state(%{prefetch: :running, demand: 5})

      assert {:noreply, [], new_state} =
               QueueProducer.handle_info(
                 {:prefetch_result, {:ok, "h3", ["seg"], "0/c.etf"}},
                 ok_state
               )

      assert_receive {:nacked, "h3"}
      assert settle(new_state).prefetch == nil
      assert new_state.current == nil

      assert {:noreply, [], error_state} =
               QueueProducer.handle_info(
                 {:prefetch_result, {:error, "h4", :timeout}},
                 stopped_state(%{prefetch: :running})
               )

      assert_receive {:nacked, "h4"}
      assert settle(error_state).prefetch == nil

      assert {:noreply, [], empty_state} =
               QueueProducer.handle_info(
                 {:prefetch_result, :empty},
                 stopped_state(%{prefetch: :running})
               )

      assert empty_state.prefetch == nil
    end

    test "teardown accepts a nack result or worker exit after draining starts" do
      stub(QueueMod, :nack, fn _url, _handle ->
        receive do
          :release_nack -> :ok
        end
      end)

      for action <- [:release_nack, :kill_worker] do
        state = stopped_state(%{prefetch: :running})
        result = {:ok, "h1", ["seg"], "0/a.etf"}

        assert {:noreply, [], settling} =
                 QueueProducer.handle_info({:prefetch_result, result}, state)

        assert {:settling, worker, ref} = settling.prefetch
        assert {:noreply, [], draining} = QueueProducer.prepare_for_draining(settling)
        assert draining.prefetch == settling.prefetch

        case action do
          :release_nack ->
            send(worker, :release_nack)
            assert settle(draining).prefetch == nil

          :kill_worker ->
            Process.exit(worker, :kill)
            assert_receive {:DOWN, ^ref, :process, ^worker, :killed} = message

            assert {:noreply, [], %{prefetch: :settlement_failed}} =
                     QueueProducer.handle_info(message, draining)
        end
      end
    end

    defp settle(%{prefetch: {:settling, pid, _ref}} = state) do
      assert_receive {:prefetch_settled, ^pid, _result} = message
      assert {:noreply, [], settled} = QueueProducer.handle_info(message, state)
      settled
    end

    test "drained? is true only once nothing loaded or prefetched is left, a running prefetch included" do
      from = {self(), make_ref()}

      for {overrides, expected} <- [
            {%{prefetch: :running}, false},
            {%{prefetch: :settlement_failed}, false},
            {%{current: %{handle: "h1", segments: ["seg"]}}, false},
            {%{current: %{handle: "h1", segments: []}}, true},
            {%{current: nil, prefetch: nil}, true}
          ] do
        assert {:reply, ^expected, [], _state} =
                 QueueProducer.handle_call(:drained?, from, stopped_state(overrides))
      end

      assert {:reply, false, [], _state} =
               QueueProducer.handle_call(:drained?, from, producer_state(%{}))
    end

    test "a running producer stops receiving from the queue once told to stop receiving" do
      test_pid = self()

      stub(QueueMod, :receive, fn _url, _opts ->
        send(test_pid, :receive_called)
        {:ok, []}
      end)

      pid = start_producer()

      assert QueueProducer.stop_receiving(pid) == :ok

      task = Task.async(fn -> GenStage.stream([{pid, max_demand: 10}]) |> Enum.take(1) end)

      refute_receive :receive_called, 500

      Task.shutdown(task, :brutal_kill)
    end
  end
end
