defmodule Logflare.Backends.Spool.ConsumerPipelineTest do
  use Logflare.DataCase, async: false

  import Mimic
  import Logflare.Factory

  alias Broadway.Message
  alias Logflare.Backends
  alias Logflare.Backends.SourceSup
  alias Logflare.Backends.Spool.ConsumerPipeline
  alias Logflare.Backends.Spool.MemoryMonitor
  alias Logflare.Backends.Spool.Queue.PubSub, as: QueueMod
  alias Logflare.Backends.Spool.SpoolAck
  alias Logflare.Backends.Spool.Storage.GCS, as: StorageMod
  alias Logflare.Sources
  alias Logflare.TestUtils

  setup :verify_on_exit!

  test "configures spool-consumer telemetry tags" do
    previous_spool_config = Application.get_env(:logflare, :spool)
    expect(QueueMod, :resolve, fn "test-queue" -> {:ok, "test-queue"} end)

    Application.put_env(:logflare, :spool,
      bucket: "test-bucket",
      queue_name: "test-queue",
      queue_mod: QueueMod,
      storage_mod: StorageMod
    )

    on_exit(fn ->
      if previous_spool_config do
        Application.put_env(:logflare, :spool, previous_spool_config)
      else
        Application.delete_env(:logflare, :spool)
      end
    end)

    TestUtils.assert_broadway_telemetry_tags(%{pipeline: :spool_consumer}, fn ->
      ConsumerPipeline.start_link(name: :spool_consumer_telemetry_tags_test)
    end)
  end

  defp record(source_id, event_id, extra_body \\ %{}) do
    now = DateTime.utc_now()

    body =
      Map.merge(
        %{"id" => event_id, "timestamp" => DateTime.to_unix(now, :microsecond)},
        extra_body
      )

    %{
      "source_id" => source_id,
      "body" => body,
      "id" => event_id,
      "event_type" => "log",
      "ingested_at" => DateTime.to_iso8601(now)
    }
  end

  # Build a Broadway.Message as it reaches handle_batch/4: data still holds
  # the encoded segment (one segment is one original ingest request's chunk,
  # so usually more than one record), acknowledger is the pipeline no-op.
  defp segment_message(records, handle \\ nil) when is_list(records) do
    %Message{
      data: %{segment: :erlang.term_to_binary(records), handle: handle},
      acknowledger: {ConsumerPipeline, :noop, %{handle: handle}}
    }
  end

  defp line_message(source_id, event_id, extra_body \\ %{}) do
    segment_message([record(source_id, event_id, extra_body)])
  end

  defp assert_failed_dispatch(message, reason) do
    TestUtils.attach_forwarder([:logflare, :backends, :spool, :consumer, :skipped])

    assert [returned] = ConsumerPipeline.handle_batch(:default, [message], %{}, %{})
    assert returned.status == {:failed, :dispatch_error}

    assert_receive {:telemetry_event, [:logflare, :backends, :spool, :consumer, :skipped],
                    %{count: 1}, %{reason: ^reason}}
  end

  defp unparsed_message(segment) do
    %Message{
      data: %{segment: segment},
      acknowledger: {ConsumerPipeline, :noop, %{in_flight_ref: nil, bytes: byte_size(segment)}}
    }
  end

  describe "transform/2" do
    test "wraps the producer's raw segment and stashes its byte size for the in-flight counter" do
      segment = :erlang.term_to_binary([%{"id" => "e1"}, %{"id" => "e2"}])
      unparsed = %{segment: segment, handle: "receipt-1"}

      assert %Message{data: ^unparsed, acknowledger: {ConsumerPipeline, :noop, ack_data}} =
               ConsumerPipeline.transform(unparsed, [])

      # max_in_flight is a byte budget, so the acknowledger carries the bytes
      # to give back rather than a message count.
      assert ack_data.bytes == byte_size(segment)
      assert Map.has_key?(ack_data, :in_flight_ref)
      assert ack_data.handle == "receipt-1"
    end
  end

  describe "handle_message/3" do
    test "leaves the segment encoded so only a binary crosses the batcher" do
      records = [%{"id" => "e1", "source_id" => 1}, %{"id" => "e2", "source_id" => 2}]
      message = unparsed_message(:erlang.term_to_binary(records))

      assert ConsumerPipeline.handle_message(:default, message, %{}) == message
    end
  end

  describe "handle_batch/4 parsing" do
    setup do
      stub(Sources.Cache, :get_by_id_or_primary, fn id -> %Sources.Source{id: id} end)
      :ok
    end

    test "invalid bytes and malformed ETF terms fail only their own segments" do
      expect(Backends, :dispatch_from_spool, fn [%{id: "ok"}], %{id: 1}, "healthy" ->
        {:ok, 1}
      end)

      messages = [
        unparsed_message("this is not valid etf"),
        unparsed_message(:erlang.term_to_binary(%{source_id: 1})),
        unparsed_message(:erlang.term_to_binary([%{source_id: 1} | :bad_tail])),
        segment_message([%{id: "ok", source_id: 1}], "healthy")
      ]

      assert [bad_bytes, non_list, improper_list, healthy] =
               ConsumerPipeline.handle_batch(:default, messages, %{}, %{})

      for message <- [bad_bytes, non_list, improper_list] do
        assert {:failed, %ArgumentError{}} = message.status
      end

      assert healthy.status == :ok
    end

    test "preserves parse and dispatch failures and releases only the healthy handle" do
      stub(Backends, :dispatch_from_spool, fn
        _, _, "unavailable" -> {:error, :database_unavailable}
        _, _, "healthy" -> {:ok, 1}
      end)

      messages = [
        ConsumerPipeline.transform(%{segment: "invalid", handle: "corrupt"}, []),
        segment_message([%{source_id: 1}], "unavailable"),
        segment_message([%{source_id: 1}], "healthy")
      ]

      assert [corrupt, unavailable, healthy] =
               ConsumerPipeline.handle_batch(:default, messages, %{}, %{})

      assert {:failed, %ArgumentError{}} = corrupt.status
      assert unavailable.status == {:failed, :dispatch_error}
      assert healthy.status == :ok

      expect(SpoolAck, :abandon, fn "corrupt" -> :ok end)
      expect(SpoolAck, :abandon, fn "unavailable" -> :ok end)
      expect(SpoolAck, :ack, fn "healthy", 1 -> :ok end)
      assert :ok = ConsumerPipeline.ack(:noop, [healthy], [corrupt, unavailable])
    end

    test "emits parse telemetry with each segment's event count" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :consumer, :parse])

      message = segment_message([%{"id" => "e1"}, %{"id" => "e2"}, %{"id" => "e3"}])

      ConsumerPipeline.handle_batch(:default, [message], %{}, %{})

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :consumer, :parse],
                      %{segment_count: 1, event_count: 3, duration: _}, %{}}
    end

    test "registers each source per handle before any dispatch" do
      test_pid = self()
      stub(MemoryMonitor, :register_source, fn id -> send(test_pid, {:step, id}) end)

      stub(Backends, :dispatch_from_spool, fn records, _source, _handle ->
        send(test_pid, {:step, :dispatch})
        {:ok, length(records)}
      end)

      messages = [
        segment_message([%{"source_id" => 1}, %{source_id: 2}], "first"),
        segment_message([%{source_id: 1}], "first"),
        segment_message([%{source_id: 1}], "second")
      ]

      ConsumerPipeline.handle_batch(:default, messages, %{}, %{})

      steps =
        for _ <- 1..6 do
          assert_received {:step, step}
          step
        end

      {registrations, dispatches} = Enum.split(steps, 3)
      assert Enum.sort(registrations) == [1, 1, 2]
      assert dispatches == [:dispatch, :dispatch, :dispatch]
      refute_received {:step, _}
    end

    test "does not register anything for records with no source_id" do
      test_pid = self()
      stub(MemoryMonitor, :register_source, fn sid -> send(test_pid, {:registered, sid}) end)

      ConsumerPipeline.handle_batch(:default, [segment_message([%{"id" => "e1"}])], %{}, %{})

      refute_received {:registered, _}
    end
  end

  describe "handle_batch/4" do
    setup context do
      if context[:dispatch_integration], do: set_mimic_global(context)

      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user)
      [source: source]
    end

    test "dispatches events to the correct source by integer source_id", %{source: source} do
      TestUtils.attach_forwarder([:logflare, :backends, :pipeline, :handle_batch])
      event_id = Ecto.UUID.generate()
      messages = [line_message(source.id, event_id, %{"message" => "hello"})]

      pid = self()

      stub(Logflare.Backends, :dispatch_from_spool, fn event_params, dispatched_source, _handle ->
        send(pid, {:dispatched, event_params, dispatched_source.id})
        {:ok, length(event_params)}
      end)

      assert [%Message{status: :ok}] =
               ConsumerPipeline.handle_batch(
                 :default,
                 messages,
                 %{size: 1, trigger: :timeout},
                 %{}
               )

      assert_receive {:telemetry_event, [:logflare, :backends, :pipeline, :handle_batch],
                      %{batch_size: 1, batch_trigger: :timeout}, metadata}

      assert metadata == %{pipeline: :spool_consumer, batch_trigger: :timeout}
      assert_receive {:dispatched, [params], source_id}
      assert source_id == source.id
      assert params["id"] == event_id
    end

    test "preserves record order within and across segments for a source", %{
      source: source
    } do
      ids = Enum.map(1..3, fn _ -> Ecto.UUID.generate() end)

      messages =
        ids
        |> Enum.map(&record(source.id, &1))
        |> Enum.chunk_every(2)
        |> Enum.map(&segment_message/1)

      pid = self()

      stub(Logflare.Backends, :dispatch_from_spool, fn event_params, _source, _handle ->
        send(pid, {:dispatched, Enum.map(event_params, & &1["id"])})
        {:ok, length(event_params)}
      end)

      ConsumerPipeline.handle_batch(:default, messages, %{}, %{})

      assert_receive {:dispatched, ^ids}
    end

    test "preserves original event IDs from the body field", %{source: source} do
      id1 = Ecto.UUID.generate()
      id2 = Ecto.UUID.generate()
      messages = [line_message(source.id, id1), line_message(source.id, id2)]

      pid = self()

      stub(Logflare.Backends, :dispatch_from_spool, fn event_params, _source, _handle ->
        send(pid, {:dispatched, Enum.map(event_params, & &1["id"])})
        {:ok, length(event_params)}
      end)

      ConsumerPipeline.handle_batch(:default, messages, %{}, %{})

      assert_receive {:dispatched, ids}
      assert MapSet.new(ids) == MapSet.new([id1, id2])
    end

    test "routes events to the correct source when a batch spans multiple sources", %{source: s1} do
      user2 = insert(:user)
      s2 = insert(:source, user: user2)

      id1 = Ecto.UUID.generate()
      id2 = Ecto.UUID.generate()
      messages = [line_message(s1.id, id1), line_message(s2.id, id2)]

      pid = self()

      stub(Logflare.Backends, :dispatch_from_spool, fn event_params, source, _handle ->
        send(pid, {:dispatched, source.id, Enum.map(event_params, & &1["id"])})
        {:ok, length(event_params)}
      end)

      ConsumerPipeline.handle_batch(:default, messages, %{}, %{})

      dispatched =
        1..2
        |> Enum.reduce_while(%{}, fn _, acc ->
          receive do
            {:dispatched, sid, ids} -> {:cont, Map.put(acc, sid, ids)}
          after
            500 -> {:halt, acc}
          end
        end)

      assert dispatched[s1.id] == [id1]
      assert dispatched[s2.id] == [id2]
    end

    test "skips events with an unknown source_id, emitting skipped telemetry", %{source: _source} do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :consumer, :skipped])

      messages = [line_message(999_999_999, Ecto.UUID.generate())]

      pid = self()

      stub(Logflare.Backends, :dispatch_from_spool, fn event_params, source, _handle ->
        send(pid, {:dispatched, event_params, source.id})
        {:ok, length(event_params)}
      end)

      ConsumerPipeline.handle_batch(:default, messages, %{}, %{})

      refute_receive {:dispatched, _, _}

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :consumer, :skipped],
                      %{count: 1}, %{reason: :unknown_source_id}}
    end

    test "skips events with a nil source_id, emitting skipped telemetry", %{source: _source} do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :consumer, :skipped])

      message =
        segment_message([
          %{
            "source_id" => nil,
            "body" => %{"id" => Ecto.UUID.generate()},
            "event_type" => "log"
          }
        ])

      pid = self()

      stub(Logflare.Backends, :dispatch_from_spool, fn event_params, source, _handle ->
        send(pid, {:dispatched, event_params, source.id})
        {:ok, length(event_params)}
      end)

      ConsumerPipeline.handle_batch(:default, [message], %{}, %{})

      refute_receive {:dispatched, _, _}

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :consumer, :skipped],
                      %{count: 1}, %{reason: :missing_source_id}}
    end

    test "a raising dispatch fails only that source's messages", %{source: source} do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :consumer, :skipped])

      user = insert(:user)
      other_source = insert(:source, user: user)

      poison = line_message(source.id, Ecto.UUID.generate())
      healthy = line_message(other_source.id, Ecto.UUID.generate())

      pid = self()

      stub(Logflare.Backends, :dispatch_from_spool, fn event_params, dispatched_source, _handle ->
        if dispatched_source.id == source.id do
          raise FunctionClauseError
        end

        send(pid, {:dispatched, dispatched_source.id})
        {:ok, length(event_params)}
      end)

      assert [returned_poison, returned_healthy] =
               ConsumerPipeline.handle_batch(:default, [poison, healthy], %{}, %{})

      assert returned_poison.status == {:failed, :dispatch_error}
      assert returned_healthy.status == :ok

      assert_receive {:dispatched, dispatched_id}
      assert dispatched_id == other_source.id

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :consumer, :skipped],
                      %{count: 1}, %{reason: :dispatch_error}}
    end

    test "fails a message for redelivery when the SourceSup of its source does not start", %{
      source: source
    } do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :consumer, :skipped])
      message = line_message(source.id, Ecto.UUID.generate())

      stub(Logflare.Backends, :dispatch_from_spool, fn _params, _source, _handle ->
        {:error, :source_unavailable}
      end)

      assert [returned] = ConsumerPipeline.handle_batch(:default, [message], %{}, %{})
      assert returned.status == {:failed, :dispatch_error}

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :consumer, :skipped],
                      %{count: 1}, %{reason: :source_unavailable}}
    end

    test "checks the primary before skipping a negatively cached source", %{source: source} do
      Cachex.put!(Sources.Cache, {:get_by, [[id: source.id]]}, {:cached, nil})
      source_id = source.id
      expect(Backends, :dispatch_from_spool, fn _, %{id: ^source_id}, _ -> {:ok, 1} end)

      message = line_message(source_id, Ecto.UUID.generate())

      assert [%Message{status: :ok}] =
               ConsumerPipeline.handle_batch(:default, [message], %{}, %{})

      assert %Sources.Source{id: ^source_id} = Sources.Cache.get_by_id(source_id)
    end

    test "retries a negative cache hit when the primary is unavailable", %{source: source} do
      Cachex.put!(Sources.Cache, {:get_by, [[id: source.id]]}, {:cached, nil})

      stub(Sources, :get_by, fn _kw ->
        raise DBConnection.ConnectionError, "connection not available"
      end)

      reject(Backends, :dispatch_from_spool, 3)
      assert_failed_dispatch(line_message(source.id, Ecto.UUID.generate()), :database_unavailable)
    end

    test "retries when the source's user cannot be loaded", %{source: source} do
      stub(Logflare.Users.Cache, :get, fn _id -> {:error, :database_unavailable} end)
      reject(Backends, :dispatch_from_spool, 3)
      assert_failed_dispatch(line_message(source.id, Ecto.UUID.generate()), :database_unavailable)
    end

    test "retries a raised connection error like any other dispatch exception", %{source: source} do
      stub(Backends, :dispatch_from_spool, fn _params, _source, _handle ->
        raise DBConnection.ConnectionError, "connection not available"
      end)

      assert_failed_dispatch(line_message(source.id, Ecto.UUID.generate()), :dispatch_error)
    end

    @tag :dispatch_integration
    test "a cold SourceSup backend lookup failure retries the segment", %{source: source} do
      source_id = source.id
      assert %Sources.Source{} = Sources.Cache.get_by_id(source_id)
      refute Backends.source_sup_started?(source)

      stub(Backends.Cache, :list_backends, fn
        [source_id: ^source_id] -> {:error, :database_unavailable}
        filters -> call_original(Backends.Cache, :list_backends, [filters])
      end)

      assert_failed_dispatch(line_message(source_id, Ecto.UUID.generate()), :source_unavailable)
    end

    @tag :dispatch_integration
    test "a routed sink's metadata outage fails the actual dispatch for redelivery", %{
      source: source
    } do
      sink = insert(:source, user_id: source.user_id)
      insert(:rule, source: source, sink: sink.token, lql_string: "testing")
      start_supervised!({SourceSup, source})

      token = sink.token

      stub(Sources.Cache, :get_by_token_or_primary, fn ^token ->
        {:error, :database_unavailable}
      end)

      message = line_message(source.id, Ecto.UUID.generate(), %{"event_message" => "testing"})
      assert_failed_dispatch(message, :database_unavailable)

      stub(Sources.Cache, :get_by_token_or_primary, fn ^token -> nil end)

      assert [%Message{status: :ok}] =
               ConsumerPipeline.handle_batch(:default, [message], %{}, %{})
    end

    @tag :dispatch_integration
    test "a negatively cached sink found on the primary must start before success", %{
      source: source
    } do
      sink = insert(:source, user_id: source.user_id)
      insert(:rule, source: source, sink: sink.token, lql_string: "testing")
      start_supervised!({SourceSup, source})
      Cachex.put!(Sources.Cache, {:get_by, [[token: sink.token]]}, {:cached, nil})

      sink_id = sink.id
      test_pid = self()

      stub(SourceSup, :prefetch, fn %{id: ^sink_id} ->
        send(test_pid, :starting_sink)
        Process.sleep(:infinity)
      end)

      previous = Application.fetch_env(:logflare, :source_sup_start_timeout)
      Application.put_env(:logflare, :source_sup_start_timeout, 100)

      on_exit(fn ->
        case previous do
          {:ok, value} -> Application.put_env(:logflare, :source_sup_start_timeout, value)
          :error -> Application.delete_env(:logflare, :source_sup_start_timeout)
        end
      end)

      message = line_message(source.id, Ecto.UUID.generate(), %{"event_message" => "testing"})
      assert_failed_dispatch(message, :source_unavailable)
      assert_received :starting_sink
      assert %Sources.Source{id: ^sink_id} = Sources.Cache.get_by(token: sink.token)
    end

    test "skips a message without redelivery when its source was deleted", %{source: source} do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :consumer, :skipped])
      message = line_message(source.id, Ecto.UUID.generate())

      stub(Logflare.Backends, :dispatch_from_spool, fn _params, _source, _handle ->
        {:error, :source_not_found}
      end)

      assert [returned] = ConsumerPipeline.handle_batch(:default, [message], %{}, %{})
      assert returned.status == :ok

      assert_receive {:telemetry_event, [:logflare, :backends, :spool, :consumer, :skipped],
                      %{count: 1}, %{reason: :unknown_source_id}}
    end

    test "does not fail a handle's message when only a different handle's dispatch for the same source fails" do
      source = insert(:source, user: insert(:user))
      failing_handle = "spool-handle-failing-#{System.unique_integer([:positive])}"
      healthy_handle = "spool-handle-healthy-#{System.unique_integer([:positive])}"

      failing = segment_message([record(source.id, Ecto.UUID.generate())], failing_handle)
      healthy = segment_message([record(source.id, Ecto.UUID.generate())], healthy_handle)

      pid = self()

      stub(Logflare.Backends, :dispatch_from_spool, fn event_params, _source, handle ->
        if handle == failing_handle do
          raise FunctionClauseError
        end

        send(pid, {:dispatched, handle})
        {:ok, length(event_params)}
      end)

      assert [returned_failing, returned_healthy] =
               ConsumerPipeline.handle_batch(:default, [failing, healthy], %{}, %{})

      assert returned_failing.status == {:failed, :dispatch_error}
      assert returned_healthy.status == :ok

      assert_receive {:dispatched, ^healthy_handle}
    end
  end

  describe "ack/3" do
    test "emits messages_failed telemetry when Broadway marks messages as failed" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :consumer, :messages_failed])

      failed = [
        %Message{
          data: [],
          acknowledger: {ConsumerPipeline, :noop, nil},
          status: {:failed, :boom}
        }
      ]

      assert ConsumerPipeline.ack(:ref, [], failed) == :ok

      assert_receive {:telemetry_event,
                      [:logflare, :backends, :spool, :consumer, :messages_failed], %{count: 1},
                      %{}}
    end

    test "emits no telemetry when there are no failed messages" do
      TestUtils.attach_forwarder([:logflare, :backends, :spool, :consumer, :messages_failed])

      assert ConsumerPipeline.ack(:ref, [%Message{data: [], acknowledger: nil}], []) == :ok

      refute_receive {:telemetry_event,
                      [:logflare, :backends, :spool, :consumer, :messages_failed], _, _}
    end

    test "abandons a failed handle before late completions or a stale sweep can ack it" do
      success_handle = "spool-handle-#{System.unique_integer([:positive])}"
      failed_handle = "spool-handle-#{System.unique_integer([:positive])}"
      SpoolAck.register(success_handle, QueueMod, "queue-url")
      SpoolAck.bump(success_handle, 1)
      SpoolAck.register(failed_handle, QueueMod, "queue-url")
      SpoolAck.bump(failed_handle, 2)

      test_pid = self()
      stub(QueueMod, :ack, fn url, h -> send(test_pid, {:acked, url, h}) end)

      successful = [
        %Message{data: [], acknowledger: {ConsumerPipeline, :noop, %{handle: success_handle}}}
      ]

      failed = [
        %Message{
          data: [],
          acknowledger: {ConsumerPipeline, :noop, %{handle: failed_handle}},
          status: {:failed, :dispatch_error}
        }
      ]

      assert ConsumerPipeline.ack(:ref, successful, failed) == :ok

      assert_receive {:acked, "queue-url", ^success_handle}
      assert SpoolAck.lookup(success_handle) == :error

      assert SpoolAck.lookup(failed_handle) == :error
      SpoolAck.ack(failed_handle, 1)
      SpoolAck.sweep_stale(0)
      SpoolAck.flush(1_000)
      refute_received {:acked, "queue-url", ^failed_handle}
    end

    test "returns each message's bytes (not its count) to the producer's in-flight budget" do
      ref = :atomics.new(2, signed: true)
      :atomics.add(ref, 1, 300)

      successful = [byte_message(ref, 100)]
      failed = [%{byte_message(ref, 200) | status: {:failed, :boom}}]

      assert ConsumerPipeline.ack(:ref, successful, failed) == :ok

      # Both successful and failed messages give their bytes back, or the
      # producer's budget would leak until it stopped emitting entirely.
      assert :atomics.get(ref, 1) == 0
    end

    test "tolerates messages with no in-flight ref" do
      assert ConsumerPipeline.ack(
               :ref,
               [%Message{data: [], acknowledger: {ConsumerPipeline, :noop, nil}}],
               []
             ) == :ok
    end
  end

  defp byte_message(ref, bytes) do
    %Message{
      data: [],
      acknowledger: {ConsumerPipeline, :noop, %{in_flight_ref: ref, bytes: bytes}}
    }
  end
end
