# credo:disable-for-this-file Credo.Check.Refactor.IoPuts
#
# Usage: MIX_ENV=test mix run test/profiling/spool_consumer_batcher_bench.exs
#
# Optional env: SEGMENTS=2000 EVENTS=50 BENCH_TIME=3
#
# Runs the real ConsumerPipeline callbacks in a Broadway topology shaped like
# production (one batcher, batch_size 20) behind a DummyProducer, so the
# numbers include every process hop a segment takes. Records carry no
# source_id, so handle_batch/4 skips dispatch: the work measured is decode,
# grouping and the cost of moving segments through the batcher.
#
# The hop microbench isolates what a segment costs to move through two
# processes (processor -> batcher -> batch processor) decoded vs encoded.
# Scheduler time comes from :msacc, summed over all normal schedulers.
#
# 4-scheduler Linux container, 50-event segments (27 KB encoded, 73 KB
# decoded), medians of two runs, decode in processors -> in batch processors:
#
#   hop: decoded 139 us vs binary 61 us (2.3x)
#   wall                  350 -> 295 ms
#   batcher reductions    740K -> 74K
#   batcher max queue       17 -> 6
#   scheduler emulator    742 -> 412 ms
#   scheduler gc           90 -> 128 ms

alias Logflare.Backends.Spool.ConsumerPipeline

segments = String.to_integer(System.get_env("SEGMENTS", "2000"))
events = String.to_integer(System.get_env("EVENTS", "50"))
bench_time = String.to_integer(System.get_env("BENCH_TIME", "3"))
concurrency = max(System.schedulers_online(), 4)

record = fn i ->
  %{
    "id" => Ecto.UUID.generate(),
    "body" => %{
      "event_message" => "GET /rest/v1/things?select=* 200 #{i}",
      "timestamp" => System.system_time(:microsecond),
      "metadata" => [
        %{
          "request" => [
            %{
              "method" => "GET",
              "path" => "/rest/v1/things",
              "headers" => [%{"user_agent" => String.duplicate("ua", 40), "cf_ray" => "abc"}],
              "cf" => [%{"country" => "SG", "colo" => "SIN", "asn" => 13_335}]
            }
          ],
          "response" => [%{"status_code" => 200, "origin_time" => 12}]
        }
      ]
    },
    "event_type" => "log"
  }
end

segment = :erlang.term_to_binary(Enum.map(1..events, record))
decoded = :erlang.binary_to_term(segment)

IO.puts(
  "segment: #{events} events, #{byte_size(segment)} B encoded, " <>
    "#{:erts_debug.flat_size(decoded) * 8} B decoded heap"
)

hop = fn payload, finish ->
  parent = self()
  ref = make_ref()

  sink =
    spawn(fn ->
      receive do
        {^ref, data} ->
          finish.(data)
          send(parent, {ref, :done})
      end
    end)

  relay =
    spawn(fn ->
      receive do
        {^ref, data} -> send(sink, {ref, data})
      end
    end)

  send(relay, {ref, payload})

  receive do
    {^ref, :done} -> :ok
  end
end

Benchee.run(
  %{
    "decoded through batcher" => fn -> hop.(:erlang.binary_to_term(segment), & &1) end,
    "binary through batcher" => fn -> hop.(segment, &:erlang.binary_to_term/1) end
  },
  time: bench_time,
  print: [configuration: false]
)

name = :spool_consumer_batcher_bench

{:ok, _pid} =
  Broadway.start_link(ConsumerPipeline,
    name: name,
    producer: [module: {Broadway.DummyProducer, []}],
    processors: [default: [concurrency: concurrency, min_demand: 2, max_demand: 10]],
    batchers: [default: [batch_size: 20, batch_timeout: 200, concurrency: concurrency]]
  )

batcher = Process.whereis(:"#{name}.Broadway.Batcher_default")

# Scheduler time per microstate, summed over normal schedulers (msacc).
msacc_ms = fn stats ->
  for %{type: :scheduler, counters: counters} <- stats, reduce: %{emulator: 0, gc: 0} do
    acc ->
      %{emulator: acc.emulator + counters.emulator, gc: acc.gc + counters.gc}
  end
  |> Map.new(fn {state, ticks} -> {state, div(ticks, 1000)} end)
end

run = fn ->
  :erlang.garbage_collect(batcher)
  {:reductions, reds_before} = Process.info(batcher, :reductions)
  sampler_parent = self()

  sampler =
    spawn(fn ->
      sample = fn sample, max_len ->
        receive do
          :stop -> send(sampler_parent, {:max_queue, max_len})
        after
          1 ->
            {:message_queue_len, len} = Process.info(batcher, :message_queue_len)
            sample.(sample, max(len, max_len))
        end
      end

      sample.(sample, 0)
    end)

  :msacc.reset()
  :msacc.start()

  {us, _} =
    :timer.tc(fn ->
      for _ <- 1..div(segments, 100) do
        Broadway.test_batch(name, List.duplicate(%{segment: segment, handle: nil}, 100))
      end

      await_acks = fn await_acks, remaining ->
        if remaining > 0 do
          receive do
            {:ack, _ref, successful, failed} ->
              await_acks.(await_acks, remaining - length(successful) - length(failed))
          after
            60_000 -> raise "timed out waiting for acks"
          end
        end
      end

      await_acks.(await_acks, div(segments, 100) * 100)
    end)

  :msacc.stop()
  sched_ms = msacc_ms.(:msacc.stats())
  send(sampler, :stop)
  max_queue = receive do: ({:max_queue, len} -> len)
  {:reductions, reds_after} = Process.info(batcher, :reductions)
  {us, reds_after - reds_before, max_queue, sched_ms}
end

run.()

results = for _ <- 1..5, do: run.()
median = fn pick -> results |> Enum.map(pick) |> Statistex.median() |> round() end
wall = median.(&elem(&1, 0))
reds = median.(&elem(&1, 1))
max_queue = results |> Enum.map(&elem(&1, 2)) |> Enum.max()
emulator_ms = median.(&elem(&1, 3).emulator)
gc_ms = median.(&elem(&1, 3).gc)

IO.puts("""

pipeline (#{segments} segments x #{events} events, concurrency #{concurrency}), median of 5:
  wall:                #{Float.round(wall / 1000, 1)} ms (#{round(segments * events / (wall / 1_000_000))} events/s)
  batcher reductions:  #{reds}
  batcher max queue:   #{max_queue}
  scheduler emulator:  #{emulator_ms} ms
  scheduler gc:        #{gc_ms} ms
""")
