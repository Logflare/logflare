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

defmodule SpoolConsumerBatcherBench.Acknowledger do
  @moduledoc false
  @behaviour Broadway.Acknowledger

  # Broadway's test acknowledger would copy every decoded record back to the caller.
  @impl Broadway.Acknowledger
  def ack({pid, ref}, successful, failed) do
    send(pid, {:ack, ref, length(successful), length(failed)})
    :ok
  end

  @spec await(reference(), non_neg_integer()) :: :ok
  def await(_ref, 0), do: :ok

  def await(ref, remaining) do
    receive do
      {:ack, ^ref, count, 0} when count <= remaining -> await(ref, remaining - count)
      {:ack, ^ref, _, 0} -> raise "received more acknowledgments than submitted segments"
      {:ack, ^ref, _, failed} -> raise "#{failed} segments failed during the benchmark"
    after
      60_000 -> raise "timed out waiting for #{remaining} segment acknowledgments"
    end
  end
end

alias Logflare.Backends.Spool.ConsumerPipeline

segments = String.to_integer(System.get_env("SEGMENTS", "2000"))
events = String.to_integer(System.get_env("EVENTS", "50"))
bench_time = String.to_integer(System.get_env("BENCH_TIME", "3"))
concurrency = max(System.schedulers_online(), 4)

if segments < 1 or events < 1, do: raise(ArgumentError, "SEGMENTS and EVENTS must be positive")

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
      ref = make_ref()
      caller = self()
      acknowledger = fn _, _ -> {SpoolConsumerBatcherBench.Acknowledger, {caller, ref}, nil} end

      for first <- 1..segments//100 do
        count = min(100, segments - first + 1)
        messages = List.duplicate(%{segment: segment, handle: nil}, count)
        Broadway.test_batch(name, messages, acknowledger: acknowledger)
      end

      SpoolConsumerBatcherBench.Acknowledger.await(ref, segments)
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
