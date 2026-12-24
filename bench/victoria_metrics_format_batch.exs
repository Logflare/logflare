# Benchmarks VictoriaMetricsAdaptor.format_batch/1, excluding Broadway and HTTP.
# Needs the test database: run `MIX_ENV=test mix ecto.setup` first.
#
#   MIX_ENV=test mix run bench/victoria_metrics_format_batch.exs
#
# Options (env vars):
#   BATCH_SIZE                 events per batch (default 250)
#   BENCH_TIME, BENCH_WARMUP   seconds per scenario (defaults 5 and 2)
#   BENCH_SAVE, BENCH_TAG      save results to a path, under a tag
#   BENCH_LOAD                 compare against saved results
#   BENCH_PROFILE_AFTER        profile after the run (default false)

import Logflare.Factory

alias Logflare.Backends.Adaptor.VictoriaMetricsAdaptor

:ok = Ecto.Adapters.SQL.Sandbox.checkout(Logflare.Repo)
Ecto.Adapters.SQL.Sandbox.mode(Logflare.Repo, {:shared, self()})

insert(:plan)
source = insert(:source, user: insert(:user), name: "bench-service")
now_ns = System.system_time(:nanosecond)

attributes = fn i ->
  %{
    "http.method" => Enum.at(["GET", "POST", "PUT"], rem(i, 3)),
    "http.route" => "/api/v1/resource/#{rem(i, 20)}",
    "http.status_code" => Enum.at([200, 201, 404, 500], rem(i, 4)),
    "net.host.name" => "host-#{rem(i, 5)}",
    "deployment.environment" => "production"
  }
end

resource = %{
  "service.name" => "checkout",
  "service.namespace" => "shop",
  "service.instance.id" => "checkout-7d9f"
}

common = fn i ->
  [
    source: source,
    event_message: "http.server.request.duration",
    timestamp: now_ns + i * 1_000_000,
    attributes: attributes.(i),
    resource: resource
  ]
end

gauge = fn i -> build(:metric_event, [value: i * 1.5] ++ common.(i)) end

histogram = fn i ->
  bounds = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]
  counts = Enum.map(0..length(bounds), &rem(i + &1, 7))

  build(
    :histogram_event,
    [count: Enum.sum(counts), sum: i * 0.75, bucket_counts: counts, explicit_bounds: bounds] ++
      common.(i)
  )
end

batch_size = String.to_integer(System.get_env("BATCH_SIZE", "250"))

inputs = %{
  "#{batch_size} gauges" => Enum.map(1..batch_size, gauge),
  "#{batch_size} histograms (12 buckets)" => Enum.map(1..batch_size, histogram),
  "#{batch_size} mixed (80% gauges)" =>
    Enum.map(1..batch_size, fn i -> if rem(i, 5) == 0, do: histogram.(i), else: gauge.(i) end)
}

benchee_opts =
  [
    inputs: inputs,
    time: String.to_integer(System.get_env("BENCH_TIME", "5")),
    warmup: String.to_integer(System.get_env("BENCH_WARMUP", "2")),
    memory_time: 1,
    profile_after: String.to_existing_atom(System.get_env("BENCH_PROFILE_AFTER", "false"))
  ]
  |> then(fn opts ->
    case System.get_env("BENCH_SAVE") do
      nil -> opts
      path -> Keyword.put(opts, :save, path: path, tag: System.get_env("BENCH_TAG", "saved"))
    end
  end)
  |> then(fn opts ->
    case System.get_env("BENCH_LOAD") do
      nil -> opts
      path -> Keyword.put(opts, :load, path)
    end
  end)

Benchee.run(%{"format_batch/1" => &VictoriaMetricsAdaptor.format_batch/1}, benchee_opts)
