defmodule Logflare.Backends.Adaptor.VictoriaMetricsAdaptor.SamplesTest do
  use ExUnit.Case, async: true

  import Logflare.Factory

  alias Logflare.Backends.Adaptor.VictoriaMetricsAdaptor.Samples
  alias Logflare.LogEvent

  @timestamp_ms 1_700_000_000_123

  describe "gauges and sums" do
    test "give one sample with labels and a millisecond timestamp" do
      for type <- ["gauge", "sum"] do
        event =
          build(:metric_event,
            event_message: "http.requests",
            metric_type: type,
            value: 42,
            timestamp: @timestamp_ms * 1_000_000,
            attributes: %{"method" => "GET"}
          )

        assert {:ok, [{labels, {42.0, @timestamp_ms}}]} =
                 Samples.from_event(event, %{"env" => "prod"})

        assert %{"__name__" => "http_requests", "method" => "GET", "env" => "prod"} =
                 Map.new(labels)
      end
    end

    test "keep NaN, infinite and out-of-range values as IEEE specials" do
      for {value, expected} <- [
            {:nan, :nan},
            {:infinity, :infinity},
            {:negative_infinity, :negative_infinity},
            {10 ** 400, :infinity},
            {-(10 ** 400), :negative_infinity}
          ] do
        assert samples(build(:metric_event, value: value)) == %{{"metric", nil} => expected}
      end
    end
  end

  describe "native JSON events" do
    test "are gauges when untyped with a gauge or value" do
      for key <- ["gauge", "value"] do
        event = native_event(%{"metric" => "queue.depth", key => 42})
        assert event.event_type == :metric
        assert samples(event) == %{{"queue_depth", nil} => 42.0}
      end
    end

    test "are dropped when untyped with only a count or sum" do
      for key <- ["count", "sum"] do
        event = native_event(%{"metric" => "jobs", key => 1})
        assert {:drop, :unsupported_type} = Samples.from_event(event, %{})
      end
    end

    test "are named after metric, not their message" do
      event =
        native_event(%{
          "metric" => "queue.depth",
          "gauge" => 42,
          "event_message" => "depth is 42"
        })

      custom =
        LogEvent.apply_custom_event_message(
          event,
          build(:source, custom_event_message_keys: "id")
        )

      for event <- [event, custom] do
        assert samples(event) == %{{"queue_depth", nil} => 42.0}
      end
    end
  end

  describe "histograms" do
    test "give _count, _sum and cumulative _bucket samples" do
      assert samples(build(:histogram_event)) == %{
               {"latency_count", nil} => 10.0,
               {"latency_sum", nil} => 500.0,
               {"latency_bucket", "100"} => 2.0,
               {"latency_bucket", "500"} => 7.0,
               {"latency_bucket", "+Inf"} => 10.0
             }
    end

    test "leave out _sum and finite buckets when absent" do
      event = build(:histogram_event, sum: nil, bucket_counts: nil, explicit_bounds: nil)

      assert samples(event) == %{
               {"latency_count", nil} => 10.0,
               {"latency_bucket", "+Inf"} => 10.0
             }
    end
  end

  test "drops events that are not metrics" do
    assert {:drop, :not_a_metric} = Samples.from_event(build(:log_event), %{})
  end

  test "drops unsupported metric types" do
    for type <- ["exponential_histogram", "summary"] do
      event = build(:metric_event, metric_type: type)
      assert {:drop, :unsupported_type} = Samples.from_event(event, %{})
    end
  end

  test "drops sums and histograms that are not cumulative" do
    for type <- ["sum", "histogram"],
        temporality <- [
          %{aggregation_temporality: "delta"},
          %{aggregation_temporality: "unspecified"},
          %{aggregationTemporality: "delta"}
        ] do
      event = build(:histogram_event, Map.merge(%{metric_type: type, value: 1}, temporality))
      assert {:drop, :non_cumulative} = Samples.from_event(event, %{})
    end
  end

  test "drops malformed data points" do
    for attrs <- [
          [event_message: 123],
          [value: nil],
          [value: "12"],
          [metric_type: "histogram", count: 1, bucket_counts: ["1"]],
          [metric_type: "histogram", count: 2, bucket_counts: [1, 1], explicit_bounds: ["1"]],
          [
            metric_type: "histogram",
            count: 3,
            bucket_counts: [1, 1, 1],
            explicit_bounds: [2.0, 1.0]
          ],
          [
            metric_type: "histogram",
            count: 3,
            bucket_counts: [1, 1, 1],
            explicit_bounds: [1.0, 1]
          ],
          [
            metric_type: "histogram",
            count: 5,
            bucket_counts: [2, 3],
            explicit_bounds: [1.0, 2.0]
          ],
          [metric_type: "histogram", count: 1, explicit_bounds: [1.0]],
          [metric_type: "histogram", count: 1, bucket_counts: [5, 0], explicit_bounds: [1.0]],
          [metric_type: "histogram", count: -1]
        ] do
      assert {:drop, :invalid} = Samples.from_event(build(:metric_event, attrs), %{})
    end
  end

  defp native_event(params), do: LogEvent.make(params, %{source: build(:source)})

  defp samples(event) do
    {:ok, samples} = Samples.from_event(event, %{})

    Map.new(samples, fn {labels, {value, _timestamp}} ->
      labels = Map.new(labels)
      {{labels["__name__"], labels["le"]}, value}
    end)
  end
end
