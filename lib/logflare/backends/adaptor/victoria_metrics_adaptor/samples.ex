defmodule Logflare.Backends.Adaptor.VictoriaMetricsAdaptor.Samples do
  @moduledoc """
  Converts metric events into Prometheus samples.

  Gauges, cumulative sums and cumulative explicit-bucket histograms are supported.
  Everything else is dropped with a reason:

    * `:not_a_metric` - log and trace events
    * `:unsupported_type` - exponential histograms, summaries and unknown types
    * `:non_cumulative` - sums and histograms with delta or unspecified
      temporality, which remote write cannot represent
    * `:invalid` - malformed data points, such as a missing name or value, or
      bucket counts that do not match the bounds
  """

  alias Logflare.Backends.Adaptor.VictoriaMetricsAdaptor.Labels
  alias Logflare.Backends.Adaptor.VictoriaMetricsAdaptor.RemoteWrite
  alias Logflare.LogEvent

  @max_float 1.7_976_931_348_623_157e308

  @type drop_reason :: :not_a_metric | :unsupported_type | :non_cumulative | :invalid

  @doc """
  Converts an event into one labeled sample per series, or the reason it cannot be sent.

  `static_labels` must come from `Labels.normalize/1`.
  """
  @spec from_event(LogEvent.t(), Labels.labels()) ::
          {:ok, [{[RemoteWrite.label()], RemoteWrite.sample()}]} | {:drop, drop_reason()}
  def from_event(%{event_type: :metric, body: body} = event, static_labels) do
    with {:ok, kind} <- series_kind(body),
         {:ok, name} <- metric_name(body["metric"] || body["event_message"]),
         {:ok, point} <- data_point(kind, body) do
      labels = Labels.for_event(event, static_labels)
      {:ok, samples(point, name, labels, micro_to_ms(body["timestamp"]))}
    end
  end

  def from_event(_event, _static_labels), do: {:drop, :not_a_metric}

  defp series_kind(%{"metric_type" => "gauge"}), do: {:ok, :gauge}
  defp series_kind(%{"metric_type" => "sum"} = body), do: cumulative_kind(body, :value)
  defp series_kind(%{"metric_type" => "histogram"} = body), do: cumulative_kind(body, :histogram)
  defp series_kind(%{"metric_type" => type}) when not is_nil(type), do: {:drop, :unsupported_type}

  defp series_kind(%{"metric" => name} = body)
       when is_binary(name) and name != "" and
              (is_map_key(body, "gauge") or is_map_key(body, "value")),
       do: {:ok, :gauge}

  defp series_kind(_body), do: {:drop, :unsupported_type}

  # OTLP events use snake_case, while native JSON events can use camelCase.
  # Missing temporality defaults to cumulative for native JSON events.
  defp cumulative_kind(body, kind) do
    if Map.get(body, "aggregation_temporality") not in [nil, "cumulative"] or
         Map.get(body, "aggregationTemporality") not in [nil, "cumulative"] do
      {:drop, :non_cumulative}
    else
      {:ok, kind}
    end
  end

  defp metric_name(name) when is_binary(name) and name != "", do: {:ok, Labels.metric_name(name)}
  defp metric_name(_name), do: {:drop, :invalid}

  defp data_point(:gauge, body), do: value_point(Map.get(body, "value", body["gauge"]))
  defp data_point(:value, body), do: value_point(body["value"])

  # Ingest strips empty lists and nils, so absent buckets or sum arrive as missing keys.
  defp data_point(:histogram, body) do
    counts = Map.get(body, "bucket_counts", [])
    bounds = Map.get(body, "explicit_bounds", [])

    with true <- valid_buckets?(counts, bounds),
         bucket_total = Enum.sum(counts),
         count = Map.get(body, "count", bucket_total),
         true <- is_integer(count) and count >= 0,
         true <- counts == [] or count == bucket_total,
         {:ok, sum} <- optional_sample_value(body["sum"]) do
      {:ok, {:histogram, count, sum, cumulative_buckets(counts, bounds)}}
    else
      _ -> {:drop, :invalid}
    end
  end

  defp value_point(value) do
    case sample_value(value) do
      {:ok, value} -> {:ok, {:value, value}}
      :error -> {:drop, :invalid}
    end
  end

  # OTLP requires one more count than bounds (the overflow bucket), or no buckets.
  defp valid_buckets?(counts, bounds) when is_list(counts) and is_list(bounds) do
    ((counts == [] and bounds == []) or length(counts) == length(bounds) + 1) and
      Enum.all?(counts, &(is_integer(&1) and &1 >= 0)) and
      strictly_increasing?(bounds)
  end

  defp valid_buckets?(_counts, _bounds), do: false

  defp strictly_increasing?([a, b | rest]) when is_number(a) and is_number(b) and a < b,
    do: strictly_increasing?([b | rest])

  defp strictly_increasing?([a]) when is_number(a), do: true
  defp strictly_increasing?([]), do: true
  defp strictly_increasing?(_bounds), do: false

  # The overflow count is not needed: the +Inf bucket is always `count`, as in the
  # Prometheus OTLP translator.
  defp cumulative_buckets([], _bounds), do: []

  defp cumulative_buckets(counts, bounds) do
    {buckets, _cumulative} =
      counts
      |> Enum.zip(bounds)
      |> Enum.map_reduce(0, fn {count, bound}, cumulative ->
        cumulative = cumulative + count
        {{Labels.format_float(bound), cumulative}, cumulative}
      end)

    buckets
  end

  defp samples({:value, value}, name, labels, ts_ms) do
    [{[{"__name__", name} | labels], {value, ts_ms}}]
  end

  defp samples({:histogram, count, sum, buckets}, name, labels, ts_ms) do
    bucket_labels = [{"__name__", name <> "_bucket"} | labels]
    count_value = integer_value(count)

    bucket_samples =
      for {le, cumulative} <- buckets do
        {[{"le", le} | bucket_labels], {integer_value(cumulative), ts_ms}}
      end

    sum_samples =
      if sum == nil,
        do: [],
        else: [{[{"__name__", name <> "_sum"} | labels], {sum, ts_ms}}]

    [
      {[{"__name__", name <> "_count"} | labels], {count_value, ts_ms}},
      {[{"le", "+Inf"} | bucket_labels], {count_value, ts_ms}}
      | sum_samples ++ bucket_samples
    ]
  end

  # protobuf decodes IEEE special values to atoms, which RemoteWrite encodes back.
  defp sample_value(value) when is_float(value), do: {:ok, value}
  defp sample_value(value) when is_integer(value), do: {:ok, integer_value(value)}
  defp sample_value(value) when value in [:nan, :infinity, :negative_infinity], do: {:ok, value}
  defp sample_value(_value), do: :error

  defp optional_sample_value(nil), do: {:ok, nil}
  defp optional_sample_value(value), do: sample_value(value)

  defp integer_value(value) when abs(value) <= @max_float, do: value * 1.0
  defp integer_value(value) when value > 0, do: :infinity
  defp integer_value(_value), do: :negative_infinity

  # LogEvent.make/2 normalizes body["timestamp"] to microseconds.
  defp micro_to_ms(us) when is_integer(us), do: div(us, 1_000)
  defp micro_to_ms(_), do: System.system_time(:millisecond)
end
