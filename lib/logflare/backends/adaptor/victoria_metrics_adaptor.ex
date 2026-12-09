defmodule Logflare.Backends.Adaptor.VictoriaMetricsAdaptor do
  @moduledoc """
  Backend adaptor for VictoriaMetrics using Prometheus remote write protocol (v0.1.0).

  The payload is protobuf-encoded and snappy block-compressed before POST. The URL
  should point to the VictoriaMetrics remote-write endpoint, e.g.
  https://victoriametrics.example.com/api/v1/write.

  Only metric events (`LogEvent.event_type == :metric`) are sent. Gauges, cumulative
  sums and cumulative explicit-bucket histograms are supported. Everything else is
  dropped and counted in a `[:logflare, :backends, :victoria_metrics, :drop]`
  telemetry event per reason; a batch that drops metric events also logs a warning.

    * `:not_a_metric` - log and trace events
    * `:unsupported_type` - exponential histograms, summaries and unknown types
    * `:non_cumulative` - sums and histograms with delta or unspecified
      temporality, which remote write cannot represent
    * `:invalid` - malformed data points, such as a missing name or value, or
      bucket counts that do not match the bounds

  Labels on each series:

    * `source` - the source name
    * `job` and `instance` - from the `service.namespace`/`service.name` and
      `service.instance.id` resource attributes, when present
    * data point attributes with non-empty UTF-8 strings, numbers or booleans; list
      and map values are skipped. Names are as stored by Logflare, which normalizes
      keys at ingest (e.g. `http.route` becomes `_http_route`)
    * the optional `labels` config map, which wins over attributes on collision

  Labels the adaptor sets (`__name__`, `le`, `source`, `job`, `instance`) always win.
  An attribute or config label with one of those names is kept as `exported_<name>`.
  """

  @behaviour Logflare.Backends.Adaptor

  require Logger

  alias Logflare.Backends.Adaptor.HttpBased.Headers
  alias Logflare.Backends.Adaptor.VictoriaMetricsAdaptor.RemoteWrite
  alias Logflare.Backends.Adaptor.WebhookAdaptor
  alias Logflare.Backends.Backend
  alias Logflare.LogEvent
  alias Logflare.Sources
  alias Logflare.Sources.Source

  @reserved_labels ["__name__", "le", "source", "job", "instance"]
  @config_types %{url: :string, headers: :map, labels: :map}
  @max_float 1.7_976_931_348_623_157e308
  # Snappy encoding of an empty WriteRequest. snappyer returns "" for empty input,
  # which strict snappy decoders reject.
  @empty_write_request <<0>>

  @type drop_reason :: :not_a_metric | :unsupported_type | :non_cumulative | :invalid

  defguardp is_label_char(c) when c in ?a..?z or c in ?A..?Z or c in ?0..?9 or c == ?_

  @spec child_spec({Source.t(), Backend.t()}) :: Supervisor.child_spec()
  def child_spec(arg) do
    %{id: __MODULE__, start: {__MODULE__, :start_link, [arg]}}
  end

  @impl Logflare.Backends.Adaptor
  @spec start_link({Source.t(), Backend.t()}) :: GenServer.on_start()
  def start_link({source, %Backend{} = backend}) do
    WebhookAdaptor.start_link({source, %{backend | config: transform_config(backend)}})
  end

  @impl Logflare.Backends.Adaptor
  @spec format_batch([LogEvent.t()]) :: binary()
  def format_batch(log_events), do: format_batch(log_events, %{})

  @impl Logflare.Backends.Adaptor
  @spec format_batch([LogEvent.t()], map()) :: binary()
  def format_batch(log_events, config) do
    context = %{
      source_names: source_names(log_events),
      static_labels: flat_labels(Map.get(config, :labels))
    }

    {points, drops} =
      Enum.reduce(log_events, {%{}, %{}}, fn event, {points, drops} ->
        case labeled_point(event, context) do
          {:ok, key, point} -> {Map.update(points, key, point, &latest_point(&1, point)), drops}
          {:drop, reason} -> {points, Map.update(drops, reason, 1, &(&1 + 1))}
        end
      end)

    report_drops(drops, length(log_events), Map.get(config, :backend_id))

    points
    |> Enum.reduce(%{}, fn {{family, name, labels, ts_ms}, {_ts_us, point}}, series ->
      Enum.reduce(samples(family, point, name, Map.to_list(labels), ts_ms), series, &add_sample/2)
    end)
    |> Enum.map(fn {labels, samples} -> {labels, List.keysort(samples, 1)} end)
    |> encode_write_request()
  end

  @impl Logflare.Backends.Adaptor
  @spec transform_config(Backend.t()) :: map()
  def transform_config(%_{config: config} = backend) do
    headers =
      (Map.get(config, :headers) || %{})
      |> Headers.normalize_keys()
      |> Map.merge(%{
        "content-type" => "application/x-protobuf",
        "content-encoding" => "snappy",
        "x-prometheus-remote-write-version" => "0.1.0"
      })

    batch_config = %{labels: Map.get(config, :labels), backend_id: Map.get(backend, :id)}

    WebhookAdaptor.http1_batch_config(
      config.url,
      headers,
      &format_webhook_batch(&1, batch_config)
    )
  end

  @impl Logflare.Backends.Adaptor
  @spec cast_config(map(), map()) :: Ecto.Changeset.t()
  def cast_config(params, existing_config \\ %{}) do
    fields = Map.keys(@config_types)
    existing_config = Map.take(existing_config, fields)

    {existing_config, @config_types}
    |> Ecto.Changeset.cast(params, fields)
    |> WebhookAdaptor.unredact_credentials(existing_config)
  end

  @impl Logflare.Backends.Adaptor
  @spec validate_config(Ecto.Changeset.t()) :: Ecto.Changeset.t()
  def validate_config(changeset) do
    changeset
    |> WebhookAdaptor.validate_http_url()
    |> WebhookAdaptor.validate_headers()
  end

  @impl Logflare.Backends.Adaptor
  @spec redact_config(map()) :: map()
  def redact_config(config) do
    config
    |> Map.take(Map.keys(@config_types))
    |> WebhookAdaptor.redact_config()
  end

  @impl Logflare.Backends.Adaptor
  def sanitize_config_for_display(config) do
    config
    |> Map.take(Map.keys(@config_types))
    |> WebhookAdaptor.sanitize_config_for_display()
  end

  @impl Logflare.Backends.Adaptor
  @spec test_connection(Backend.t()) :: :ok | {:error, term()}
  def test_connection(%Backend{} = backend) do
    backend = %{backend | config: transform_config(backend)}
    WebhookAdaptor.test_connection(backend, @empty_write_request)
  end

  defp format_webhook_batch(events, config) do
    case format_batch(events, config) do
      "" -> :skip
      payload -> payload
    end
  end

  defp encode_write_request(series) do
    {:ok, compressed} = series |> RemoteWrite.encode() |> :snappyer.compress()
    compressed
  end

  defp add_sample({labels, sample}, series) do
    Map.update(series, labels, [sample], &[sample | &1])
  end

  defp source_names(log_events) do
    log_events
    |> Enum.map(& &1.source_id)
    |> Enum.uniq()
    |> Map.new(&{&1, source_name(&1)})
  end

  defp source_name(source_id) when is_integer(source_id) do
    case Sources.Cache.get_by_id(source_id) do
      %{name: name} -> name
      _ -> "unknown"
    end
  end

  defp source_name(_source_id), do: "unknown"

  defp labeled_point(%{event_type: :metric, body: body} = event, context) do
    with {:ok, kind} <- series_kind(body),
         {:ok, name} <- metric_name(body["event_message"] || body["metric"]),
         {:ok, family, point} <- data_point(kind, body) do
      labels = series_labels(body, Map.get(context.source_names, event.source_id), context)
      ts_us = timestamp_us(body["timestamp"])
      # Select whole histograms before expanding them into count, sum and bucket series.
      key = {family, name, labels, div(ts_us, 1_000)}
      {:ok, key, {ts_us, point}}
    end
  end

  defp labeled_point(_event, _context), do: {:drop, :not_a_metric}

  defp latest_point({current_us, _}, {candidate_us, _} = candidate)
       when candidate_us >= current_us,
       do: candidate

  defp latest_point(current, _candidate), do: current

  defp series_kind(%{"metric_type" => "gauge"}), do: {:ok, :gauge}
  defp series_kind(%{"metric_type" => "sum"} = body), do: cumulative_kind(body, :value)
  defp series_kind(%{"metric_type" => "histogram"} = body), do: cumulative_kind(body, :histogram)
  defp series_kind(%{"metric_type" => type}) when not is_nil(type), do: {:drop, :unsupported_type}

  defp series_kind(%{"metric" => name, "gauge" => _value}) when is_binary(name) and name != "",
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

  defp metric_name(name) when is_binary(name) and name != "", do: {:ok, sanitize_name(name, true)}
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
      {:ok, :histogram, {count, sum, cumulative_buckets(counts, bounds)}}
    else
      _ -> {:drop, :invalid}
    end
  end

  defp value_point(value) do
    case sample_value(value) do
      {:ok, value} -> {:ok, :value, value}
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
        {{format_float(bound), cumulative}, cumulative}
      end)

    buckets
  end

  defp samples(:value, value, name, labels, ts_ms) do
    [{[{"__name__", name} | labels], {value, ts_ms}}]
  end

  defp samples(:histogram, {count, sum, buckets}, name, labels, ts_ms) do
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

  defp series_labels(body, source_name, context) do
    adaptor_labels =
      body["resource"]
      |> resource_labels()
      |> Map.put("source", source_name || "unknown")

    body["attributes"]
    |> flat_labels()
    |> Map.merge(context.static_labels)
    |> export_reserved()
    |> Map.merge(adaptor_labels)
  end

  # LogEvent.make/2 stores keys in BigQuery column form, so `service.name` arrives as
  # `_service_name`. Both forms are accepted.
  defp resource_labels(%{} = resource) do
    name = string_attr(resource, "service.name", "_service_name")
    namespace = string_attr(resource, "service.namespace", "_service_namespace")
    instance = string_attr(resource, "service.instance.id", "_service_instance_id")
    job = if name && namespace, do: namespace <> "/" <> name, else: name

    for {key, value} <- [{"job", job}, {"instance", instance}], value != nil, into: %{} do
      {key, value}
    end
  end

  defp resource_labels(_resource), do: %{}

  defp string_attr(map, key, normalized_key) do
    value = Map.get(map, key) || Map.get(map, normalized_key)
    if is_binary(value) and value != "" and String.valid?(value), do: value
  end

  # Repeats the prefix when `exported_<name>` is itself taken, as Prometheus does.
  defp export_reserved(labels) do
    Enum.reduce(@reserved_labels, labels, fn name, acc ->
      case Map.pop(acc, name) do
        {nil, acc} -> acc
        {value, acc} -> Map.put(acc, exported_name(acc, "exported_" <> name), value)
      end
    end)
  end

  defp exported_name(labels, name) do
    if Map.has_key?(labels, name), do: exported_name(labels, "exported_" <> name), else: name
  end

  # Prometheus treats an empty label value as an absent label, and an empty name is
  # invalid, so both are skipped.
  defp flat_labels(labels) when is_map(labels) do
    Enum.reduce(labels, %{}, fn {key, value}, acc ->
      with true <- is_binary(key) or is_atom(key),
           {:ok, value} <- label_value(value),
           name when name != "" <- sanitize_name(to_string(key), false) do
        Map.put(acc, name, value)
      else
        _ -> acc
      end
    end)
  end

  defp flat_labels(_labels), do: %{}

  defp label_value(value) when is_binary(value) and value != "" do
    if String.valid?(value), do: {:ok, value}, else: :error
  end

  defp label_value(value) when is_float(value), do: {:ok, format_float(value)}
  defp label_value(value) when is_integer(value) or is_boolean(value), do: {:ok, to_string(value)}
  defp label_value(_value), do: :error

  # Prometheus identifiers are [a-zA-Z_][a-zA-Z0-9_]*, plus `:` in metric names. Other
  # bytes, including each byte of a multi-byte character, become `_`.
  defp sanitize_name(name, colon?) do
    sanitized = if valid_name?(name, colon?), do: name, else: replace_invalid(name, colon?)

    case sanitized do
      <<c, _rest::binary>> when c in ?0..?9 -> "_" <> sanitized
      _ -> sanitized
    end
  end

  defp valid_name?(<<c, rest::binary>>, colon?) when is_label_char(c),
    do: valid_name?(rest, colon?)

  defp valid_name?(<<?:, rest::binary>>, true), do: valid_name?(rest, true)
  defp valid_name?(<<>>, _colon?), do: true
  defp valid_name?(_name, _colon?), do: false

  defp replace_invalid(name, colon?) do
    for <<c <- name>>, into: "" do
      if is_label_char(c) or (colon? and c == ?:), do: <<c>>, else: "_"
    end
  end

  # Matches the plain decimal form Prometheus uses for `le` values, e.g. "1000" and
  # "0.005", where Float.to_string/1 would give "1.0e3".
  defp format_float(value) when is_integer(value), do: Integer.to_string(value)

  defp format_float(value) when abs(value) < 1.0e15 do
    integer = trunc(value)
    if integer == value, do: Integer.to_string(integer), else: format_fraction(value)
  end

  defp format_float(value), do: format_fraction(value)

  defp format_fraction(value) do
    short = :erlang.float_to_binary(value, [:short])

    if String.contains?(short, "e"),
      do: value |> Decimal.from_float() |> Decimal.to_string(:normal),
      else: short
  end

  # LogEvent.make/2 normalizes body["timestamp"] to microseconds.
  defp timestamp_us(us) when is_integer(us), do: us
  defp timestamp_us(_), do: System.system_time(:millisecond) * 1_000

  @spec report_drops(%{drop_reason() => pos_integer()}, non_neg_integer(), term()) :: :ok
  defp report_drops(drops, _total, _backend_id) when map_size(drops) == 0, do: :ok

  defp report_drops(drops, total, backend_id) do
    for {reason, count} <- drops do
      :telemetry.execute(
        [:logflare, :backends, :victoria_metrics, :drop],
        %{count: count},
        %{reason: reason, backend_id: backend_id}
      )
    end

    # Log and trace events routed here are expected noise; only metric drops warn.
    metric_drops = Map.delete(drops, :not_a_metric)

    if map_size(metric_drops) > 0 do
      dropped = Enum.reduce(metric_drops, 0, fn {_reason, count}, acc -> acc + count end)

      Logger.warning(
        "Dropping #{dropped} of #{total} VictoriaMetrics metric event(s): #{inspect(metric_drops)}",
        backend_id: backend_id
      )
    end

    :ok
  end
end
