defmodule Logflare.Backends.Adaptor.VictoriaMetricsAdaptor do
  @moduledoc """
  Backend adaptor for VictoriaMetrics using Prometheus remote write protocol (v0.1.0).

  The payload is protobuf-encoded and snappy block-compressed before POST. The URL
  should point to the VictoriaMetrics remote-write endpoint, e.g.
  https://victoriametrics.example.com/api/v1/write.

  Only metric events are sent. See `Samples` for the supported types and drop reasons, and
  `Labels` for the labels on each series. Dropped events are counted in a
  `[:logflare, :backends, :victoria_metrics, :drop]` telemetry event per reason, and a batch
  that drops metric events also logs a warning.
  """

  @behaviour Logflare.Backends.Adaptor

  require Logger

  alias Logflare.Backends.Adaptor.HttpBased.Headers
  alias Logflare.Backends.Adaptor.VictoriaMetricsAdaptor.Labels
  alias Logflare.Backends.Adaptor.VictoriaMetricsAdaptor.RemoteWrite
  alias Logflare.Backends.Adaptor.VictoriaMetricsAdaptor.Samples
  alias Logflare.Backends.Adaptor.WebhookAdaptor
  alias Logflare.Backends.Backend
  alias Logflare.LogEvent
  alias Logflare.Sources.Source

  @config_types %{url: :string, headers: :map, labels: :map}
  # Snappy encoding of an empty WriteRequest. snappyer returns "" for empty input,
  # which strict snappy decoders reject.
  @empty_write_request <<0>>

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
    static_labels = Labels.normalize(Map.get(config, :labels))

    {series, drops} =
      Enum.reduce(log_events, {%{}, %{}}, fn event, {series, drops} ->
        case Samples.from_event(event, static_labels) do
          {:ok, labeled} -> {Enum.reduce(labeled, series, &add_sample/2), drops}
          {:drop, reason} -> {series, Map.update(drops, reason, 1, &(&1 + 1))}
        end
      end)

    report_drops(drops, length(log_events), Map.get(config, :backend_id))

    series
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

  @spec report_drops(%{Samples.drop_reason() => pos_integer()}, non_neg_integer(), term()) :: :ok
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
