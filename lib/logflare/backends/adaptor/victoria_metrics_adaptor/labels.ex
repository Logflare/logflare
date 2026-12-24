defmodule Logflare.Backends.Adaptor.VictoriaMetricsAdaptor.Labels do
  @moduledoc """
  Builds Prometheus labels from log events:

    * `source` and `source_name` - the source UUID and name
    * `job` and `instance` - from the `service.namespace`/`service.name` and
      `service.instance.id` resource attributes, when present
    * data point attributes. Names are as stored by Logflare, which normalizes keys at
      ingest (e.g. `http.route` becomes `_http_route`)
    * static labels from the backend config, which win over attributes on collision

  Other resource attributes and the instrumentation scope are dropped, so streams that
  differ only in those share a series.

  Reserved labels (`__name__`, `le`, `source`, `source_name`, `job`, `instance`) always win.
  An attribute or static label with one of those names is kept as `exported_<name>`.
  """

  alias Logflare.Backends.Adaptor.VictoriaMetricsAdaptor.RemoteWrite
  alias Logflare.LogEvent

  @reserved_labels ["__name__", "le", "source", "source_name", "job", "instance"]

  @type labels :: %{String.t() => String.t()}

  defguardp is_label_char(c) when c in ?a..?z or c in ?A..?Z or c in ?0..?9 or c == ?_

  @doc """
  Builds the labels of an event's series, without `__name__` and `le`.

  `static_labels` must come from `normalize/1`. They win over the event's attributes.
  """
  @spec for_event(LogEvent.t(), labels()) :: [RemoteWrite.label()]
  def for_event(%{body: body} = event, static_labels) do
    adaptor_labels =
      body["resource"]
      |> resource_labels()
      |> Map.put("source", to_string(event.source_uuid))
      |> Map.put("source_name", event.source_name)

    body["attributes"]
    |> normalize()
    |> Map.merge(static_labels)
    |> export_reserved()
    |> Map.merge(adaptor_labels)
    |> Map.to_list()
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

  @doc """
  Converts a map into valid labels, skipping empty names and values that are not non-empty
  UTF-8 strings, numbers or booleans. Anything but a map gives no labels.
  """
  @spec normalize(term()) :: labels()
  def normalize(labels) when is_map(labels) do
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

  def normalize(_labels), do: %{}

  defp label_value(value) when is_binary(value) and value != "" do
    if String.valid?(value), do: {:ok, value}, else: :error
  end

  defp label_value(value) when is_float(value), do: {:ok, format_float(value)}
  defp label_value(value) when is_integer(value) or is_boolean(value), do: {:ok, to_string(value)}
  defp label_value(_value), do: :error

  @doc "Converts a metric name into a valid Prometheus metric name."
  @spec metric_name(String.t()) :: String.t()
  def metric_name(name), do: sanitize_name(name, true)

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

  @doc """
  Formats a number in the plain decimal form Prometheus uses for `le` values, e.g. "1000" and
  "0.005", where `Float.to_string/1` would give "1.0e3".
  """
  @spec format_float(number()) :: String.t()
  def format_float(value) when is_integer(value), do: Integer.to_string(value)

  def format_float(value) when abs(value) < 1.0e15 do
    integer = trunc(value)
    if integer == value, do: Integer.to_string(integer), else: format_fraction(value)
  end

  def format_float(value), do: format_fraction(value)

  defp format_fraction(value) do
    short = :erlang.float_to_binary(value, [:short])

    if String.contains?(short, "e"),
      do: value |> Decimal.from_float() |> Decimal.to_string(:normal),
      else: short
  end
end
