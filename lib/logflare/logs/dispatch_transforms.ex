defmodule Logflare.Logs.DispatchTransforms do
  @moduledoc """
  Transforms applied to a source's events when they are dispatched, before routing: key-value
  enrichment, then enrichment rules, then drop fields, in one pass over the events.
  """

  alias Logflare.EnrichmentRules
  alias Logflare.EnrichmentRules.Cache
  alias Logflare.LogEvent
  alias Logflare.Sources.Source

  @doc """
  Applies the source's transforms to each event that was not routed. Events are left unchanged when
  every one was routed, and enrichment rules are skipped when they cannot be loaded.
  """
  @spec apply_all([LogEvent.t()], Source.t()) :: [LogEvent.t()]
  def apply_all(events, %Source{} = source) do
    if Enum.all?(events, &routed?/1) do
      events
    else
      source = parse_transforms(source)
      compiled = compiled_rules(source, length(events))
      Enum.map(events, &apply_one(&1, source, compiled))
    end
  end

  @spec apply_one(LogEvent.t(), Source.t(), EnrichmentRules.compiled() | nil) :: LogEvent.t()
  defp apply_one(%LogEvent{via_rule_id: id} = event, _source, _compiled) when id != nil,
    do: event

  defp apply_one(%LogEvent{} = event, source, compiled) do
    event
    |> LogEvent.apply_key_values(source)
    |> EnrichmentRules.apply_compiled(compiled)
    |> LogEvent.apply_drop_fields(source)
    |> recache_sizes(event)
  end

  @spec recache_sizes(LogEvent.t(), LogEvent.t()) :: LogEvent.t()
  defp recache_sizes(%LogEvent{accounted_bytes: nil} = event, %LogEvent{accounted_bytes: bytes})
       when is_integer(bytes),
       do: LogEvent.cache_sizes(event)

  defp recache_sizes(%LogEvent{} = event, _original), do: event

  @spec routed?(LogEvent.t()) :: boolean()
  defp routed?(%LogEvent{via_rule_id: id}), do: id != nil

  @spec compiled_rules(Source.t(), non_neg_integer()) :: EnrichmentRules.compiled() | nil
  defp compiled_rules(%Source{id: source_id}, count) do
    case Cache.compiled_by_source_id(source_id) do
      %{} = compiled ->
        compiled

      nil ->
        nil

      {:error, _reason} ->
        :telemetry.execute([:logflare, :enrichment_rules, :unavailable], %{count: count}, %{})
        nil
    end
  end

  @spec parse_transforms(Source.t()) :: Source.t()
  defp parse_transforms(%Source{} = source) do
    source
    |> parse_key_values()
    |> parse_drop_fields()
  end

  @spec parse_key_values(Source.t()) :: Source.t()
  defp parse_key_values(%Source{transform_key_values_parsed: nil} = source),
    do: Source.parse_key_values_config(source)

  defp parse_key_values(%Source{} = source), do: source

  @spec parse_drop_fields(Source.t()) :: Source.t()
  defp parse_drop_fields(%Source{transform_drop_fields_parsed: nil} = source),
    do: Source.parse_drop_fields_config(source)

  defp parse_drop_fields(%Source{} = source), do: source
end
