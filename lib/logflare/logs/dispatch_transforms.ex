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
      compiled = compiled_rules(source)
      Enum.map(events, &apply_one(&1, source, compiled))
    end
  end

  @spec apply_one(LogEvent.t(), Source.t(), EnrichmentRules.compiled() | nil) :: LogEvent.t()
  defp apply_one(%LogEvent{via_rule_id: id} = event, _source, _compiled) when id != nil,
    do: event

  defp apply_one(%LogEvent{body: body} = event, source, compiled) do
    event
    |> LogEvent.apply_key_values(source)
    |> EnrichmentRules.apply_compiled(compiled)
    |> LogEvent.apply_drop_fields(source)
    |> recache_sizes(body)
  end

  defp recache_sizes(%LogEvent{body: body} = event, original_body) when body === original_body,
    do: event

  defp recache_sizes(%LogEvent{} = event, _original_body), do: LogEvent.cache_sizes(event)

  defp routed?(%LogEvent{via_rule_id: id}), do: id != nil

  @spec compiled_rules(Source.t()) :: EnrichmentRules.compiled() | nil
  defp compiled_rules(%Source{id: source_id}) do
    case Cache.compiled_by_source_id(source_id) do
      %{} = compiled -> compiled
      _none_or_error -> nil
    end
  end

  @spec parse_transforms(Source.t()) :: Source.t()
  defp parse_transforms(%Source{} = source) do
    source
    |> parse_key_values()
    |> parse_drop_fields()
  end

  defp parse_key_values(%Source{transform_key_values_parsed: nil} = source),
    do: Source.parse_key_values_config(source)

  defp parse_key_values(%Source{} = source), do: source

  defp parse_drop_fields(%Source{transform_drop_fields_parsed: nil} = source),
    do: Source.parse_drop_fields_config(source)

  defp parse_drop_fields(%Source{} = source), do: source
end
