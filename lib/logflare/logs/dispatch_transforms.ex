defmodule Logflare.Logs.DispatchTransforms do
  @moduledoc """
  Transforms applied to a source's events when they are dispatched, before routing: key-value
  enrichment, then enrichment rules, then drop fields, in one pass over the events.
  """

  alias Logflare.EnrichmentRules
  alias Logflare.EnrichmentRules.Cache
  alias Logflare.LogEvent
  alias Logflare.Sources.Source

  @spec apply_all([LogEvent.t()], Source.t()) :: [LogEvent.t()]
  def apply_all([], _source), do: []

  def apply_all(events, %Source{id: source_id} = source) do
    compiled = Cache.compiled_by_source_id(source_id)
    Enum.map(events, &apply_one(&1, source, compiled))
  end

  @spec apply_one(LogEvent.t(), Source.t(), EnrichmentRules.compiled() | nil) :: LogEvent.t()
  defp apply_one(%LogEvent{via_rule_id: id} = event, _source, _compiled) when id != nil,
    do: event

  defp apply_one(%LogEvent{} = event, source, compiled) do
    event
    |> LogEvent.apply_key_values(source)
    |> EnrichmentRules.apply_compiled(compiled)
    |> LogEvent.apply_drop_fields(source)
  end
end
