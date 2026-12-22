defmodule Logflare.Logs.DispatchTransforms do
  @moduledoc """
  The source's transforms, split across the two points they can run at.

  `apply_pre_spool/2` runs at ingest, before an event can reach the spool: copy fields and the
  drop LQL filter. Keeping the filter here means a dropped event is never counted, rate limited,
  billed or written to the spool.

  `apply_all/2` runs at dispatch: key-value enrichment, enrichment rules, drop fields, validation
  and the custom event message. Events whose key values are not cached wait for one batched
  lookup of their keys.
  """

  alias Logflare.EnrichmentRules
  alias Logflare.EnrichmentRules.Cache
  alias Logflare.KeyValues
  alias Logflare.LogEvent
  alias Logflare.Rules.Rule
  alias Logflare.Sources.Source
  alias Logflare.Sources.SourceRouter

  @doc """
  Applies the source's copy fields and drop LQL filter, and returns the events to keep. Events
  matching the filter are left out. Routed events keep their body and only get the filter.
  """
  @spec apply_pre_spool([LogEvent.t()], Source.t()) :: [LogEvent.t()]
  def apply_pre_spool([], %Source{}), do: []

  def apply_pre_spool(events, %Source{} = source) do
    source = parse_copy_fields(source)

    {kept, tally} =
      Enum.reduce(events, {[], %{}}, fn event, {kept, tally} ->
        case copy_and_mark(event, source) do
          %LogEvent{drop: true} -> {kept, bump(tally, :drop_lql)}
          event -> {[event | kept], tally}
        end
      end)

    emit_telemetry(tally, source)
    Enum.reverse(kept)
  end

  @spec copy_and_mark(LogEvent.t(), Source.t()) :: LogEvent.t()
  defp copy_and_mark(%LogEvent{via_rule_id: id} = event, source) when id != nil,
    do: mark_dropped_by_lql(event, source)

  defp copy_and_mark(%LogEvent{} = event, source) do
    event
    |> LogEvent.apply_copy_fields(source)
    |> mark_dropped_by_lql(source)
  end

  @doc """
  Applies the source's dispatch transforms to each event, and returns the events to dispatch,
  with their sizes cached, and the events that failed validation. Routed events only get the
  custom event message, and enrichment rules are skipped when they cannot be loaded.
  """
  @spec apply_all([LogEvent.t()], Source.t()) :: {[LogEvent.t()], [LogEvent.t()]}
  def apply_all(events, %Source{} = source) do
    source = parse_transforms(source)
    compiled = compiled_rules(events, source)
    first_pass = Enum.map(events, &apply_cached(&1, source, compiled))
    fetch_missed(first_pass, source)

    {kept, rejected, tally} =
      Enum.reduce(first_pass, {[], [], %{}}, fn
        {:done, event}, acc -> classify(event, acc)
        {:miss, event, _keys}, acc -> event |> apply_one(source, compiled) |> classify(acc)
      end)

    emit_telemetry(tally, source)
    {Enum.reverse(kept), Enum.reverse(rejected)}
  end

  @spec apply_cached(LogEvent.t(), Source.t(), EnrichmentRules.compiled() | nil) ::
          {:done, LogEvent.t()} | {:miss, LogEvent.t(), [String.t()]}
  defp apply_cached(%LogEvent{via_rule_id: id} = event, source, _compiled) when id != nil,
    do: {:done, LogEvent.apply_custom_event_message(event, source)}

  defp apply_cached(%LogEvent{} = event, source, compiled) do
    case LogEvent.transform_cached(event, source, compiled) do
      {:ok, transformed} -> {:done, finish(transformed, source)}
      {:miss, keys} -> {:miss, event, keys}
    end
  end

  @spec fetch_missed([{:done, LogEvent.t()} | {:miss, LogEvent.t(), [String.t()]}], Source.t()) ::
          :ok
  defp fetch_missed(first_pass, %Source{user_id: user_id}) do
    case for({:miss, _event, keys} <- first_pass, do: keys) do
      [] ->
        :ok

      missed ->
        :telemetry.execute(
          [:logflare, :key_values, :dispatch, :deferred],
          %{count: length(missed)},
          %{}
        )

        KeyValues.Cache.prefetch(user_id, Enum.concat(missed))
    end
  end

  @spec apply_one(LogEvent.t(), Source.t(), EnrichmentRules.compiled() | nil) :: LogEvent.t()
  defp apply_one(%LogEvent{} = event, source, compiled) do
    event
    |> LogEvent.transform(source, compiled)
    |> finish(source)
  end

  @spec finish(LogEvent.t(), Source.t()) :: LogEvent.t()
  defp finish(event, source) do
    event
    |> LogEvent.validate(source)
    |> LogEvent.apply_custom_event_message(source)
  end

  @spec classify(LogEvent.t(), {[LogEvent.t()], [LogEvent.t()], map()}) ::
          {[LogEvent.t()], [LogEvent.t()], map()}
  defp classify(%LogEvent{valid: false} = event, {kept, rejected, tally}),
    do: {kept, [event | rejected], bump(tally, :rejected)}

  defp classify(%LogEvent{} = event, {kept, rejected, tally}),
    do: {[LogEvent.cache_sizes(event) | kept], rejected, tally}

  @spec bump(map(), atom()) :: map()
  defp bump(tally, reason), do: Map.update(tally, reason, 1, &(&1 + 1))

  @spec mark_dropped_by_lql(LogEvent.t(), Source.t()) :: LogEvent.t()
  defp mark_dropped_by_lql(%LogEvent{valid: false} = event, _source), do: event
  defp mark_dropped_by_lql(%LogEvent{} = event, %Source{drop_lql_string: nil}), do: event
  defp mark_dropped_by_lql(%LogEvent{} = event, %Source{drop_lql_string: ""}), do: event
  defp mark_dropped_by_lql(%LogEvent{} = event, %Source{drop_lql_filters: []}), do: event

  defp mark_dropped_by_lql(%LogEvent{} = event, %Source{drop_lql_filters: filters}) do
    if SourceRouter.Sequential.route_with_lql_rules?(event, %Rule{lql_filters: filters}),
      do: %{event | drop: true},
      else: event
  end

  @spec routed?(LogEvent.t()) :: boolean()
  defp routed?(%LogEvent{via_rule_id: id}), do: id != nil

  @spec compiled_rules([LogEvent.t()], Source.t()) :: EnrichmentRules.compiled() | nil
  defp compiled_rules(events, %Source{} = source) do
    if Enum.all?(events, &routed?/1),
      do: nil,
      else: load_compiled_rules(source, length(events))
  end

  @spec load_compiled_rules(Source.t(), non_neg_integer()) :: EnrichmentRules.compiled() | nil
  defp load_compiled_rules(%Source{id: source_id}, count) do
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

  @spec emit_telemetry(map(), Source.t()) :: :ok
  defp emit_telemetry(tally, %Source{id: source_id, token: token}) do
    for {reason, count} <- tally do
      :telemetry.execute(
        [:logflare, :logs, :ingest_logs, reason],
        %{count: count},
        %{source_id: source_id, source_token: token}
      )
    end

    :ok
  end

  @spec parse_transforms(Source.t()) :: Source.t()
  defp parse_transforms(%Source{} = source) do
    source
    |> parse_key_values()
    |> parse_drop_fields()
  end

  @spec parse_copy_fields(Source.t()) :: Source.t()
  defp parse_copy_fields(%Source{transform_copy_fields_parsed: nil} = source),
    do: Source.parse_copy_fields_config(source)

  defp parse_copy_fields(%Source{} = source), do: source

  @spec parse_key_values(Source.t()) :: Source.t()
  defp parse_key_values(%Source{transform_key_values_parsed: nil} = source),
    do: Source.parse_key_values_config(source)

  defp parse_key_values(%Source{} = source), do: source

  @spec parse_drop_fields(Source.t()) :: Source.t()
  defp parse_drop_fields(%Source{transform_drop_fields_parsed: nil} = source),
    do: Source.parse_drop_fields_config(source)

  defp parse_drop_fields(%Source{} = source), do: source
end
