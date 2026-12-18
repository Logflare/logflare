defmodule Logflare.Sources.SourceRouter do
  alias Logflare.Backends
  alias Logflare.Backends.Backend
  alias Logflare.Backends.SourceSup
  alias Logflare.LogEvent, as: LE
  alias Logflare.Rules.Rule
  alias Logflare.Sources
  alias Logflare.Sources.Source

  @default_router Logflare.Sources.SourceRouter.RulesTree

  @typep result :: :ok | {:error, :source_unavailable | :database_unavailable}

  @callback matching_rules(LE.t(), Source.t()) :: [Rule.t()] | {:error, :database_unavailable}

  @doc "Routes best-effort and returns the original input."
  @spec route_to_sinks_and_ingest(LE.t() | [LE.t()], Source.t(), module()) :: LE.t() | [LE.t()]
  def route_to_sinks_and_ingest(events, source, router \\ @default_router) do
    route(List.wrap(events), source, router)
    events
  end

  @doc """
  Attempts every matching route and reports transient failures to the caller.
  Deleted sinks and routes excluded by a directive are not failed deliveries.
  """
  @spec route([LE.t()], Source.t(), module()) :: result()
  def route(events, source, router \\ @default_router) do
    if Enum.any?(events, &is_nil(&1.via_rule_id)) do
      path = Sources.get_directive_path(source, Sources.only_default_backends_directive())

      Enum.reduce(events, :ok, fn
        %LE{via_rule_id: nil} = le, result -> route_event(le, source, router, path, result)
        %LE{}, result -> result
      end)
    else
      :ok
    end
  end

  defp route_event(le, source, router, path, result) do
    only_default? = Sources.directive_set?(path, le)

    with rules when is_list(rules) <- router.matching_rules(le, source) do
      Enum.reduce(rules, result, fn rule, acc ->
        rule
        |> deliver(le, source, only_default?)
        |> record_result(rule, source, acc)
      end)
    end
  end

  # Validation rejections are terminal, not a reason to replay a queue message.
  defp record_result({:error, errors}, _rule, _source, acc) when is_list(errors), do: acc

  defp record_result({:error, reason}, rule, source, acc) do
    :telemetry.execute(
      [:logflare, :sources, :source_router, :dropped],
      %{count: 1},
      %{reason: reason, source_id: source.id, rule_id: rule.id}
    )

    case reason do
      :source_not_found -> acc
      :database_unavailable -> {:error, reason}
      _other -> {:error, :source_unavailable}
    end
  end

  defp record_result(_result, _rule, _source, acc), do: acc

  defp deliver(%Rule{backend_id: id} = rule, le, source, only_default?) when id != nil do
    with %Backend{} = backend <- lookup_backend(id),
         true <- not only_default? or backend.default_ingest?,
         :ok <- ensure_rule_child(rule, backend) do
      Backends.ingest_logs([%{le | via_rule_id: rule.id}], source, backend)
    end
  end

  defp deliver(%Rule{sink: sink} = rule, le, _source, _only_default?) when sink != nil do
    with %Source{} = target <- Sources.Cache.get_by_token_or_primary(sink) do
      routed = %{
        le
        | source_id: target.id,
          source_uuid: target.token,
          source_name: target.name,
          via_rule_id: rule.id
      }

      Backends.ingest_logs([routed], Sources.refresh_source_metrics_for_ingest(target))
    end
  end

  defp deliver(%Rule{}, _le, _source, _only_default?), do: :ok

  defp lookup_backend(id) do
    with nil <- Backends.Cache.get_backend(id) do
      case Backends.read_backend_from_primary(id) do
        {:ok, backend} -> backend
        {:error, _reason} -> {:error, :database_unavailable}
      end
    end
  end

  defp ensure_rule_child(_rule, %Backend{consolidated_ingest?: true}), do: :ok

  defp ensure_rule_child(rule, _backend) do
    if SourceSup.rule_child_started?(rule) do
      :ok
    else
      case SourceSup.start_rule_child(rule) do
        {:ok, _pid} -> :ok
        {:ok, _pid, _info} -> :ok
        {:error, {:already_started, _pid}} -> :ok
        _other -> {:error, :source_unavailable}
      end
    end
  end
end
