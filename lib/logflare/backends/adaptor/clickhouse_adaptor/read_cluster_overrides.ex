defmodule Logflare.Backends.Adaptor.ClickHouseAdaptor.ReadClusterOverrides do
  @moduledoc """
  Ordered, backend-managed routing rules for ClickHouse endpoint queries.
  """

  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.QueryClassSettings
  alias Logflare.Endpoints.EndpointQuery

  @rule_keys ~w(match read_cluster note)
  @selector_keys ~w(endpoint_id endpoint_name endpoint_version label)
  @max_endpoint_id 9_223_372_036_854_775_807

  @type match_result :: {String.t(), pos_integer()} | nil

  @spec targets(map()) :: [String.t()]
  def targets(config),
    do: targets(config[:read_only_urls] || %{}, config[:query_class_settings] || %{})

  @spec targets(map(), map()) :: [String.t()]
  def targets(urls, policies) do
    clusters = Map.keys(urls)
    classes = Enum.filter(Map.keys(policies), &QueryClassSettings.class_label?/1)

    Enum.sort(Enum.uniq(["quarantine" | clusters ++ classes]))
  end

  @spec endpoint_labels(map()) :: [String.t()]
  def endpoint_labels(conditions), do: Map.keys(conditions) -- @selector_keys

  @spec validate([map()], map(), map()) :: :ok | {:error, String.t()}
  def validate([], _urls, _policies), do: :ok

  def validate(rules, urls, policies) do
    targets = MapSet.new(targets(urls, policies))

    rules
    |> Enum.with_index(1)
    |> Enum.reduce_while(:ok, fn {rule, index}, :ok ->
      case validate_rule(rule, targets) do
        :ok -> {:cont, :ok}
        {:error, reason} -> {:halt, {:error, "Rule #{index}: #{reason}"}}
      end
    end)
  end

  @spec validate_rule(map(), MapSet.t(String.t())) :: :ok | {:error, String.t()}
  defp validate_rule(%{"match" => match, "read_cluster" => target} = rule, targets)
       when is_map(match) and map_size(match) > 0 and is_binary(target) and target != "" do
    cond do
      Map.keys(rule) -- @rule_keys != [] ->
        {:error, "unknown rule field"}

      not is_binary(Map.get(rule, "note", "")) ->
        {:error, "note must be a string"}

      is_map_key(match, "endpoint_version") and
          not valid_endpoint_version?(match["endpoint_version"]) ->
        {:error, "endpoint_version must be a canonical positive integer string (for example, 1)"}

      not Enum.all?(match, &valid_condition?/1) ->
        {:error, "invalid match condition"}

      MapSet.member?(targets, target) ->
        :ok

      true ->
        {:error, "target must have a read cluster or query-class policy"}
    end
  end

  defp validate_rule(_rule, _targets),
    do: {:error, "expected a nonempty match map and a read_cluster"}

  @spec valid_endpoint_id?(term()) :: boolean()
  def valid_endpoint_id?(id), do: is_integer(id) and id > 0 and id <= @max_endpoint_id

  @spec valid_endpoint_version?(term()) :: boolean()
  defp valid_endpoint_version?(version),
    do: is_binary(version) and Regex.match?(~r/\A[1-9][0-9]*\z/, version)

  @spec valid_condition?({term(), term()}) :: boolean()
  defp valid_condition?({"endpoint_id", id}), do: valid_endpoint_id?(id)

  defp valid_condition?({key, value}),
    do: is_binary(key) and key != "" and is_binary(value) and value != ""

  @spec match(map(), EndpointQuery.t() | nil, String.t() | nil) :: match_result()
  def match(%{read_cluster_overrides: [_ | _] = rules}, %EndpointQuery{} = endpoint, requested) do
    rules
    |> Stream.with_index(1)
    |> Enum.find_value(fn {%{"match" => conditions, "read_cluster" => target}, index} ->
      if Enum.all?(conditions, &matches?(&1, endpoint, requested)), do: {target, index}
    end)
  end

  def match(_config, _endpoint, _requested), do: nil

  @spec matches?({String.t(), term()}, EndpointQuery.t(), String.t() | nil) :: boolean()
  defp matches?({"endpoint_id", expected}, endpoint, _requested), do: endpoint.id == expected
  defp matches?({"endpoint_name", expected}, endpoint, _requested), do: endpoint.name == expected
  defp matches?({"label", expected}, _endpoint, requested), do: requested == expected

  defp matches?({"endpoint_version", expected}, %{version_number: version}, _requested)
       when is_integer(version),
       do: Integer.to_string(version) == expected

  defp matches?({"endpoint_version", _expected}, _endpoint, _requested), do: false

  defp matches?({key, expected}, endpoint, _requested),
    do: Map.get(endpoint.parsed_labels || %{}, key) == expected
end
