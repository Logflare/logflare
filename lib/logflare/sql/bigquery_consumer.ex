defmodule Logflare.Sql.BigQueryConsumer do
  @moduledoc """
  Authorizes the relations in BigQuery endpoint consumer SQL: every table reference must name an
  endpoint CTE or a consumer CTE that is in scope where the reference appears.
  """

  alias Logflare.Sql.AstUtils

  @relations ~w(Table Derived NestedJoin UNNEST Pivot Unpivot)
  @unsupported_relation "Table functions and other non-CTE relations are not allowed in sandboxed BigQuery SQL"

  @spec validate([map()], [map()]) :: :ok | {:error, String.t()}
  def validate(cte_ast, consumer_ast) do
    case collect_errors(consumer_ast, endpoint_cte_names(cte_ast)) do
      [] -> :ok
      [error | _rest] -> {:error, error}
    end
  end

  @spec endpoint_cte_names([map()]) :: MapSet.t(String.t())
  defp endpoint_cte_names(cte_ast) do
    cte_ast
    |> Enum.map(fn
      %{"Query" => %{"with" => with}} -> with_names(with)
      _statement -> MapSet.new()
    end)
    |> Enum.reduce(MapSet.new(), &MapSet.union/2)
  end

  @spec with_names(map() | nil) :: MapSet.t(String.t())
  defp with_names(%{"cte_tables" => tables}) when is_list(tables),
    do: MapSet.new(for %{"alias" => %{"name" => %{"value" => name}}} <- tables, do: name)

  defp with_names(_with), do: MapSet.new()

  @spec collect_errors(term(), MapSet.t(String.t())) :: [String.t()]
  defp collect_errors(
         %{"with" => %{"recursive" => true} = with, "body" => _body} = query,
         visible
       ),
       do: collect_entry_errors(query, MapSet.union(visible, with_names(with)))

  defp collect_errors(%{"with" => %{"cte_tables" => ctes}, "body" => _body} = query, visible)
       when is_list(ctes) do
    {cte_errors, visible} = Enum.flat_map_reduce(ctes, visible, &collect_cte_errors/2)
    cte_errors ++ collect_entry_errors(Map.delete(query, "with"), visible)
  end

  defp collect_errors(%{} = node, visible), do: collect_entry_errors(node, visible)

  defp collect_errors(nodes, visible) when is_list(nodes),
    do: Enum.flat_map(nodes, &collect_errors(&1, visible))

  defp collect_errors(_leaf, _visible), do: []

  @spec collect_cte_errors(map(), MapSet.t(String.t())) :: {[String.t()], MapSet.t(String.t())}
  defp collect_cte_errors(%{"alias" => %{"name" => %{"value" => name}}} = cte, visible),
    do: {collect_errors(cte, visible), MapSet.put(visible, name)}

  defp collect_cte_errors(cte, visible), do: {collect_errors(cte, visible), visible}

  @spec collect_entry_errors(map(), MapSet.t(String.t())) :: [String.t()]
  defp collect_entry_errors(node, visible) do
    Enum.flat_map(node, fn {_key, value} = entry ->
      case relation_error(entry, visible) do
        {:collect, error} -> [error]
        :skip -> collect_errors(value, visible)
      end
    end)
  end

  @spec relation_error(term(), MapSet.t(String.t())) :: {:collect, String.t()} | :skip
  defp relation_error({"Table", %{"name" => name, "args" => nil}}, allowed) when is_list(name),
    do: table_error(name, allowed)

  defp relation_error({"Table", _table}, _allowed), do: {:collect, @unsupported_relation}

  defp relation_error({key, %{} = relation}, _allowed)
       when key in ["relation", "table"] and map_size(relation) == 1 do
    if relation |> Map.keys() |> hd() |> Kernel.in(@relations),
      do: :skip,
      else: {:collect, @unsupported_relation}
  end

  defp relation_error({"pipe_operators", [_ | _]}, _allowed),
    do: {:collect, "Pipe syntax is not supported in sandboxed BigQuery SQL"}

  defp relation_error(_node, _allowed), do: :skip

  @spec table_error(list(), MapSet.t(String.t())) :: {:collect, String.t()} | :skip
  defp table_error([%{"Identifier" => %{"value" => name}}], allowed) do
    if MapSet.member?(allowed, name),
      do: :skip,
      else: {:collect, "Table not found in CTE: (#{name})"}
  end

  defp table_error(name, _allowed) do
    qualified = name |> AstUtils.object_name_values() |> Enum.join(".")
    {:collect, "Table not found in CTE: (#{qualified})"}
  end
end
