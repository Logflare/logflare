defmodule Logflare.Sql.BigQueryConsumer do
  @moduledoc """
  Authorizes the relations in BigQuery endpoint consumer SQL: every table reference must name an
  endpoint CTE or a CTE the consumer defines, wherever it appears.
  """

  alias Logflare.Sql.AstUtils

  @relations ~w(Table Derived NestedJoin UNNEST Pivot Unpivot)
  @unsupported_relation "Table functions and other non-CTE relations are not allowed in sandboxed BigQuery SQL"

  @spec validate([map()], [map()]) :: :ok | {:error, String.t()}
  def validate(cte_ast, consumer_ast) do
    allowed = MapSet.union(cte_names(cte_ast), cte_names(consumer_ast))

    case AstUtils.collect_from_ast(consumer_ast, &relation_error(&1, allowed)) do
      [] -> :ok
      [error | _rest] -> {:error, error}
    end
  end

  @spec cte_names([map()]) :: MapSet.t(String.t())
  defp cte_names(ast) do
    ast
    |> AstUtils.collect_from_ast(fn
      {"cte_tables", tables} when is_list(tables) ->
        {:collect, for(%{"alias" => %{"name" => %{"value" => name}}} <- tables, do: name)}

      _node ->
        :skip
    end)
    |> List.flatten()
    |> MapSet.new()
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
