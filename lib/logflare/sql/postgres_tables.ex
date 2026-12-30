defmodule Logflare.Sql.PostgresTables do
  @moduledoc """
  Checks which tables a Postgres query reads.

  Postgres resolves a table name to a CTE only where that CTE is in scope, and otherwise to a
  real table. A CTE that isn't recursive can't read itself or a later CTE.
  """

  alias Logflare.Sql.AstUtils

  # Without quotes, Postgres calls these as functions in `FROM`, even next to a CTE with that name.
  @function_keywords ~w(
    current_catalog
    current_date
    current_role
    current_schema
    current_time
    current_timestamp
    current_user
    localtime
    localtimestamp
    session_user
    system_user
    user
  )

  @doc """
  Returns an error unless every table in the query is a CTE in scope or `allowed?` accepts it.

  `allowed?` receives the parts of the table name, folded to lowercase where they are unquoted.
  """
  @spec validate([map()], ([String.t()] -> boolean())) :: :ok | {:error, String.t()}
  def validate(statements, allowed?) when is_list(statements) and is_function(allowed?, 1),
    do: check(statements, [], allowed?)

  @spec check(term(), [String.t()], ([String.t()] -> boolean())) :: :ok | {:error, String.t()}
  defp check(
         %{"with" => %{"cte_tables" => ctes} = with_clause, "body" => _} = query,
         scope,
         allowed?
       ) do
    names = Enum.map(ctes, &folded(&1["alias"]["name"]))

    with :ok <- check_ctes(ctes, with_clause["recursive"], names, scope, allowed?),
         do: check(Map.delete(query, "with"), names ++ scope, allowed?)
  end

  defp check({"Table", %{"name" => [_ | _] = parts} = table}, scope, allowed?) do
    names = Enum.map(parts, &folded(&1["Identifier"]))

    # A name with arguments is a function call, whatever the CTEs are called.
    if is_nil(table["args"]) and not function_keyword?(parts) and
         (cte?(names, scope) or allowed?.(names)),
       do: check(Map.delete(table, "name"), scope, allowed?),
       else: {:error, "can't find source #{qualified_name(parts)}"}
  end

  defp check({"Table", _table}, _scope, _allowed?), do: {:error, "Unsupported table expression"}

  # `SELECT ... INTO` creates a table.
  defp check({"into", into}, _scope, _allowed?) when not is_nil(into),
    do: {:error, "Only SELECT queries allowed"}

  defp check(nodes, scope, allowed?) when is_map(nodes) or is_list(nodes) do
    Enum.reduce_while(nodes, :ok, fn node, :ok ->
      case check(node, scope, allowed?) do
        :ok -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  end

  defp check({_key, value}, scope, allowed?), do: check(value, scope, allowed?)
  defp check(_value, _scope, _allowed?), do: :ok

  defp check_ctes(ctes, true, names, scope, allowed?), do: check(ctes, names ++ scope, allowed?)

  defp check_ctes(ctes, _recursive, names, scope, allowed?) do
    ctes
    |> Enum.zip(names)
    |> Enum.reduce_while({:ok, scope}, fn {cte, name}, {:ok, visible} ->
      case check(cte, visible, allowed?) do
        :ok -> {:cont, {:ok, [name | visible]}}
        error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, _visible} -> :ok
      error -> error
    end
  end

  defp cte?([name], scope), do: name in scope
  defp cte?(_names, _scope), do: false

  defp function_keyword?([%{"Identifier" => %{"quote_style" => nil} = name}]),
    do: folded(name) in @function_keywords

  defp function_keyword?(_parts), do: false

  defp qualified_name(parts), do: parts |> AstUtils.object_name_values() |> Enum.join(".")

  @spec folded(map() | nil) :: String.t() | nil
  defp folded(%{"value" => value, "quote_style" => nil}), do: String.downcase(value, :ascii)
  defp folded(%{"value" => value}), do: value
  defp folded(_part), do: nil
end
