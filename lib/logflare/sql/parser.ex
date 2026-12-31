defmodule Logflare.Sql.Parser do
  @moduledoc """
  Provides functionality for converting SQL queries into an AST and back to SQL strings.

  This leverages the [sqlparser](https://crates.io/crates/sqlparser) Rust crate to handle SQL parsing and AST generation.
  """

  import Logflare.Utils.Guards

  alias Logflare.Sql.AstUtils
  alias Logflare.Sql.ClickHouseSandbox

  @valid_dialects ~w(bigquery clickhouse postgres)

  @max_query_bytes 1_048_576
  @unsupported_syntax_error "Unsupported query syntax"

  @string_quotes %{
    "SingleQuotedString" => "'",
    "DoubleQuotedString" => "\"",
    "TripleSingleQuotedString" => "'",
    "TripleDoubleQuotedString" => "\""
  }

  # Whole words are matched too, so a string prefix or a `$` inside a name isn't read as the start
  # of a string.
  @postgres_quoted_or_word ~r/
    [eE]'[^'\\]*+(?:(?:\\.|'')[^'\\]*+)*+'
    | '[^']*+(?:''[^']*+)*+'
    | "[^"]*+(?:""[^"]*+)*+"
    | (\$(?:[A-Za-z_\x80-\xff][\w\x80-\xff]*+)?\$).*?\1
    | [A-Za-z_\x80-\xff][\w$\x80-\xff]*+
  /xs

  defmodule Native do
    @moduledoc false

    use Rustler, otp_app: :logflare, crate: "sqlparser_ex"

    # When your NIF is loaded, it will override this function.
    def parse(_dialect, _query), do: :erlang.nif_error(:nif_not_loaded)
    def parse_clickhouse_converted(_query), do: :erlang.nif_error(:nif_not_loaded)
    def to_string(_query), do: :erlang.nif_error(:nif_not_loaded)
  end

  @doc """
  Attempts to parse a SQL query into AST based on the specified dialect.

  Queries larger than #{@max_query_bytes} bytes are refused with an error. The native parser
  also limits queries to 20,000 significant tokens and serialized ASTs to 16 MiB. AST JSON
  must fit serde_json's 128-level recursion budget: at most 127 nested objects/arrays,
  including the outer statement array. Exceeding a budget returns `{:error, reason}`.
  """
  @spec parse(dialect :: String.t(), query :: String.t()) ::
          {:ok, map() | [map()]} | {:error, String.t()}
  def parse(_dialect, query) when is_binary(query) and byte_size(query) > @max_query_bytes do
    {:error, too_large_error()}
  end

  def parse(dialect, query) when dialect in @valid_dialects and is_non_empty_binary(query) do
    with {:ok, json} <- Native.parse(dialect, query) do
      Jason.decode(json)
    end
  end

  @doc """
  Parses final internal ClickHouse SQL after parameter conversion, including native positional bindings.
  Customer SQL must use `parse/2` before conversion. The same byte, token, AST JSON size,
  and nesting budgets apply.
  """
  @spec parse_clickhouse_converted(String.t()) :: {:ok, [map()]} | {:error, String.t()}
  def parse_clickhouse_converted(query)
      when is_binary(query) and byte_size(query) > @max_query_bytes do
    {:error, too_large_error()}
  end

  def parse_clickhouse_converted(query) when is_non_empty_binary(query) do
    with {:ok, json} <- Native.parse_clickhouse_converted(query), do: Jason.decode(json)
  end

  @doc false
  @spec max_query_bytes() :: pos_integer()
  def max_query_bytes, do: @max_query_bytes

  defp too_large_error, do: "Query is too large to parse (limit #{@max_query_bytes} bytes)."

  @doc """
  Converts an AST or list of ASTs back into a SQL string.

  String values may print without the escapes a database needs. Use `to_dialect_string/2` for SQL
  that will run on one.

  Returns an error when the AST cannot be deserialized by the parser crate, for
  example when a hand-built node is missing a required field.
  """
  @spec to_string(map() | [map()]) :: {:ok, String.t()} | {:error, String.t()}
  def to_string(ast) when is_map(ast), do: __MODULE__.to_string([ast])

  def to_string(asts) when is_list(asts) do
    asts
    |> Jason.encode!()
    |> Native.to_string()
  end

  @doc """
  Converts a ClickHouse AST or list of ASTs back into a SQL string.

  With `sandboxed_clickhouse_sql: true`, SQL outside the sandboxed subset returns an error.
  """
  @spec to_string(map() | [map()], keyword()) :: {:ok, String.t()} | {:error, String.t()}
  def to_string(ast, opts) do
    if Keyword.get(opts, :sandboxed_clickhouse_sql, false) do
      with :ok <- ClickHouseSandbox.validate(ast), do: to_string_verified(ast, "clickhouse")
    else
      to_dialect_string(ast, "clickhouse")
    end
  end

  @doc """
  Converts an AST or list of ASTs back into a SQL string that `dialect` reads the same way.

  Parsing removes the escapes from string literals, so they are added back in the form `dialect`
  uses.
  """
  @spec to_dialect_string(map() | [map()], String.t()) :: {:ok, String.t()} | {:error, String.t()}
  def to_dialect_string(ast, dialect) when dialect in @valid_dialects,
    do: ast |> escape_strings(dialect) |> __MODULE__.to_string()

  @spec escape_strings(term(), String.t()) :: term()
  defp escape_strings(ast, dialect) when dialect in ["bigquery", "clickhouse"] do
    AstUtils.transform_recursive(ast, dialect, fn
      {kind, value}, "bigquery" when is_map_key(@string_quotes, kind) and is_binary(value) ->
        {kind, escape_bigquery_string(value, @string_quotes[kind])}

      {"SingleQuotedString", value}, "clickhouse" when is_binary(value) ->
        {"SingleQuotedString", escape_clickhouse_string(value)}

      node, _dialect ->
        {:recurse, node}
    end)
  end

  # Postgres strings and quoted identifiers have no backslash escapes, only doubled quotes. The
  # printer leaves an already doubled quote alone, but skips a lone one that follows a backslash.
  defp escape_strings(ast, "postgres") do
    AstUtils.transform_recursive(ast, nil, fn
      {"SingleQuotedString", value}, _data when is_binary(value) ->
        {"SingleQuotedString", String.replace(value, "'", "''")}

      %{"quote_style" => "\"", "value" => value} = identifier, _data when is_binary(value) ->
        %{identifier | "value" => String.replace(value, "\"", "\"\"")}

      node, _data ->
        {:recurse, node}
    end)
  end

  @spec escape_bigquery_string(String.t(), String.t()) :: String.t()
  defp escape_bigquery_string(value, quote) do
    String.replace(value, ["\\", quote, "\n", "\r"], fn
      "\n" -> "\\n"
      "\r" -> "\\r"
      char -> "\\" <> char
    end)
  end

  # The printer doubles a lone quote but treats a quote after a backslash, or a pair of quotes, as
  # already escaped, so those values need every quote escaped here.
  @spec escape_clickhouse_string(String.t()) :: String.t()
  defp escape_clickhouse_string(value) do
    if String.contains?(value, ["\\", "''", <<0>>]) do
      String.replace(value, ["\\", "'", <<0>>], fn
        <<0>> -> "\\0"
        char -> "\\" <> char
      end)
    else
      value
    end
  end

  @doc """
  Serializes an AST and checks that parsing the result in `dialect` gives back the same AST.

  Returns an error when the serialized SQL would be read as a different query, so callers
  never send SQL whose meaning differs from what was validated.
  """
  @spec to_string_verified(map() | [map()], String.t()) ::
          {:ok, String.t()} | {:error, String.t()}
  def to_string_verified(ast, dialect) when is_map(ast), do: to_string_verified([ast], dialect)

  def to_string_verified(asts, dialect) when is_list(asts) and dialect in @valid_dialects do
    with {:ok, sql} <- to_dialect_string(asts, dialect),
         :ok <- check_dollar_quotes(asts, dialect),
         :ok <- check_comments(sql, dialect),
         :ok <- verify_round_trip(asts, dialect, sql),
         do: {:ok, sql}
  end

  # Printed Postgres SQL has no comments. Operator names and optimizer hints can't contain their
  # markers.
  @spec check_comments(String.t(), String.t()) :: :ok | {:error, String.t()}
  defp check_comments(sql, "postgres") do
    unquoted = String.replace(sql, @postgres_quoted_or_word, " ")

    if String.contains?(unquoted, ["--", "/*", "'", "\""]),
      do: {:error, @unsupported_syntax_error},
      else: :ok
  end

  defp check_comments(_sql, _dialect), do: :ok

  # A tag can't start with a digit in Postgres.
  @spec check_dollar_quotes([map()], String.t()) :: :ok | {:error, String.t()}
  defp check_dollar_quotes(asts, "postgres") do
    asts
    |> AstUtils.collect_from_ast(fn
      {"DollarQuotedString", %{"tag" => <<char, _rest::binary>>}} when char in ?0..?9 ->
        {:collect, char}

      _node ->
        :skip
    end)
    |> case do
      [] -> :ok
      _found -> {:error, @unsupported_syntax_error}
    end
  end

  defp check_dollar_quotes(_asts, _dialect), do: :ok

  @spec verify_round_trip([map()], String.t(), String.t()) :: :ok | {:error, String.t()}
  defp verify_round_trip(asts, dialect, sql) do
    case parse(dialect, sql) do
      {:ok, reparsed} ->
        same_ast(normalize(asts, dialect), normalize(List.wrap(reparsed), dialect))

      {:error, "Query is too " <> _limit = reason} ->
        {:error, reason}

      {:error, "sql parser error: Query is too " <> _limit = reason} ->
        {:error, reason}

      {:error, _reason} ->
        {:error, @unsupported_syntax_error}
    end
  end

  @spec same_ast(term(), term()) :: :ok | {:error, String.t()}
  defp same_ast(ast, ast), do: :ok
  defp same_ast(_ast, _reparsed), do: {:error, @unsupported_syntax_error}

  @spec normalize(term(), String.t()) :: term()
  defp normalize(%{"Table" => %{"name" => name} = table} = node, "bigquery")
       when map_size(node) == 1 and is_list(name) do
    normalized = normalize(table, "bigquery")
    %{"Table" => %{normalized | "name" => Enum.flat_map(name, &bigquery_name_parts/1)}}
  end

  # A source name prints unquoted, so its dots separate name parts when it is parsed again.
  defp normalize(%{"Table" => %{"name" => name} = table} = node, "clickhouse")
       when map_size(node) == 1 and is_list(name) do
    normalized = normalize(table, "clickhouse")
    %{"Table" => %{normalized | "name" => Enum.flat_map(name, &clickhouse_name_parts/1)}}
  end

  defp normalize(%{"CompoundIdentifier" => parts} = node, "clickhouse")
       when map_size(node) == 1 and is_list(parts) do
    parts = Enum.flat_map(parts, &clickhouse_name_parts(%{"Identifier" => &1}))
    %{"CompoundIdentifier" => parts}
  end

  defp normalize(%{} = node, dialect) do
    for {key, value} <- node, key != "span", not String.ends_with?(key, "_token"), into: %{} do
      {key, normalize(value, dialect)}
    end
  end

  defp normalize(nodes, dialect) when is_list(nodes), do: Enum.map(nodes, &normalize(&1, dialect))
  defp normalize(value, _dialect), do: value

  @spec clickhouse_name_parts(map()) :: [term()]
  defp clickhouse_name_parts(%{"Identifier" => %{"quote_style" => nil, "value" => value}}),
    do: value |> String.split(".") |> Enum.map(&{:plain, &1})

  defp clickhouse_name_parts(part), do: [normalize(part, "clickhouse")]

  @spec bigquery_name_parts(map()) :: [term()]
  defp bigquery_name_parts(%{"Identifier" => %{"quote_style" => "`", "value" => value}}),
    do: value |> String.split(".") |> Enum.map(&{:quoted, &1})

  defp bigquery_name_parts(%{"Identifier" => %{"quote_style" => nil, "value" => value}}),
    do: [{:plain, value}]

  defp bigquery_name_parts(part), do: [normalize(part, "bigquery")]
end
