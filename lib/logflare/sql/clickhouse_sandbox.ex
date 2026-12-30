defmodule Logflare.Sql.ClickHouseSandbox do
  @moduledoc """
  Restricts quoted AST nodes to a subset that can be safely serialized for sandboxed ClickHouse SQL.
  """

  alias Logflare.Sql.AstUtils

  @unsupported_literals ~w(
    DollarQuotedString DoubleQuotedString TripleSingleQuotedString TripleDoubleQuotedString
    EscapedStringLiteral UnicodeStringLiteral SingleQuotedByteStringLiteral
    DoubleQuotedByteStringLiteral TripleSingleQuotedByteStringLiteral
    TripleDoubleQuotedByteStringLiteral SingleQuotedRawStringLiteral DoubleQuotedRawStringLiteral
    TripleSingleQuotedRawStringLiteral TripleDoubleQuotedRawStringLiteral NationalStringLiteral
    QuoteDelimitedStringLiteral NationalQuoteDelimitedStringLiteral HexStringLiteral
  )

  @doc """
  Rejects quoted identifiers that ClickHouse would read differently than the parser. ClickHouse
  decodes backslash escapes in them, while the parser keeps the backslash as an ordinary character.
  """
  @spec validate_identifiers(term()) :: :ok | {:error, String.t()}
  def validate_identifiers(ast) do
    case AstUtils.collect_from_ast(ast, &identifier_error/1) do
      [] -> :ok
      [error | _rest] -> {:error, error}
    end
  end

  @spec identifier_error(term()) :: {:collect, String.t()} | :skip
  defp identifier_error(%{"quote_style" => quote, "value" => value})
       when quote in ["`", "\""] and is_binary(value),
       do: identifier_value_error(value)

  defp identifier_error({"Dot", %{"key" => key, "quoted" => true}}) when is_binary(key),
    do: identifier_value_error(key)

  defp identifier_error(_node), do: :skip

  @spec identifier_value_error(String.t()) :: {:collect, String.t()} | :skip
  defp identifier_value_error(value) do
    if String.contains?(value, ["\\", <<0>>]),
      do:
        {:collect, "Quoted identifiers in ClickHouse SQL cannot contain backslashes or NUL bytes"},
      else: :skip
  end

  @doc """
  Checks that the AST only uses quoting the sandboxed subset supports.
  """
  @spec validate(term()) :: :ok | {:error, String.t()}
  def validate(%{"quote_style" => quote, "value" => value})
      when quote in ["`", "\""] and is_binary(value) do
    if String.contains?(value, ["\\", quote, <<0>>]) do
      {:error,
       "Quoted identifiers in sandboxed ClickHouse SQL cannot contain backslashes, NUL bytes, or their quote delimiter"}
    else
      :ok
    end
  end

  def validate(%{"quote_style" => quote, "value" => _value}) when not is_nil(quote),
    do: {:error, "Unsupported identifier quote style in sandboxed ClickHouse SQL"}

  def validate(ast) when is_map(ast), do: validate_children(ast, &validate_entry/1)
  def validate(ast) when is_list(ast), do: validate_children(ast, &validate/1)
  def validate(_ast), do: :ok

  @spec validate_entry({String.t(), term()}) :: :ok | {:error, String.t()}
  defp validate_entry({"Datetime64", [_precision, zone]}) when is_binary(zone) do
    if Regex.match?(~r/\A[A-Za-z0-9_+.\/-]+\z/, zone),
      do: :ok,
      else: {:error, "Unsupported DateTime64 timezone in sandboxed ClickHouse SQL"}
  end

  defp validate_entry({"Enum", [members, _width]}),
    do: validate_children(members, &validate_enum/1)

  defp validate_entry({"Set", labels}) when is_list(labels),
    do: validate_children(labels, &validate_string/1)

  defp validate_entry({"Custom", [_name, [_ | _]]}),
    do: {:error, "Custom type modifiers are not supported in sandboxed ClickHouse SQL"}

  defp validate_entry({"SingleQuotedString", value}), do: validate_string(value)

  defp validate_entry({"Dot", %{"key" => key, "quoted" => true}}) when is_binary(key),
    do: validate(%{"quote_style" => "\"", "value" => key})

  defp validate_entry({kind, _value}) when kind in @unsupported_literals,
    do: {:error, "Unsupported string literal syntax in sandboxed ClickHouse SQL"}

  defp validate_entry({_key, value}), do: validate(value)

  @spec validate_enum(map()) :: :ok | {:error, String.t()}
  defp validate_enum(%{"Name" => label}), do: validate_string(label)

  defp validate_enum(%{"NamedValue" => [label, expr]}) do
    with :ok <- validate_string(label), do: validate(expr)
  end

  @spec validate_string(String.t()) :: :ok | {:error, String.t()}
  defp validate_string(value) do
    if String.contains?(value, ["\\", "''", <<0>>]) do
      {:error,
       "String literals in sandboxed ClickHouse SQL cannot contain backslashes, NUL bytes, or consecutive apostrophes"}
    else
      :ok
    end
  end

  @spec validate_children(Enumerable.t(), (term() -> :ok | {:error, String.t()})) ::
          :ok | {:error, String.t()}
  defp validate_children(nodes, validate_node) do
    Enum.reduce_while(nodes, :ok, fn node, :ok ->
      case validate_node.(node) do
        :ok -> {:cont, :ok}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end
end
