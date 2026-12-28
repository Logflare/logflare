defmodule Logflare.Sql.BigQuerySandbox do
  @moduledoc """
  Rejects raw strings and backtick identifiers in sandboxed BigQuery SQL that BigQuery would end
  at a different place than the parser, because BigQuery lets a backslash escape the closing quote.
  """

  alias Logflare.Sql.AstUtils

  @raw_literals ~w(
    SingleQuotedRawStringLiteral DoubleQuotedRawStringLiteral
    TripleSingleQuotedRawStringLiteral TripleDoubleQuotedRawStringLiteral
  )
  @identifier_error "Quoted identifiers in sandboxed BigQuery SQL cannot contain backslashes or backticks"
  @raw_string_error "Raw string literals in sandboxed BigQuery SQL cannot end with an odd number of backslashes"

  @spec validate(term()) :: :ok | {:error, String.t()}
  def validate(ast) do
    case AstUtils.collect_from_ast(ast, &quoting_error/1) do
      [] -> :ok
      [error | _rest] -> {:error, error}
    end
  end

  @spec quoting_error(term()) :: {:collect, String.t()} | :skip
  defp quoting_error(%{"quote_style" => "`", "value" => value}) when is_binary(value) do
    if String.contains?(value, ["\\", "`"]), do: {:collect, @identifier_error}, else: :skip
  end

  defp quoting_error({kind, value}) when kind in @raw_literals and is_binary(value) do
    if odd_trailing_backslashes?(value), do: {:collect, @raw_string_error}, else: :skip
  end

  defp quoting_error(_node), do: :skip

  @spec odd_trailing_backslashes?(String.t()) :: boolean()
  defp odd_trailing_backslashes?(value) do
    [trailing] = Regex.run(~r/\\*\z/, value)
    rem(byte_size(trailing), 2) == 1
  end
end
