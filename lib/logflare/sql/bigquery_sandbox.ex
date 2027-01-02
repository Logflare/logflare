defmodule Logflare.Sql.BigQuerySandbox do
  @moduledoc """
  Rejects raw strings, byte strings and backtick identifiers that BigQuery would read differently
  than the parser. BigQuery lets a backslash escape the closing quote and decodes escape sequences
  in quoted identifiers, while the parser keeps the backslash as an ordinary character.

  Also rejects `X'...'`, `N'...'` and `$$...$$`, which the parser accepts but BigQuery doesn't have.
  """

  alias Logflare.Sql.AstUtils

  @verbatim_literals ~w(
    SingleQuotedRawStringLiteral DoubleQuotedRawStringLiteral
    TripleSingleQuotedRawStringLiteral TripleDoubleQuotedRawStringLiteral
    SingleQuotedByteStringLiteral DoubleQuotedByteStringLiteral
    TripleSingleQuotedByteStringLiteral TripleDoubleQuotedByteStringLiteral
  )
  @unsupported_literals ~w(HexStringLiteral NationalStringLiteral DollarQuotedString)
  @identifier_error "Quoted identifiers in BigQuery SQL cannot contain backslashes or backticks"
  @verbatim_literal_error "Raw string and byte literals in BigQuery SQL cannot end with an odd number of backslashes"
  @unsupported_literal_error "X'...', 0x..., N'...' and $$...$$ literals are not supported in BigQuery SQL"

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

  defp quoting_error({kind, value}) when kind in @verbatim_literals and is_binary(value) do
    if odd_trailing_backslashes?(value), do: {:collect, @verbatim_literal_error}, else: :skip
  end

  defp quoting_error({kind, _value}) when kind in @unsupported_literals,
    do: {:collect, @unsupported_literal_error}

  defp quoting_error(_node), do: :skip

  @spec odd_trailing_backslashes?(String.t()) :: boolean()
  defp odd_trailing_backslashes?(value) do
    [trailing] = Regex.run(~r/\\*\z/, value)
    rem(byte_size(trailing), 2) == 1
  end
end
