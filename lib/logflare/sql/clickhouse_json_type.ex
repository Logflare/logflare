defmodule Logflare.Sql.ClickHouseJsonType do
  @moduledoc """
  Checks the bounded subset of ClickHouse return types accepted in consumer JSONExtract calls.
  """

  @scalar_types ~w(
    Bool String Int8 Int16 Int32 Int64 Int128 Int256 UInt8 UInt16 UInt32 UInt64 UInt128 UInt256
    Float32 Float64 Date Date32 DateTime DateTime64 UUID IPv4 IPv6
  )
  @max_type_bytes 256
  @max_nesting 6
  @max_tuple_items 16
  @type_tokens ~r/[ \t]+|(?=[(),])|(?<=[(),])/

  @typep parse_result :: {:ok, [String.t()]} | :error

  @spec supported?(term()) :: boolean()
  def supported?(type) when is_binary(type) and byte_size(type) <= @max_type_bytes do
    tokens = Regex.split(@type_tokens, type, trim: true)
    parse_type(tokens, @max_nesting) == {:ok, []}
  end

  def supported?(_type), do: false

  @spec parse_type([String.t()], non_neg_integer()) :: parse_result()
  defp parse_type([scalar | rest], _depth) when scalar in @scalar_types, do: {:ok, rest}

  defp parse_type(["Nullable", "(", scalar, ")" | rest], depth)
       when depth > 0 and scalar in @scalar_types,
       do: {:ok, rest}

  defp parse_type(["Array", "(" | rest], depth) when depth > 0,
    do: parse_wrapped_type(rest, depth - 1)

  defp parse_type(["Map", "(", "String", "," | rest], depth) when depth > 0,
    do: parse_wrapped_type(rest, depth - 1)

  defp parse_type(["Tuple", "(" | rest], depth) when depth > 0,
    do: parse_tuple(rest, depth - 1, @max_tuple_items)

  defp parse_type(_tokens, _depth), do: :error

  @spec parse_wrapped_type([String.t()], non_neg_integer()) :: parse_result()
  defp parse_wrapped_type(tokens, depth) do
    case parse_type(tokens, depth) do
      {:ok, [")" | rest]} -> {:ok, rest}
      _other -> :error
    end
  end

  @spec parse_tuple([String.t()], non_neg_integer(), non_neg_integer()) :: parse_result()
  defp parse_tuple(_tokens, _depth, 0), do: :error

  defp parse_tuple(tokens, depth, remaining) do
    case parse_type(tokens, depth) do
      {:ok, [")" | rest]} -> {:ok, rest}
      {:ok, ["," | rest]} -> parse_tuple(rest, depth, remaining - 1)
      _other -> :error
    end
  end
end
