defmodule Logflare.Logs.EnrichFields do
  @moduledoc """
  Parses the `lf-enrich-fields` ingest header: comma-separated `field=value` pairs that are set
  on every event of the request.

  Fields use the path syntax of enrichment rule set fields: dot syntax for nested fields and `m.`
  for `metadata.`. The `id`, `event_message` and `timestamp` fields cannot be set. Values are
  strings.
  """

  alias Logflare.EnrichmentRules.EnrichmentRule

  @type fields :: [{[String.t()], String.t()}]

  @spec parse(String.t() | nil) :: {:ok, fields()} | {:error, String.t()}
  def parse(header) when header in [nil, ""], do: {:ok, []}

  def parse(header) when is_binary(header) do
    header
    |> String.split(",", trim: true)
    |> Enum.reduce_while({:ok, []}, fn pair, {:ok, acc} ->
      case parse_pair(pair) do
        {:ok, field} -> {:cont, {:ok, [field | acc]}}
        error -> {:halt, error}
      end
    end)
    |> then(fn
      {:ok, fields} -> {:ok, Enum.reverse(fields)}
      error -> error
    end)
  end

  @spec parse_pair(String.t()) :: {:ok, {[String.t()], String.t()}} | {:error, String.t()}
  defp parse_pair(pair) do
    case pair |> String.split("=", parts: 2) |> Enum.map(&String.trim/1) do
      [path, value] when value != "" ->
        with :ok <- EnrichmentRule.validate_set_path(path),
             do: {:ok, {EnrichmentRule.parse_path(path), value}}

      _ ->
        {:error, "expected field=value, got: #{inspect(String.trim(pair))}"}
    end
  end
end
