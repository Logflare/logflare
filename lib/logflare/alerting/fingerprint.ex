defmodule Logflare.Alerting.Fingerprint do
  @moduledoc """
  Issue fingerprint: the first 32 hex characters of the SHA-256 of the rule key and the
  `key=value` group-by pairs sorted by key, joined by the unit separator (code point 31).

  `sql/3` builds the same value in ClickHouse, BigQuery and Postgres SQL. The rule key and
  the group-by keys must be validated identifiers, as `Logflare.Alerting.AlertQuery` ensures.
  """

  @spec compute(String.t(), %{String.t() => term()}) :: String.t()
  def compute(rule_key, group_by_values) do
    pairs = for {key, value} <- Enum.sort(group_by_values), do: "\x1f#{key}=#{value}"

    :crypto.hash(:sha256, [rule_key | pairs])
    |> Base.encode16(case: :lower)
    |> binary_part(0, 32)
  end

  @spec sql(:ch_sql | :bq_sql | :pg_sql, String.t(), [String.t()]) :: String.t()
  def sql(dialect, rule_key, group_by_keys) do
    parts =
      for key <- Enum.sort(group_by_keys),
          part <- [separator(dialect), "'#{key}='", value(dialect, key)],
          do: part

    hash(dialect, Enum.join(["'#{rule_key}'" | parts], ", "))
  end

  defp separator(:ch_sql), do: "char(31)"
  defp separator(:bq_sql), do: "code_points_to_string([31])"
  defp separator(:pg_sql), do: "chr(31)"

  defp value(:ch_sql, key), do: "ifNull(toString(`#{key}`), '')"
  defp value(:bq_sql, key), do: "ifnull(cast(`#{key}` as string), '')"
  defp value(:pg_sql, key), do: ~s|coalesce("#{key}"::text, '')|

  defp hash(:ch_sql, input), do: "lower(substring(hex(SHA256(concat(#{input}))), 1, 32))"
  defp hash(:bq_sql, input), do: "substr(to_hex(sha256(concat(#{input}))), 1, 32)"

  defp hash(:pg_sql, input),
    do: "left(encode(sha256(convert_to(concat(#{input}), 'UTF8')), 'hex'), 32)"
end
