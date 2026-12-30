defmodule Logflare.Alerting.Fingerprint do
  @moduledoc """
  Issue fingerprint: the first 32 hex characters of the SHA-256 of the alert token and the
  row's fields sorted by key, in deterministic external term format.
  """

  alias Logflare.Alerting.AlertQuery

  @doc """
  Returns the 32-character lowercase hex fingerprint of the row for the alert. Only the
  columns named in the comma-separated `fingerprint_keys` are hashed, in any order, and missing
  ones hash as `nil`. When unset, the whole row is hashed except `id`, `timestamp` and
  `event_message`.
  """
  @spec compute(AlertQuery.t(), map()) :: String.t()
  def compute(%AlertQuery{token: token, fingerprint_keys: keys}, row) do
    fields = row |> fields(keys) |> Enum.sort()

    :crypto.hash(:sha256, :erlang.term_to_binary({token, fields}, [:deterministic]))
    |> Base.encode16(case: :lower)
    |> binary_part(0, 32)
  end

  defp fields(row, nil), do: Map.drop(row, ~w(id timestamp event_message))

  defp fields(row, keys),
    do: for(key <- String.split(keys, [",", " "], trim: true), do: {key, row[key]})
end
