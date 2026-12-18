defmodule Logflare.Alerting.Fingerprint do
  @moduledoc """
  Issue fingerprint: the first 32 hex characters of the SHA-256 of the alert token and the
  row's fields sorted by key, in deterministic external term format. The `id`, `timestamp`
  and `event_message` fields are left out.
  """

  alias Logflare.Alerting.AlertQuery

  @doc """
  Returns the 32-character lowercase hex fingerprint of the row for the alert, ignoring the
  row's `id`, `timestamp` and `event_message` fields.
  """
  @spec compute(AlertQuery.t(), map()) :: String.t()
  def compute(%AlertQuery{token: token}, row) do
    fields = row |> Map.drop(~w(id timestamp event_message)) |> Enum.sort()

    :crypto.hash(:sha256, :erlang.term_to_binary({token, fields}, [:deterministic]))
    |> Base.encode16(case: :lower)
    |> binary_part(0, 32)
  end
end
