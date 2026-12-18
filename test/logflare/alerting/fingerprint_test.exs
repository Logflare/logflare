defmodule Logflare.Alerting.FingerprintTest do
  use ExUnit.Case, async: true

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Alerting.Fingerprint

  @alert %AlertQuery{token: "7488a646-e31f-11e4-aace-600308960662"}
  @row %{"name" => "High CPU", "severity" => "critical", "host" => "a"}

  test "compute/2 hashes the alert token and the row sorted by key" do
    assert Fingerprint.compute(@alert, @row) == "9d86a01b8c52129c95007af2c2824479"
  end

  test "compute/2 ignores the id, timestamp and event_message fields" do
    defaults = %{"id" => Ecto.UUID.generate(), "timestamp" => 1, "event_message" => "m"}

    assert Fingerprint.compute(@alert, Map.merge(@row, defaults)) ==
             Fingerprint.compute(@alert, @row)
  end

  test "compute/2 separates issues by any row value and by alert" do
    refute Fingerprint.compute(@alert, %{@row | "host" => "b"}) ==
             Fingerprint.compute(@alert, @row)

    refute Fingerprint.compute(%{@alert | token: Ecto.UUID.generate()}, @row) ==
             Fingerprint.compute(@alert, @row)
  end
end
