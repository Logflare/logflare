defmodule Logflare.Alerting.FingerprintTest do
  use ExUnit.Case, async: true

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Alerting.Fingerprint

  @alert %AlertQuery{token: "7488a646-e31f-11e4-aace-600308960662"}
  @row %{"name" => "High CPU", "severity" => "critical", "host" => "a", "count" => 5}

  test "compute/2 hashes the whole row by default, except id, timestamp and event_message" do
    defaults = %{"id" => Ecto.UUID.generate(), "timestamp" => 1, "event_message" => "m"}

    assert Fingerprint.compute(@alert, Map.merge(@row, defaults)) ==
             Fingerprint.compute(@alert, @row)

    refute Fingerprint.compute(@alert, @row) ==
             Fingerprint.compute(@alert, %{@row | "count" => 6})
  end

  test "compute/2 hashes only the fingerprint_keys columns, in any order" do
    alert = %{@alert | fingerprint_keys: "host, severity"}

    assert Fingerprint.compute(alert, @row) == Fingerprint.compute(alert, %{@row | "count" => 6})
    refute Fingerprint.compute(alert, @row) == Fingerprint.compute(alert, %{@row | "host" => "b"})

    assert Fingerprint.compute(alert, @row) ==
             Fingerprint.compute(%{alert | fingerprint_keys: "severity,host"}, @row)
  end

  test "compute/2 separates issues by alert" do
    refute Fingerprint.compute(%{@alert | token: Ecto.UUID.generate()}, @row) ==
             Fingerprint.compute(@alert, @row)
  end
end
