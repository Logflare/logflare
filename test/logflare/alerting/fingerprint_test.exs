defmodule Logflare.Alerting.FingerprintTest do
  use Logflare.DataCase, async: true

  alias Logflare.Alerting.Fingerprint
  alias Logflare.Repo

  test "compute/2 hashes the rule key and the group-by values sorted by key" do
    expected =
      :crypto.hash(:sha256, "db.conns\x1ffunction=f1\x1fproject=p1")
      |> Base.encode16(case: :lower)
      |> binary_part(0, 32)

    assert Fingerprint.compute("db.conns", %{"project" => "p1", "function" => "f1"}) == expected
  end

  test "sql/3 for Postgres matches compute/2, hashing NULL as an empty string" do
    sql = Fingerprint.sql(:pg_sql, "db.conns", ["project", "function"])

    for {project, function} <- [{"p1", "f1"}, {nil, nil}] do
      %{rows: [[fingerprint]]} =
        Repo.query!("SELECT #{sql} FROM (SELECT $1::text AS project, $2::text AS function) c", [
          project,
          function
        ])

      assert fingerprint ==
               Fingerprint.compute("db.conns", %{"project" => project, "function" => function})
    end
  end

  test "sql/3 for ClickHouse" do
    assert Fingerprint.sql(:ch_sql, "r", ["project", "function"]) ==
             "lower(substring(hex(SHA256(concat('r', char(31), 'function=', " <>
               "ifNull(toString(`function`), ''), char(31), 'project=', " <>
               "ifNull(toString(`project`), '')))), 1, 32))"
  end

  test "sql/3 for BigQuery" do
    assert Fingerprint.sql(:bq_sql, "r", ["project"]) ==
             "substr(to_hex(sha256(concat('r', code_points_to_string([31]), 'project=', " <>
               "ifnull(cast(`project` as string), '')))), 1, 32)"
  end
end
