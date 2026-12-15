defmodule Logflare.Alerting.FingerprintTest do
  use Logflare.DataCase, async: true

  alias Logflare.Alerting.Fingerprint
  alias Logflare.Repo

  test "compute/2 hashes the rule key and the group-by values sorted by key" do
    assert Fingerprint.compute("db.conns", %{"project" => "p1", "function" => "f1"}) ==
             "93e51179086af445c49fc85cc2244b57"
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

  test "sql/3 for BigQuery" do
    assert Fingerprint.sql(:bq_sql, "r", ["project"]) ==
             "substr(to_hex(sha256(concat('r', code_points_to_string([31]), 'project=', " <>
               "ifnull(cast(`project` as string), '')))), 1, 32)"
  end
end
