defmodule Logflare.Lql.BackendTransformer.PostgresExecutionTest do
  use Logflare.DataCase, async: true

  import Ecto.Query

  alias Logflare.Lql
  alias Logflare.Lql.Parser
  alias Logflare.Lql.Rules

  @table "lql_postgres_execution_events"

  setup do
    Repo.query!(
      "CREATE TEMP TABLE #{@table} (id text, event_message text, tags jsonb, body jsonb)"
    )

    insert_event("match", %{
      "metadata" => %{
        "status" => 500,
        "level" => "error",
        "cached" => true,
        "tags" => ["prod-eu", "api"],
        "user" => %{"email" => "a@b.c"}
      },
      "attributes" => %{"order_id" => "o1"}
    })

    insert_event("other", %{
      "metadata" => %{
        "status" => 200,
        "level" => "info",
        "cached" => false,
        "tags" => ["staging"],
        "user" => %{"email" => "x@y.z"},
        "region" => "eu"
      },
      "attributes" => %{"order_id" => "o2"}
    })

    :ok
  end

  describe "filters on nested fields" do
    for lql <- [
          "m.level:error",
          ~s|m.user.email:"a@b.c"|,
          "attributes.order_id:o1",
          "m.status:500",
          "m.status:>300",
          "m.status:>=500",
          "m.status:400..599",
          "m.cached:true",
          ~s|m.level:~"^err"|,
          "m.region:NULL",
          "m.tags:@>api",
          ~s|m.tags:@>~"^prod"|,
          "-m.level:info"
        ] do
      test "`#{lql}` returns only the matching event" do
        assert matching_ids(unquote(lql)) == ["match"]
      end
    end

    test "a quote in a filter value is compared literally" do
      assert matching_ids(~s|m.level:"error' OR '1'='1"|) == []
    end
  end

  test "selects the value of a nested field" do
    {:ok, rules} = Parser.parse("s:m.user.email m.level:error")

    query =
      from(e in @table, select: %{})
      |> Lql.apply_select_rules(Rules.get_select_rules(rules), dialect: :postgres)
      |> Lql.apply_filter_rules(Rules.get_filter_rules(rules), dialect: :postgres)

    assert [%{"metadata.user.email" => "a@b.c"}] = Repo.all(query)
  end

  test "filters on top-level fields keep matching" do
    assert matching_ids("event_message:match") == ["match"]
    assert matching_ids("tags:@>api") == ["match"]
  end

  defp matching_ids(lql) do
    {:ok, rules} = Parser.parse(lql)

    from(e in @table, select: e.id, order_by: e.id)
    |> Lql.apply_filter_rules(Rules.get_filter_rules(rules), dialect: :postgres)
    |> Repo.all()
  end

  defp insert_event(id, body) do
    Repo.query!("INSERT INTO #{@table} VALUES ($1, $1, $2, $3)", [
      id,
      body["metadata"]["tags"],
      body
    ])
  end
end
