defmodule Logflare.RulesTest do
  use Logflare.DataCase

  alias Logflare.Rules
  alias Logflare.Rules.Rule
  alias Logflare.Sources
  alias Logflare.Backends
  alias Logflare.Backends.SourceSup
  alias Logflare.Sources.SourceRouter
  alias Logflare.SystemMetrics.AllLogsLogged
  alias GoogleApi.BigQuery.V2.Model.{TableSchema, TableFieldSchema}

  test "list_rules" do
    user = insert(:user)
    source = insert(:source, user: user)
    backend = insert(:backend, sources: [source], user: user)
    assert [] = Rules.list_rules(source)
    assert [] = Rules.list_rules(backend)

    insert(:rule, source: source, backend: backend)
    assert [_] = Rules.list_rules(source)
    assert [_] = Rules.list_rules(backend)
  end

  test "list_rules_with_backend" do
    user = insert(:user)
    source = insert(:source, user: user)
    backend = insert(:backend, user: user)
    insert(:rule, source: source)
    assert [] = Rules.list_rules_with_backend(source)

    insert(:rule, source: source, backend: backend)
    assert [_] = Rules.list_rules_with_backend(source)
  end

  test "create_rule/1 from attrs" do
    user = insert(:user)
    source = insert(:source, user: user)

    assert {:ok,
            %Rule{
              lql_string: "a:testing",
              lql_filters: [_]
            } = rule} =
             Rules.create_rule(%{
               source_id: source.id,
               lql_string: "a:testing"
             })

    assert {:ok, _rule} = Rules.delete_rule(rule)

    refute Rules.get_rule(rule.id)
  end

  test "create_rule/1 with a sink token string of an existing source" do
    user = insert(:user)
    source = insert(:source, user: user)
    sink = insert(:source, user: user)

    assert {:ok, %Rule{} = rule} =
             Rules.create_rule(%{
               source_id: source.id,
               lql_string: "a:testing",
               sink: Atom.to_string(sink.token)
             })

    assert rule.sink == sink.token
    assert Rules.get_rule(rule.id).sink == sink.token
  end

  test "create_rule/1 with an unknown sink token string returns an error and creates no atom" do
    user = insert(:user)
    source = insert(:source, user: user)
    sink = Ecto.UUID.generate()

    assert {:error, %Ecto.Changeset{errors: errors}} =
             Rules.create_rule(%{source_id: source.id, lql_string: "a:testing", sink: sink})

    assert {"does not exist", [constraint: :foreign, constraint_name: "rules_sink_fkey"]} =
             errors[:sink]

    assert_raise ArgumentError, fn -> String.to_existing_atom(sink) end
  end

  test "create_rule/1 rejects a sink that is not a UUID" do
    user = insert(:user)
    source = insert(:source, user: user)

    assert {:error, %Ecto.Changeset{errors: errors}} =
             Rules.create_rule(%{
               source_id: source.id,
               lql_string: "a:testing",
               sink: "not-a-uuid"
             })

    assert Keyword.has_key?(errors, :sink)
  end

  test "create_rule/1 with an unknown backend returns an error" do
    source = insert(:source, user: insert(:user))

    assert {:error, %Ecto.Changeset{errors: errors}} =
             Rules.create_rule(%{
               source_id: source.id,
               backend_id: -1,
               lql_string: "a:testing"
             })

    assert {"does not exist", [constraint: :foreign, constraint_name: "rules_backend_id_fkey"]} =
             errors[:backend_id]
  end

  test "create_rule/1 with backend" do
    user = insert(:user)
    source = insert(:source, user: user)
    backend = insert(:backend, sources: [source], user: user)

    assert {:ok,
            %Rule{
              id: rule_id,
              lql_string: "a:testing",
              lql_filters: [_]
            } = rule} =
             Rules.create_rule(%{
               source_id: source.id,
               backend_id: backend.id,
               lql_string: "a:testing"
             })

    assert {:ok, %Rule{id: ^rule_id}} = Rules.fetch_rule_by(user_id: user.id)

    # delete the rule
    assert {:ok, _rule} = Rules.delete_rule(rule)

    refute Rules.get_rule(rule.id)

    assert {:error, :not_found} = Rules.fetch_rule_by(user_id: user.id)
  end

  describe "create_rule/2" do
    test "creates a rule with valid LQL string and source" do
      user = insert(:user)
      source = insert(:source, user: user)

      insert(:source_schema,
        source: source,
        bigquery_schema: %TableSchema{
          fields: [
            %TableFieldSchema{name: "message", type: "STRING"},
            %TableFieldSchema{name: "timestamp", type: "TIMESTAMP"},
            %TableFieldSchema{name: "level", type: "STRING"}
          ]
        }
      )

      params = %{
        "lql_string" => "level:error"
      }

      assert {:ok, %Rule{} = rule} = Rules.create_rule(params, source)
      assert rule.lql_string == "level:error"
      assert rule.source_id == source.id
      assert rule.token != nil
      assert is_list(rule.lql_filters)
      assert [_ | _rest] = rule.lql_filters
    end

    test "ignores a source_id in the params" do
      user = insert(:user)
      source = insert(:source, user: user)
      other = insert(:source, user: user)

      insert(:source_schema,
        source: source,
        bigquery_schema: TestUtils.build_bq_schema(%{"level" => "string"})
      )

      params = %{"lql_string" => "level:error", "source_id" => other.id}

      assert {:ok, %Rule{} = rule} = Rules.create_rule(params, source)
      assert rule.source_id == source.id
    end

    test "creates a rule with backend_id when provided" do
      user = insert(:user)
      source = insert(:source, user: user)
      backend = insert(:backend, user: user)

      insert(:source_schema,
        source: source,
        bigquery_schema: %TableSchema{
          fields: [
            %TableFieldSchema{name: "message", type: "STRING"},
            %TableFieldSchema{name: "timestamp", type: "TIMESTAMP"},
            %TableFieldSchema{name: "level", type: "STRING"}
          ]
        }
      )

      params = %{
        "lql_string" => "level:info",
        "backend_id" => backend.id
      }

      assert {:ok, %Rule{} = rule} = Rules.create_rule(params, source)
      assert rule.lql_string == "level:info"
      assert rule.source_id == source.id
      assert rule.backend_id == backend.id
    end

    test "returns error when LQL string is invalid due to field not found" do
      user = insert(:user)
      source = insert(:source, user: user)

      insert(:source_schema,
        source: source,
        bigquery_schema: %TableSchema{
          fields: [
            %TableFieldSchema{name: "message", type: "STRING"},
            %TableFieldSchema{name: "timestamp", type: "TIMESTAMP"},
            %TableFieldSchema{name: "level", type: "STRING"}
          ]
        }
      )

      params = %{
        "lql_string" => "nonexistent_field:error"
      }

      assert {:error, :field_not_found, _suggested_query, _error_message} =
               Rules.create_rule(params, source)
    end

    test "returns error when lql_string is empty" do
      user = insert(:user)
      source = insert(:source, user: user)

      insert(:source_schema,
        source: source,
        bigquery_schema:
          TestUtils.build_bq_schema(%{
            "test" => %{"nested" => 123, "listical" => ["testing", "123"]}
          })
      )

      params = %{
        "lql_string" => ""
      }

      assert {:error, %Ecto.Changeset{} = changeset} = Rules.create_rule(params, source)
      assert changeset.valid? == false
      assert errors_on(changeset).lql_string == ["can't be blank"]
    end

    test "ignores a source_id param and scopes the rule to the given source" do
      user = insert(:user)
      source = insert(:source, user: user)
      victim_source = insert(:source, user: insert(:user))
      insert(:source_schema, source: source)

      params = %{"lql_string" => "testing", "source_id" => victim_source.id}

      assert {:ok, %Rule{} = rule} = Rules.create_rule(params, source)
      assert rule.source_id == source.id
      assert [] = Rules.list_rules(victim_source)
    end

    test "rejects a backend_id not owned by the source owner" do
      user = insert(:user)
      source = insert(:source, user: user)
      victim_backend = insert(:backend, user: insert(:user))
      insert(:source_schema, source: source)

      params = %{"lql_string" => "testing", "backend_id" => victim_backend.id}

      assert {:error, %Ecto.Changeset{} = changeset} = Rules.create_rule(params, source)
      assert errors_on(changeset).backend_id == ["does not exist"]
      assert [] = Rules.list_rules(source)
    end

    test "rejects a sink not owned by the source owner" do
      user = insert(:user)
      source = insert(:source, user: user)
      victim_source = insert(:source, user: insert(:user))
      insert(:source_schema, source: source)

      params = %{"lql_string" => "testing", "sink" => Atom.to_string(victim_source.token)}

      assert {:error, %Ecto.Changeset{} = changeset} = Rules.create_rule(params, source)
      assert errors_on(changeset).sink == ["does not exist"]
      assert [] = Rules.list_rules(source)
    end

    test "accepts a sink owned by the source owner" do
      user = insert(:user)
      source = insert(:source, user: user)
      sink_source = insert(:source, user: user)
      insert(:source_schema, source: source)

      params = %{"lql_string" => "testing", "sink" => Atom.to_string(sink_source.token)}

      assert {:ok, %Rule{} = rule} = Rules.create_rule(params, source)
      assert rule.sink == sink_source.token
    end
  end

  test "update_rule" do
    user = insert(:user)
    source = insert(:source, user: user)
    rule = insert(:rule, source: source)

    assert {:ok, %Rule{lql_string: "a:1 b:2 c:3", lql_filters: [_, _, _]}} =
             Rules.update_rule(rule, %{lql_string: "a:1 b:2 c:3"})

    assert {:error, %Ecto.Changeset{} = changeset} =
             Rules.update_rule(rule, %{lql_string: nil})

    assert changeset.valid? == false
    assert errors_on(changeset).lql_string == ["can't be blank"]
  end

  describe "SourceSup management" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user_id: user.id)
      {:ok, source: source, user: user}
    end

    test "on rule creation with a backend, update SourceSup of the related source if SourceSup is started",
         %{source: source, user: user} do
      backend = insert(:backend, user: user)
      start_supervised!({SourceSup, source})
      # create the rule
      via = Backends.via_source(source, SourceSup)
      prev_length = Supervisor.which_children(via) |> length()

      assert {:ok, _} =
               Rules.create_rule(%{
                 source_id: source.id,
                 backend_id: backend.id,
                 lql_string: "a:testing"
               })

      assert Supervisor.which_children(via) |> length() > prev_length
    end

    test "on rule deletion with a backend, update SourceSup of the related source", %{
      source: source,
      user: user
    } do
      backend = insert(:backend, user: user)
      [rule1, rule2] = insert_pair(:rule, backend: backend, source: source)
      start_supervised!({SourceSup, source})
      # create the rule
      via = Backends.via_source(source, SourceSup)
      prev_length = Supervisor.which_children(via) |> length()
      assert {:ok, _} = Rules.delete_rule(rule1)
      assert {:ok, _} = Rules.delete_rule(rule2)
      assert Supervisor.which_children(via) |> length() < prev_length
    end

    test "multiple rules on same source, same backend, does not crash SourceSup", %{
      source: source,
      user: user
    } do
      backend = insert(:backend, user: user)
      insert_pair(:rule, source: source, backend: backend)
      start_supervised!({SourceSup, source})
    end

    test "when source is routed, should ensure that backend is started on the SourceSup",
         %{source: source, user: user} do
      start_supervised!(AllLogsLogged)

      backend = insert(:backend, user: user)
      start_supervised!({SourceSup, source})
      # create the rule
      via = Backends.via_source(source, SourceSup)
      prev_length = Supervisor.which_children(via) |> length()

      insert(:rule, source: source, backend: backend, lql_string: "testing")

      source = Sources.get_by_and_preload(id: source.id)
      # should not be started yet
      assert Supervisor.which_children(via) |> length() == prev_length

      # route the source
      le = build(:log_event, source: source, message: "testing123")
      SourceRouter.route_to_sinks_and_ingest(le, source)

      :timer.sleep(200)
      assert Supervisor.which_children(via) |> length() > prev_length
    end
  end
end
