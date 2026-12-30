defmodule Logflare.Sources.SourceRouterTest do
  use Logflare.DataCase

  alias Logflare.Backends
  alias Logflare.Backends.SourceSup
  alias Logflare.LogEvent
  alias Logflare.Lql.Parser
  alias Logflare.Lql.Rules.FilterRule
  alias Logflare.Rules
  alias Logflare.Rules.Rule
  alias Logflare.Sources
  alias Logflare.Sources.SourceRouter
  alias Logflare.SystemMetrics.AllLogsLogged

  @routers [SourceRouter.Sequential, SourceRouter.RulesTree]

  setup do
    start_supervised!(AllLogsLogged)
    insert(:plan)
    user = insert(:user)
    [user: user, backend: insert(:backend, user: user)]
  end

  for router <- @routers do
    describe "#{inspect(router)} handles" do
      test "SourceRouter LE handling", %{user: user, backend: backend} do
        rule = build(:rule, backend: backend, lql_string: "testing")
        source = insert(:source, user: user, rules: [rule])

        start_supervised!({SourceSup, source})

        %LogEvent{} = le = build(:log_event, source: source, message: "testing123")

        assert SourceRouter.route_to_sinks_and_ingest(le, source, unquote(router)) == %LogEvent{
                 le
                 | via_rule_id: rule.id
               }

        assert SourceRouter.route_to_sinks_and_ingest([le], source, unquote(router)) == [
                 %LogEvent{
                   le
                   | via_rule_id: rule.id
                 }
               ]
      end

      test "routes when rules are not loaded on the source", %{user: user, backend: backend} do
        rule = build(:rule, backend: backend, lql_string: "testing")
        source = insert(:source, user: user, rules: [rule]) |> Ecto.reset_fields([:rules])

        start_supervised!({SourceSup, source})

        le = build(:log_event, source: source, message: "testing123")

        assert %LogEvent{via_rule_id: rule_id} =
                 SourceRouter.route_to_sinks_and_ingest(le, source, unquote(router))

        assert rule_id == rule.id
      end

      test "list_includes operator", %{user: user} do
        build_data = fn metadata_val, filter_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: filter_val,
                operator: :list_includes,
                modifiers: %{},
                path: "metadata.list_of_ints"
              }
            ]
          }

          source = insert(:source, user: user, rules: [rule])

          le =
            build(:log_event,
              source: source,
              metadata: %{"list_of_ints" => metadata_val}
            )

          {le, source}
        end

        {le, source} = build_data.([1, 2, 5, 0, -100, 1_000_000], 2)
        assert unquote(router).matching_rules(le, source) == source.rules

        {le, source} = build_data.([], 2)
        assert unquote(router).matching_rules(le, source) == []

        {le, source} = build_data.(["2", "6", "0"], nil)
        assert unquote(router).matching_rules(le, source) == []
      end

      test "list_includes operator on non-list", %{user: user} do
        build_data = fn rule_value, event_value ->
          lql_string = "user_agent:@>#{rule_value}"
          {:ok, filters} = Parser.parse(lql_string)
          rule = %Rule{lql_string: lql_string, lql_filters: filters}

          source = insert(:source, user: user, rules: [rule])

          le = LogEvent.make(%{"user_agent" => event_value}, %{source: source})

          {le, source}
        end

        {le, source} = build_data.("Chrome", "HomeAssistant/2026.2.2 aiohttp/3.13.3 Python/3.13")
        assert unquote(router).matching_rules(le, source) == []

        {le, source} = build_data.("Chrome", "Chrome")
        assert unquote(router).matching_rules(le, source) == source.rules
      end

      test "list_includes_regexp operator", %{user: user} do
        build_data = fn metadata_val, filter_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: filter_val,
                operator: :list_includes_regexp,
                modifiers: %{},
                path: "metadata.list"
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: %{"list" => metadata_val}
            )

          {le, source}
        end

        {le, source} = build_data.(["a", "b", "abc123"], "23")
        assert unquote(router).matching_rules(le, source) == source.rules

        {le, source} = build_data.(["a", "b", "abc123"], "a\",")
        assert unquote(router).matching_rules(le, source) == []

        {le, source} = build_data.("a, b, abc123", "b,")
        assert unquote(router).matching_rules(le, source) == source.rules

        {le, source} = build_data.([], "23")
        assert unquote(router).matching_rules(le, source) == []
      end

      test "string_contains operator", %{user: user} do
        build_data = fn metadata_val, filter_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: filter_val,
                operator: :string_contains,
                modifiers: %{},
                path: "metadata.path"
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: %{"path" => metadata_val}
            )

          {le, source}
        end

        {le, source} = build_data.("log error string", "error")
        assert unquote(router).matching_rules(le, source) == source.rules

        {le, source} = build_data.("log info string", "error")
        assert unquote(router).matching_rules(le, source) == []

        {le, source} = build_data.("stringstring", "string")
        assert unquote(router).matching_rules(le, source) == source.rules
      end

      test "string_contains operator 1", %{user: user} do
        build_data = fn message_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                modifiers: %{},
                operator: :string_contains,
                path: "event_message",
                shorthand: nil,
                value: "ten",
                values: nil
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              message: message_val,
              metadata: %{"statusCode" => 200}
            )

          {le, source}
        end

        {le, source} = build_data.("ten three")
        assert unquote(router).matching_rules(le, source) == source.rules
      end

      test "regex match operator", %{user: user} do
        build_data = fn metadata_val, filter_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: filter_val,
                operator: :"~",
                modifiers: %{},
                path: "metadata.regex_string"
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: %{"regex_string" => metadata_val}
            )

          {le, source}
        end

        {le, source} = build_data.("111", ~S|\d\d\d|)
        assert unquote(router).matching_rules(le, source) == source.rules

        {le, source} = build_data.("11z", ~S|\d\d\d|)
        assert unquote(router).matching_rules(le, source) == []
      end

      test "regex match on integer/float fields", %{user: user} do
        build_data = fn metadata_val, filter_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: filter_val,
                operator: :"~",
                modifiers: %{},
                path: "metadata.num"
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le = build(:log_event, source: source, metadata: %{"num" => metadata_val})

          {le, source}
        end

        {le, source} = build_data.(123, "123")
        assert unquote(router).matching_rules(le, source) == source.rules
      end

      test "gt,lt,gte,lte operators", %{user: user} do
        build_data = fn metadata_val, filter_val, operator ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: filter_val,
                operator: operator,
                modifiers: %{},
                path: "metadata.number"
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: %{"number" => metadata_val}
            )

          {le, source}
        end

        {le, source} = build_data.(100, 1, :>)
        assert unquote(router).matching_rules(le, source) == source.rules

        {le, source} = build_data.(100, 200, :<)
        assert unquote(router).matching_rules(le, source) == source.rules

        {le, source} = build_data.(1, 1, :>=)
        assert unquote(router).matching_rules(le, source) == source.rules

        {le, source} = build_data.(1, 1, :<=)
        assert unquote(router).matching_rules(le, source) == source.rules
      end

      test "multiple filters", %{user: user} do
        # TODO: variable for filter?
        build_data = fn field1_val, field2_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: 0,
                operator: :=,
                modifiers: %{},
                path: "metadata.field1"
              },
              %FilterRule{
                value: "string",
                operator: :"~",
                modifiers: %{},
                path: "metadata.field2"
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: %{"field1" => field1_val, "field2" => field2_val}
            )

          {le, source}
        end

        {le, source} = build_data.(0, "string")
        assert unquote(router).matching_rules(le, source) == source.rules

        {le, source} = build_data.(1, "string")
        assert unquote(router).matching_rules(le, source) == []
      end

      test "multiple filters with negation", %{user: user} do
        build_data = fn field1_val, field2_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: 0,
                operator: :=,
                modifiers: %{negate: true},
                path: "metadata.field1"
              },
              %FilterRule{
                value: "string",
                operator: :"~",
                modifiers: %{},
                path: "metadata.field2"
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: %{"field1" => field1_val, "field2" => field2_val}
            )

          {le, source}
        end

        {le, source} = build_data.(0, "string")
        assert unquote(router).matching_rules(le, source) == []

        {le, source} = build_data.(1, "string")
        assert unquote(router).matching_rules(le, source) == source.rules
      end

      test "multiple negated filter", %{user: user} do
        build_data = fn level_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: "info",
                operator: :=,
                modifiers: %{negate: true},
                path: "metadata.level"
              },
              %FilterRule{
                value: "error",
                operator: :=,
                modifiers: %{negate: true},
                path: "metadata.level"
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: %{"level" => level_val}
            )

          {le, source}
        end

        {le, source} = build_data.("info")
        assert unquote(router).matching_rules(le, source) == []

        {le, source} = build_data.("error")
        assert unquote(router).matching_rules(le, source) == []

        {le, source} = build_data.("warn")
        assert unquote(router).matching_rules(le, source) == source.rules
      end

      test "nested lists with maps lvl4", %{user: user} do
        build_data = fn metadata_val, filter_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: filter_val,
                operator: :=,
                modifiers: %{},
                path: ~s|metadata.lines.data.field1.field2.field3|
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: metadata_val
            )

          {le, source}
        end

        metadata = %{
          "lines" => [
            %{
              "data" => %{
                "field1" => [
                  %{
                    "field2" => [
                      %{
                        "field3" => "value"
                      }
                    ]
                  }
                ]
              }
            },
            %{
              "data" => %{
                "field1" => [
                  %{
                    "field2" => [
                      %{
                        "field3" => "other"
                      }
                    ]
                  }
                ]
              }
            }
          ]
        }

        {le, source} = build_data.(metadata, "value")
        assert unquote(router).matching_rules(le, source) == source.rules
      end

      test "nested lists with maps lvl1", %{user: user} do
        build_data = fn metadata_val, filter_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: filter_val,
                operator: :=,
                modifiers: %{},
                path: ~s|metadata.lines.data|
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: metadata_val
            )

          {le, source}
        end

        metadata = %{
          "lines" => [
            %{"data" => "other_value"},
            %{"data" => "value"}
          ]
        }

        {le, source} = build_data.(metadata, "value")
        assert unquote(router).matching_rules(le, source) == source.rules
      end

      test "range operator", %{user: user} do
        build_data = fn metadata_val, lvalue, rvalue, modifiers ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                operator: :range,
                values: [lvalue, rvalue],
                modifiers: modifiers,
                path: "metadata.range"
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: %{"range" => metadata_val}
            )

          {le, source}
        end

        {le, source} = build_data.(6, 1, 10, %{})
        assert unquote(router).matching_rules(le, source) == source.rules

        {le, source} = build_data.(6, 1, 10, %{negate: true})
        assert unquote(router).matching_rules(le, source) == []

        {le, source} = build_data.(100, 101, 500, %{})
        assert unquote(router).matching_rules(le, source) == []

        {le, source} = build_data.(100, 101, 500, %{negate: true})
        assert unquote(router).matching_rules(le, source) == source.rules
      end
    end

    describe "With nested lists #{router} handles" do
      test "list_includes operator", %{user: user} do
        build_data = fn metadata_val, filter_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: filter_val,
                operator: :list_includes,
                modifiers: %{},
                path: "metadata.level1.level2.list_of_ints"
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: metadata_val
            )

          {le, source}
        end

        metadata = %{
          "level1" => [
            %{
              "level2" => [
                %{"list_of_ints" => [400, 300]},
                %{"list_of_ints" => [100, 200, 2]}
              ]
            },
            %{
              "level2" => [
                %{"list_of_ints" => [2]},
                %{"list_of_ints" => []},
                %{"list_of_ints" => [4]}
              ]
            }
          ]
        }

        {le, source} = build_data.(metadata, 2)
        assert unquote(router).matching_rules(le, source) == source.rules

        {le, source} = build_data.(metadata, 4)
        assert unquote(router).matching_rules(le, source) == source.rules

        {le, source} = build_data.(metadata, 400)
        assert unquote(router).matching_rules(le, source) == source.rules

        {le, source} = build_data.(metadata, 350)
        assert unquote(router).matching_rules(le, source) == []

        {le, source} = build_data.(metadata, nil)
        assert unquote(router).matching_rules(le, source) == []

        {le, source} = build_data.(metadata, "200")
        assert unquote(router).matching_rules(le, source) == []
      end

      test "multiple matches and multiple rules with lists", %{user: user} do
        build_data = fn metadata_val, filter_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: filter_val,
                operator: :=,
                modifiers: %{},
                path: "metadata.level1.int"
              },
              %FilterRule{
                value: "valid",
                operator: :=,
                modifiers: %{},
                path: "metadata.ref"
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: metadata_val
            )

          {le, source}
        end

        metadata = %{
          "ref" => "invalid",
          "level1" => [
            %{"int" => 2},
            %{"int" => 300},
            %{"int" => 2}
          ]
        }

        {le, source} = build_data.(metadata, 2)
        assert unquote(router).matching_rules(le, source) == []

        metadata = %{metadata | "ref" => "valid"}
        {le, source} = build_data.(metadata, 2)
        assert unquote(router).matching_rules(le, source) == source.rules
      end

      test "eq operator with nested maps lvl4", %{user: user} do
        build_data = fn metadata_val, filter_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: filter_val,
                operator: :=,
                modifiers: %{},
                path: ~s|metadata.lines.data.field1.field2.field3|
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: metadata_val
            )

          {le, source}
        end

        metadata = %{
          "lines" => [
            %{
              "data" => %{
                "field1" => [
                  %{
                    "field2" => [
                      %{
                        "field3" => "value"
                      }
                    ]
                  }
                ]
              }
            },
            %{
              "data" => %{
                "field1" => [
                  %{
                    "field2" => [
                      %{
                        "field3" => "other"
                      }
                    ]
                  }
                ]
              }
            }
          ]
        }

        {le, source} = build_data.(metadata, "value")
        assert unquote(router).matching_rules(le, source) == source.rules
      end

      test "eq operator with nested maps lvl1", %{user: user} do
        build_data = fn metadata_val, filter_val ->
          rule = %Rule{
            lql_string: "",
            lql_filters: [
              %FilterRule{
                value: filter_val,
                operator: :=,
                modifiers: %{},
                path: ~s|metadata.lines.data|
              }
            ]
          }

          source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [rule], user: user)

          le =
            build(:log_event,
              source: source,
              metadata: metadata_val
            )

          {le, source}
        end

        metadata = %{
          "lines" => [
            %{"data" => "other_value"},
            %{"data" => "value"}
          ]
        }

        {le, source} = build_data.(metadata, "value")
        assert unquote(router).matching_rules(le, source) == source.rules
      end
    end
  end

  describe "batch routing" do
    test "reads the tree once for a batch of nonmatching events", %{user: user, backend: backend} do
      source = insert(:source, user: user, rules: [build(:rule, backend: backend)])
      event = build(:log_event, source: source, message: "unrelated")
      assert [_ | _] = Rules.Cache.rules_tree_by_source_id(source.id)
      hits = Cachex.stats!(Rules.Cache).hits
      reject(&Sources.directive_set?/2)

      assert :ok = SourceRouter.route([event, event], source)
      assert Cachex.stats!(Rules.Cache).hits == hits + 1
    end

    test "retries an unavailable tree next batch, not on every event", %{user: user} do
      source = insert(:source, user: user)
      event = build(:log_event, source: source)
      routed = %{event | via_rule_id: 1}
      id = source.id

      expect(Rules, :rules_tree_by_source_id, fn ^id -> {:error, :database_unavailable} end)
      assert :ok = SourceRouter.route([routed], source)
      assert {:error, :database_unavailable} = SourceRouter.route([event, routed, event], source)

      expect(Rules, :rules_tree_by_source_id, fn ^id -> [] end)
      assert :ok = SourceRouter.route([event], source)
    end

    test "starts a rule child and repairs the backend cache with one primary read", %{
      user: user,
      backend: backend
    } do
      source = insert(:source, user: user, rules: [build(:rule, backend: backend)])
      start_supervised!({SourceSup, source})
      assert :ok = SourceSup.stop_backend_child(source, backend)

      event = build(:log_event, source: source, message: "testing")
      id = backend.id
      Cachex.put!(Backends.Cache, {:get_backend, [id]}, {:cached, nil})

      expect(Backends, :read_backend_from_primary, fn ^id ->
        Mimic.call_original(Backends, :read_backend_from_primary, [id])
      end)

      expect(Backends, :ingest_logs, 2, fn [_event], ^source, %{id: ^id} -> {:ok, 1} end)

      assert :ok = SourceRouter.route([event, event], source)
      assert SourceSup.backend_child_started?(id, source.id)
      assert %{id: ^id} = Backends.Cache.get_backend(id)
    end
  end

  describe "rule backend startup failures" do
    setup %{user: user} do
      backend =
        insert(:backend, user: user, type: :bigquery, config: %{project_id: "test-project"})

      source = insert(:source, user: user, rules: [build(:rule, backend: backend)])
      start_supervised!({SourceSup, source})
      refute SourceSup.backend_child_started?(backend.id, source.id)
      event = build(:log_event, source: source, message: "testing")
      [source: source, backend: backend, events: [event, event]]
    end

    test "drops only the copies with primary-confirmed incomplete config", ctx do
      TestUtils.attach_forwarder([:logflare, :sources, :source_router, :dropped])
      id = ctx.backend.id
      expect(Backends, :read_backend_from_primary, fn ^id -> {:ok, ctx.backend} end)
      reject(&Backends.ingest_logs/3)

      assert :ok = SourceRouter.route(ctx.events, ctx.source)

      for _ <- ctx.events do
        assert_received {:telemetry_event, [:logflare, :sources, :source_router, :dropped],
                         %{count: 1}, %{reason: :invalid_backend_config}}
      end
    end

    test "retries when the primary is unavailable and uses a corrected config next batch", ctx do
      id = ctx.backend.id
      expect(Backends, :read_backend_from_primary, fn ^id -> {:error, :database_unavailable} end)

      assert {:error, :database_unavailable} = SourceRouter.route(ctx.events, ctx.source)

      repaired = %{ctx.backend | config: %{project_id: "test-project", dataset_id: "logs"}}
      expect(Backends, :read_backend_from_primary, fn ^id -> {:ok, repaired} end)
      expect(Backends, :ingest_logs, 2, fn [_event], _source, ^repaired -> {:ok, 1} end)

      assert :ok = SourceRouter.route(ctx.events, ctx.source)
      assert SourceSup.backend_child_started?(id, ctx.source.id)
    end

    test "an unclassified child startup error stays retryable", ctx do
      backend = %{ctx.backend | config: %{project_id: "test-project", dataset_id: "logs"}}
      stub(Backends.Cache, :get_backend, fn _id -> backend end)
      expect(SourceSup, :start_rule_child, fn _source, ^backend -> {:error, :timeout} end)
      reject(&Backends.read_backend_from_primary/1)

      assert {:error, :source_unavailable} = SourceRouter.route(ctx.events, ctx.source)
    end
  end

  describe "RulesTree with an unresolvable rule id" do
    test "does not raise when a matched rule no longer exists", %{user: user, backend: backend} do
      rule = build(:rule, backend: backend, lql_string: "testing")
      source = insert(:source, user: user, rules: [rule])
      le = build(:log_event, source: source, message: "testing123")

      expect(Rules, :get_rule, fn _id -> nil end)

      assert SourceRouter.route_to_sinks_and_ingest(le, source, SourceRouter.RulesTree) == le
    end
  end

  describe "destination failures within a routing batch" do
    setup %{user: user} do
      sink = insert(:source, user: user)
      other = insert(:source, user: user)
      rules = for target <- [sink, other], do: build(:rule, sink: target.token)
      source = insert(:source, user: user, rules: rules)

      events =
        for message <- ["testing first", "testing second"],
            do: build(:log_event, source: source, message: message)

      [source: source, events: events, sink: sink, other: other]
    end

    test "delivers cached matches while another matching rule is unavailable", ctx do
      [healthy, missing] = ctx.source.rules
      Cachex.put!(Rules.Cache, {:get_rule, [healthy.id]}, {:cached, healthy})
      missing_id = missing.id
      pid = self()

      stub(Backends, :ingest_logs, fn [event], _target ->
        send(pid, {:delivered, event.via_rule_id, event.body["event_message"]})
        {:ok, 1}
      end)

      expect(Rules, :get_rule, 2, fn ^missing_id -> {:error, :database_unavailable} end)
      assert {:error, :database_unavailable} = SourceRouter.route(ctx.events, ctx.source)
      healthy_id = healthy.id
      assert_received {:delivered, ^healthy_id, "testing first"}
      assert_received {:delivered, ^healthy_id, "testing second"}
      refute_received {:delivered, _, _}

      expect(Rules, :get_rule, fn ^missing_id -> missing end)
      assert :ok = SourceRouter.route([hd(ctx.events)], ctx.source)
      assert_received {:delivered, ^healthy_id, "testing first"}
      assert_received {:delivered, ^missing_id, "testing first"}
    end

    test "attempts a failing sink once, counts each drop and retries next batch", ctx do
      TestUtils.attach_forwarder([:logflare, :sources, :source_router, :dropped])
      sink_id = ctx.sink.id
      other_id = ctx.other.id
      pid = self()

      stub(Backends, :ingest_logs, fn [event], target ->
        send(pid, {:attempt, target.id, event.body["event_message"]})
        if target.id == sink_id, do: {:error, :source_unavailable}, else: {:ok, 1}
      end)

      assert {:error, :source_unavailable} = SourceRouter.route(ctx.events, ctx.source)
      assert_received {:attempt, ^sink_id, "testing first"}
      refute_received {:attempt, ^sink_id, _}
      assert_received {:attempt, ^other_id, first}
      assert_received {:attempt, ^other_id, second}
      assert [first, second] == ["testing first", "testing second"]

      for _ <- 1..2 do
        assert_received {:telemetry_event, [:logflare, :sources, :source_router, :dropped],
                         %{count: 1}, %{reason: :source_unavailable}}
      end

      assert {:error, :source_unavailable} = SourceRouter.route(ctx.events, ctx.source)
      assert_received {:attempt, ^sink_id, "testing first"}
    end

    test "confirms a missing sink once without hiding a different sink's outage", ctx do
      missing = ctx.sink.token
      unavailable = ctx.other.token

      expect(Sources.Cache, :get_by_token_or_primary, 2, fn
        ^missing -> nil
        ^unavailable -> {:error, :database_unavailable}
      end)

      assert {:error, :database_unavailable} = SourceRouter.route(ctx.events, ctx.source)
    end

    test "delivers only to regular sources of the source's user", ctx do
      user = insert(:user)
      system_sink = insert(:source, user_id: ctx.source.user_id, system_source: true)
      other_sink = insert(:source, user: user)
      sink_id = ctx.sink.id
      pid = self()

      rules =
        for target <- [other_sink, system_sink, ctx.sink], do: build(:rule, sink: target.token)

      source = insert(:source, user_id: ctx.source.user_id, rules: rules)
      events = for _ <- 1..2, do: build(:log_event, source: source, message: "testing")

      stub(Backends, :ingest_logs, fn [_event], target ->
        send(pid, {:delivered, target.id})
        {:ok, 1}
      end)

      assert :ok = SourceRouter.route(events, source)
      assert_received {:delivered, ^sink_id}
      assert_received {:delivered, ^sink_id}
      refute_received {:delivered, _}
    end

    test "an attached queue failure does not suppress later copies to a healthy sink", ctx do
      expect(Backends, :ingest_logs, 4, fn [_event], target ->
        if target.id == ctx.sink.id, do: {:error, :partial_delivery}, else: {:ok, 1}
      end)

      assert {:error, :source_unavailable} = SourceRouter.route(ctx.events, ctx.source)
    end

    test "a validation rejection does not suppress the next event", ctx do
      expect(Backends, :ingest_logs, 4, fn [event], _target ->
        case event.body["event_message"] do
          "testing first" -> {:error, ["invalid event"]}
          "testing second" -> {:ok, 1}
        end
      end)

      assert :ok = SourceRouter.route(ctx.events, ctx.source)
    end
  end

  describe "routing to a sink whose SourceSup does not start" do
    test "emits a dropped event for the routed copy", %{user: user} do
      TestUtils.attach_forwarder([:logflare, :sources, :source_router, :dropped])
      sink = insert(:source, user: user)
      rule = build(:rule, sink: sink.token, lql_string: "testing")
      source = insert(:source, user: user, rules: [rule])
      start_supervised!({SourceSup, source})

      stub(SourceSup, :child_spec, fn received_source ->
        %{
          call_original(SourceSup, :child_spec, [received_source])
          | start: {Function, :identity, [{:error, :boom}]}
        }
      end)

      le = build(:log_event, source: source, message: "testing123")
      SourceRouter.route_to_sinks_and_ingest(le, source, SourceRouter.RulesTree)

      source_id = source.id

      assert_receive {:telemetry_event, [:logflare, :sources, :source_router, :dropped],
                      %{count: 1}, %{reason: :source_unavailable, source_id: ^source_id}}
    end
  end

  describe "__LF_ONLY_DEFAULT_BACKENDS directive" do
    setup %{user: user, backend: backend} do
      sink = insert(:source, user: user)

      rules = [
        build(:rule, backend: backend, lql_string: "testing"),
        build(:rule, sink: sink.token, lql_string: "testing")
      ]

      source =
        insert(:source,
          user: user,
          labels: "__LF_ONLY_DEFAULT_BACKENDS=excluded_by_user_config,lvl=m.level",
          rules: rules
        )

      start_supervised!({SourceSup, source})
      pid = self()

      stub(Backends, :ingest_logs, fn [le], _source, backend ->
        send(pid, {:backend_ingest, backend.id, le.body["event_message"]})
        :ok
      end)

      stub(Backends, :ingest_logs, fn [le], sink_source ->
        send(pid, {:sink_ingest, sink_source.id, le.body["event_message"]})
        :ok
      end)

      [source: source, sink: sink]
    end

    test "skips backend rules for flagged events and still routes to sinks", %{
      source: source,
      sink: sink
    } do
      le = build(:log_event, source: source, message: "testing", excluded_by_user_config: true)

      assert [^le] = SourceRouter.route_to_sinks_and_ingest([le], source)
      assert ^le = SourceRouter.route_to_sinks_and_ingest(le, source)

      sink_id = sink.id
      assert_received {:sink_ingest, ^sink_id, "testing"}
      assert_received {:sink_ingest, ^sink_id, "testing"}
      refute_received {:backend_ingest, _, _}
    end

    test "an excluded event does not block a later match for the same backend", %{source: source} do
      flagged =
        build(:log_event, source: source, message: "testing first", excluded_by_user_config: true)

      allowed = build(:log_event, source: source, message: "testing second")

      assert :ok = SourceRouter.route([flagged, allowed], source)
      assert_received {:backend_ingest, _, "testing second"}
      refute_received {:backend_ingest, _, "testing first"}
    end

    test "an unavailable backend is checked once while the sink keeps receiving", %{
      source: source
    } do
      expect(Backends.Cache, :get_backend, fn _id -> {:error, :database_unavailable} end)
      event = build(:log_event, source: source, message: "testing")

      assert {:error, :database_unavailable} = SourceRouter.route([event, event], source)
      assert_received {:sink_ingest, _, "testing"}
      assert_received {:sink_ingest, _, "testing"}
    end

    test "routes events without a boolean true flag to backend rules", %{
      source: source,
      backend: backend
    } do
      unflagged = build(:log_event, source: source, message: "testing unflagged")

      string_flag =
        build(:log_event,
          source: source,
          message: "testing string",
          excluded_by_user_config: "true"
        )

      SourceRouter.route_to_sinks_and_ingest([unflagged, string_flag], source)

      backend_id = backend.id
      assert_received {:backend_ingest, ^backend_id, "testing unflagged"}
      assert_received {:backend_ingest, ^backend_id, "testing string"}
    end

    test "routes flagged events to a default ingest backend rule", %{user: user} do
      default = insert(:backend, user: user, default_ingest?: true)
      rule = build(:rule, backend: default, lql_string: "testing")

      source =
        insert(:source,
          user: user,
          labels: "__LF_ONLY_DEFAULT_BACKENDS=excluded_by_user_config",
          rules: [rule]
        )

      start_supervised!({SourceSup, source}, id: :default_rule_source)

      le = build(:log_event, source: source, message: "testing", excluded_by_user_config: true)
      SourceRouter.route_to_sinks_and_ingest([le], source)

      default_id = default.id
      assert_received {:backend_ingest, ^default_id, "testing"}
    end

    test "routes flagged events to backend rules when the source has no directive", %{
      user: user,
      backend: backend
    } do
      rule = build(:rule, backend: backend, lql_string: "testing")
      source = insert(:source, user: user, labels: "lvl=m.level", rules: [rule])
      start_supervised!({SourceSup, source}, id: :no_directive_source)

      le = build(:log_event, source: source, message: "testing", excluded_by_user_config: true)
      SourceRouter.route_to_sinks_and_ingest([le], source)

      backend_id = backend.id
      assert_received {:backend_ingest, ^backend_id, "testing"}
    end
  end

  describe "already routed events" do
    test "do not resolve the directive path", %{user: user} do
      source = insert(:source, user: user, labels: "lvl=m.level")
      le = %{build(:log_event, source: source, message: "testing") | via_rule_id: 1}

      reject(&Sources.get_directive_path/2)

      assert [^le] = SourceRouter.route_to_sinks_and_ingest([le], source)
      assert ^le = SourceRouter.route_to_sinks_and_ingest(le, source)
    end
  end
end
