defmodule Logflare.Logs.DispatchTransformsTest do
  use Logflare.DataCase

  alias Logflare.EnrichmentRules
  alias Logflare.EnrichmentRules.Cache
  alias Logflare.KeyValues
  alias Logflare.KeyValues.CacheWarmer
  alias Logflare.KeyValues.KeyFilter
  alias Logflare.LogEvent
  alias Logflare.Logs.DispatchTransforms
  alias Logflare.Logs.Validators.BigQuerySchemaChange
  alias Logflare.Lql.Rules.FilterRule
  alias Logflare.Sources.Source
  alias Logflare.SourceSchemas

  setup do
    insert(:plan)
    user = insert(:user)
    source = insert(:source, user: user)
    on_exit(&KeyFilter.clear/0)

    [user: user, source: source]
  end

  describe "apply_all/2" do
    test "leaves events unchanged when the source has no transforms or rules", %{source: source} do
      events = [build(:log_event, source: source, service: "router")]

      assert dispatch(events, source) == Enum.map(events, &LogEvent.cache_sizes/1)
    end

    test "enriches and then drops fields on a spooled event", %{source: source, user: user} do
      put_key_value(user, "router", %{"org_id" => "acme"})
      source = configure(source, "service:enriched", "service")

      record = %{
        id: "spooled",
        body: %{"service" => "router", "timestamp" => System.system_time(:microsecond)},
        event_type: :log,
        ingested_at: System.system_time(:microsecond)
      }

      assert [%LogEvent{body: body}] =
               dispatch([LogEvent.make_from_spool(record, source)], source)

      assert body["enriched"] == %{"org_id" => "acme"}
      refute Map.has_key?(body, "service")
    end

    test "an enrichment rule matches a key-value field that drop fields then removes", %{
      source: source,
      user: user
    } do
      put_key_value(user, "proj", %{"debug_mode" => "errors_only"})
      source = configure(source, "project:debug_mode:debug_mode", "debug_mode")

      insert(:enrichment_rule,
        source: source,
        conditions: [%{"path" => "debug_mode", "predicate" => "equals", "value" => "errors_only"}],
        set_fields: %{"excluded_by_user_config" => true}
      )

      events = [build(:log_event, source: source, project: "proj")]

      assert [%LogEvent{body: body}] = dispatch(events, source)
      assert body["excluded_by_user_config"] == true
      refute Map.has_key?(body, "debug_mode")
    end

    test "drop fields removes a field set by an enrichment rule", %{source: source} do
      source = configure(source, nil, "m.team")

      insert(:enrichment_rule,
        source: source,
        conditions: [%{"path" => "m.level", "predicate" => "equals", "value" => "error"}],
        set_fields: %{"alert" => true, "m.team" => "core"}
      )

      events = [build(:log_event, source: source, metadata: %{"level" => "error"})]

      assert [%LogEvent{body: body}] = dispatch(events, source)
      assert body["alert"] == true
      refute Map.has_key?(body["metadata"], "team")
    end

    test "applies key values and drop fields when enrichment rules cannot be loaded", %{
      source: source,
      user: user
    } do
      put_key_value(user, "router", %{"org_id" => "acme"})
      source = configure(source, "service:enriched", "service")

      insert(:enrichment_rule,
        source: source,
        conditions: [%{"path" => "service", "predicate" => "equals", "value" => "router"}],
        set_fields: %{"alert" => true}
      )

      stub(EnrichmentRules, :compiled_by_source_id, fn _source_id ->
        raise DBConnection.ConnectionError, "database down"
      end)

      assert {:error, :database_unavailable} = Cache.compiled_by_source_id(source.id)

      events = [build(:log_event, source: source, service: "router")]
      event = [:logflare, :enrichment_rules, :unavailable]
      ref = :telemetry_test.attach_event_handlers(self(), [event])

      assert [%LogEvent{body: body}] = dispatch(events, source)
      assert_received {^event, ^ref, %{count: 1}, %{}}
      assert body["enriched"] == %{"org_id" => "acme"}
      refute Map.has_key?(body, "service")
      refute Map.has_key?(body, "alert")
    end

    test "applies an unparsed source's key values and drop fields to every event", %{
      source: source,
      user: user
    } do
      put_key_value(user, "router", %{"org_id" => "acme"})

      source = %{
        source
        | transform_key_values: "service:enriched",
          transform_drop_fields: "service",
          transform_key_values_parsed: nil,
          transform_drop_fields_parsed: nil
      }

      events = for _ <- 1..3, do: build(:log_event, source: source, service: "router")

      for %LogEvent{body: body} <- dispatch(events, source) do
        assert body["enriched"] == %{"org_id" => "acme"}
        refute Map.has_key?(body, "service")
      end
    end

    test "looks up the key values of a batch with one query", %{source: source, user: user} do
      for service <- ["a", "b", "c"], do: put_key_value(user, service, %{"org_id" => service})
      source = configure(source, "service:enriched", "service")

      events =
        for i <- 1..30,
            do: build(:log_event, source: source, service: Enum.at(~w(a b c), rem(i, 3)))

      expect(KeyValues, :lookup_many, fn user_id, keys ->
        call_original(KeyValues, :lookup_many, [user_id, keys])
      end)

      reject(&KeyValues.lookup/2)
      reject(&KeyValues.lookup/3)

      orgs = for %LogEvent{body: body} <- dispatch(events, source), do: body["enriched"]["org_id"]

      assert orgs |> Enum.frequencies() == %{"a" => 10, "b" => 10, "c" => 10}
    end

    test "fetches the uncached keys of every key-value rule in one query",
         %{source: source, user: user} do
      put_key_value(user, "router", %{"org_id" => "acme"})
      put_key_value(user, "eu", %{"name" => "Europe"})
      source = configure(source, "service:enriched\nregion:region_info", nil)

      events =
        for _ <- 1..4, do: build(:log_event, source: source, service: "router", region: "eu")

      expect(KeyValues, :lookup_many, fn user_id, keys ->
        assert Enum.sort(keys) == ["eu", "router"]
        call_original(KeyValues, :lookup_many, [user_id, keys])
      end)

      reject(&KeyValues.lookup/2)
      reject(&KeyValues.lookup/3)

      for %LogEvent{body: body} <- dispatch(events, source) do
        assert body["enriched"] == %{"org_id" => "acme"}
        assert body["region_info"] == %{"name" => "Europe"}
      end
    end

    test "a rule that reads an earlier rule's output gives the same result cold and warm",
         %{source: source, user: user} do
      put_key_value(user, "router", %{"region" => "eu"})
      put_key_value(user, "eu", %{"name" => "Europe"})
      source = configure(source, "service:context\ncontext.region:region_info", nil)
      event = build(:log_event, source: source, service: "router", context: "legacy")

      [cold] = dispatch([event], source)
      [warm] = dispatch([event], source)

      assert cold.body["context"] == %{"region" => "eu"}
      assert cold.body["region_info"] == %{"name" => "Europe"}

      assert Map.take(warm.body, ["context", "region_info"]) ==
               Map.take(cold.body, ["context", "region_info"])
    end

    test "reports the events that waited for a lookup", %{source: source, user: user} do
      for service <- ["a", "b"], do: put_key_value(user, service, %{"org_id" => service})
      source = configure(source, "service:enriched", "service")
      dispatch([build(:log_event, source: source, service: "a")], source)
      handler_id = "kv-deferred-#{inspect(make_ref())}"

      :telemetry.attach(
        handler_id,
        [:logflare, :key_values, :dispatch, :deferred],
        fn _event, measurements, _meta, pid -> send(pid, {:deferred, measurements}) end,
        self()
      )

      on_exit(fn -> :telemetry.detach(handler_id) end)

      events =
        for service <- ~w(a b b a b), do: build(:log_event, source: source, service: service)

      dispatch(events, source)

      assert_received {:deferred, %{count: 3}}
      dispatch(events, source)
      refute_received {:deferred, _}
    end

    test "makes no query when every key is cached", %{source: source, user: user} do
      put_key_value(user, "a", %{"org_id" => "a"})
      source = configure(source, "service:enriched", "service")
      events = for _ <- 1..5, do: build(:log_event, source: source, service: "a")
      dispatch(events, source)

      reject(&KeyValues.lookup_many/2)
      reject(&KeyValues.lookup/2)
      reject(&KeyValues.lookup/3)

      for %LogEvent{body: body} <- dispatch(events, source) do
        assert body["enriched"] == %{"org_id" => "a"}
      end
    end

    test "keeps the order of events when only some keys are cached", %{source: source, user: user} do
      for service <- ["a", "b"], do: put_key_value(user, service, %{"org_id" => service})
      source = configure(source, "service:enriched", "service")
      dispatch([build(:log_event, source: source, service: "a")], source)

      events =
        for {service, i} <- Enum.with_index(~w(b a b a a b)),
            do: build(:log_event, source: source, service: service, n: i)

      kept = dispatch(events, source)

      assert Enum.map(kept, & &1.body["n"]) == Enum.to_list(0..5)
      assert Enum.map(kept, & &1.body["enriched"]["org_id"]) == ~w(b a b a a b)
    end

    test "caches the sizes of each kept event's final body", %{source: source, user: user} do
      put_key_value(user, "router", %{"org_id" => "acme"})
      source = configure(source, "service:enriched", "service")

      record = %{
        id: "spooled",
        body: %{"service" => "router", "timestamp" => System.system_time(:microsecond)},
        event_type: :log,
        ingested_at: System.system_time(:microsecond)
      }

      ingested = LogEvent.cache_sizes(build(:log_event, source: source, service: "router"))
      spooled = LogEvent.make_from_spool(record, source)

      for event <- dispatch([ingested, spooled], source) do
        assert event.accounted_bytes == LogEvent.body_byte_size(event.body)
        assert event.batch_bytes == :erlang.external_size(event.body)
      end
    end

    test "re-caches the batch size after only the custom event message changes", %{
      source: source
    } do
      source = %{source | custom_event_message_keys: "metadata.level"}

      event =
        LogEvent.cache_sizes(build(:log_event, source: source, metadata: %{"level" => "warn"}))

      assert [transformed] = dispatch([event], source)
      refute transformed.body == event.body
      assert transformed.batch_bytes == :erlang.external_size(transformed.body)
    end

    test "skips the rules lookup when every event was routed", %{
      source: source
    } do
      reject(&EnrichmentRules.compiled_by_source_id/1)
      source = configure(source, "service:enriched", "service")
      routed = %{build(:log_event, source: source, service: "router") | via_rule_id: 1}

      routed = LogEvent.cache_sizes(routed)

      assert dispatch([routed, routed], source) == [routed, routed]
    end

    test "copies fields before key values, so a copied field can be looked up", %{
      source: source,
      user: user
    } do
      put_key_value(user, "router", %{"org_id" => "acme"})

      source =
        %{source | transform_copy_fields: "service:lookup"}
        |> Source.parse_copy_fields_config()
        |> configure("lookup:enriched", "lookup")

      events = [build(:log_event, source: source, service: "router")]

      assert [%LogEvent{body: body}] = dispatch(events, source)
      assert body["enriched"] == %{"org_id" => "acme"}
      assert body["service"] == "router"
      refute Map.has_key?(body, "lookup")
    end

    test "the drop LQL filter sees fields added by copy fields", %{source: source} do
      source =
        %{
          source
          | transform_copy_fields: "service:routing.service",
            drop_lql_string: "routing.service:router",
            drop_lql_filters: [
              %FilterRule{path: "routing.service", operator: :=, value: "router", modifiers: %{}}
            ]
        }
        |> Source.parse_copy_fields_config()

      kept = build(:log_event, source: source, service: "other")
      dropped = build(:log_event, source: source, service: "router")

      assert [%LogEvent{id: id}] = DispatchTransforms.apply_pre_spool([dropped, kept], source)
      assert id == kept.id
    end

    test "the drop LQL filter does not see fields added by key values", %{
      source: source,
      user: user
    } do
      put_key_value(user, "router", %{"org_id" => "acme"})

      source = %{
        configure(source, "service:enriched", nil)
        | drop_lql_string: "enriched.org_id:acme",
          drop_lql_filters: [
            %FilterRule{path: "enriched.org_id", operator: :=, value: "acme", modifiers: %{}}
          ]
      }

      event = build(:log_event, source: source, service: "router")

      assert [%LogEvent{}] = DispatchTransforms.apply_pre_spool([event], source)
      assert [%LogEvent{body: body}] = dispatch([event], source)
      assert body["enriched"] == %{"org_id" => "acme"}
    end

    test "the custom event message reads fields added by key values", %{
      source: source,
      user: user
    } do
      put_key_value(user, "router", %{"org_id" => "acme"})

      source = %{
        configure(source, "service:enriched", nil)
        | custom_event_message_keys: "enriched.org_id"
      }

      events = [build(:log_event, source: source, service: "router")]

      assert [%LogEvent{body: body}] = dispatch(events, source)
      assert body["event_message"] =~ "acme"
    end

    test "validates the body after drop fields and returns failures separately", %{
      source: source
    } do
      enable_schema_validation(source, %{"service" => :string})
      kept_source = configure(source, nil, "service")
      rejected_source = configure(source, nil, nil)
      event = build(:log_event, source: source, service: %{"nested" => 1})

      assert {[%LogEvent{}], []} = DispatchTransforms.apply_all([event], kept_source)

      assert {[], [%LogEvent{valid: false, pipeline_error: %{message: message}}]} =
               DispatchTransforms.apply_all([event], rejected_source)

      assert message =~ "service"
    end

    test "drops a routed event matching the drop LQL filter", %{source: source} do
      source = %{
        source
        | drop_lql_string: "m.level:error",
          drop_lql_filters: [
            %FilterRule{path: "metadata.level", operator: :=, value: "error", modifiers: %{}}
          ]
      }

      kept = %{build(:log_event, source: source, metadata: %{"level" => "info"}) | via_rule_id: 1}

      dropped = %{
        build(:log_event, source: source, metadata: %{"level" => "error"})
        | via_rule_id: 1
      }

      assert [%LogEvent{id: id}] = DispatchTransforms.apply_pre_spool([dropped, kept], source)
      assert id == kept.id
    end

    test "sets the custom event message on a routed event", %{source: source} do
      source = %{source | custom_event_message_keys: "metadata.level"}

      routed =
        %{build(:log_event, source: source, metadata: %{"level" => "warn"}) | via_rule_id: 1}

      assert [%LogEvent{body: body}] = dispatch([routed], source)
      assert body["event_message"] =~ "warn"
    end

    test "skips copy fields, key values, rules and drop fields for routed events", %{
      source: source,
      user: user
    } do
      put_key_value(user, "router", %{"org_id" => "acme"})
      source = configure(source, "service:enriched", "service")

      insert(:enrichment_rule,
        source: source,
        conditions: [%{"path" => "service", "predicate" => "equals", "value" => "router"}],
        set_fields: %{"alert" => true}
      )

      routed =
        LogEvent.cache_sizes(%{
          build(:log_event, source: source, service: "router")
          | via_rule_id: 1
        })

      assert dispatch([routed], source) == [routed]
    end
  end

  defp put_key_value(user, key, value) do
    insert(:key_value, user: user, key: key, value: value)
    {:ok, _} = CacheWarmer.rebuild_filter()
  end

  defp enable_schema_validation(source, schema_flat_map) do
    config = Application.get_env(:logflare, BigQuerySchemaChange, [])
    Application.put_env(:logflare, BigQuerySchemaChange, Keyword.put(config, :enabled, true))
    on_exit(fn -> Application.put_env(:logflare, BigQuerySchemaChange, config) end)

    {:ok, _} =
      SourceSchemas.create_or_update_source_schema(source, %{
        bigquery_schema: TestUtils.default_bq_schema(),
        schema_flat_map: schema_flat_map
      })
  end

  defp configure(source, key_values, drop_fields) do
    %{source | transform_key_values: key_values, transform_drop_fields: drop_fields}
    |> Source.parse_key_values_config()
    |> Source.parse_drop_fields_config()
  end

  defp dispatch(events, source) do
    {kept, []} =
      events
      |> DispatchTransforms.apply_pre_spool(source)
      |> DispatchTransforms.apply_all(source)

    kept
  end
end
