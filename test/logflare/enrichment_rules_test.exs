defmodule Logflare.EnrichmentRulesTest do
  use Logflare.DataCase

  import ExUnit.CaptureLog

  alias Logflare.Backends
  alias Logflare.Backends.SourceSup
  alias Logflare.ContextCache
  alias Logflare.EnrichmentRules
  alias Logflare.EnrichmentRules.EnrichmentRule
  alias Logflare.LogEvent
  alias Logflare.Logs.DispatchTransforms
  alias Logflare.SystemMetrics.AllLogsLogged

  setup do
    insert(:plan)
    user = insert(:user)
    source = insert(:source, user: user)

    [user: user, source: source]
  end

  describe "create/2" do
    test "stores the conditions and fields", %{source: source} do
      conditions = [
        %{"path" => "debug_mode", "predicate" => "equals", "value" => "errors_only"},
        %{"path" => "m.status", "predicate" => "less_than", "value" => 400}
      ]

      assert {:ok, %EnrichmentRule{} = rule} =
               EnrichmentRules.create(source, %{
                 "conditions" => conditions,
                 "set_fields" => %{"m.alert" => true}
               })

      assert rule.source_id == source.id
      assert rule.match == :all
      assert rule.set_fields == %{"m.alert" => true}
      assert [%EnrichmentRule{id: id} = stored] = EnrichmentRules.list_by_source_id(source.id)
      assert id == rule.id
      assert stored.conditions == conditions
    end

    test "rejects missing and invalid conditions", %{source: source} do
      for {conditions, message} <- [
            {[], "must contain at least one condition"},
            {[%{"path" => "a", "predicate" => "matches"}], "unknown predicate: matches"},
            {[%{"path" => "m..a", "predicate" => "exists"}], "invalid field path"},
            {[%{"path" => "a[0]", "predicate" => "exists"}], "invalid field path"},
            {[%{"path" => "a", "predicate" => "equals"}], "needs a string, number or boolean"},
            {[%{"path" => "a", "predicate" => "less_than", "value" => "4"}], "needs a number"},
            {[%{"path" => "a", "predicate" => "in", "value" => []}], "needs a list of values"},
            {[%{"path" => "a", "predicate" => "not_in", "value" => "x"}],
             "needs a list of values"},
            {[%{"path" => "@bogus", "predicate" => "exists"}], "invalid field path"},
            {[%{"path" => "a", "predicate" => "exists", "case_insensitive" => "yes"}],
             "case_insensitive must be true or false"},
            {[%{"predicate" => "exists"}], "must have a path and a predicate"}
          ] do
        assert {:error, changeset} =
                 EnrichmentRules.create(source, %{
                   "conditions" => conditions,
                   "set_fields" => %{"a" => 1}
                 })

        assert %{conditions: [error]} = errors_on(changeset)
        assert error =~ message
      end
    end

    test "rejects empty, reserved and non-scalar set fields", %{source: source} do
      for {set_fields, message} <- [
            {%{}, "must set at least one field"},
            {%{"timestamp" => 1}, "cannot set reserved field: timestamp"},
            {%{"m.tags" => ["a"]}, "value for m.tags must be a string, number or boolean"},
            {%{"metadata..x" => 1}, "has an invalid field path"}
          ] do
        assert {:error, changeset} =
                 EnrichmentRules.create(source, %{
                   "conditions" => [%{"path" => "a", "predicate" => "exists"}],
                   "set_fields" => set_fields
                 })

        assert %{set_fields: [error]} = errors_on(changeset)
        assert error =~ message
      end
    end
  end

  describe "replace_for_source/2" do
    test "locks the source row before replacing its rules", %{source: source} do
      ref = make_ref()
      parent = self()

      :telemetry.attach(
        "lock-#{inspect(ref)}",
        [:logflare, :repo, :query],
        fn _event, _measurements, %{query: query}, _config -> send(parent, {ref, query}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach("lock-#{inspect(ref)}") end)

      rule = %{
        "conditions" => [%{"path" => "a", "predicate" => "exists"}],
        "set_fields" => %{"b" => 1}
      }

      assert {:ok, [_rule]} = EnrichmentRules.replace_for_source(source, [rule])

      queries = collect_queries(ref)
      lock = Enum.find_index(queries, &(&1 =~ ~r/FROM "sources".*FOR UPDATE/s))
      delete = Enum.find_index(queries, &(&1 =~ ~r/^DELETE FROM "enrichment_rules"/))

      assert lock != nil
      assert delete != nil
      assert lock < delete
    end

    test "leaves exactly the submitted list", %{source: source} do
      insert(:enrichment_rule, source: source)

      rule = %{
        "conditions" => [%{"path" => "a", "predicate" => "exists"}],
        "set_fields" => %{"b" => 1}
      }

      assert {:ok, [_rule]} = EnrichmentRules.replace_for_source(source, [rule])
      assert [%{set_fields: %{"b" => 1}}] = EnrichmentRules.list_by_source_id(source.id)
    end
  end

  describe "validate_params/1" do
    test "rejects a rule that is not an object instead of raising" do
      for params <- [["not a rule"], [nil], [1]] do
        assert {:error, changeset} = EnrichmentRules.validate_params(params)
        assert "each rule must be an object" in errors_on(changeset).enrichment_rules
      end
    end

    test "accepts valid rules" do
      assert :ok =
               EnrichmentRules.validate_params([
                 %{
                   "conditions" => [%{"path" => "a", "predicate" => "exists"}],
                   "set_fields" => %{"b" => 1}
                 }
               ])
    end
  end

  describe "stored rules that no longer validate" do
    setup %{source: source} do
      valid = insert(:enrichment_rule, source: source)

      unknown_predicate =
        insert(:enrichment_rule,
          source: source,
          conditions: [%{"path" => "event_message", "predicate" => "matches", "value" => "x"}]
        )

      missing_predicate =
        insert(:enrichment_rule, source: source, conditions: [%{"path" => "event_message"}])

      bad_value =
        insert(:enrichment_rule,
          source: source,
          conditions: [%{"path" => "m.status", "predicate" => "less_than", "value" => "abc"}]
        )

      reserved_set_field =
        insert(:enrichment_rule, source: source, set_fields: %{"timestamp" => 1})

      [
        valid: valid,
        invalid: [unknown_predicate, missing_predicate, bad_value, reserved_set_field]
      ]
    end

    test "are skipped and logged while the valid rules still apply", %{
      source: source,
      invalid: invalid
    } do
      event = build(:log_event, source: source, message: "testing")

      log =
        capture_log(fn ->
          assert [enriched] = DispatchTransforms.apply_all([event], source)
          assert enriched.body["enriched"] == true
          assert enriched.body["timestamp"] == event.body["timestamp"]
        end)

      for rule <- invalid, do: assert(log =~ "skipping invalid rule #{rule.id} ")
    end

    test "are checked once per cache fill, not on every batch", %{source: source} do
      event = build(:log_event, source: source, message: "testing")

      assert capture_log(fn -> DispatchTransforms.apply_all([event], source) end) =~
               "skipping invalid rule"

      assert {:cached, %{}} = cached_rules(source.id)

      refute capture_log(fn ->
               assert [%{body: %{"enriched" => true}}] =
                        DispatchTransforms.apply_all([event], source)
             end) =~ "skipping invalid rule"
    end

    test "leave events unchanged when no rule of the source is valid", %{
      source: source,
      valid: valid
    } do
      Repo.delete!(valid)
      events = [build(:log_event, source: source, message: "testing")]

      capture_log(fn -> assert DispatchTransforms.apply_all(events, source) == events end)

      assert cached_rules(source.id) == {:cached, nil}
    end
  end

  describe "cache refills" do
    setup :set_mimic_global

    test "a refill that read the rules before a WAL bust is not served after it", %{
      source: source
    } do
      old = insert(:enrichment_rule, source: source, set_fields: %{"version" => "old"})
      test_pid = self()
      reads = start_supervised!({Agent, fn -> 0 end})

      stub(EnrichmentRules, :compiled_by_source_id, fn source_id ->
        compiled = call_original(EnrichmentRules, :compiled_by_source_id, [source_id])

        if Agent.get_and_update(reads, &{&1, &1 + 1}) == 0 do
          send(test_pid, {:read_old_rules, self()})

          receive do
            :release -> compiled
          end
        else
          compiled
        end
      end)

      task = Task.async(fn -> EnrichmentRules.Cache.compiled_by_source_id(source.id) end)
      assert_receive {:read_old_rules, worker}, 1_000

      Repo.update!(Ecto.Changeset.change(old, set_fields: %{"version" => "new"}))
      ContextCache.bust_keys([{EnrichmentRules, [source_id: source.id]}])
      send(worker, :release)

      assert %{set_fields: %{} = after_bust} = Task.await(task)
      assert after_bust[old.id] == [{["version"], "new"}]

      [event] =
        DispatchTransforms.apply_all(
          [build(:log_event, source: source, message: "testing")],
          source
        )

      assert event.body["version"] == "new"
    end

    test "read the primary, so a lagging replica can't cache the old rules", %{source: source} do
      insert(:enrichment_rule, source: source)
      stub(Logflare.Repo, :apply_with_replica, fn _module, _fun, _args -> nil end)

      assert [%{body: %{"enriched" => true}}] =
               DispatchTransforms.apply_all(
                 [build(:log_event, source: source, message: "testing")],
                 source
               )
    end
  end

  describe "DispatchTransforms.apply_all/2" do
    test "sees the cleaned ingest body, where a field sent empty is missing", %{source: source} do
      for {path, predicate} <- [{"note", "is_empty"}, {"tags", "not_exists"}] do
        insert(:enrichment_rule,
          source: source,
          conditions: [%{"path" => path, "predicate" => predicate}],
          set_fields: %{"matched_#{path}_#{predicate}" => true}
        )
      end

      event =
        LogEvent.make(%{"event_message" => "x", "note" => "", "tags" => []}, %{source: source})

      [enriched] = DispatchTransforms.apply_all([event], source)

      refute Map.has_key?(enriched.body, "matched_note_is_empty")
      assert enriched.body["matched_tags_not_exists"] == true
    end

    test "leaves events unchanged when the source has no rules", %{source: source} do
      events = [build(:log_event, source: source, message: "testing")]

      assert DispatchTransforms.apply_all(events, source) == events
    end

    test "sets fields on matching events only", %{source: source} do
      insert(:enrichment_rule,
        source: source,
        conditions: [%{"path" => "m.level", "predicate" => "equals", "value" => "error"}],
        set_fields: %{"alert" => true, "m.team" => "core"}
      )

      matching = build(:log_event, source: source, metadata: %{"level" => "error"})
      other = build(:log_event, source: source, metadata: %{"level" => "info"})

      assert [enriched, unchanged] = DispatchTransforms.apply_all([matching, other], source)
      assert enriched.body["alert"] == true
      assert enriched.body["metadata"]["team"] == "core"
      assert enriched.body["metadata"]["level"] == "error"
      assert unchanged == other
    end

    test "flags non-error events from errors_only projects", %{source: source} do
      insert(:enrichment_rule,
        source: source,
        conditions: [
          %{"path" => "debug_mode", "predicate" => "equals", "value" => "errors_only"},
          %{"path" => "m.response.status_code", "predicate" => "less_than", "value" => 400}
        ],
        set_fields: %{"excluded_by_user_config" => true}
      )

      events =
        for {mode, status} <- [{"errors_only", 200}, {"errors_only", 500}, {"all", 200}] do
          build(:log_event,
            source: source,
            debug_mode: mode,
            metadata: %{"response" => %{"status_code" => status}}
          )
        end

      assert [ok, error, all] = DispatchTransforms.apply_all(events, source)
      assert ok.body["excluded_by_user_config"] == true
      refute Map.has_key?(error.body, "excluded_by_user_config")
      refute Map.has_key?(all.body, "excluded_by_user_config")
    end

    test "matches any condition and supports in, not_equals and presence predicates",
         %{source: source} do
      insert(:enrichment_rule,
        source: source,
        match: :any,
        conditions: [
          %{"path" => "m.level", "predicate" => "in", "value" => ["error", "fatal"]},
          %{"path" => "m.status", "predicate" => "greater_than", "value" => 499}
        ],
        set_fields: %{"page" => true}
      )

      insert(:enrichment_rule,
        source: source,
        conditions: [
          %{"path" => "m.user_id", "predicate" => "exists"},
          %{"path" => "m.env", "predicate" => "not_equals", "value" => "prod"}
        ],
        set_fields: %{"debug_user" => true}
      )

      events =
        for metadata <- [
              %{"level" => "fatal", "status" => 200},
              %{"level" => "info", "status" => 503},
              %{"level" => "info", "status" => 200, "user_id" => 1, "env" => "dev"},
              %{"level" => "info", "status" => 200, "user_id" => 1, "env" => "prod"}
            ] do
          build(:log_event, source: source, metadata: metadata)
        end

      assert [fatal, unavailable, dev_user, prod_user] =
               DispatchTransforms.apply_all(events, source)

      assert fatal.body["page"] == true
      assert unavailable.body["page"] == true
      refute Map.has_key?(dev_user.body, "page")
      assert dev_user.body["debug_user"] == true
      refute Map.has_key?(prod_user.body, "debug_user")
    end

    test "not_in with case_insensitive excludes every casing of the listed values",
         %{source: source} do
      insert(:enrichment_rule,
        source: source,
        conditions: [
          %{
            "path" => "m.level",
            "predicate" => "not_in",
            "value" => ["error", "fatal"],
            "case_insensitive" => true
          }
        ],
        set_fields: %{"excluded" => true}
      )

      events =
        for level <- ["ERROR", "eRRor", "Fatal", "info", nil] do
          build(:log_event, source: source, metadata: %{"level" => level})
        end

      assert [error, mixed, fatal, info, missing] = DispatchTransforms.apply_all(events, source)
      refute Map.has_key?(error.body, "excluded")
      refute Map.has_key?(mixed.body, "excluded")
      refute Map.has_key?(fatal.body, "excluded")
      assert info.body["excluded"] == true
      assert missing.body["excluded"] == true
    end

    test "numeric comparisons accept status codes sent as strings", %{source: source} do
      insert(:enrichment_rule,
        source: source,
        conditions: [%{"path" => "m.status", "predicate" => "less_than", "value" => 400}],
        set_fields: %{"excluded" => true}
      )

      events =
        for status <- ["200", "500", 200, "abc"] do
          build(:log_event, source: source, metadata: %{"status" => status})
        end

      assert [ok, error, int_ok, garbage] = DispatchTransforms.apply_all(events, source)
      assert ok.body["excluded"] == true
      refute Map.has_key?(error.body, "excluded")
      assert int_ok.body["excluded"] == true
      refute Map.has_key?(garbage.body, "excluded")
    end

    test "@severity_text reads the severity the ClickHouse log mapping derives",
         %{source: source} do
      insert(:enrichment_rule,
        source: source,
        conditions: [
          %{"path" => "@severity_text", "predicate" => "not_in", "value" => ["ERROR", "FATAL"]}
        ],
        set_fields: %{"excluded" => true}
      )

      events =
        for body_fields <- [
              %{"metadata" => %{"level" => "error"}},
              %{"severity_text" => "", "metadata" => %{"level" => "error"}},
              %{"severityText" => "Fatal"},
              %{"metadata" => %{"parsed" => %{"error_severity" => "ERROR"}}},
              %{"metadata" => %{"level" => "info"}},
              %{"severity_text" => "bogus", "metadata" => %{"level" => "error"}},
              %{}
            ] do
          build(:log_event, Map.put(body_fields, :source, source))
        end

      assert DispatchTransforms.apply_all(events, source)
             |> Enum.map(&Map.get(&1.body, "excluded", false)) ==
               [false, false, false, false, true, true, true]
    end

    test "applies matching rules in creation order", %{source: source} do
      insert(:enrichment_rule, source: source, set_fields: %{"tier" => "first"})
      insert(:enrichment_rule, source: source, set_fields: %{"tier" => "second"})

      [event] =
        DispatchTransforms.apply_all(
          [build(:log_event, source: source, message: "testing")],
          source
        )

      assert event.body["tier"] == "second"
    end

    test "skips a path that crosses a non-map value", %{source: source} do
      insert(:enrichment_rule,
        source: source,
        set_fields: %{"m.level.nested" => 1, "ok" => 1}
      )

      [event] =
        DispatchTransforms.apply_all(
          [build(:log_event, source: source, message: "testing", metadata: %{"level" => "info"})],
          source
        )

      assert event.body["metadata"]["level"] == "info"
      assert event.body["ok"] == 1
    end

    test "leaves events routed in by another rule unchanged", %{source: source} do
      insert(:enrichment_rule, source: source)
      routed = %{build(:log_event, source: source, message: "testing") | via_rule_id: 1}

      assert DispatchTransforms.apply_all([routed], source) == [routed]
    end

    test "skips the rules lookup when every event was routed in", %{source: source} do
      insert(:enrichment_rule, source: source)
      routed = %{build(:log_event, source: source, message: "testing") | via_rule_id: 1}

      assert DispatchTransforms.apply_all([routed, routed], source) == [routed, routed]
      assert cached_rules(source.id) == nil

      fresh = build(:log_event, source: source, message: "testing")
      assert [^routed, enriched] = DispatchTransforms.apply_all([routed, fresh], source)
      assert enriched.body["enriched"] == true
      assert {:cached, %{}} = cached_rules(source.id)
    end

    test "caches byte sizes of the enriched body so metering measures it", %{source: source} do
      insert(:enrichment_rule, source: source)

      event = LogEvent.cache_sizes(build(:log_event, source: source, message: "testing"))
      [enriched] = DispatchTransforms.apply_all([event], source)

      assert enriched.accounted_bytes == LogEvent.body_byte_size(enriched.body)
      assert enriched.batch_bytes == :erlang.external_size(enriched.body)
      assert enriched.accounted_bytes > event.accounted_bytes
    end
  end

  describe "dispatch" do
    setup %{source: source} do
      start_supervised!(AllLogsLogged)
      start_supervised!({SourceSup, source})

      insert(:enrichment_rule,
        source: source,
        conditions: [%{"path" => "m.level", "predicate" => "equals", "value" => "error"}],
        set_fields: %{"alert" => true}
      )

      :ok
    end

    test "direct ingest enriches events before they are queued", %{source: source} do
      le = build(:log_event, source: source, metadata: %{"level" => "error"})

      assert {:ok, 1} = Backends.ingest_logs([le], source)
      assert [queued] = Backends.list_recent_logs_local(source)
      assert queued.body["alert"] == true
    end

    test "the spool consumer enriches events before they are queued", %{source: source} do
      record = %{
        "id" => Ecto.UUID.generate(),
        "body" => %{
          "message" => "spooled",
          "timestamp" => System.system_time(:microsecond),
          "metadata" => %{"level" => "error"}
        },
        "event_type" => "log",
        "ingested_at" => DateTime.to_iso8601(DateTime.utc_now())
      }

      assert {:ok, 1} = Backends.dispatch_from_spool([record], source)
      assert [queued] = Backends.list_recent_logs_local(source)
      assert queued.body["alert"] == true
    end
  end

  defp cached_rules(source_id) do
    EnrichmentRules.Cache
    |> Cachex.stream!()
    |> Enum.find_value(fn
      {:entry, {:catalog, {:compiled_by_source_id, [^source_id]}, _generation}, value, _, _} ->
        value

      _entry ->
        nil
    end)
  end

  defp collect_queries(ref, acc \\ []) do
    receive do
      {^ref, query} -> collect_queries(ref, [query | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end
end
