defmodule Logflare.Logs.DispatchTransformsTest do
  use Logflare.DataCase

  alias Logflare.KeyValues.CacheWarmer
  alias Logflare.KeyValues.KeyFilter
  alias Logflare.LogEvent
  alias Logflare.Logs.DispatchTransforms
  alias Logflare.Sources.Source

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

      assert DispatchTransforms.apply_all(events, source) == events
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
               DispatchTransforms.apply_all([LogEvent.make_from_spool(record, source)], source)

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

      assert [%LogEvent{body: body}] = DispatchTransforms.apply_all(events, source)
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

      assert [%LogEvent{body: body}] = DispatchTransforms.apply_all(events, source)
      assert body["alert"] == true
      refute Map.has_key?(body["metadata"], "team")
    end

    test "leaves routed events unchanged", %{source: source, user: user} do
      put_key_value(user, "router", %{"org_id" => "acme"})
      source = configure(source, "service:enriched", "service")

      insert(:enrichment_rule,
        source: source,
        conditions: [%{"path" => "service", "predicate" => "equals", "value" => "router"}],
        set_fields: %{"alert" => true}
      )

      routed = %{build(:log_event, source: source, service: "router") | via_rule_id: 1}

      assert DispatchTransforms.apply_all([routed], source) == [routed]
    end
  end

  defp put_key_value(user, key, value) do
    insert(:key_value, user: user, key: key, value: value)
    {:ok, _} = CacheWarmer.rebuild_filter()
  end

  defp configure(source, key_values, drop_fields) do
    %{source | transform_key_values: key_values, transform_drop_fields: drop_fields}
    |> Source.parse_key_values_config()
    |> Source.parse_drop_fields_config()
  end
end
