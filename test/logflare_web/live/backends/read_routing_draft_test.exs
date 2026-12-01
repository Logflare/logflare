defmodule LogflareWeb.Backends.ReadRoutingDraftTest do
  use ExUnit.Case, async: true

  alias LogflareWeb.Backends.ReadRoutingDraft

  test "round-trips exact labels and explicit version selectors in draft order" do
    first = %{
      "match" => %{"endpoint_id" => 42, "endpoint_version" => "1", "project" => "env=live"},
      "read_cluster" => "quarantine"
    }

    second = %{
      "match" => %{"endpoint_name" => "Logs", "label" => "api_paid"},
      "read_cluster" => " primary ",
      "note" => " Retain spaces "
    }

    first_row = {"first", first_fields} = ReadRoutingDraft.from_rule(first, "first")
    second_row = {"second", second_fields} = ReadRoutingDraft.from_rule(second, "second")
    assert first_fields["labels"] == "endpoint_version=1\nproject=env=live"

    rows = ReadRoutingDraft.move([first_row, second_row], "second", "up")
    payload = %{"rules" => %{"first" => first_fields, "second" => second_fields}}

    assert {:ok, rows} = ReadRoutingDraft.apply_form(rows, payload)
    assert {:ok, [^second, ^first]} = ReadRoutingDraft.to_rules(rows)
  end

  test "preserves fields the browser cannot edit when another field changes" do
    rule = %{
      "match" => %{"endpoint_name" => "Logs\r\nand metrics", "a=b" => "c"},
      "read_cluster" => "quarantine"
    }

    row = {"row", fields} = ReadRoutingDraft.from_rule(rule, "row")
    assert ReadRoutingDraft.locked_field?("endpoint_name", fields["endpoint_name"])
    assert ReadRoutingDraft.locked_field?("labels", fields["labels"])

    payload = %{
      "rules" => %{
        "row" => %{
          fields
          | "endpoint_name" => "Logsand metrics",
            "labels" => "a=b=c",
            "note" => "edited"
        }
      }
    }

    assert {:ok, rows} = ReadRoutingDraft.apply_form([row], payload)
    assert ReadRoutingDraft.to_rules(rows) == {:ok, [Map.put(rule, "note", "edited")]}
  end
end
