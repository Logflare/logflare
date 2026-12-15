defmodule Logflare.Logs.EnrichFieldsTest do
  use ExUnit.Case, async: true

  alias Logflare.Logs.EnrichFields

  describe "parse/1" do
    test "returns no fields for a missing or empty header" do
      assert {:ok, []} = EnrichFields.parse(nil)
      assert {:ok, []} = EnrichFields.parse("")
    end

    test "parses field=value pairs with enrichment rule path syntax" do
      assert {:ok, [{["project"], "abc"}, {["metadata", "region"], "us-east-1"}]} =
               EnrichFields.parse("project=abc, m.region = us-east-1")
    end

    test "keeps everything after the first = as the value" do
      assert {:ok, [{["query"], "a=b"}]} = EnrichFields.parse("query=a=b")
    end

    test "rejects reserved fields" do
      for field <- ~w(id event_message timestamp) do
        assert {:error, "cannot set reserved field: " <> ^field} =
                 EnrichFields.parse("#{field}=x")
      end
    end

    test "rejects pairs without a value" do
      assert {:error, "expected field=value, got: \"project\""} = EnrichFields.parse("project")
      assert {:error, "expected field=value, got: \"project=\""} = EnrichFields.parse("project=")
    end

    test "rejects invalid field paths" do
      assert {:error, "has an invalid field path: \"a..b\""} = EnrichFields.parse("a..b=x")
      assert {:error, "has an invalid field path: \"a[0]\""} = EnrichFields.parse("a[0]=x")
    end
  end
end
