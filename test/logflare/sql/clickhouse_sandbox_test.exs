defmodule Logflare.Sql.ClickHouseSandboxTest do
  use ExUnit.Case, async: true

  alias Logflare.Sql.Parser

  test "only supported identifier delimiters are admitted in the sandbox" do
    assert {:error, "sql parser error" <> _} = Parser.parse("clickhouse", "SELECT 1 AS 'label'")

    assert {:error, "Unsupported identifier quote style" <> _} =
             format("WITH 'label' AS (SELECT 1) SELECT 1 FROM label")

    for alias_name <- ["label", ~s("label one"), "`label two`"] do
      assert {:ok, _} = format("SELECT 1 AS #{alias_name}")
    end
  end

  test "quoted type arguments are checked even inside nested types" do
    for type <- ["DateTime64(3)", "DateTime64(3, 'UTC')", "Nullable(DateTime64(6, 'Etc/GMT+1'))"] do
      assert {:ok, sql} = format("SELECT CAST(0 AS #{type})")
      assert sql =~ type
    end

    assert {:error, "Unsupported DateTime64 timezone" <> _} =
             format("SELECT CAST(0 AS Nullable(DateTime64(3, 'not a timezone')))")

    assert {:error, "Custom type modifiers" <> _} =
             format("SELECT CAST(0 AS CustomType('label'))")
  end

  test "enum and set labels use the string literal policy without rejecting ordinary labels" do
    for type <- ["Enum('first')", "Enum8('first' = 1)", "SET('first', 'second')"] do
      assert {:ok, _sql} = format("SELECT CAST(1 AS #{type})")
    end

    for type <- [~S|Enum('a\\b')|, ~S|Enum8('a\\b' = 1)|, ~S|SET('a\\b')|] do
      assert {:error, "String literals in sandboxed ClickHouse SQL" <> _} =
               format("SELECT CAST(1 AS #{type})")
    end
  end

  test "quoted JSON path keys use the quoted identifier policy" do
    for sql <- [~S|SELECT a:"k c" FROM src|, ~S|SELECT a:b.c FROM src|] do
      assert {:ok, _sql} = format(sql)
    end

    assert {:error, "Quoted identifiers in sandboxed ClickHouse SQL" <> _} =
             format(~S|SELECT a:"k\\c" FROM src|)
  end

  defp format(sql) do
    assert {:ok, ast} = Parser.parse("clickhouse", sql)
    assert {:ok, _sql} = Parser.to_string(ast)
    Parser.to_string(ast, sandboxed_clickhouse_sql: true)
  end
end
