defmodule Logflare.Utils.NumberFormatTest do
  use ExUnit.Case, async: true

  alias Logflare.Utils.NumberFormat

  doctest Logflare.Utils.NumberFormat, import: true

  describe "delimit/1" do
    test "returns nil for nil" do
      assert NumberFormat.delimit(nil) == nil
    end

    test "leaves numbers below one thousand untouched" do
      assert NumberFormat.delimit(0) == "0"
      assert NumberFormat.delimit(7) == "7"
      assert NumberFormat.delimit(999) == "999"
    end

    test "groups digits in thousands" do
      assert NumberFormat.delimit(1_000) == "1,000"
      assert NumberFormat.delimit(12_345) == "12,345"
      assert NumberFormat.delimit(123_456) == "123,456"
      assert NumberFormat.delimit(1_234_567) == "1,234,567"
      assert NumberFormat.delimit(123_456_789_555_555_555_555) == "123,456,789,555,555,555,555"
    end

    test "keeps the sign of negative numbers" do
      assert NumberFormat.delimit(-999) == "-999"
      assert NumberFormat.delimit(-1_000) == "-1,000"
      assert NumberFormat.delimit(-1_234_567) == "-1,234,567"
    end

    test "rounds floats to whole numbers" do
      assert NumberFormat.delimit(12_345_678.05) == "12,345,678"
      assert NumberFormat.delimit(998.999) == "999"
      assert NumberFormat.delimit(1_234.5) == "1,235"
      assert NumberFormat.delimit(0.0) == "0"
    end
  end
end
