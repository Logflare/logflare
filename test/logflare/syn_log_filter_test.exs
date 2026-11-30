defmodule Logflare.SynLogFilterTest do
  use ExUnit.Case, async: true

  alias Logflare.SynLogFilter

  defp event(level, mfa), do: %{level: level, msg: {:string, "msg"}, meta: %{mfa: mfa}}

  describe "filter/2" do
    test "stops notice events emitted by syn modules" do
      for module <- [:syn_gen_scope, :syn_registry, :syn_pg, :syn_backbone, :syn_sup] do
        assert SynLogFilter.filter(event(:notice, {module, :handle_info, 2}), []) == :stop
      end
    end

    test "keeps warning and error events emitted by syn modules" do
      for level <- [:warning, :error, :critical] do
        assert SynLogFilter.filter(event(level, {:syn_gen_scope, :handle_info, 2}), []) ==
                 :ignore
      end
    end

    test "keeps lower severities emitted by syn modules" do
      for level <- [:info, :debug] do
        assert SynLogFilter.filter(event(level, {:syn_registry, :register, 4}), []) == :ignore
      end
    end

    test "keeps notice events from other modules" do
      assert SynLogFilter.filter(event(:notice, {Logflare.Backends, :start, 1}), []) == :ignore
      assert SynLogFilter.filter(event(:notice, {:synthetic, :run, 0}), []) == :ignore
    end

    test "keeps events without mfa metadata" do
      assert SynLogFilter.filter(%{level: :notice, msg: {:string, "msg"}, meta: %{}}, []) ==
               :ignore
    end
  end
end
