defmodule Logflare.Vercel.ClientTest do
  use ExUnit.Case, async: true

  alias Logflare.Vercel.Client

  setup do
    test_pid = self()

    client =
      Tesla.client([], fn env ->
        send(test_pid, {:request, env.method, env.url})
        {:ok, %{env | status: 204}}
      end)

    %{client: client}
  end

  describe "delete_log_drain/2" do
    test "deletes a drain by id", %{client: client} do
      assert {:ok, %Tesla.Env{status: 204}} = Client.delete_log_drain(client, "ld_Ab12-3")
      assert_received {:request, :delete, "/v1/integrations/log-drains/ld_Ab12-3"}
    end

    test "rejects ids that would leave the log drain path", %{client: client} do
      for drain_id <- ["../configuration/icfg_1", "..", "a/b", "a?teamId=x", "a%2Fb", ""] do
        assert {:error, :invalid_drain_id} = Client.delete_log_drain(client, drain_id)
      end

      refute_received {:request, _, _}
    end
  end
end
