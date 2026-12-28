defmodule LogflareWeb.Auth.VercelAuthTest do
  use LogflareWeb.ConnCase, async: true

  alias Logflare.Vercel.Client

  setup do
    stub(Client, :get_access_token, fn _client, _code ->
      {:ok, %Tesla.Env{status: 200, body: %{"access_token" => "token", "user_id" => "user"}}}
    end)

    :ok
  end

  describe "GET /install/vercel-v2" do
    test "keeps a Vercel next url", %{conn: conn} do
      conn = get(conn, ~p"/install/vercel-v2?#{[code: "code", next: "https://vercel.com/x"]}")

      assert get_session(conn, :vercel_setup)["next"] == "https://vercel.com/x"
    end

    for next <- [
          "https://evil.com",
          "https://vercel.com.evil.com",
          "http://vercel.com",
          "//evil.com"
        ] do
      test "replaces untrusted next url #{next}", %{conn: conn} do
        conn = get(conn, ~p"/install/vercel-v2?#{[code: "code", next: unquote(next)]}")

        assert get_session(conn, :vercel_setup)["next"] ==
                 "http://localhost:4001/integrations/vercel/edit"
      end
    end
  end
end
