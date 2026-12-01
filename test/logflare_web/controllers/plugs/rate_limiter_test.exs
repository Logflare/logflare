defmodule LogflareWeb.Plugs.RateLimiterTest do
  @moduledoc false
  use LogflareWeb.ConnCase
  alias LogflareWeb.Plugs.RateLimiter

  describe "OPTIONS preflight" do
    test "passes when no user or source was identified" do
      conn = build_conn(:options, "/logs") |> RateLimiter.call()

      refute conn.halted
    end

    test "still enforces the limit when a user and source were identified" do
      plan = insert(:plan, limit_source_rate_limit: 0)
      user = insert(:user)
      source = insert(:source, user_id: user.id)

      conn =
        build_conn(:options, "/logs")
        |> assign(:user, user)
        |> assign(:source, source)
        |> assign(:plan, plan)
        |> RateLimiter.call()

      assert conn.halted
      assert conn.status == 429
    end
  end

  describe "multi-source mode" do
    test "passes when all declared sources are within rate limits" do
      plan = insert(:plan, limit_rate_limit: 5)
      user = insert(:user)
      source_a = insert(:source, user_id: user.id)
      source_b = insert(:source, user_id: user.id)

      conn =
        build_conn(:post, "/logs")
        |> assign(:user, user)
        |> assign(:source, nil)
        |> assign(:plan, plan)
        |> assign(:declared_sources, %{
          Atom.to_string(source_a.token) => source_a,
          Atom.to_string(source_b.token) => source_b
        })
        |> RateLimiter.call()

      refute conn.halted
    end

    test "halts with 429 when any declared source exceeds its rate limit" do
      plan = insert(:plan, limit_source_rate_limit: 0)
      user = insert(:user)
      source_a = insert(:source, user_id: user.id)
      source_b = insert(:source, user_id: user.id)

      conn =
        build_conn(:post, "/logs")
        |> assign(:user, user)
        |> assign(:source, nil)
        |> assign(:plan, plan)
        |> assign(:declared_sources, %{
          Atom.to_string(source_a.token) => source_a,
          Atom.to_string(source_b.token) => source_b
        })
        |> RateLimiter.call()

      assert conn.halted

      assert json_response(conn, 429) == %{
               "error" =>
                 "Source rate is over the API quota. Email support@logflare.app to increase your rate limit."
             }
    end
  end

  describe "rate limiter plug works correctly" do
    test "doesn't halt when POST logs action is allowed" do
      plan = insert(:plan, limit_rate_limit: 5)
      u = insert(:user)
      s = insert(:source, user_id: u.id)

      conn =
        build_conn(:get, "/api")
        |> assign(:user, u)
        |> assign(:source, s)
        |> assign(:plan, plan)
        |> RateLimiter.call()

      assert {"x-rate-limit-user_limit", "300"} in conn.resp_headers
      assert {"x-rate-limit-user_remaining", "300"} in conn.resp_headers
      assert {"x-rate-limit-source_limit", "3000"} in conn.resp_headers
      assert {"x-rate-limit-source_remaining", "3000"} in conn.resp_headers
      assert conn.status == nil
      assert conn.halted == false
    end

    test "halts when POST logs action is not allowed" do
      plan = insert(:plan, limit_rate_limit: 0)
      u = insert(:user)
      s = insert(:source, user_id: u.id)

      conn =
        build_conn(:get, "/api")
        |> Plug.Conn.assign(:user, u)
        |> Plug.Conn.assign(:source, s)
        |> Plug.Conn.assign(:plan, plan)
        |> RateLimiter.call()

      assert {"x-rate-limit-user_limit", "0"} in conn.resp_headers
      assert {"x-rate-limit-user_remaining", "0"} in conn.resp_headers
      assert {"x-rate-limit-source_limit", "3000"} in conn.resp_headers
      assert {"x-rate-limit-source_remaining", "3000"} in conn.resp_headers

      assert json_response(conn, 429) == %{
               "error" =>
                 "User rate is over the API quota. Email support@logflare.app to increase your rate limit."
             }
    end
  end
end
