defmodule LogflareWeb.WebhooksRoutesTest do
  use LogflareWeb.ConnCase, async: true

  test "the Cloudflare Apps install webhook is not routed", %{conn: conn} do
    conn = post(conn, "/webhooks/cloudflare/v1", %{"install" => %{"options" => %{}}})

    assert conn.status == 404
  end

  test "Cloudflare log ingestion is still routed", %{conn: conn} do
    conn = post(conn, ~p"/logs/cloudflare", %{"batch" => []})

    assert conn.status == 401
  end

  test "the Cloudflare OAuth token grant is still routed", %{conn: conn} do
    conn = post(conn, ~p"/oauth/token/cloudflare", %{})

    assert conn.status in 400..499
    refute conn.status == 404
  end
end
