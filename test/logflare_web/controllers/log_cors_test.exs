defmodule LogflareWeb.LogCorsTest do
  use LogflareWeb.ConnCase

  setup do
    user = insert(:user)
    source = insert(:source, user: user)
    insert(:plan, name: "Free")

    %{query: URI.encode_query(source: source.token, api_key: user.api_key)}
  end

  describe "OPTIONS on the ingest routes" do
    for path <- [
          "/logs",
          "/api/logs",
          "/api/events",
          "/api/logs/json",
          "/api/logs/browser/reports"
        ] do
      test "answers a browser preflight on #{path}", %{conn: conn, query: query} do
        conn =
          conn
          |> put_req_header("origin", "https://app.example.com")
          |> put_req_header("access-control-request-method", "POST")
          |> put_req_header("access-control-request-headers", "authorization,content-type")
          |> preflight("#{unquote(path)}?#{query}")

        assert response(conn, 204) == ""
        assert get_resp_header(conn, "access-control-allow-origin") == ["*"]
        assert [methods] = get_resp_header(conn, "access-control-allow-methods")
        assert methods =~ "POST"
        assert get_resp_header(conn, "access-control-max-age") == ["1728000"]
        assert [headers] = get_resp_header(conn, "access-control-allow-headers")
        assert headers =~ "Authorization"
      end

      test "answers an OPTIONS without preflight headers on #{path}", %{
        conn: conn,
        query: query
      } do
        conn = preflight(conn, "#{unquote(path)}?#{query}")

        assert response(conn, 204) == ""
        assert get_resp_header(conn, "access-control-allow-origin") == ["*"]
      end
    end

    test "rejects a preflight that carries no credentials", %{conn: conn} do
      conn =
        conn
        |> put_req_header("origin", "https://app.example.com")
        |> put_req_header("access-control-request-method", "POST")
        |> preflight("/api/logs")

      assert response(conn, 401)
    end
  end

  defp preflight(conn, path), do: Phoenix.ConnTest.dispatch(conn, @endpoint, :options, path)
end
