defmodule LogflareWeb.LogCorsTest do
  use LogflareWeb.ConnCase

  alias Logflare.Billing.Plan
  alias Logflare.Repo

  setup do
    user = insert(:user)
    source = insert(:source, user: user)
    insert(:plan, name: "Free")

    %{source: source, query: URI.encode_query(source: source.token, api_key: user.api_key)}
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

    for path <- [
          "/logs",
          "/api/logs",
          "/api/events",
          "/logs/json",
          "/api/logs/json",
          "/api/events/json",
          "/logs/browser/reports",
          "/api/logs/browser/reports",
          "/api/events/browser/reports"
        ] do
      test "answers a preflight without credentials on #{path}", %{conn: conn} do
        conn =
          conn
          |> put_req_header("origin", "https://app.example.com")
          |> put_req_header("access-control-request-method", "POST")
          |> put_req_header("access-control-request-headers", "x-api-key,content-type")
          |> preflight(unquote(path))

        assert response(conn, 204) == ""
        assert get_resp_header(conn, "access-control-allow-origin") == ["*"]
        assert [methods] = get_resp_header(conn, "access-control-allow-methods")
        assert methods =~ "POST"
      end

      test "still rejects a POST without credentials on #{path}", %{conn: conn} do
        conn =
          Phoenix.ConnTest.dispatch(conn, @endpoint, :post, unquote(path), %{"message" => "hello"})

        assert response(conn, 401)
      end
    end

    test "runs the same pipeline for a preflight without credentials", %{conn: conn} do
      conn =
        conn
        |> put_req_header("origin", "https://app.example.com")
        |> put_req_header("access-control-request-method", "POST")
        |> preflight("/api/logs")

      assert response(conn, 204)
      assert [_] = get_resp_header(conn, "x-request-id")
      assert [_] = get_resp_header(conn, "logflare-node")
    end

    test "rejects a preflight whose api key is invalid", %{conn: conn, source: source} do
      query = URI.encode_query(source: source.token, api_key: "invalid-key")

      conn =
        conn
        |> put_req_header("origin", "https://app.example.com")
        |> put_req_header("access-control-request-method", "POST")
        |> preflight("/api/logs?#{query}")

      assert response(conn, 401)
    end

    test "applies the rate limit to a preflight that carries credentials", %{
      conn: conn,
      query: query
    } do
      Repo.update_all(Plan, set: [limit_source_rate_limit: 0])

      conn =
        conn
        |> put_req_header("origin", "https://app.example.com")
        |> put_req_header("access-control-request-method", "POST")
        |> preflight("/api/logs?#{query}")

      assert response(conn, 429)
    end

    test "does not rate limit a preflight without credentials", %{conn: conn} do
      Repo.update_all(Plan, set: [limit_source_rate_limit: 0])

      conn =
        conn
        |> put_req_header("origin", "https://app.example.com")
        |> put_req_header("access-control-request-method", "POST")
        |> preflight("/api/logs")

      assert response(conn, 204)
    end

    for content_type <- ["application/bert", "application/json", "application/x-ndjson"] do
      test "does not parse the body of a credential-less preflight sent as #{content_type}", %{
        conn: conn
      } do
        conn =
          conn
          |> put_req_header("content-type", unquote(content_type))
          |> put_req_header("origin", "https://app.example.com")
          |> put_req_header("access-control-request-method", "POST")
          |> preflight("/api/logs", "not a valid #{unquote(content_type)} body")

        assert response(conn, 204)
        assert conn.body_params == %{}
      end
    end

    test "does not answer a credential-less OPTIONS on a route without an OPTIONS route", %{
      conn: conn
    } do
      conn =
        conn
        |> put_req_header("origin", "https://app.example.com")
        |> put_req_header("access-control-request-method", "POST")
        |> preflight("/api/logs/vector")

      refute conn.status == 204
    end
  end

  defp preflight(conn, path, body \\ nil),
    do: Phoenix.ConnTest.dispatch(conn, @endpoint, :options, path, body)
end
