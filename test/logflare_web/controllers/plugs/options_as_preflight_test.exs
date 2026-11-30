defmodule LogflareWeb.Plugs.OptionsAsPreflightTest do
  use ExUnit.Case, async: true

  import Plug.Conn
  import Plug.Test

  alias LogflareWeb.Plugs.OptionsAsPreflight

  describe "call/2" do
    test "adds the request method header to an OPTIONS request without one" do
      conn = :options |> conn("/") |> OptionsAsPreflight.call([])

      assert get_req_header(conn, "access-control-request-method") == ["POST"]
    end

    test "keeps the request method header of a real preflight" do
      conn =
        :options
        |> conn("/")
        |> put_req_header("access-control-request-method", "PUT")
        |> OptionsAsPreflight.call([])

      assert get_req_header(conn, "access-control-request-method") == ["PUT"]
    end

    test "leaves other methods untouched" do
      for method <- [:get, :post, :put, :delete] do
        conn = method |> conn("/") |> OptionsAsPreflight.call([])

        assert get_req_header(conn, "access-control-request-method") == []
      end
    end
  end
end
