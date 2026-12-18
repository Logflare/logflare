defmodule Logflare.Logs.VercelTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Logflare.Logs.Vercel

  @source %{token: "source-token"}

  defp proxy_event(proxy) do
    %{
      "source" => "edge",
      "timestamp" => 1_577_836_800_000,
      "proxy" => proxy
    }
  end

  describe "handle_batch/2 with proxy events" do
    test "builds the message from the proxy fields" do
      event =
        proxy_event(%{
          "statusCode" => 200,
          "host" => "example.vercel.app",
          "path" => "/api/hello",
          "clientIp" => "192.168.1.1",
          "userAgent" => ["Mozilla/5.0"]
        })

      [result] = Vercel.handle_batch([event], @source)

      assert result["message"] ==
               "edge | 200 | example.vercel.app | /api/hello | 192.168.1.1 | Mozilla/5.0"

      assert result["timestamp"] == 1_577_836_800_000
      assert result["metadata"]["proxy"]["userAgent"] == "Mozilla/5.0"
    end

    test "joins a user agent list with several entries" do
      event = proxy_event(%{"statusCode" => 200, "userAgent" => ["agent-a", "agent-b"]})

      [result] = Vercel.handle_batch([event], @source)

      assert result["message"] == "edge | 200 |  |  |  | agent-a,agent-b"
      assert result["metadata"]["proxy"]["userAgent"] == "agent-a,agent-b"
    end

    test "accepts a user agent sent as a plain string" do
      event = proxy_event(%{"statusCode" => 200, "userAgent" => "Mozilla/5.0"})

      [result] = Vercel.handle_batch([event], @source)

      assert result["message"] == "edge | 200 |  |  |  | Mozilla/5.0"
      assert result["metadata"]["proxy"]["userAgent"] == "Mozilla/5.0"
    end

    test "does not raise on a user agent list holding nil" do
      event =
        proxy_event(%{
          "statusCode" => 404,
          "host" => "example.vercel.app",
          "path" => "/missing",
          "clientIp" => "10.0.0.1",
          "userAgent" => [nil]
        })

      [result] = Vercel.handle_batch([event], @source)

      assert result["message"] == "edge | 404 | example.vercel.app | /missing | 10.0.0.1 | "
      assert result["metadata"]["proxy"]["userAgent"] == ""
    end

    test "drops nil entries from a mixed user agent list" do
      event = proxy_event(%{"statusCode" => 200, "userAgent" => [nil, "Mozilla/5.0"]})

      [result] = Vercel.handle_batch([event], @source)

      assert result["message"] == "edge | 200 |  |  |  | Mozilla/5.0"
    end

    test "does not raise on other proxy fields sent as lists holding nil" do
      event = proxy_event(%{"statusCode" => 200, "host" => [nil], "path" => ["/a", nil]})

      [result] = Vercel.handle_batch([event], @source)

      assert result["message"] == "edge | 200 |  | /a |  | "
    end

    test "processes the rest of a batch when one event has a nil user agent" do
      good = proxy_event(%{"statusCode" => 200, "userAgent" => ["Mozilla/5.0"]})
      bad = proxy_event(%{"statusCode" => 200, "userAgent" => [nil]})

      assert [first, second] = Vercel.handle_batch([good, bad], @source)
      assert first["message"] == "edge | 200 |  |  |  | Mozilla/5.0"
      assert second["message"] == "edge | 200 |  |  |  | "
    end

    test "handles an event without proxy fields" do
      event = %{"source" => "static", "timestamp" => 1_577_836_800_000}

      [result] = Vercel.handle_batch([event], @source)

      assert result["message"] == "static |  |  |  |  | "
      assert result["metadata"] == event
    end
  end

  describe "handle_batch/2 with build events" do
    test "keeps the build message text" do
      event = %{
        "source" => "build",
        "message" => "Installing dependencies...",
        "timestamp" => 1_577_836_800_000
      }

      [result] = Vercel.handle_batch([event], @source)

      assert result["message"] == "build | Installing dependencies..."
      assert result["timestamp"] == 1_577_836_800_000
    end

    test "uses the source alone when the build message is nil" do
      event = %{"source" => "build", "message" => nil, "timestamp" => 1_577_836_800_000}

      [result] = Vercel.handle_batch([event], @source)

      assert result["message"] == "build"
    end
  end
end
