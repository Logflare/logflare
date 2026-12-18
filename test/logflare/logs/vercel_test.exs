defmodule Logflare.Logs.VercelTest do
  use ExUnit.Case, async: true

  alias Logflare.Logs.Vercel

  defp proxy_event(user_agent) do
    %{
      "source" => "edge",
      "timestamp" => 1_765_468_211_000,
      "proxy" => %{
        "statusCode" => 200,
        "host" => "example.vercel.app",
        "path" => "/api/hello",
        "clientIp" => "203.0.113.7",
        "userAgent" => user_agent
      }
    }
  end

  describe "handle_batch/2 with proxy events" do
    test "a userAgent of [nil] does not raise and is rendered as empty" do
      [result] = Vercel.handle_batch([proxy_event([nil])], %{})

      assert result["message"] ==
               "edge | 200 | example.vercel.app | /api/hello | 203.0.113.7 | "

      assert result["metadata"]["proxy"]["userAgent"] == ""
    end

    test "a batch mixing [nil] and normal userAgents is fully processed" do
      batch = [proxy_event(["Mozilla/5.0"]), proxy_event([nil])]

      assert [first, second] = Vercel.handle_batch(batch, %{})
      assert first["message"] =~ "| Mozilla/5.0"
      assert second["message"] =~ "| 203.0.113.7 | "
    end

    test "a single-element userAgent list is rendered as the user agent" do
      [result] = Vercel.handle_batch([proxy_event(["Mozilla/5.0"])], %{})

      assert result["message"] ==
               "edge | 200 | example.vercel.app | /api/hello | 203.0.113.7 | Mozilla/5.0"

      assert result["metadata"]["proxy"]["userAgent"] == "Mozilla/5.0"
      assert result["timestamp"] == 1_765_468_211_000
    end

    test "a multi-element userAgent list is joined with commas" do
      [result] = Vercel.handle_batch([proxy_event(["a", "b"])], %{})

      assert result["message"] =~ ~r/\| a,b$/
      assert result["metadata"]["proxy"]["userAgent"] == "a,b"
    end

    test "a lambda event with a [nil] userAgent keeps its parsed lambda message" do
      event =
        [nil]
        |> proxy_event()
        |> Map.merge(%{"source" => "lambda", "message" => "hello from lambda"})

      [result] = Vercel.handle_batch([event], %{})

      assert result["message"] ==
               "lambda | 200 | example.vercel.app | /api/hello | 203.0.113.7 | "

      assert Map.has_key?(result["metadata"], "parsedLambdaMessage")
    end

    test "an event without proxy renders empty proxy fields" do
      event = %{"source" => "static", "timestamp" => 1_765_468_211_000}

      [result] = Vercel.handle_batch([event], %{})

      assert result["message"] == "static |  |  |  |  | "
      assert result["metadata"] == event
    end
  end

  describe "handle_batch/2 with build events" do
    test "keeps the build message format" do
      event = %{"source" => "build", "message" => "Compiled", "timestamp" => 1_765_468_211_000}

      [result] = Vercel.handle_batch([event], %{})

      assert result["message"] == "build | "
      assert result["metadata"] == event
    end
  end
end
