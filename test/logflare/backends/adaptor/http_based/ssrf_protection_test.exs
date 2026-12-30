defmodule Logflare.Backends.Adaptor.HttpBased.SSRFProtectionTest do
  @moduledoc false
  use ExUnit.Case, async: true
  use Mimic

  alias Logflare.Backends.Adaptor.HttpBased.SSRFProtection
  alias Logflare.Utils.SSRF

  defp ok_next(env), do: {:ok, env}

  defp call(url, opts \\ []),
    do: SSRFProtection.call(%Tesla.Env{url: url, headers: []}, [{:fn, &ok_next/1}], opts)

  describe "call/3 with HTTP URLs" do
    test "blocks private IPv4 at request time" do
      for url <- [
            "http://127.0.0.1/",
            "http://10.0.0.1/",
            "http://192.168.1.1/",
            "http://169.254.169.254/latest/meta-data/"
          ] do
        assert {:error, _reason} = call(url), "expected block for #{url}"
      end
    end

    test "blocks private IPv6 at request time" do
      assert {:error, _} = call("http://[::1]/")
      assert {:error, _} = call("http://[fc00::1]/")
    end

    test "rewrites HTTP URL to resolved IP and preserves Host header" do
      {:ok, env} = call("http://1.2.3.4/path")

      assert env.url == "http://1.2.3.4/path"
      assert {"host", "1.2.3.4"} in env.headers
    end

    test "keeps the port in the Host header unless it's the default" do
      for {url, host} <- [
            {"http://1.2.3.4:8080/", "1.2.3.4:8080"},
            {"http://1.2.3.4:80/", "1.2.3.4"},
            {"http://[2606:4700:4700::1111]:8080/", "[2606:4700:4700::1111]:8080"}
          ] do
        assert {:ok, env} = call(url)
        assert {"host", host} in env.headers
      end
    end
  end

  describe "call/3 with HTTPS URLs" do
    test "blocks private IPv4 at request time" do
      assert {:error, _} = call("https://127.0.0.1/")
      assert {:error, _} = call("https://169.254.169.254/")
    end

    test "does not rewrite URL for HTTPS (preserves TLS SNI)" do
      {:ok, env} =
        SSRFProtection.call(
          %Tesla.Env{url: "https://1.2.3.4/path", headers: []},
          [{:fn, &ok_next/1}],
          []
        )

      assert env.url == "https://1.2.3.4/path"
      refute List.keymember?(env.headers, "host", 0)
    end
  end

  describe "call/3 when the host can't be resolved" do
    @opts [on_unresolved: :continue]

    test "returns the error by default" do
      assert {:error, _reason} = call("https://missing.invalid/")
    end

    test "sends HTTPS requests with on_unresolved: :continue" do
      assert {:ok, %{url: "https://missing.invalid/"}} = call("https://missing.invalid/", @opts)
    end

    test "sends HTTPS requests when the lookup takes too long" do
      stub(SSRF, :resolve_destination, fn _host -> Process.sleep(:infinity) end)

      assert {:ok, %{url: "https://slow.invalid/"}} = call("https://slow.invalid/", @opts)
    end

    test "still refuses HTTP requests and private addresses" do
      assert {:error, _reason} = call("http://missing.invalid/", @opts)
      assert {:error, _reason} = call("https://127.0.0.1/", @opts)
    end
  end
end
