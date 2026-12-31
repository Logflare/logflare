defmodule Logflare.Backends.Adaptor.HttpBased.SSRFProtection do
  @moduledoc """
  Refuses requests to private or reserved addresses.

  With `on_unresolved: :continue`, an HTTPS request goes ahead when the host can't be resolved in
  time, so open pooled connections keep working through a DNS failure.
  """
  @behaviour Tesla.Middleware

  alias Logflare.Utils.SSRF

  @resolve_timeout to_timeout(second: 1)

  @doc "Returns this middleware in a list, or an empty list when private addresses are allowed."
  @spec middleware() :: [module()]
  def middleware, do: if(SSRF.public_addresses_only?(), do: [__MODULE__], else: [])

  @impl Tesla.Middleware
  def call(env, next, opts) do
    uri = URI.parse(env.url)
    continue? = uri.scheme == "https" and opts[:on_unresolved] == :continue

    case resolve(uri.host, continue?) do
      {:ok, addr} when uri.scheme == "http" ->
        # Rewrite the URL to the resolved IP so Finch connects directly without
        # re-resolving DNS. Set the Host header so the server sees the original
        # hostname (required by HTTP/1.1 and virtual hosting).
        ip_host = SSRF.url_host(addr)
        rewritten = URI.to_string(%{uri | host: ip_host, authority: nil})
        headers = List.keystore(env.headers, "host", 0, {"host", host_header(uri)})
        Tesla.run(%{env | url: rewritten, headers: headers}, next)

      {:ok, _addr} ->
        # HTTPS: cannot safely rewrite without per-request SNI control;
        # TLS certificate validation provides a secondary defence.
        Tesla.run(env, next)

      {:error, reason} ->
        if continue? and not SSRF.private_address_error?(reason),
          do: Tesla.run(env, next),
          else: {:error, reason}
    end
  end

  # The resolver has no timeout of its own that is short enough for the ingest path.
  @spec resolve(String.t() | nil, boolean()) :: {:ok, :inet.ip_address()} | {:error, String.t()}
  defp resolve(host, false), do: SSRF.resolve_destination(host)

  defp resolve(host, true) do
    task = Task.async(fn -> SSRF.resolve_destination(host) end)

    case Task.yield(task, @resolve_timeout) || Task.shutdown(task, :brutal_kill) do
      {:ok, result} -> result
      nil -> {:error, "could not resolve the destination host in time"}
    end
  end

  @spec host_header(URI.t()) :: String.t()
  defp host_header(%URI{host: host, port: port, scheme: scheme}) do
    host = if String.contains?(host, ":"), do: "[#{host}]", else: host
    if port == URI.default_port(scheme), do: host, else: "#{host}:#{port}"
  end
end
