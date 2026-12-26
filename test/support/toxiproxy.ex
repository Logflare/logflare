defmodule Logflare.TestUtils.Toxiproxy do
  @moduledoc """
  Controls a Toxiproxy service through its HTTP API.

  Set `TOXIPROXY_URL` to override `http://127.0.0.1:8474`. The service publishes
  the proxy listener on port 15474. The suite reserves `logflare-db-outage` and
  replaces it at startup if an interrupted run left it behind.
  """

  alias Logflare.JSON

  @proxy_name "logflare-db-outage"
  @proxy_port 15_474

  @type proxy :: %{
          name: String.t(),
          host: String.t(),
          port: :inet.port_number(),
          api_url: String.t()
        }

  @spec create!(String.t()) :: proxy
  def create!(upstream) do
    api_url = System.get_env("TOXIPROXY_URL", "http://127.0.0.1:8474")
    path = "/proxies/#{@proxy_name}"

    if Map.has_key?(request!(api_url, :get, "/proxies"), @proxy_name) do
      request!(api_url, :delete, path)
    end

    request!(api_url, :post, "/proxies", %{
      name: @proxy_name,
      listen: "0.0.0.0:#{@proxy_port}",
      upstream: upstream
    })

    ExUnit.Callbacks.on_exit({__MODULE__, @proxy_name}, fn ->
      request!(api_url, :delete, path)
    end)

    %{name: @proxy_name, host: URI.new!(api_url).host, port: @proxy_port, api_url: api_url}
  end

  @spec enable!(proxy, boolean) :: :ok
  def enable!(proxy, enabled?) do
    request!(proxy.api_url, :post, "/proxies/#{proxy.name}", %{enabled: enabled?})
    :ok
  end

  @spec add_toxic!(proxy, map) :: map
  def add_toxic!(proxy, toxic) do
    request!(proxy.api_url, :post, "/proxies/#{proxy.name}/toxics", toxic)
  end

  @spec remove_toxic!(proxy, String.t()) :: :ok
  def remove_toxic!(proxy, name) do
    request!(proxy.api_url, :delete, "/proxies/#{proxy.name}/toxics/#{name}")
    :ok
  end

  @spec request!(String.t(), atom, String.t(), map | nil) :: term
  defp request!(api_url, method, path, body \\ nil) do
    url = String.trim_trailing(api_url, "/") <> path
    body = if body, do: JSON.encode!(body)
    timeout = to_timeout(second: 5)

    response =
      method
      |> Finch.build(url, [{"content-type", "application/json"}], body)
      |> Finch.request!(Logflare.FinchDefault, receive_timeout: timeout, request_timeout: timeout)

    case response do
      %Finch.Response{status: 204} ->
        :ok

      %Finch.Response{status: status, body: body} when status in 200..299 ->
        JSON.decode!(body)

      %Finch.Response{status: status, body: body} ->
        raise "Toxiproxy #{method} #{path} returned #{status}: #{body}"
    end
  end
end
