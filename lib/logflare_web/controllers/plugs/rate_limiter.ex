defmodule LogflareWeb.Plugs.RateLimiter do
  @moduledoc """
  A plug that allows or denies API action based on the API request rate rules for user/source
  """

  import Plug.Conn

  alias Logflare.Billing.Plan
  alias Logflare.Sources.Source
  alias Logflare.User
  alias Logflare.Users
  alias LogflareWeb.Api.FallbackController

  def init(_opts), do: nil

  def call(conn, opts \\ [])

  def call(
        %{assigns: %{user: user, plan: plan, declared_sources: declared}} = conn,
        _opts
      )
      when map_size(declared) > 0 do
    declared
    |> Map.values()
    |> Enum.reduce_while(conn, fn source, acc ->
      case check_rates(source, user, plan) do
        {:ok, _} ->
          {:cont, acc}

        {:error, %{message: message, metrics: metrics}} ->
          {:halt,
           acc
           |> put_x_rate_limit_headers(metrics)
           |> FallbackController.call({:error, :too_many_requests, message})}
      end
    end)
  end

  def call(%{assigns: %{user: user, source: source, plan: plan}} = conn, _opts) do
    case check_rates(source, user, plan) do
      {:ok, %{metrics: metrics}} ->
        conn
        |> put_x_rate_limit_headers(metrics)

      {:error, %{message: message, metrics: metrics}} ->
        conn
        |> put_x_rate_limit_headers(metrics)
        |> FallbackController.call({:error, :too_many_requests, message})
    end
  end

  @doc """
  Checks the ingest rates of a source and its user against their limits.

  A refusal emits the `[:logflare, :rate_limiter]` event.
  """
  @spec check_rates(Source.t(), User.t(), Plan.t()) :: Users.API.ok_err_tup()
  def check_rates(source, user, plan) do
    action = %{user: user, source: source, plan: plan, type: {:api_call, :logs_post}}

    with {:error, _reason} = error <- Users.API.verify_api_rates_quotas(action) do
      :telemetry.execute([:logflare, :rate_limiter], %{rejected: true}, %{
        user_id: user.id,
        source_id: source.id,
        source_token: source.token
      })

      error
    end
  end

  def put_x_rate_limit_headers(conn, metrics) do
    metrics = Iteraptor.map(metrics, fn {_, int} -> Integer.to_string(int) end)

    conn
    |> put_resp_header("x-rate-limit-user_limit", metrics.user.limit)
    |> put_resp_header("x-rate-limit-user_remaining", metrics.user.remaining)
    |> put_resp_header("x-rate-limit-source_limit", metrics.source.limit)
    |> put_resp_header("x-rate-limit-source_remaining", metrics.source.remaining)
  end
end
