defmodule Logflare.Sources.Source.WebhookNotificationServer.Client do
  @moduledoc false
  require Logger

  alias Logflare.Backends.Adaptor.HttpBased.SSRFProtection

  @middleware [Tesla.Middleware.JSON]

  def new do
    middleware =
      [
        #  {Tesla.Middleware.Retry,
        #   delay: 500,
        #   max_retries: 10,
        #   max_delay: 4_000,
        #   should_retry: fn
        #     {:ok, %{status: status}} when status in 400..599 -> true
        #     {:ok, _} -> false
        #     {:error, _} -> true
        #   end}
      ] ++ @middleware ++ SSRFProtection.middleware()

    adapter = {Tesla.Adapter.Mint, timeout: 60_000, mode: :passive}

    Tesla.client(middleware, adapter)
  end

  def post(client, source, rate, recent_events \\ []) do
    prepped_recent_events = prep_recent_events(recent_events)

    payload = %{
      rate: rate,
      source_name: source.name,
      source: source.token,
      recent_events: prepped_recent_events
    }

    send(client, source, payload)
  end

  defp send(client, source, payload) do
    case Tesla.post(client, source.webhook_notification_url, payload) do
      {:ok, %Tesla.Env{status: status} = response} when status in [200, 204] ->
        {:ok, response}

      {:ok, %Tesla.Env{} = response} ->
        Logger.warning("Webhook error!",
          webhook_request: %{
            source_id: source.id,
            size: payload |> Jason.encode!() |> byte_size()
          },
          webhook_response: %{
            body: inspect(response.body),
            method: response.method,
            status: response.status
          }
        )

        {:error, response}

      {:error, response} ->
        Logger.warning("Webhook error!", webhook_response: %{error: inspect(response)})
        {:error, response}
    end
  end

  defp prep_recent_events(recent_events) do
    Enum.take(recent_events, -5)
    |> Enum.map(fn x -> x.body["event_message"] end)
  end
end
