defmodule LogflareWeb.LogChannel do
  @moduledoc false
  use LogflareWeb, :channel

  alias Logflare.Backends
  alias Logflare.Billing
  alias Logflare.IngressGate
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.User
  alias LogflareWeb.Endpoint
  alias LogflareWeb.LogSocket
  alias LogflareWeb.Plugs.BufferLimiter
  alias LogflareWeb.Plugs.RateLimiter
  alias LogflareWeb.Plugs.VerifyResourceAccess
  alias LogflareWeb.Router.Helpers, as: Routes

  def join("logs:" <> source_uuid, _payload, socket),
    do: join(source_uuid, socket)

  def join("logs:elixir:" <> source_uuid, _payload, socket),
    do: join(source_uuid, socket)

  def join("logs:elixir:logger:" <> source_uuid, _payload, socket),
    do: join(source_uuid, socket)

  def join("logs:erlang:" <> source_uuid, _payload, socket),
    do: join(source_uuid, socket)

  def join("logs:erlang:logger:" <> source_uuid, _payload, socket),
    do: join(source_uuid, socket)

  def join("logs:erlang:lager:" <> source_uuid, _payload, socket),
    do: join(source_uuid, socket)

  def join("logs:javascript:node:" <> source_uuid, _payload, socket),
    do: join(source_uuid, socket)

  def join(source_uuid, socket) do
    with true <- Sources.valid_source_token_param?(source_uuid),
         %Source{} = source <- Sources.Cache.get_by_for_ingest(token: source_uuid),
         {:ok, _user} <- authorize(socket, source) do
      send(
        self(),
        {:notify,
         %{
           message: "Connected to Logflare",
           source: %{
             name: source.name,
             token: source.token,
             url: Routes.source_url(Endpoint, :show, source.id)
           }
         }}
      )

      {:ok, assign(socket, :source, source)}
    else
      {:error, reason} when reason in [:database_unavailable, :source_unavailable] ->
        {:error, %{reason: "Source is unavailable. Join again."}}

      _unauthorized ->
        {:error, %{reason: "Not authorized!"}}
    end
  end

  def handle_in("batch", %{"batch" => batch}, socket) when is_list(batch) do
    IngressGate.with_request(
      fn ->
        with {:ok, source} <- current_source(socket),
             {:ok, user} <- authorize(socket, source),
             :ok <- check_rates(source, user),
             :ok <- check_buffer(source),
             :ok <- Backends.start_for_ingest(source) do
          ingest_batch(batch, source, socket)
        else
          {:error, :unauthorized} -> reply_unauthorized(socket)
          {:error, reason} -> reply_start_error(socket, reason)
        end
      end,
      fn -> reply_start_error(socket, :source_unavailable) end
    )
  end

  def handle_in("ping", _payload, socket) do
    push(socket, "pong", %{message: "Pong"})
    {:noreply, socket}
  end

  def handle_in(_event, payload, socket) do
    send(
      self(),
      {:notify,
       %{
         message: "Unhandled event type. Please verify.",
         echo_payload: inspect(payload)
       }}
    )

    {:noreply, socket}
  end

  def handle_info({:notify, payload}, socket) do
    push(socket, "notify", payload)
    {:noreply, socket}
  end

  # Settings such as the quota can change while the socket is open.
  @spec current_source(Phoenix.Socket.t()) ::
          {:ok, Source.t()} | {:error, :source_not_found | :source_unavailable}
  defp current_source(%{assigns: %{source: %Source{token: token}}}) do
    case Sources.Cache.get_by_for_ingest(token: token) do
      %Source{} = source -> {:ok, Sources.refresh_source_metrics_for_ingest(source)}
      nil -> {:error, :source_not_found}
      {:error, :database_unavailable} -> {:error, :source_unavailable}
    end
  end

  @spec authorize(Phoenix.Socket.t(), Source.t()) ::
          {:ok, User.t()} | {:error, :unauthorized | :source_unavailable}
  defp authorize(_socket, %Source{system_source: true}), do: {:error, :unauthorized}

  defp authorize(socket, source) do
    with {:ok, token, user} <- LogSocket.identify(socket),
         true <- VerifyResourceAccess.verify_source_access(source, user, token) do
      {:ok, user}
    else
      {:error, :database_unavailable} -> {:error, :source_unavailable}
      _unauthorized -> {:error, :unauthorized}
    end
  end

  @spec check_rates(Source.t(), User.t()) ::
          :ok | {:error, :source_unavailable | {:rate_limited, String.t()}}
  defp check_rates(source, user) do
    with %Billing.Plan{} = plan <- Billing.Cache.get_plan_by_user(user),
         {:ok, _metrics} <- RateLimiter.check_rates(source, user, plan) do
      :ok
    else
      {:error, %{message: message}} -> {:error, {:rate_limited, message}}
      _no_plan -> {:error, :source_unavailable}
    end
  end

  @spec check_buffer(Source.t()) :: :ok | {:error, :buffer_full}
  defp check_buffer(source) do
    if BufferLimiter.buffer_full?(source), do: {:error, :buffer_full}, else: :ok
  end

  defp reply_unauthorized(socket) do
    push(socket, "batch", %{message: "Batch error", errors: ["Not authorized!"]})
    {:stop, {:shutdown, :unauthorized}, socket}
  end

  defp ingest_batch(batch, source, socket) do
    case Backends.ingest_client_logs(batch, source) do
      {:ok, _count} ->
        push(socket, "batch", %{message: "Handled batch"})
        {:noreply, socket}

      {:error, reason} when reason in [:source_not_found, :source_unavailable] ->
        reply_start_error(socket, reason)

      {:error, errors} ->
        push(socket, "batch", %{message: "Batch error", errors: errors})
        {:noreply, socket}
    end
  end

  defp reply_start_error(socket, :source_not_found) do
    push(socket, "batch", %{message: "Batch error", errors: ["Source not found."]})
    {:noreply, socket}
  end

  defp reply_start_error(socket, {:rate_limited, message}) do
    push(socket, "batch", %{message: "Batch error", errors: [message]})
    {:noreply, socket}
  end

  defp reply_start_error(socket, :buffer_full) do
    push(socket, "batch", %{
      message: "Batch error",
      errors: ["Buffer is full. Send the batch again later."]
    })

    {:noreply, socket}
  end

  defp reply_start_error(socket, :source_unavailable) do
    push(socket, "batch", %{
      message: "Batch error",
      errors: ["Source is unavailable. Send the batch again."]
    })

    {:noreply, socket}
  end
end
