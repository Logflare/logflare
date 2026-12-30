defmodule LogflareWeb.Plugs.BufferLimiter do
  @moduledoc """
  A plug that rate limits API requests based on buffer capacity.

  Returns 429 when the source's ingestion buffer is full, preventing
  overload conditions. Supports default ingest backend filtering when
  enabled on the source.
  """
  alias Logflare.Backends
  alias Logflare.Sources.Source
  alias Logflare.SystemCache
  alias LogflareWeb.Api.FallbackController

  @memory_limit 0.80

  @type opts :: any()

  @doc false
  @spec init(opts()) :: opts()
  def init(opts), do: opts

  @doc """
  Checks buffer capacity and applies rate limiting based on source configuration.
  """
  @spec call(Plug.Conn.t(), opts()) :: Plug.Conn.t()
  def call(%{assigns: %{declared_sources: declared}} = conn, _opts)
      when map_size(declared) > 0 do
    if SystemCache.memory_utilization() >= @memory_limit do
      handle_buffer_full(conn, nil)
    else
      Enum.reduce_while(declared, conn, &reduce_declared_source/2)
    end
  end

  def call(%{assigns: %{source: %Source{} = source}} = conn, _opts) do
    if buffer_full?(source) do
      handle_buffer_full(conn, source)
    else
      conn
    end
  end

  @doc "Whether the node or the source has no room for another batch."
  @spec buffer_full?(Source.t()) :: boolean()
  def buffer_full?(%Source{} = source) do
    SystemCache.memory_utilization() >= @memory_limit or
      Backends.cached_local_pending_buffer_full?(source)
  end

  defp reduce_declared_source({_token, source}, conn) do
    if Backends.cached_local_pending_buffer_full?(source) do
      {:halt, handle_buffer_full(conn, source)}
    else
      {:cont, conn}
    end
  end

  defp handle_buffer_full(conn, source) do
    :telemetry.execute(
      [:logflare, :ingest, :requests, :buffer_full],
      %{count: 1},
      %{source_id: source && source.id, source_token: source && source.token}
    )

    FallbackController.call(conn, {:error, :buffer_full})
  end
end
