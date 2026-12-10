defmodule Logflare.Backends.AckTelemetry do
  @moduledoc """
  Emits `[:logflare, :backends, :ingest, :ack]` with the count of events that a backend pipeline
  acknowledged as ingested.

  Pipelines without their own acknowledgement logic use this module as their
  `Broadway.Acknowledger` through `message/3`.

  Metadata uses string keys. The backend's `metadata` map is prefixed with `backend.`, the same as
  the egress telemetry of HTTP based backends, so that both metrics carry the same attributes.
  """

  @behaviour Broadway.Acknowledger

  import Logflare.Utils.Guards

  alias Broadway.Message
  alias Logflare.Backends
  alias Logflare.Backends.Backend
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.Utils

  @event [:logflare, :backends, :ingest, :ack]

  @spec message(term(), pos_integer() | nil, pos_integer() | nil) :: Message.t()
  def message(data, source_id, backend_id) do
    %Message{data: data, acknowledger: {__MODULE__, {source_id, backend_id}, nil}}
  end

  @impl Broadway.Acknowledger
  def ack({source_id, backend_id}, successful, _failed) do
    execute(source_id, backend_id, length(successful))
  end

  @spec execute(pos_integer() | nil, pos_integer() | nil, non_neg_integer()) :: :ok
  def execute(_source_id, _backend_id, 0), do: :ok

  def execute(source_id, backend_id, count) when is_pos_integer(count) do
    metadata =
      %{}
      |> put_backend(get_backend(backend_id))
      |> put_source(get_source(source_id))

    :telemetry.execute(@event, %{count: count}, metadata)
  end

  @spec get_backend(pos_integer() | nil) :: Backend.t() | nil
  defp get_backend(nil), do: nil
  defp get_backend(backend_id), do: Backends.Cache.get_backend(backend_id)

  @spec get_source(pos_integer() | nil) :: Source.t() | nil
  defp get_source(nil), do: nil
  defp get_source(source_id), do: Sources.Cache.get_by_id(source_id)

  @spec put_backend(map(), Backend.t() | nil) :: map()
  defp put_backend(metadata, %Backend{} = backend) do
    backend_metadata =
      for {key, value} <- backend.metadata || %{}, into: %{} do
        {"backend.#{key}", value}
      end

    metadata
    |> Map.merge(backend_metadata)
    |> Map.merge(%{
      "backend_id" => backend.id,
      "backend_uuid" => backend.token,
      "user_id" => backend.user_id
    })
  end

  defp put_backend(metadata, nil), do: metadata

  @spec put_source(map(), Source.t() | nil) :: map()
  defp put_source(metadata, %Source{} = source) do
    Map.merge(metadata, %{
      "source_id" => source.id,
      "source_uuid" => Utils.stringify(source.token),
      "user_id" => source.user_id,
      "system_source" => source.system_source
    })
  end

  defp put_source(metadata, nil), do: metadata
end
