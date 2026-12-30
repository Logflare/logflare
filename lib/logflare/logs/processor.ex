defmodule Logflare.Logs.Processor do
  @moduledoc """
  Processor definition for logs ingestion.

  This module define behaviour for processing logs from external format (one
  coming from the client) to the internal one that is used by the application
  itself.
  """

  alias Logflare.Backends
  alias Logflare.Sources.Source

  @doc """
  Translate `data` into format that will be used for storage.
  """
  @callback handle_batch(data :: [map()], source :: Logflare.Sources.Source.t()) :: [map()]

  @doc """
  Process `data` using `processor` to translate from incoming format to storage format.

  The function first makes sure that the `SourceSup` of the source is up. That wait has a time
  limit (see `Logflare.Backends.start_source_sup/1`). When the `SourceSup` is still not up after
  the wait, the function does not ingest and returns `{:error, :source_unavailable}`. The write
  is not certain then, so the caller must tell the client to send the batch again.

  When the source was deleted after the caller loaded it, the function does not ingest and
  returns `{:error, :source_not_found}`. The same goes for a system source, which only takes events
  from `ingest_system/3`.
  """
  @spec ingest([map()], module(), Logflare.Sources.Source.t()) ::
          :ok
          | {:ok, count :: pos_integer()}
          | {:error, :source_unavailable | :source_not_found | term()}
  def ingest(_data, _processor, %Source{system_source: true}), do: {:error, :source_not_found}

  def ingest(data, processor, %Source{} = source)
      when is_list(data) and is_atom(processor) do
    start_and_store(data, processor, source, &Backends.ingest_client_logs/2)
  end

  @doc "Processes events that Logflare generates for a system source. Returns the same as `ingest/3`."
  @spec ingest_system([map()], module(), Source.t()) ::
          {:ok, count :: non_neg_integer()}
          | {:error, :source_unavailable | :source_not_found | term()}
  def ingest_system(data, processor, %Source{} = source)
      when is_list(data) and is_atom(processor) do
    start_and_store(data, processor, source, &Backends.ingest_system_logs/2)
  end

  defp start_and_store(data, processor, source, store) do
    with :ok <- Backends.start_for_ingest(source) do
      process_and_store(data, processor, source, store)
    end
  end

  defp process_and_store(data, processor, source, store) do
    metadata = %{
      processor: processor,
      source_token: source.token,
      source_id: source.id
    }

    :telemetry.span([:logflare, :logs, :processor, :ingest], metadata, fn ->
      batch =
        :telemetry.span([:logflare, :logs, :processor, :ingest, :handle_batch], metadata, fn ->
          {processor.handle_batch(data, source), metadata}
        end)

      :telemetry.execute(
        [:logflare, :logs, :processor, :ingest, :logs],
        %{
          count: length(batch)
        },
        metadata
      )

      :telemetry.span([:logflare, :logs, :processor, :ingest, :store], metadata, fn ->
        result = store.(batch, source)

        new_meta = Map.merge(metadata, %{success: elem(result, 0) == :ok})

        {{result, new_meta}, new_meta}
      end)
    end)
  end
end
