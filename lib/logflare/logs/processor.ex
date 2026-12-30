defmodule Logflare.Logs.Processor do
  @moduledoc """
  Processor definition for logs ingestion.

  This module define behaviour for processing logs from external format (one
  coming from the client) to the internal one that is used by the application
  itself.
  """

  alias Logflare.Backends
  alias Logflare.LogEvent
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
  returns `{:error, :source_not_found}`.

  Options:

    * `:fields` - `{path, value}` pairs set on every processed event, overriding its values.
      See `Logflare.Logs.EnrichFields`.
  """
  @spec ingest([map()], module(), Logflare.Sources.Source.t(), keyword()) ::
          :ok
          | {:ok, count :: pos_integer()}
          | {:error, :source_unavailable | :source_not_found | term()}
  def ingest(data, processor, %Source{} = source, opts \\ [])
      when is_list(data) and is_atom(processor) do
    with :ok <- Backends.start_for_ingest(source) do
      process_and_store(data, processor, source, Keyword.get(opts, :fields, []))
    end
  end

  defp process_and_store(data, processor, source, fields) do
    metadata = %{
      processor: processor,
      source_token: source.token,
      source_id: source.id
    }

    :telemetry.span([:logflare, :logs, :processor, :ingest], metadata, fn ->
      batch =
        :telemetry.span([:logflare, :logs, :processor, :ingest, :handle_batch], metadata, fn ->
          {data |> processor.handle_batch(source) |> put_fields(fields), metadata}
        end)

      :telemetry.execute(
        [:logflare, :logs, :processor, :ingest, :logs],
        %{
          count: length(batch)
        },
        metadata
      )

      :telemetry.span([:logflare, :logs, :processor, :ingest, :store], metadata, fn ->
        result = Backends.ingest_client_logs(batch, source)

        new_meta = Map.merge(metadata, %{success: elem(result, 0) == :ok})

        {{result, new_meta}, new_meta}
      end)
    end)
  end

  @spec put_fields([map()], [{[String.t()], term()}]) :: [map()]
  defp put_fields(batch, []), do: batch
  defp put_fields(batch, fields), do: Enum.map(batch, &LogEvent.put_body_fields(&1, fields))
end
