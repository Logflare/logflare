defmodule Logflare.Backends.Spool.ConsumerPipeline do
  @moduledoc false

  use Broadway

  require Logger

  alias Broadway.Message
  alias Logflare.Backends
  alias Logflare.Backends.Spool.ConsumerPipeline.QueueProducer
  alias Logflare.Backends.Spool.MemoryMonitor
  alias Logflare.Backends.Spool.ProviderConfig
  alias Logflare.Backends.Spool.SpoolAck
  alias Logflare.Sources

  @behaviour Broadway.Acknowledger

  # Byte budget for QueueProducer's max_in_flight — a temporary, generous
  # placeholder pending a properly-tuned default.
  @default_max_in_flight_bytes 2 * 1024 * 1024 * 1024

  @spec start_link(keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(args) do
    {name, _args} = Keyword.pop!(args, :name)

    spool_config = Application.get_env(:logflare, :spool, [])
    bucket = Keyword.fetch!(spool_config, :bucket)

    concurrency =
      Keyword.get(spool_config, :consumer_concurrency, max(System.schedulers_online(), 4))

    # Counts segments, not events — needs tuning against real segment-size
    # distribution in production.
    batch_size = Keyword.get(spool_config, :consumer_batch_size, 20)
    queue_name = Keyword.fetch!(spool_config, :queue_name)
    {storage_mod, queue_mod} = ProviderConfig.resolve_mods(spool_config)
    queue_url = resolve_queue_url!(queue_name, queue_mod)

    max_in_flight =
      Keyword.get(spool_config, :consumer_max_in_flight_bytes, @default_max_in_flight_bytes)

    Broadway.start_link(__MODULE__,
      name: name,
      producer: [
        module:
          {QueueProducer,
           [
             queue_url: queue_url,
             bucket: bucket,
             storage_mod: storage_mod,
             queue_mod: queue_mod,
             max_in_flight: max_in_flight
           ]},
        transformer: {__MODULE__, :transform, []}
      ],
      processors: [
        default: [concurrency: concurrency, min_demand: 2, max_demand: 10]
      ],
      batchers: [
        default: [
          batch_size: batch_size,
          batch_timeout: 200,
          concurrency: concurrency
        ]
      ],
      context: %{telemetry_tags: %{pipeline: :spool_consumer}}
    )
  end

  @spec transform(map(), keyword()) :: Message.t()
  def transform(%{segment: segment, handle: handle} = unparsed, _opts) do
    in_flight_ref = QueueProducer.get_in_flight_ref()

    %Message{
      data: unparsed,
      acknowledger:
        {__MODULE__, :noop,
         %{in_flight_ref: in_flight_ref, bytes: byte_size(segment), handle: handle}}
    }
  end

  @impl Broadway.Acknowledger
  def ack(_ack_ref, successful, failed) do
    Enum.each(failed, fn message ->
      if ref = in_flight_ref_of(message), do: QueueProducer.require_probe(ref)
      SpoolAck.abandon(handle_of(message))
    end)

    decrement_in_flight(successful ++ failed)
    release_segment_bumps(successful)

    if failed != [] do
      :telemetry.execute(
        [:logflare, :backends, :spool, :consumer, :messages_failed],
        %{count: length(failed)},
        %{}
      )

      Logger.error("spool_consumer: #{length(failed)} messages failed during processing")
    end

    :ok
  end

  defp release_segment_bumps(messages) do
    messages
    |> Enum.frequencies_by(&handle_of/1)
    |> Enum.each(fn {handle, count} -> SpoolAck.ack(handle, count) end)
  end

  @spec decrement_in_flight([Message.t()]) :: :ok
  defp decrement_in_flight(messages) do
    messages
    |> Enum.group_by(&in_flight_ref_of/1, &bytes_of/1)
    |> Enum.each(fn
      {nil, _bytes} -> :ok
      {ref, bytes} -> :atomics.sub(ref, 1, Enum.sum(bytes))
    end)
  end

  # Tolerates the shapes hand-built test messages use (acknowledger: nil, or
  # a {mod, ref, nil} placeholder) as well as the real transform/2 output.
  defp in_flight_ref_of(%{acknowledger: {_, _, %{} = ack_data}}),
    do: Map.get(ack_data, :in_flight_ref)

  defp in_flight_ref_of(_), do: nil

  defp bytes_of(%{acknowledger: {_, _, %{} = ack_data}}), do: Map.get(ack_data, :bytes, 0)
  defp bytes_of(_), do: 0

  defp handle_of(%{acknowledger: {_, _, %{} = ack_data}}), do: Map.get(ack_data, :handle)
  defp handle_of(_), do: nil

  # Segments stay encoded until handle_batch/4. A binary crosses the
  # processor -> batcher -> batch processor hops by reference, while decoded
  # records would be copied onto every heap on the way.
  @impl Broadway
  def handle_message(_processor, message, _context), do: message

  @spec parse_message(Message.t()) :: Message.t()
  defp parse_message(%Message{data: %{segment: segment}} = message) do
    {duration, result} = :timer.tc(fn -> parse_segment(segment) end)

    case result do
      {:ok, records, count} ->
        :telemetry.execute(
          [:logflare, :backends, :spool, :consumer, :parse],
          %{duration: duration, segment_count: 1, event_count: count},
          %{}
        )

        %{message | data: records}

      {:error, reason} ->
        Logger.error("spool_consumer: failed to parse segment: #{inspect(reason)}")
        Message.failed(message, reason)
    end
  end

  @spec parse_segment(binary()) :: {:ok, list(), non_neg_integer()} | {:error, term()}
  defp parse_segment(content) do
    records = :erlang.binary_to_term(content)
    # Valid ETF can still be a non-list or an improper list. Keep length/1
    # inside this boundary so it cannot fail unrelated segments in the batch.
    {:ok, records, length(records)}
  rescue
    e -> {:error, e}
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  @impl Broadway
  def handle_batch(_batcher, messages, batch_info, _context) do
    batch_size = Map.get(batch_info, :size)
    batch_trigger = Map.get(batch_info, :trigger)

    :telemetry.execute(
      [:logflare, :backends, :pipeline, :handle_batch],
      %{batch_size: batch_size, batch_trigger: batch_trigger},
      %{pipeline: :spool_consumer, batch_trigger: batch_trigger}
    )

    messages = Enum.map(messages, &parse_message/1)

    failed_keys =
      messages
      |> Enum.filter(&(&1.status == :ok))
      |> Enum.group_by(&handle_of/1)
      |> Enum.map(&prepare_handle_group/1)
      |> Enum.flat_map(&dispatch_handle_group/1)
      |> MapSet.new()

    fail_dispatched(messages, failed_keys)
  end

  @spec prepare_handle_group({term(), [Message.t()]}) :: {term(), map()}
  defp prepare_handle_group({handle, messages}) do
    groups =
      messages
      |> Enum.flat_map(& &1.data)
      |> Enum.group_by(&record_source_id/1)

    # Register the entire batch before a slow dispatch can hide another source's backlog.
    Enum.each(groups, fn
      {nil, _} -> :ok
      {source_id, _} -> MemoryMonitor.register_source(source_id)
    end)

    {handle, groups}
  end

  @spec dispatch_handle_group({term(), map()}) :: [{term(), term()}]
  defp dispatch_handle_group({handle, groups}) do
    Enum.flat_map(groups, fn
      {nil, records} ->
        emit_skipped_telemetry(:missing_source_id, length(records))
        Logger.debug("spool_consumer: #{length(records)} events missing source_id, skipping")
        []

      {source_id, records} ->
        source_id |> dispatch_group(records, handle) |> Enum.map(&{handle, &1})
    end)
  end

  defp fail_dispatched(messages, failed_keys) do
    if Enum.empty?(failed_keys) do
      messages
    else
      Enum.map(messages, &fail_message(&1, failed_keys))
    end
  end

  defp fail_message(%Message{status: {:failed, _reason}} = message, _failed_keys), do: message

  defp fail_message(message, failed_keys) do
    handle = handle_of(message)

    if Enum.any?(message.data, &MapSet.member?(failed_keys, {handle, record_source_id(&1)})) do
      Message.failed(message, :dispatch_error)
    else
      message
    end
  end

  defp dispatch_group(source_id, lines, handle) do
    with %Sources.Source{} = source <- Sources.Cache.get_by_id_or_primary(source_id),
         {:ok, _count} <- Backends.dispatch_from_spool(lines, source, handle) do
      []
    else
      missing when missing in [nil, {:error, :source_not_found}] ->
        emit_skipped_telemetry(:unknown_source_id, length(lines))
        []

      {:error, reason} ->
        fail_dispatch(source_id, lines, reason)
    end
  rescue
    exception ->
      Logger.error(
        "spool_consumer: dispatch failed for source_id=#{source_id}: " <>
          Exception.format(:error, exception, __STACKTRACE__)
      )

      emit_skipped_telemetry(:dispatch_error, length(lines))
      [source_id]
  end

  defp fail_dispatch(source_id, lines, reason) do
    count = length(lines)
    emit_skipped_telemetry(reason, count)

    Logger.warning(
      "spool_consumer: dispatch failed for source_id=#{source_id}, " <>
        "failing #{count} events for redelivery: #{inspect(reason)}"
    )

    [source_id]
  end

  defp emit_skipped_telemetry(reason, count) do
    :telemetry.execute(
      [:logflare, :backends, :spool, :consumer, :skipped],
      %{count: count},
      %{reason: reason}
    )
  end

  defp resolve_queue_url!(queue_name, queue_mod) do
    case queue_mod.resolve(queue_name) do
      {:ok, ref} ->
        ref

      {:error, reason} ->
        raise "spool_consumer: failed to resolve queue ref for #{queue_name}: #{inspect(reason)}"
    end
  end

  defp record_source_id(%{source_id: id}), do: id
  defp record_source_id(%{"source_id" => id}), do: id
  defp record_source_id(_), do: nil
end
