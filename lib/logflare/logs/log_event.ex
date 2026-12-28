defmodule Logflare.LogEvent do
  use TypedEctoSchema

  import Ecto.Changeset

  import Logflare.Utils.Guards,
    only: [is_non_empty_binary: 1, is_non_negative_integer: 1, is_pos_integer: 1]

  alias __MODULE__, as: LE
  alias __MODULE__.DayBucket
  alias __MODULE__.Size
  alias __MODULE__.TypeDetection
  alias Logflare.EnrichmentRules
  alias Logflare.KeyValues
  alias Logflare.Logs.Ingest.MetadataCleaner
  alias Logflare.Logs.IngestTransformers
  alias Logflare.Logs.Validators.BigQuerySchemaChange
  alias Logflare.Sources.Source
  alias Logflare.Utils

  @validators [BigQuerySchemaChange]

  @primary_key {:id, :binary_id, []}
  typed_embedded_schema do
    field :body, :map, default: %{}
    field :valid, :boolean
    field :drop, :boolean, default: false
    field :timestamp_inferred, :boolean, default: false
    field :ingested_at, :utc_datetime_usec
    field :source_uuid, Ecto.UUID.Atom
    field :source_name, :string
    field :via_rule_id, :id
    field :retries, :integer, default: 0
    field :event_type, Ecto.Enum, values: [:log, :metric, :trace], default: :log
    field :source_id, :integer, default: nil
    field :day_bucket, :integer
    field :accounted_bytes, :integer, virtual: true
    field :batch_bytes, :integer, virtual: true
    # Indicates if the event was removed from ets during ingest
    field :is_popped, :boolean, virtual: true, default: false
    field :spool_handle, :any, virtual: true, default: nil

    embeds_one :pipeline_error, PipelineError do
      field :stage, :string
      field :type, :string
      field :message, :string
    end
  end

  @doc """
  Reconstructs a LogEvent from a record stored in the spool by the producer pipeline.
  Skips the full make/transform/validate pipeline — the body is already in
  BQ column spec format and the event was already validated on ingest.

  Handles both NDJSON (string keys, ISO8601 ingested_at) and ETF (atom keys,
  native DateTime) formats written by the producer.
  """
  @spec make_from_spool(map(), Source.t(), term()) :: t()
  def make_from_spool(record, source, handle \\ nil)

  def make_from_spool(
        %{
          id: id,
          body: body,
          event_type: event_type,
          ingested_at: ingested_at_us
        } = record,
        source,
        handle
      )
      when is_integer(ingested_at_us) do
    ingested_at_dt = DateTime.from_unix!(ingested_at_us, :microsecond)
    day_bucket = body["timestamp"] && DayBucket.from_microseconds(body["timestamp"])

    %__MODULE__{
      id: id,
      source_id: source.id,
      source_uuid: source.token,
      source_name: source.name,
      body: body,
      event_type: event_type,
      ingested_at: ingested_at_dt,
      valid: true,
      drop: false,
      day_bucket: day_bucket,
      via_rule_id: Map.get(record, :via_rule_id),
      spool_handle: handle
    }
  end

  def make_from_spool(
        %{
          "id" => id,
          "body" => body,
          "event_type" => event_type,
          "ingested_at" => ingested_at
        } = record,
        source,
        handle
      ) do
    {:ok, ingested_at_dt, _} = DateTime.from_iso8601(ingested_at)
    day_bucket = body["timestamp"] && DayBucket.from_microseconds(body["timestamp"])

    %__MODULE__{
      id: id,
      source_id: source.id,
      source_uuid: source.token,
      source_name: source.name,
      body: body,
      event_type: String.to_existing_atom(event_type),
      ingested_at: ingested_at_dt,
      valid: true,
      drop: false,
      day_bucket: day_bucket,
      via_rule_id: Map.get(record, "via_rule_id"),
      spool_handle: handle
    }
  end

  @doc """
  Used to generate log events from bigquery rows.
  """
  @spec make_from_db(map(), %{source: Source.t()}) :: LE.t()
  def make_from_db(params, %{source: %Source{} = source}) do
    params =
      params
      |> mapper_from_db(:log)

    %__MODULE__{}
    |> cast(params, [:valid, :id, :body])
    |> cast_embed(:pipeline_error, with: &pipeline_error_changeset/2)
    |> apply_changes()
    |> Map.put(:source_id, source.id)
  end

  @doc """
  Used to make log event from user-provided parameters, for ingestion. Only maps the event; the
  source's transforms and validation run at dispatch, in `Logflare.Logs.DispatchTransforms`.
  """
  @spec make(%{optional(String.t()) => term}, %{source: Source.t()}) :: LE.t()
  def make(
        params,
        %{
          source: %Source{id: source_id, token: source_uuid, name: source_name}
        }
      ) do
    event_type = TypeDetection.detect(params)

    %{
      "body" => %{"id" => id, "timestamp" => timestamp} = body,
      "accounted_bytes" => accounted_bytes,
      "timestamp_inferred" => timestamp_inferred
    } = mapper_for_ingest(params, event_type)

    day_bucket = DayBucket.from_microseconds(timestamp)

    %__MODULE__{
      body: body,
      accounted_bytes: accounted_bytes,
      source_id: source_id,
      source_uuid: source_uuid,
      source_name: source_name,
      valid: true,
      ingested_at: DateTime.utc_now(),
      id: id,
      event_type: event_type,
      timestamp_inferred: timestamp_inferred,
      day_bucket: day_bucket
    }
  end

  @spec mapper_from_db(map(), TypeDetection.event_type()) :: %{String.t() => term}
  defp mapper_from_db(params, event_type) do
    mapper(params, event_type, fn body ->
      {MetadataCleaner.deep_reject_nil_and_empty(body), nil}
    end)
  end

  @spec mapper_for_ingest(map(), TypeDetection.event_type()) :: %{String.t() => term}
  defp mapper_for_ingest(params, event_type),
    do: mapper(params, event_type, &clean_ingest_body/1)

  @spec mapper(map(), TypeDetection.event_type(), (map() -> {map(), non_neg_integer() | nil})) ::
          %{String.t() => term}
  defp mapper(params, event_type, clean_body) do
    # TODO: deprecate and remove `message`
    event_message = params["message"] || params["event_message"]
    id = id(params)

    {timestamp, timestamp_inferred} = determine_timestamp(params, event_type)

    base_merge = %{
      "timestamp" => timestamp,
      "id" => id
    }

    base_merge =
      if event_message != nil do
        Map.put(base_merge, "event_message", event_message)
      else
        base_merge
      end

    {body, accounted_bytes} =
      Enum.reduce(base_merge, clean_body.(params), fn {key, value}, {body, bytes} ->
        {Map.put(body, key, value), adjust_byte_size(bytes, Map.get(body, key), value)}
      end)

    {body, accounted_bytes} =
      case body do
        %{"message" => m, "event_message" => em} when m == em ->
          {Map.delete(body, "message"), adjust_byte_size(accounted_bytes, m, nil)}

        _ ->
          {body, accounted_bytes}
      end

    %{
      "body" => body,
      "accounted_bytes" => accounted_bytes,
      "id" => id,
      "timestamp_inferred" => timestamp_inferred
    }
  end

  @doc """
  Runs the validators on a valid event, marking it invalid with a pipeline error on the first
  failure.
  """
  @spec validate(LE.t(), Source.t()) :: LE.t()
  def validate(%LE{valid: true} = le, source) do
    @validators
    |> Enum.reduce_while(true, fn validator, _acc ->
      case validator.validate(le, source) do
        :ok ->
          {:cont, %{le | valid: true, pipeline_error: nil}}

        {:error, message} ->
          {:halt,
           %{
             le
             | valid: false,
               pipeline_error: %LE.PipelineError{
                 stage: "validators",
                 type: "validate",
                 message: message
               }
           }}
      end
    end)
  end

  def validate(%LE{} = le, _source), do: le

  @spec clean_ingest_body(map()) :: {map(), non_neg_integer()}
  defp clean_ingest_body(params), do: IngestTransformers.transform_with_byte_size(params)

  @doc """
  Applies the source's key values, the given compiled enrichment rules and drop fields. Copy
  fields run earlier, at ingest, in `apply_copy_fields/2`.
  """
  @spec transform(LE.t(), Source.t(), EnrichmentRules.compiled() | nil) :: LE.t()
  def transform(%LE{} = le, %Source{} = source, compiled_rules) do
    {:ok, le} = transform_with(le, source, compiled_rules, &lookup_key_value/3)
    le
  end

  @doc """
  Like `transform/3`, but reads key values from the cache only. Returns `{:miss, keys}` with the
  keys that may exist and are not cached, without transforming the event.
  """
  @spec transform_cached(LE.t(), Source.t(), EnrichmentRules.compiled() | nil) ::
          {:ok, LE.t()} | {:miss, [String.t()]}
  def transform_cached(%LE{} = le, %Source{} = source, compiled_rules),
    do: transform_with(le, source, compiled_rules, &KeyValues.Cache.lookup_cached/3)

  defp transform_with(le, source, compiled_rules, lookup) do
    with {:ok, le} <- kv_enrich(le, source, lookup),
         le = EnrichmentRules.apply_compiled(le, compiled_rules),
         {:ok, le} <- drop_fields(le, source) do
      {:ok, le}
    end
  end

  defp lookup_key_value(user_id, key, accessor_path),
    do: {:ok, KeyValues.Cache.lookup(user_id, key, accessor_path)}

  @doc """
  Applies the source's copy fields. Runs at ingest, so a copied field reaches the spool and is
  seen by the drop LQL filter.
  """
  @spec apply_copy_fields(LE.t(), Source.t()) :: LE.t()
  def apply_copy_fields(%LE{} = le, %Source{
        transform_copy_fields_parsed: nil,
        transform_copy_fields: blank
      })
      when blank in [nil, ""],
      do: le

  def apply_copy_fields(%LE{} = le, %Source{transform_copy_fields_parsed: []}), do: le

  def apply_copy_fields(%LE{} = le, %Source{transform_copy_fields_parsed: parsed})
      when is_list(parsed) do
    new_body =
      Enum.reduce(parsed, le.body, fn %{from_path: from_path, to_path: to_path}, acc ->
        case get_in(acc, from_path) do
          nil -> acc
          value -> put_at_path(acc, to_path, value) |> unwrap_put(acc)
        end
      end)

    replace_body(le, new_body)
  end

  def apply_copy_fields(%LE{} = le, %Source{} = source) do
    apply_copy_fields(le, Source.parse_copy_fields_config(source))
  end

  @spec kv_enrich(LE.t(), Source.t(), function()) :: {:ok, LE.t()} | {:miss, [String.t()]}
  defp kv_enrich(
         %LE{} = le,
         %Source{transform_key_values: nil, transform_key_values_parsed: nil},
         _lookup
       ),
       do: {:ok, le}

  defp kv_enrich(%LE{} = le, %Source{transform_key_values_parsed: []}, _lookup), do: {:ok, le}

  defp kv_enrich(
         %LE{} = le,
         %Source{transform_key_values_parsed: parsed, user_id: user_id},
         lookup
       )
       when is_list(parsed) do
    parsed
    |> Enum.reduce({le.body, [], []}, &enrich_step(&1, &2, user_id, lookup))
    |> case do
      {new_body, [], _unresolved} -> {:ok, replace_body(le, new_body)}
      {_body, missed, _unresolved} -> {:miss, Enum.reverse(missed)}
    end
  end

  # Fallback: parse at ingestion time when parsed field is not populated
  defp kv_enrich(%LE{} = le, %Source{} = source, lookup) do
    kv_enrich(le, Source.parse_key_values_config(source), lookup)
  end

  @spec enrich_step(map(), {map(), [String.t()], [[String.t()]]}, integer(), function()) ::
          {map(), [String.t()], [[String.t()]]}
  defp enrich_step(instruction, {body, missed, unresolved}, user_id, lookup) do
    if reads_unresolved?(instruction, unresolved) do
      {body, missed, [instruction.to_path | unresolved]}
    else
      case apply_kv_instruction(body, instruction, user_id, lookup) do
        {:ok, body} -> {body, missed, unresolved}
        {:miss, key} -> {body, [key | missed], [instruction.to_path | unresolved]}
      end
    end
  end

  @spec reads_unresolved?(map(), [[String.t()]]) :: boolean()
  defp reads_unresolved?(%{from_path: from_path}, unresolved),
    do:
      Enum.any?(
        unresolved,
        &(List.starts_with?(from_path, &1) or List.starts_with?(&1, from_path))
      )

  @spec apply_kv_instruction(map(), map(), integer(), function()) ::
          {:ok, map()} | {:miss, String.t()}
  defp apply_kv_instruction(
         body,
         %{from_path: from_path, to_path: to_path} = instruction,
         user_id,
         lookup
       ) do
    accessor_path = Map.get(instruction, :accessor_path)

    with raw when is_binary(raw) or is_number(raw) or is_boolean(raw) <- get_in(body, from_path),
         raw_string = to_string(raw),
         true <- Utils.flag("key_values", raw_string),
         {:ok, value} when not is_nil(value) <- lookup.(user_id, raw_string, accessor_path) do
      {:ok, put_at_path(body, to_path, value) |> unwrap_put(body)}
    else
      :miss -> {:miss, to_string(get_in(body, from_path))}
      _ -> {:ok, body}
    end
  end

  @doc """
  Sets each value at its path in the event body. A path that crosses a non-map value is skipped.
  """
  @spec put_fields(LE.t(), [{[String.t()], term()}]) :: LE.t()
  def put_fields(%LE{body: body} = le, fields),
    do: replace_body(le, put_body_fields(body, fields))

  @doc """
  Sets each value at its path in a map. A path that crosses a non-map value is skipped.
  """
  @spec put_body_fields(map(), [{[String.t()], term()}]) :: map()
  def put_body_fields(body, fields) do
    Enum.reduce(fields, body, fn {path, value}, acc ->
      acc |> put_at_path(path, value) |> unwrap_put(acc)
    end)
  end

  @spec unwrap_put({:ok, map()} | :error, map()) :: map()
  defp unwrap_put({:ok, new_body}, _body), do: new_body
  defp unwrap_put(:error, body), do: body

  @spec put_at_path(term(), [String.t()], term()) :: {:ok, map()} | :error
  defp put_at_path(map, [leaf], value) when is_map(map), do: {:ok, Map.put(map, leaf, value)}

  defp put_at_path(map, [head | rest], value) when is_map(map) do
    with {:ok, child} <- put_at_path(Map.get(map, head, %{}), rest, value) do
      {:ok, Map.put(map, head, child)}
    end
  end

  defp put_at_path(_non_map, _path, _value), do: :error

  @spec drop_fields(LE.t(), Source.t()) :: {:ok, LE.t()}
  defp drop_fields(%LE{} = le, %Source{
         transform_drop_fields_parsed: nil,
         transform_drop_fields: blank
       })
       when blank in [nil, ""],
       do: {:ok, le}

  defp drop_fields(%LE{} = le, %Source{transform_drop_fields_parsed: []}), do: {:ok, le}

  defp drop_fields(%LE{} = le, %Source{transform_drop_fields_parsed: parsed})
       when is_list(parsed) do
    new_body = Enum.reduce(parsed, le.body, fn keys, acc -> drop_field_at(acc, keys) end)
    {:ok, replace_body(le, new_body)}
  end

  defp drop_fields(%LE{} = le, %Source{} = source) do
    drop_fields(le, Source.parse_drop_fields_config(source))
  end

  @spec drop_field_at(term(), [String.t()]) :: term()
  defp drop_field_at(body, [leaf]) when is_map(body), do: Map.delete(body, leaf)

  defp drop_field_at(body, [head | rest]) when is_map(body) do
    case Map.fetch(body, head) do
      {:ok, child} when is_map(child) -> Map.put(body, head, drop_field_at(child, rest))
      _ -> body
    end
  end

  defp drop_field_at(body, _), do: body

  @doc """
  Generates a custom event message from source settings.any()

  The `:custom_event_message_keys` key on the source determines what values are extracted from the log event body and set into the `event_message` key.

  Configuration should be comma separated, and it accepts json query syntax.
  """
  @spec apply_custom_event_message(LE.t(), Source.t()) :: LE.t()
  def apply_custom_event_message(%LE{drop: true} = le, _source), do: le

  def apply_custom_event_message(%LE{} = le, %Source{} = source) do
    message = make_message(le, source)

    body = Map.put(le.body, "event_message", message)

    if body === le.body do
      le
    else
      %{
        le
        | body: body,
          accounted_bytes:
            adjust_byte_size(le.accounted_bytes, le.body["event_message"], message),
          batch_bytes: nil
      }
    end
  end

  @doc """
  Changeset for pipeline errors.
  """
  @spec pipeline_error_changeset(LE.PipelineError.t(), map()) :: Ecto.Changeset.t()
  def pipeline_error_changeset(pipeline_error, attrs) do
    pipeline_error
    |> cast(attrs, [
      :stage,
      :message
    ])
    |> validate_required([:stage, :message])
  end

  @spec make_message(LE.t(), Source.t()) :: String.t() | nil
  defp make_message(log_event, %Source{custom_event_message_keys: nil}),
    do: get_default_message(log_event)

  defp make_message(log_event, %Source{custom_event_message_keys_parsed: parsed})
       when is_list(parsed),
       do: Enum.map_join(parsed, " | ", &build_message(&1, log_event))

  defp make_message(log_event, %Source{} = source),
    do: make_message(log_event, Source.parse_custom_event_message_keys(source))

  @spec build_message(Source.custom_event_message_key(), LE.t()) :: String.t() | nil
  defp build_message(:id, log_event), do: to_string(log_event.id)
  defp build_message(:message, log_event), do: get_default_message(log_event)

  defp build_message({:query, {:ok, expression}}, log_event),
    do: query_json(log_event.body, expression)

  defp build_message({:query, {:error, _}}, _log_event), do: "json_path_query_error"

  @spec get_default_message(LE.t()) :: String.t() | nil
  defp get_default_message(log_event) do
    log_event.body["message"] || log_event.body["event_message"]
  end

  @doc """
  Values-only ingestion bytes, excluding map keys and structural overhead.
  See `Logflare.LogEvent.Size` for scalar accounting rules.
  """
  @spec body_byte_size(term()) :: non_neg_integer()
  defdelegate body_byte_size(value), to: Size

  @doc """
  Replaces a body and invalidates its cached sizes. Body mutations must use this
  function or maintain both size fields explicitly.
  """
  @spec replace_body(LE.t(), map()) :: LE.t()
  def replace_body(%LE{body: body} = le, new_body) when body === new_body, do: le

  def replace_body(%LE{} = le, body),
    do: %{le | body: body, accounted_bytes: nil, batch_bytes: nil}

  @doc """
  Caches both measurements for reuse across dispatch, queue insertion and retries.
  The batch estimate retains Erlang external-format sizing, including map keys.
  """
  @spec cache_sizes(LE.t()) :: LE.t()
  def cache_sizes(%LE{} = le) do
    %{le | accounted_bytes: accounted_byte_size(le), batch_bytes: batch_byte_size(le)}
  end

  @spec accounted_byte_size(LE.t()) :: non_neg_integer()
  def accounted_byte_size(%LE{accounted_bytes: bytes}) when is_non_negative_integer(bytes),
    do: bytes

  def accounted_byte_size(%LE{body: body}), do: body_byte_size(body)

  @spec batch_byte_size(LE.t()) :: non_neg_integer()
  def batch_byte_size(%LE{batch_bytes: bytes}) when is_non_negative_integer(bytes), do: bytes
  def batch_byte_size(%LE{body: body}), do: :erlang.external_size(body)

  @spec adjust_byte_size(non_neg_integer() | nil, term(), term()) :: non_neg_integer() | nil
  defp adjust_byte_size(nil, _old_value, _new_value), do: nil

  defp adjust_byte_size(bytes, old_value, new_value),
    do: bytes - body_byte_size(old_value) + body_byte_size(new_value)

  @spec query_json(map(), Warpath.Expression.t()) :: String.t()
  defp query_json(metadata, query) do
    case Warpath.query(metadata, query) do
      {:ok, v} ->
        Jason.encode!(v)

      {:error, _} ->
        "json_path_query_error"
    end
  end

  @spec id(map()) :: String.t()
  defp id(params) do
    params["id"] || params[:id] || Ecto.UUID.generate()
  end

  @spec determine_timestamp(map(), TypeDetection.event_type()) :: {integer(), boolean()}
  defp determine_timestamp(params, event_type) do
    params
    |> determine_timestamp()
    |> maybe_use_trace_start_time(event_type, params)
  end

  @spec determine_timestamp(map()) :: {integer(), boolean()}
  defp determine_timestamp(params) when not is_map_key(params, "timestamp"),
    do: {default_timestamp(), true}

  defp determine_timestamp(%{"timestamp" => x}) when is_non_empty_binary(x) do
    case DateTime.from_iso8601(x) do
      {:ok, udt, _} ->
        {DateTime.to_unix(udt, :microsecond), false}

      {:error, _} ->
        {default_timestamp(), true}
    end
  end

  defp determine_timestamp(%{"timestamp" => x}) when is_non_negative_integer(x) do
    {Utils.to_microseconds(x), false}
  end

  defp determine_timestamp(%{"timestamp" => x}) when is_float(x) do
    determine_timestamp(%{"timestamp" => round(x)})
  end

  defp determine_timestamp(_), do: {default_timestamp(), true}

  @spec maybe_use_trace_start_time(
          {integer(), boolean()},
          TypeDetection.event_type(),
          map()
        ) :: {integer(), boolean()}
  defp maybe_use_trace_start_time({_, true} = default, :trace, params) do
    case extract_trace_start_time(params) do
      nil -> default
      start_time_us -> {start_time_us, true}
    end
  end

  defp maybe_use_trace_start_time(result, _event_type, _params), do: result

  @spec extract_trace_start_time(params :: map()) :: pos_integer() | nil
  defp extract_trace_start_time(%{"start_time" => n}) when is_pos_integer(n),
    do: Utils.to_microseconds(n)

  defp extract_trace_start_time(%{"startTime" => n}) when is_pos_integer(n),
    do: Utils.to_microseconds(n)

  defp extract_trace_start_time(%{"start_time_unix_nano" => n}) when is_pos_integer(n),
    do: Utils.to_microseconds(n)

  defp extract_trace_start_time(%{"startTimeUnixNano" => n}) when is_pos_integer(n),
    do: Utils.to_microseconds(n)

  defp extract_trace_start_time(_params), do: nil

  @spec default_timestamp() :: integer()
  defp default_timestamp do
    System.system_time(:microsecond)
  end
end
