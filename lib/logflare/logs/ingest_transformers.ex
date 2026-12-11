defmodule Logflare.Logs.IngestTransformers do
  @moduledoc false
  import Logflare.EnumDeepUpdate, only: [update_all_keys_deep: 2]

  alias Logflare.LogEvent.Size
  alias Logflare.Logs.Ingest.MetadataCleaner

  @alphanumeric_regex ~r/\W/
  # Above this size, scanning an all-empty map allocates less than deleting every key.
  @all_empty_map_threshold 16
  @dense_rename_min_size 8
  @dense_rename_sample_min 3
  @flat_map_limit 32
  @max_field_length 128
  @rename_sample_size 4

  @typep direct_transform :: :clean_to_bigquery_column_spec | :to_bigquery_column_spec
  @typep transform_rule ::
           :alphanumeric_only
           | :alter_leading_numbers
           | :dashes_to_underscores
           | :strip_bq_prefixes
           | {:field_length, max: pos_integer()}
  @typep clean_result(container) :: {container, non_neg_integer(), boolean()}
  @typep clean_map_strategy :: :empty | :rebuild | :copy_on_write

  defguardp is_nil_or_empty(x) when x in [%{}, [], "", {}, nil]

  defguardp is_bq_safe_byte(byte)
            when byte in ?0..?9 or byte in ?A..?Z or byte in ?a..?z or byte == ?_

  @spec transform(map(), direct_transform() | [transform_rule()]) :: map()
  def transform(log_params, :clean_to_bigquery_column_spec) when is_map(log_params) do
    {body, _bytes} = transform_with_byte_size(log_params)
    body
  end

  def transform(log_params, :to_bigquery_column_spec) when is_map(log_params) do
    update_all_keys_deep(log_params, &to_bigquery_column_spec/1)
  end

  def transform(log_params, rules) when is_map(log_params) and is_list(rules) do
    Enum.reduce(rules, log_params, &do_transform(&2, &1))
  end

  @doc """
  Cleans and normalizes an ingestion body while counting its retained values.
  """
  @spec transform_with_byte_size(map()) :: {map(), non_neg_integer()}
  def transform_with_byte_size(log_params) when is_map(log_params) do
    {body, bytes, _changed?} = clean_and_to_bigquery_column_spec(log_params)
    {body, bytes}
  catch
    :throw, :normalized_bigquery_column_collision ->
      body =
        log_params
        |> MetadataCleaner.deep_reject_nil_and_empty()
        |> transform(:to_bigquery_column_spec)

      {body, Size.body_byte_size(body)}
  end

  @spec clean_and_to_bigquery_column_spec(map() | list()) :: clean_result(map() | list())
  defp clean_and_to_bigquery_column_spec(%_{} = data) do
    {body, bytes} = rebuild_clean_map(data)
    {body, bytes, true}
  end

  defp clean_and_to_bigquery_column_spec(data) when is_map(data) do
    if map_size(data) < @dense_rename_min_size do
      copy_on_write_clean_map(data)
    else
      case clean_map_strategy(data) do
        :empty ->
          {%{}, 0, true}

        :rebuild ->
          {body, bytes} = rebuild_clean_map(data)
          {body, bytes, true}

        :copy_on_write ->
          copy_on_write_clean_map(data)
      end
    end
  end

  defp clean_and_to_bigquery_column_spec(data) when is_list(data) do
    clean_list(data, [], 0, false)
  end

  @spec clean_map_strategy(map()) :: clean_map_strategy()
  defp clean_map_strategy(data) do
    sample_map_strategy(
      :maps.iterator(data),
      @rename_sample_size,
      @dense_rename_sample_min,
      map_size(data) >= @all_empty_map_threshold
    )
  end

  @spec sample_map_strategy(:maps.iterator(), non_neg_integer(), non_neg_integer(), boolean()) ::
          clean_map_strategy()
  defp sample_map_strategy(_iterator, _left, 0, _maybe_empty?), do: :rebuild

  defp sample_map_strategy(_iterator, left, needed, false) when left < needed, do: :copy_on_write

  defp sample_map_strategy(iterator, left, needed, true) when left < needed do
    if all_empty_map_iterator?(iterator), do: :empty, else: :copy_on_write
  end

  defp sample_map_strategy(iterator, left, needed, maybe_empty?) do
    case :maps.next(iterator) do
      {_key, value, next} when is_nil_or_empty(value) ->
        sample_map_strategy(next, left - 1, needed, maybe_empty?)

      {key, _value, next} ->
        needed = if is_binary(key) and not bq_safe_key?(key), do: needed - 1, else: needed
        sample_map_strategy(next, left - 1, needed, false)

      :none ->
        if maybe_empty?, do: :empty, else: :copy_on_write
    end
  end

  @spec clean_list(list(), list(), non_neg_integer(), boolean()) :: clean_result(list())
  defp clean_list([], acc, bytes, changed?), do: {Enum.reverse(acc), bytes, changed?}

  defp clean_list([value | rest], acc, bytes, _changed?) when is_nil_or_empty(value) do
    clean_list(rest, acc, bytes, true)
  end

  defp clean_list([value | rest], acc, bytes, changed?) when is_map(value) or is_list(value) do
    {cleaned, value_bytes, value_changed?} = clean_and_to_bigquery_column_spec(value)

    if is_nil_or_empty(cleaned) do
      clean_list(rest, acc, bytes, true)
    else
      clean_list(rest, [cleaned | acc], bytes + value_bytes, changed? or value_changed?)
    end
  end

  defp clean_list([value | rest], acc, bytes, changed?),
    do: clean_list(rest, [value | acc], bytes + Size.body_byte_size(value), changed?)

  @spec copy_on_write_clean_map(map()) :: clean_result(map())
  defp copy_on_write_clean_map(data) do
    :maps.fold(
      fn
        key, value, {acc, bytes, _changed?} when is_nil_or_empty(value) ->
          {Map.delete(acc, key), bytes, true}

        key, value, {acc, bytes, _changed?} = state when is_map(value) or is_list(value) ->
          {cleaned, value_bytes, value_changed?} = clean_and_to_bigquery_column_spec(value)

          if is_nil_or_empty(cleaned) do
            {Map.delete(acc, key), bytes, true}
          else
            update_bigquery_column(state, key, cleaned, value_bytes, value_changed?)
          end

        key, value, state ->
          update_bigquery_column(state, key, value, Size.body_byte_size(value), false)
      end,
      {data, 0, false},
      data
    )
  end

  @spec rebuild_clean_map(map()) :: {map(), non_neg_integer()}
  defp rebuild_clean_map(data) do
    :maps.fold(
      fn
        _key, value, acc when is_nil_or_empty(value) ->
          acc

        key, value, {body, bytes} = acc when is_map(value) or is_list(value) ->
          {cleaned, value_bytes, _changed?} = clean_and_to_bigquery_column_spec(value)

          if is_nil_or_empty(cleaned) do
            acc
          else
            {put_bigquery_column(body, key, cleaned), bytes + value_bytes}
          end

        key, value, {body, bytes} ->
          {put_bigquery_column(body, key, value), bytes + Size.body_byte_size(value)}
      end,
      {%{}, 0},
      data
    )
  end

  @spec all_empty_map_iterator?(:maps.iterator()) :: boolean()
  defp all_empty_map_iterator?(iterator) do
    case :maps.next(iterator) do
      {_key, value, next_iterator} when is_nil_or_empty(value) ->
        all_empty_map_iterator?(next_iterator)

      :none ->
        true

      _entry ->
        false
    end
  end

  @compile {:inline, put_bigquery_column: 3, put_new_column: 3, update_bigquery_column: 5}
  @spec put_bigquery_column(map(), term(), term()) :: map()
  defp put_bigquery_column(acc, key, value),
    do: put_new_column(acc, to_bigquery_column_spec(key), value)

  @spec put_new_column(map(), term(), term()) :: map()
  defp put_new_column(acc, key, value) do
    result = Map.put(acc, key, value)

    if map_size(result) == map_size(acc), do: throw(:normalized_bigquery_column_collision)

    result
  end

  @spec update_bigquery_column(clean_result(map()), term(), term(), non_neg_integer(), boolean()) ::
          clean_result(map())
  defp update_bigquery_column(
         {acc, bytes, changed?},
         key,
         cleaned_value,
         value_bytes,
         value_changed?
       ) do
    case to_bigquery_column_spec(key) do
      ^key when not value_changed? ->
        {acc, bytes + value_bytes, changed?}

      ^key ->
        {Map.put(acc, key, cleaned_value), bytes + value_bytes, true}

      normalized_key ->
        renamed = rename_bigquery_column(acc, key, normalized_key, cleaned_value)
        {renamed, bytes + value_bytes, true}
    end
  end

  # Keep a rename from temporarily crossing the BEAM's flat-map/HAMT boundary.
  @spec rename_bigquery_column(map(), term(), term(), term()) :: map()
  defp rename_bigquery_column(acc, key, normalized_key, value)
       when map_size(acc) > @flat_map_limit do
    acc |> put_new_column(normalized_key, value) |> Map.delete(key)
  end

  defp rename_bigquery_column(acc, key, normalized_key, value) do
    acc |> Map.delete(key) |> put_new_column(normalized_key, value)
  end

  # Rewrites a map key into a valid BigQuery standard column name in a single
  # pass. Standard names allow only [A-Za-z0-9_], cannot start with a digit,
  # cannot use a reserved prefix, and must be valid UTF-8. Classification is per
  # Unicode codepoint (not per byte), so every codepoint outside [A-Za-z0-9_] —
  # including all multibyte characters — collapses to a single "_" and the
  # result is always valid UTF-8.
  #
  # Each applicable rule prepends at most one leading underscore; the leading-
  # digit rule is suppressed when a reserved prefix or dash has already added one.
  @spec to_bigquery_column_spec(term()) :: term()
  defp to_bigquery_column_spec(key) when is_binary(key) do
    if bq_safe_key?(key) do
      key
    else
      transform_bq_key(key)
    end
  end

  defp to_bigquery_column_spec(key), do: key

  defp transform_bq_key(key) do
    {body, dash?, non_alnum?} = walk_bq_key(key, <<>>, false, false)
    prefix? = bq_reserved_prefix?(key)
    digit? = not prefix? and not dash? and leading_digit?(key)

    underscores =
      bool_int(prefix?) + bool_int(dash?) + bool_int(digit?) + bool_int(non_alnum?)

    body
    |> prepend_underscores(underscores)
    |> enforce_field_length()
  end

  @compile {:inline, bool_int: 1}
  defp bool_int(true), do: 1
  defp bool_int(false), do: 0

  defp prepend_underscores(body, 0), do: body
  defp prepend_underscores(body, n), do: <<:binary.copy("_", n)::binary, body::binary>>

  # BigQuery reserves these column-name prefixes; a single prepended underscore
  # breaks the match (e.g. "_TABLE_" → "__TABLE_", "__ROOT__" → "___ROOT__").
  defp bq_reserved_prefix?("_TABLE_" <> _), do: true
  defp bq_reserved_prefix?("_FILE_" <> _), do: true
  defp bq_reserved_prefix?("_PARTITION" <> _), do: true
  defp bq_reserved_prefix?("_ROW_TIMESTAMP" <> _), do: true
  defp bq_reserved_prefix?("__ROOT__" <> _), do: true
  defp bq_reserved_prefix?("_COLIDENTIFIER" <> _), do: true
  defp bq_reserved_prefix?("_CHANGE_SEQUENCE_NUMBER" <> _), do: true
  defp bq_reserved_prefix?("_CHANGE_TYPE" <> _), do: true
  defp bq_reserved_prefix?("_CHANGE_TIMESTAMP" <> _), do: true
  defp bq_reserved_prefix?(_), do: false

  defp bq_safe_key?(key) when byte_size(key) > @max_field_length, do: false
  defp bq_safe_key?(<<>>), do: true
  defp bq_safe_key?(<<b, _rest::binary>>) when b in ?0..?9, do: false

  defp bq_safe_key?(<<?_, _rest::binary>> = key),
    do: not bq_reserved_prefix?(key) and bq_safe_chars?(key)

  defp bq_safe_key?(key), do: bq_safe_chars?(key)

  defp bq_safe_chars?(<<a, b, c, d, rest::binary>>)
       when is_bq_safe_byte(a) and is_bq_safe_byte(b) and is_bq_safe_byte(c) and
              is_bq_safe_byte(d),
       do: bq_safe_chars?(rest)

  defp bq_safe_chars?(<<b, rest::binary>>) when is_bq_safe_byte(b),
    do: bq_safe_chars?(rest)

  defp bq_safe_chars?(<<>>), do: true
  defp bq_safe_chars?(_), do: false

  defp leading_digit?(<<b, _::binary>>) when b in ?0..?9, do: true
  defp leading_digit?(_), do: false

  defp walk_bq_key(<<>>, acc, dash?, non_alnum?), do: {acc, dash?, non_alnum?}

  defp walk_bq_key(<<?-, rest::binary>>, acc, _dash?, non_alnum?),
    do: walk_bq_key(rest, <<acc::binary, ?_>>, true, non_alnum?)

  defp walk_bq_key(<<b, rest::binary>>, acc, dash?, non_alnum?)
       when b in ?0..?9 or b in ?A..?Z or b in ?a..?z or b == ?_,
       do: walk_bq_key(rest, <<acc::binary, b>>, dash?, non_alnum?)

  defp walk_bq_key(<<_c::utf8, rest::binary>>, acc, dash?, _non_alnum?),
    do: walk_bq_key(rest, <<acc::binary, ?_>>, dash?, true)

  defp walk_bq_key(<<_b, rest::binary>>, acc, dash?, _non_alnum?),
    do: walk_bq_key(rest, <<acc::binary, ?_>>, dash?, true)

  defp enforce_field_length(key) when byte_size(key) > @max_field_length,
    do: <<?_, binary_part(key, 0, @max_field_length)::binary>>

  defp enforce_field_length(key), do: key

  @spec do_transform(map(), transform_rule()) :: map()
  defp do_transform(log_params, {:field_length, max: max}) when is_map(log_params) do
    update_all_keys_deep(log_params, fn
      key when is_binary(key) and byte_size(key) > max ->
        "_" <> String.slice(key, 0..(max - 1))

      key ->
        key
    end)
  end

  defp do_transform(log_params, :alphanumeric_only) when is_map(log_params) do
    update_all_keys_deep(log_params, fn
      key when is_binary(key) ->
        case Regex.match?(@alphanumeric_regex, key) do
          true -> "_" <> String.replace(key, @alphanumeric_regex, "_")
          false -> key
        end

      key ->
        key
    end)
  end

  defp do_transform(log_params, :strip_bq_prefixes) when is_map(log_params) do
    update_all_keys_deep(log_params, fn
      "_TABLE_" <> _rest = key -> "_" <> key
      "_FILE_" <> _rest = key -> "_" <> key
      "_PARTITION_" <> _rest = key -> "_" <> key
      key -> key
    end)
  end

  defp do_transform(log_params, :dashes_to_underscores) when is_map(log_params) do
    update_all_keys_deep(log_params, fn
      key when is_binary(key) ->
        case String.contains?(key, "-") do
          true -> "_" <> String.replace(key, "-", "_")
          false -> key
        end

      key ->
        key
    end)
  end

  defp do_transform(log_params, :alter_leading_numbers) when is_map(log_params) do
    update_all_keys_deep(log_params, fn
      <<symbol::binary-size(1), rest::binary>> when symbol in ~w(0 1 2 3 4 5 6 7 8 9) ->
        "_" <> symbol <> rest

      key ->
        key
    end)
  end
end
