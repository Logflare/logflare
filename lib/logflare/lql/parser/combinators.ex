defmodule Logflare.Lql.Parser.Combinators do
  @moduledoc """
  All `NimbleParsec` combinators for LQL parsing.

  This module contains all the parser combinators that define the grammar
  for the Logflare Query Language (LQL).
  """

  import NimbleParsec

  @isolated_string :isolated_string
  @list_includes_op :list_includes
  @list_includes_regex_op :list_includes_regexp

  defcombinator(
    :countif_argument,
    repeat(
      choice([
        string("\\") |> utf8_char([]),
        string("[")
        |> repeat(choice([string("\\") |> utf8_char([]), utf8_char(not: ?])]))
        |> string("]"),
        string(":(")
        |> repeat_while(utf8_char([]), {__MODULE__, :not_right_paren, []})
        |> string(")"),
        string("\"")
        |> repeat_while(
          choice([string(~S(\\)), string(~S(\")), utf8_char([])]),
          {__MODULE__, :not_quote, []}
        )
        |> string("\""),
        string("(") |> parsec(:countif_argument) |> string(")"),
        utf8_char(not: ?(, not: ?), not: ?")
      ])
    )
  )

  # ============================================================================
  # Basic Combinators
  # ============================================================================

  def word do
    optional(
      string("~")
      |> replace(:"~")
      |> unwrap_and_tag(:operator)
    )
    |> concat(
      times(
        choice([
          string(~S(\")),
          ascii_char([
            ?a..?z,
            ?A..?Z,
            ?.,
            ?_,
            ?0..?9,
            ?!,
            ?%,
            ?$,
            ?^,
            ?\\,
            ?+,
            ?[,
            ?],
            ??,
            ?!,
            ?(,
            ?),
            ?{,
            ?},
            ?#,
            ?&,
            ?*,
            ?-,
            ?/,
            ?<,
            ?=,
            ?>,
            ?@,
            ?;,
            ?,,
            # ?|
            124
          ])
        ]),
        min: 1
      )
      |> reduce({List, :to_string, []})
      |> unwrap_and_tag(:word)
    )
    |> label("word filter")
    |> reduce({:to_rule, [:event_message]})
  end

  def quoted_string(location \\ :quoted_field_value)
      when location in [:quoted_event_message, :quoted_field_value] do
    optional(
      string("~")
      |> replace(:"~")
      |> unwrap_and_tag(:operator)
    )
    |> concat(
      ignore(string("\""))
      |> repeat_while(
        choice([
          string(~S(\\)),
          string(~S(\")),
          utf8_char([])
        ]),
        {:not_quote, []}
      )
      |> ignore(string("\""))
      |> reduce({List, :to_string, []})
      |> unwrap_and_tag(@isolated_string)
    )
    |> label("quoted string filter")
    |> reduce({:to_rule, [location]})
  end

  def parens_string do
    ignore(string("("))
    |> repeat_while(
      utf8_char([]),
      {:not_right_paren, []}
    )
    |> ignore(string(")"))
    |> reduce({List, :to_string, []})
    |> unwrap_and_tag(@isolated_string)
    |> label("parens string")
    |> reduce({:to_rule, [:quoted_field_value]})
  end

  def any_field do
    ascii_string([?a..?z, ?A..?Z, ?., ?_, ?0..?9], min: 1)
    |> reduce({List, :to_string, []})
    |> unwrap_and_tag(:path)
    |> label("schema field")
  end

  def metadata_field do
    choice([string("metadata"), string("m") |> replace("metadata")])
    |> string(".")
    |> ascii_string([?a..?z, ?A..?Z, ?., ?_, ?0..?9], min: 2)
    |> reduce({List, :to_string, []})
    |> unwrap_and_tag(:path)
    |> label("metadata field")
  end

  def operator do
    choice([
      string(":>=") |> replace(:>=),
      string(":<=") |> replace(:<=),
      string(":>") |> replace(:>),
      string(":<") |> replace(:<),
      string(":~") |> replace(:"~"),
      string(":@>~") |> replace(@list_includes_regex_op),
      string(":@>") |> replace(@list_includes_op),
      # string(":") should always be the last choice
      string(":") |> replace(:=)
    ])
    |> unwrap_and_tag(:operator)
    |> label("filter operator")
  end

  def number do
    ascii_string([?0..?9], min: 1)
    |> concat(
      optional(
        string(".")
        |> ascii_string([?0..?9], min: 1)
      )
    )
    |> reduce({Enum, :join, [""]})
    |> label("number")
  end

  def null do
    string("NULL") |> replace(:NULL)
  end

  def field_value do
    choice([
      range_operator(date_or_datetime_literal()),
      date_or_datetime_literal(),
      range_operator(number()),
      number(),
      null(),
      quoted_string(),
      parens_string(),
      ascii_string([?a..?z, ?A..?Z, ?_, ?0..?9], min: 1),
      invalid_match_all_value()
    ])
    |> unwrap_and_tag(:value)
    |> label("valid filter value")
  end

  def invalid_match_all_value do
    choice([
      ascii_string([33..255], min: 1),
      empty() |> replace(~S|""|)
    ])
    |> unwrap_and_tag(:invalid_metadata_field_value)
  end

  def range_operator(combinator) do
    combinator
    |> concat(ignore(string("..")))
    |> concat(combinator)
    |> label("range operator")
    |> tag(:range_operator)
  end

  def level_strings do
    choice([
      string("debug") |> replace(0),
      string("info") |> replace(1),
      string("notice") |> replace(2),
      string("warning") |> replace(3),
      string("error") |> replace(4),
      string("critical") |> replace(5),
      string("alert") |> replace(6),
      string("emergency") |> replace(7)
    ])
  end

  # ============================================================================
  # From Combinators
  # ============================================================================

  @doc """
  Parses a from clause: `f:table_name` or `from:table_name`

  The from clause specifies which table or source to query from.
  In sandboxed queries, this references a CTE alias.
  In standard queries, this references a source name or token.

  ## Examples

      iex> from_clause() |> NimbleParsec.parse("f:my_table")
      {:ok, [from: [table: "my_table"]], "", %{}, {1, 0}, 10}

      iex> from_clause() |> NimbleParsec.parse("from:errors")
      {:ok, [from: [table: "errors"]], "", %{}, {1, 0}, 12}

  """
  def from_clause do
    ignore(choice([string("from"), string("f")]))
    |> ignore(ascii_char([?:]))
    |> ascii_string([?a..?z, ?A..?Z, ?_, ?0..?9], min: 1)
    |> reduce({List, :to_string, []})
    |> unwrap_and_tag(:table)
    |> label("from clause")
    |> tag(:from)
  end

  # ============================================================================
  # Chart Combinators
  # ============================================================================

  def chart_clause do
    ignore(choice([string("chart"), string("c")]))
    |> ignore(ascii_char([?:]))
    |> choice([
      chart_aggregate_group_by(),
      chart_countif(),
      chart_aggregate()
    ])
    |> tag(:chart)
  end

  @spec chart_countif() :: NimbleParsec.t()
  def chart_countif do
    string("countif")
    |> replace(:countif)
    |> unwrap_and_tag(:aggregate)
    |> ignore(string("("))
    |> concat(
      choice([
        parsec({__MODULE__, :countif_argument})
        |> reduce({List, :to_string, []})
        |> unwrap_and_tag(:filter_query)
        |> ignore(string(")")),
        empty() |> reduce(:invalid_countif)
      ])
    )
  end

  def chart_aggregate do
    choice([
      string("avg") |> replace(:avg),
      string("countd") |> replace(:countd),
      string("count") |> replace(:count),
      string("sum") |> replace(:sum),
      string("max") |> replace(:max),
      string("p50") |> replace(:p50),
      string("p95") |> replace(:p95),
      string("p99") |> replace(:p99)
    ])
    |> unwrap_and_tag(:aggregate)
    |> ignore(string("("))
    |> concat(
      choice([
        string("*") |> replace("timestamp") |> unwrap_and_tag(:path),
        metadata_field(),
        any_field()
      ])
    )
    |> ignore(string(")"))
  end

  def chart_aggregate_group_by do
    ignore(string("group_by"))
    |> ignore(string("("))
    |> ignore(choice([string("timestamp"), string("t")]))
    |> ignore(string("::"))
    |> choice([
      string("second") |> replace(:second),
      string("s") |> replace(:second),
      string("minute") |> replace(:minute),
      string("m") |> replace(:minute),
      string("hour") |> replace(:hour),
      string("h") |> replace(:hour),
      string("day") |> replace(:day),
      string("d") |> replace(:day)
    ])
    |> unwrap_and_tag(:period)
    |> ignore(string(")"))
  end

  # ============================================================================
  # Select Combinators
  # ============================================================================

  def select_clause do
    ignore(choice([string("select"), string("s")]))
    |> ignore(ascii_char([?:]))
    |> choice([
      string("*") |> replace("*") |> unwrap_and_tag(:path),
      metadata_field(),
      any_field()
    ])
    |> concat(
      choice([
        select_alias(),
        invalid_blank_select_alias(),
        empty()
      ])
    )
    |> map({:check_for_invalid_blank_select_alias, []})
    |> tag(:select)
  end

  def select_alias do
    ignore(string("@"))
    |> ascii_string([?a..?z, ?A..?Z, ?_, ?0..?9], min: 1)
    |> reduce({List, :to_string, []})
    |> unwrap_and_tag(:alias)
    |> label("select alias")
  end

  defp invalid_blank_select_alias do
    string("@")
    |> unwrap_and_tag(:invalid_blank_select_alias)
  end

  # ============================================================================
  # DateTime Combinators
  # ============================================================================

  def datetime_abbreviations do
    choice([
      string("weeks") |> replace(:weeks),
      string("months") |> replace(:months),
      string("days") |> replace(:days),
      string("years") |> replace(:years),
      string("hours") |> replace(:hours),
      string("minutes") |> replace(:minutes),
      string("seconds") |> replace(:seconds),
      string("week") |> replace(:weeks),
      string("month") |> replace(:months),
      string("day") |> replace(:days),
      string("year") |> replace(:years),
      string("hour") |> replace(:hours),
      string("minute") |> replace(:minutes),
      string("second") |> replace(:seconds),
      string("mm") |> replace(:months),
      string("s") |> replace(:seconds),
      string("m") |> replace(:minutes),
      string("h") |> replace(:hours),
      string("d") |> replace(:days),
      string("w") |> replace(:weeks),
      string("y") |> replace(:years)
    ])
  end

  defp iso_date_string do
    ascii_string([?0..?9], 4)
    |> string("-")
    |> ascii_string([?0..?9], 2)
    |> string("-")
    |> ascii_string([?0..?9], 2)
    |> reduce({Enum, :join, [""]})
  end

  def date_literal_string do
    iso_date_string()
    |> label("ISO8601 date")
  end

  def date do
    iso_date_string()
    |> unwrap_and_tag(:date)
    |> label("ISO8601 date")
    |> reduce(:parse_date_or_datetime)
  end

  defp iso_datetime_parts do
    iso_date_string()
    |> string("T")
    |> ascii_string([?0..?9], 2)
    |> string(":")
    |> ascii_string([?0..?9], 2)
    |> string(":")
    |> ascii_string([?0..?9], 2)
    |> optional(
      string(".")
      |> ascii_string([?0..?9], min: 1, max: 6)
    )
  end

  defp iso_datetime_string_with_timezone do
    iso_datetime_parts()
    |> concat(timezone())
    |> reduce({Enum, :join, [""]})
  end

  defp iso_datetime_string do
    choice([
      iso_datetime_string_with_timezone(),
      iso_datetime_parts()
      |> reduce({Enum, :join, [""]})
    ])
    |> reduce({Enum, :join, [""]})
  end

  def datetime_literal_string do
    iso_datetime_string()
    |> label("ISO8601 datetime")
  end

  def datetime do
    iso_datetime_string()
    |> unwrap_and_tag(:datetime)
    |> label("ISO8601 datetime")
    |> reduce(:parse_date_or_datetime)
  end

  def timestamp_datetime do
    choice([
      iso_datetime_string_with_timezone()
      |> unwrap_and_tag(:datetime_tz),
      iso_datetime_parts()
      |> reduce({Enum, :join, [""]})
      |> unwrap_and_tag(:datetime)
    ])
    |> label("ISO8601 datetime")
    |> reduce(:parse_timestamp_datetime)
  end

  def timezone do
    choice([
      string("Z") |> replace("Z"),
      choice([string("+"), string("-")])
      |> concat(ascii_string([?0..?9], 2))
      |> concat(string(":"))
      |> concat(ascii_string([?0..?9], 2))
      |> reduce({Enum, :join, [""]})
    ])
  end

  def unix_timestamp do
    choice([
      ascii_string([?0..?9], 16),
      ascii_string([?0..?9], 13),
      ascii_string([?0..?9], 10)
    ])
    |> lookahead_not(ascii_char([?0..?9]))
    |> label("Unix timestamp")
    |> reduce(:parse_unix_timestamp_literal)
  end

  def integer_with_range(combinator \\ empty(), number) do
    combinator
    |> choice([
      ignore(string("{"))
      |> integer(number)
      |> ignore(string(".."))
      |> integer(number)
      |> ignore(string("}")),
      integer(number)
    ])
  end

  def datetime_with_range do
    integer_with_range(4)
    |> tag(:year)
    |> ignore(string("-"))
    |> concat(
      integer_with_range(2)
      |> tag(:month)
    )
    |> ignore(string("-"))
    |> concat(
      integer_with_range(2)
      |> tag(:day)
    )
    |> optional(time_with_range())
    |> lookahead_not(string(".."))
    |> label("ISO8601 datetime with range")
    |> reduce(:parse_date_or_datetime_with_range)
    |> tag(:datetime_with_range)
  end

  def time_with_range do
    ignore(string("T"))
    |> concat(
      integer_with_range(2)
      |> tag(:hour)
    )
    |> ignore(string(":"))
    |> concat(
      integer_with_range(2)
      |> tag(:minute)
    )
    |> ignore(string(":"))
    |> concat(
      integer_with_range(2)
      |> tag(:second)
    )
    |> lookahead_not(string(".."))
    |> optional(ignore(string(".")))
    |> concat(
      optional(
        choice([
          ignore(string("{"))
          |> ascii_string([?0..?9], min: 1, max: 6)
          |> ignore(string(".."))
          |> ascii_string([?0..?9], min: 1, max: 6)
          |> ignore(string("}")),
          ascii_string([?0..?9], min: 1, max: 6)
        ])
        |> tag(:microsecond)
      )
    )
    |> lookahead_not(string(".."))
    |> concat(
      optional(
        timezone()
        |> unwrap_and_tag(:timezone)
      )
    )
  end

  def date_or_datetime do
    [datetime(), date()]
    |> choice()
    |> label("date or datetime value")
  end

  def date_or_datetime_literal do
    [datetime_literal_string(), date_literal_string()]
    |> choice()
    |> label("date or datetime literal")
  end

  def date_or_datetime_or_unix do
    [datetime(), date(), unix_timestamp()]
    |> choice()
    |> label("date, datetime, or Unix timestamp value")
  end

  def timestamp_date_or_datetime_or_unix do
    [timestamp_datetime(), date(), unix_timestamp()]
    |> choice()
    |> label("date, datetime, or Unix timestamp value")
  end

  def timestamp_shorthand_value do
    choice([
      string("now"),
      string("today"),
      string("yesterday"),
      string("this")
      |> ignore(string("@"))
      |> concat(datetime_abbreviations()),
      string("last")
      |> ignore(string("@"))
      |> choice([integer(min: 1, max: 4), empty() |> replace(1)])
      |> concat(datetime_abbreviations())
    ])
    |> reduce(:timestamp_shorthand_to_value)
  end

  def timestamp_value do
    choice([
      range_operator(timestamp_date_or_datetime_or_unix()),
      datetime_with_range(),
      timestamp_date_or_datetime_or_unix(),
      timestamp_shorthand_value(),
      invalid_match_all_value()
    ])
    |> unwrap_and_tag(:value)
    |> label("timestamp value")
  end

  # ============================================================================
  # Clause Combinators
  # ============================================================================

  def timestamp_clause do
    choice([string("timestamp"), string("t")])
    |> replace({:path, "timestamp"})
    |> concat(operator())
    |> concat(timestamp_value())
    |> reduce({:to_rule, [:filter_maybe_shorthand]})
    |> reduce(:apply_value_modifiers)
    |> map({:check_for_no_invalid_metadata_field_values, [:timestamp]})
    |> label("timestamp filter rule clause")
  end

  def metadata_clause do
    metadata_field()
    |> concat(operator())
    |> concat(field_value())
    |> reduce({:to_rule, [:filter]})
    |> reduce(:apply_value_modifiers)
    |> map({:check_for_no_invalid_metadata_field_values, [:metadata]})
    |> label("metadata filter rule clause")
  end

  def field_clause do
    any_field()
    |> concat(operator())
    |> concat(field_value())
    |> reduce({:to_rule, [:filter]})
    |> reduce(:apply_value_modifiers)
    |> map({:check_for_no_invalid_metadata_field_values, [:metadata]})
    |> label("field filter rule clause")
  end

  def metadata_level_clause do
    string("metadata.level")
    |> ignore(string(":"))
    |> concat(range_operator(level_strings()))
    |> tag(:metadata_level_clause)
    |> reduce(:to_rule)
  end

  # ============================================================================
  # Condition functions used by `repeat_while`
  # ============================================================================

  @spec not_quote(binary(), list(), non_neg_integer(), non_neg_integer()) ::
          {:cont, list()} | {:halt, list()}
  def not_quote(<<?\\, ?", _::binary>>, context, _, _), do: {:cont, context}
  def not_quote(<<?", _::binary>>, context, _, _), do: {:halt, context}
  def not_quote(_, context, _, _), do: {:cont, context}

  @spec not_whitespace(binary(), list(), non_neg_integer(), non_neg_integer()) ::
          {:cont, list()} | {:halt, list()}
  def not_whitespace(<<c, _::binary>>, context, _, _)
      when c in [?\s, ?\n, ?\t, ?\v, ?\r, ?\f, ?\b],
      do: {:halt, context}

  def not_whitespace("", context, _, _), do: {:halt, context}
  def not_whitespace(_, context, _, _), do: {:cont, context}

  @spec not_right_paren(binary(), list(), non_neg_integer(), non_neg_integer()) ::
          {:cont, list()} | {:halt, list()}
  def not_right_paren(<<?), _::binary>>, context, _, _), do: {:halt, context}
  def not_right_paren(_, context, _, _), do: {:cont, context}
end
