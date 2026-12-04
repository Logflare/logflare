defmodule Logflare.Lql.Parser do
  @moduledoc """
  Core LQL parsing logic which relies on `NimbleParsec`.

  The parsing combinators are defined in `Logflare.Lql.Parser.Combinators`
  and supporting functions are in `Logflare.Lql.Parser.Helpers`.
  """

  import NimbleParsec
  import Logflare.Lql.Parser.Combinators
  import Logflare.Lql.Parser.Helpers
  import Logflare.Utils.Guards

  alias GoogleApi.BigQuery.V2.Model.TableSchema, as: TS
  alias Logflare.Google.BigQuery.SchemaUtils
  alias Logflare.Lql.Rules
  alias Logflare.Lql.Rules.ChartRule
  alias Logflare.Lql.Rules.FilterRule
  alias Logflare.Lql.Rules.FromRule
  alias Logflare.Lql.Rules.SelectRule
  alias Logflare.Lql.Validator

  @type schema_flat_map :: %{optional(String.t()) => term()}

  defparsec(
    :do_parse,
    concat(
      optional(string("-") |> replace(:negate)),
      choice([
        from_clause(),
        chart_clause(),
        select_clause(),
        timestamp_clause(),
        metadata_level_clause(),
        metadata_clause(),
        field_clause(),
        quoted_string(:quoted_event_message),
        word()
      ])
    )
    |> optional(ignore(choice([ascii_string([?\s, ?\n], min: 1), eos()])))
    |> reduce(:maybe_apply_negation_modifier)
    |> times(min: 1, max: 100)
  )

  @doc """
  `parse/1` allows for parsing of an LQL statement without validating against a provided BQ schema.
  This allows for parse-only workflows, as coupling validations with the parsing makes things more complex.
  """
  @spec parse(String.t()) :: {:ok, Rules.lql_rules()}
  def parse(nil), do: {:ok, []}
  def parse(""), do: {:ok, []}

  def parse(querystring) do
    {:ok, rules, _, _, _, _} =
      querystring
      |> String.trim()
      |> do_parse()

    {from_rule_tokens, remaining_rules} =
      rules
      |> List.flatten()
      |> Enum.split_with(fn
        {:from, _} -> true
        _ -> false
      end)

    {chart_rule_tokens, remaining_rules} =
      remaining_rules
      |> Enum.split_with(fn
        {:chart, _} -> true
        _ -> false
      end)

    {select_rule_tokens, other_rules} =
      remaining_rules
      |> Enum.split_with(fn
        {:select, _} -> true
        _ -> false
      end)

    from_rule = build_from_rule(from_rule_tokens)

    chart_rule = build_chart_rule(chart_rule_tokens, nil, querystring)

    select_rules =
      select_rule_tokens
      |> Enum.map(fn {:select, fields} ->
        select_rule =
          fields
          |> Map.new()
          |> Map.put(:wildcard, Map.get(Map.new(fields), :path) == "*")

        struct!(SelectRule, select_rule)
      end)

    filter_rules =
      Enum.map(other_rules, fn rule ->
        maybe_cast_value(rule)
      end)

    rules =
      ([from_rule, chart_rule | select_rules] ++ filter_rules)
      |> List.flatten()
      |> Enum.reject(&is_nil/1)

    {:ok, rules}
  catch
    err ->
      {:error, err}
  end

  @spec parse(String.t(), TS.t() | schema_flat_map()) ::
          {:ok, Rules.lql_rules()}
          | {:error, term()}
          | {:error, :field_not_found, String.t(), term()}
  def parse("", _schema), do: {:ok, []}

  def parse(querystring, %TS{} = schema) when is_binary(querystring) do
    parse(querystring, SchemaUtils.bq_schema_to_flat_typemap(schema))
  end

  def parse(querystring, typemap) when is_binary(querystring) and is_map(typemap) do
    parsed =
      querystring
      |> String.trim()
      |> do_parse()

    case parsed do
      {:ok, rules, "", _, {_, _}, _} ->
        {chart_rule_tokens, remaining_rules} =
          rules
          |> List.flatten()
          |> Enum.split_with(fn
            {:chart, _} -> true
            _ -> false
          end)

        {select_rule_tokens, remaining_rules2} =
          remaining_rules
          |> Enum.split_with(fn
            {:select, _} -> true
            _ -> false
          end)

        {from_rule_tokens, other_rules} =
          remaining_rules2
          |> Enum.split_with(fn
            {:from, _} -> true
            _ -> false
          end)

        chart_rule = build_chart_rule(chart_rule_tokens, typemap, querystring)
        from_rule = build_from_rule(from_rule_tokens)

        select_rules =
          select_rule_tokens
          |> Enum.map(fn {:select, fields} ->
            select_rule =
              fields
              |> Map.new()
              |> Map.put(:wildcard, Map.get(Map.new(fields), :path) == "*")

            struct!(SelectRule, select_rule)
          end)

        rules =
          Enum.map(other_rules, fn
            %FilterRule{path: path} = rule ->
              type = get_path_type(typemap, path, querystring)
              maybe_cast_value(rule, type)
          end)

        rules =
          ([from_rule, chart_rule | select_rules] ++ rules)
          |> List.flatten()
          |> Enum.reject(&is_nil/1)

        {:ok, rules}

      {:ok, _rules, rest, _, {_, _}, _} ->
        {:error, "LQL parser doesn't know how to handle this part: #{rest}"}

      {:error, err, _, _, _, _} ->
        {:error, err}
    end
  catch
    {suggested_querystring, err} ->
      {:error, :field_not_found, suggested_querystring, err}

    err ->
      {:error, err}
  end

  @spec build_from_rule([{:from, Keyword.t()}]) :: FromRule.t() | nil
  defp build_from_rule([]), do: nil

  defp build_from_rule([_, _ | _] = from_tokens) do
    raise ArgumentError,
          "Only one from rule (f:table) is allowed per query, found #{length(from_tokens)}"
  end

  defp build_from_rule([{:from, keyword_list}]) when is_list(keyword_list) do
    FromRule.build(keyword_list)
  end

  @spec build_chart_rule([{:chart, Keyword.t()}], schema_flat_map() | nil, String.t()) ::
          ChartRule.t() | nil
  defp build_chart_rule([], _typemap, _querystring), do: nil

  defp build_chart_rule(chart_rule_tokens, typemap, querystring) do
    chart_rule =
      Enum.reduce(chart_rule_tokens, %{}, fn {:chart, fields}, acc ->
        fields =
          case Map.new(fields) do
            %{aggregate: :countif, filter_query: filter_query} = fields ->
              fields
              |> Map.delete(:filter_query)
              |> Map.put(:filters, parse_countif_filters(filter_query, typemap, querystring))

            fields ->
              fields
          end

        Map.merge(acc, fields)
      end)

    rule = ChartRule.build(Map.to_list(chart_rule))

    rule =
      if is_map(typemap) and rule.aggregate != :countif do
        Map.put(rule, :value_type, get_path_type(typemap, chart_rule.path, querystring))
      else
        rule
      end

    case Validator.validate_chart_rule(rule) do
      nil -> rule
      error -> throw(error)
    end
  end

  @spec parse_countif_filters(String.t(), schema_flat_map() | nil, String.t()) ::
          [FilterRule.t()]
  defp parse_countif_filters(filter_query, typemap, querystring) do
    rules =
      case filter_query |> String.trim() |> do_parse() do
        {:ok, [_ | _] = rules, "", _, _, _} -> List.flatten(rules)
        _ -> throw("countif requires a valid, non-empty LQL clause")
      end

    Enum.map(rules, fn
      %FilterRule{} = rule ->
        rule = countif_boolean_shorthand(rule)

        case typemap do
          nil -> maybe_cast_countif_value(rule)
          _ -> maybe_cast_value(rule, get_path_type(typemap, rule.path, querystring))
        end

      _ ->
        throw("countif only accepts LQL filters")
    end)
  end

  @spec countif_boolean_shorthand(FilterRule.t()) :: FilterRule.t()
  defp countif_boolean_shorthand(
         %FilterRule{path: "event_message", operator: :string_contains, value: value} = rule
       ) do
    if not Map.get(rule.modifiers, :quoted_string, false) and
         Regex.match?(~r/^(?:m|metadata)\.[a-zA-Z_0-9.]+$/, value) do
      %{rule | path: String.replace_prefix(value, "m.", "metadata."), operator: :=, value: "true"}
    else
      rule
    end
  end

  defp countif_boolean_shorthand(rule), do: rule

  @spec maybe_cast_countif_value(FilterRule.t()) :: FilterRule.t()
  defp maybe_cast_countif_value(%FilterRule{operator: operator} = rule)
       when operator in [:"~", :string_contains, :list_includes_regexp],
       do: rule

  defp maybe_cast_countif_value(%{modifiers: %{quoted_string: true}} = rule), do: rule

  defp maybe_cast_countif_value(rule), do: maybe_cast_value(rule)

  @spec get_path_type(schema_flat_map(), String.t(), String.t()) ::
          atom() | {:list, atom()}
  defp get_path_type(typemap, path, _querystring) do
    type = Map.get(typemap, path)

    case type do
      :map ->
        throw(
          {"",
           [
             "Field type `#{type}` is not queryable.",
             "",
             ""
           ]}
        )

      nil ->
        throw(
          {"",
           [
             "LQL parser error: path `#{path}` not present in source schema.",
             "",
             ""
           ]}
        )

      _type ->
        type
    end
  end

  # cast without typing, best effort
  @spec maybe_cast_value(FilterRule.t()) :: FilterRule.t()
  defp maybe_cast_value(%{value: "true"} = c), do: %{c | value: true}
  defp maybe_cast_value(%{value: "false"} = c), do: %{c | value: false}

  defp maybe_cast_value(%{value: nil, values: [_ | _] = vals} = c) do
    %{c | values: Enum.map(vals, &cast_scalar_value/1)}
  end

  defp maybe_cast_value(%{value: nil} = c), do: c

  defp maybe_cast_value(%{value: v} = c), do: %{c | value: cast_scalar_value(v)}

  @spec cast_scalar_value(term()) :: term()
  defp cast_scalar_value(v) when is_non_empty_binary(v) do
    case Integer.parse(v) do
      {num, ""} ->
        num

      _ ->
        case Float.parse(v) do
          {num, ""} -> num
          _ -> v
        end
    end
  end

  defp cast_scalar_value(v), do: v

  @spec maybe_cast_value(map(), atom() | {:list, atom()}) :: map()
  defp maybe_cast_value(c, {:list, type}), do: maybe_cast_value(c, type)

  defp maybe_cast_value(%{values: [_ | _] = values, value: nil} = c, type) do
    %{
      c
      | values:
          values
          |> Enum.map(fn data ->
            %{value: data, path: c.path}
            |> maybe_cast_value(type)
            |> Map.fetch!(:value)
          end)
    }
  end

  defp maybe_cast_value(%{value: :NULL} = c, _), do: c
  defp maybe_cast_value(%{value: "true"} = c, :boolean), do: %{c | value: true}
  defp maybe_cast_value(%{value: "false"} = c, :boolean), do: %{c | value: false}

  defp maybe_cast_value(%{value: v, path: p}, :boolean),
    do: throw("Query syntax error: Expected boolean for #{p}, got: '#{v}'")

  defp maybe_cast_value(%{value: v, path: p} = c, type)
       when is_non_empty_binary(v) and type in [:integer, :float] do
    mod =
      case type do
        :integer -> Integer
        :float -> Float
      end

    value =
      case mod.parse(v) do
        {value, ""} -> value
        _ -> throw("Query syntax error: expected #{type} for #{p}, got: '#{v}'")
      end

    %{c | value: value}
  end

  defp maybe_cast_value(c, :string), do: c

  defp maybe_cast_value(%{value: value} = c, type) when type in [:datetime, :naive_datetime] do
    case parse_datetime_literal(value) do
      {:ok, parsed_value} ->
        %{c | value: parsed_value}

      {:error, _reason} ->
        throw("Query syntax error: expected datetime for #{c.path}, got: '#{value}'")
    end
  end

  # also questionable if this can be reached
  defp maybe_cast_value(c, nil) do
    throw("Query parsing error: attempting to cast value #{c.value} to nil type for #{c.path}")
  end
end
