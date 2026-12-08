defmodule LogflareWeb.Backends.ReadRoutingDraft do
  @moduledoc false

  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ReadClusterOverrides

  @fields ~w(endpoint_id endpoint_name label labels read_cluster note)
  @conditions ~w(endpoint_id endpoint_name label)
  @blank Map.new(@fields, &{&1, ""})

  @type row :: {String.t(), %{required(String.t()) => String.t() | map()}}

  @spec new_row(String.t()) :: row()
  def new_row(id), do: {id, @blank}

  @spec move([row()], String.t(), String.t()) :: [row()]
  def move(rows, id, direction) do
    offset = if direction == "up", do: -1, else: 1

    with index when is_integer(index) <- Enum.find_index(rows, &(elem(&1, 0) == id)),
         destination = index + offset,
         true <- destination >= 0 and destination < length(rows) do
      {row, remaining} = List.pop_at(rows, index)
      List.insert_at(remaining, destination, row)
    else
      _ -> rows
    end
  end

  @spec from_rule(map(), String.t()) :: row()
  def from_rule(%{"match" => conditions, "read_cluster" => target} = rule, id) do
    fields =
      conditions
      |> Map.take(@conditions)
      |> Map.new(fn {key, value} -> {key, to_string(value)} end)
      |> Map.merge(%{"read_cluster" => target, "note" => rule["note"] || ""})
      |> Map.put("labels", editable_labels(Map.drop(conditions, @conditions)))

    {id, Map.merge(@blank, fields)}
  end

  @spec editable_labels(map()) :: String.t() | map()
  defp editable_labels(labels) do
    text = labels |> Enum.sort() |> Enum.map_join("\n", fn {key, value} -> "#{key}=#{value}" end)

    if parse_labels(text) == {:ok, labels} and not String.contains?(text, "\r"),
      do: text,
      else: labels
  end

  @spec apply_form([row()], map()) :: {:ok, [row()]} | :error
  def apply_form([], payload) when not is_map_key(payload, "rules"), do: {:ok, []}

  def apply_form(rows, %{"rules" => fields_by_id}) when is_map(fields_by_id) do
    if map_size(fields_by_id) == length(rows) and
         Enum.all?(rows, fn {id, _fields} -> valid_fields?(fields_by_id[id]) end) do
      {:ok, Enum.map(rows, fn {id, fields} -> {id, update_fields(fields, fields_by_id[id])} end)}
    else
      :error
    end
  end

  def apply_form(_rows, _payload), do: :error

  @spec update_fields(map(), map()) :: map()
  defp update_fields(fields, submitted) do
    Map.new(@fields, fn key ->
      value = fields[key]
      {key, if(locked_field?(key, value), do: value, else: submitted[key])}
    end)
  end

  @spec locked_field?(String.t(), String.t() | map()) :: boolean()
  def locked_field?("labels", value), do: is_map(value)
  def locked_field?(_key, value), do: String.contains?(value, ["\r", "\n"])

  @spec valid_fields?(term()) :: boolean()
  defp valid_fields?(fields) when is_map(fields),
    do: Enum.all?(@fields, &is_binary(fields[&1]))

  defp valid_fields?(_fields), do: false

  @spec to_rules([row()]) :: {:ok, [map()]} | {:error, String.t()}
  def to_rules(rows) do
    rows
    |> Enum.with_index(1)
    |> Enum.reduce_while({:ok, []}, fn {{_id, fields}, index}, {:ok, rules} ->
      case parse_rule(fields) do
        {:ok, rule} -> {:cont, {:ok, [rule | rules]}}
        {:error, reason} -> {:halt, {:error, "Rule #{index}: #{reason}"}}
      end
    end)
    |> case do
      {:ok, rules} -> {:ok, Enum.reverse(rules)}
      error -> error
    end
  end

  @spec parse_rule(map()) :: {:ok, map()} | {:error, String.t()}
  defp parse_rule(fields) do
    with {:ok, labels} <- parse_rule_labels(fields["labels"]),
         {:ok, conditions} <- parse_endpoint_id(fields["endpoint_id"], labels) do
      conditions = add_endpoint_conditions(conditions, fields)

      rule = %{"match" => conditions, "read_cluster" => fields["read_cluster"]}
      {:ok, if(fields["note"] == "", do: rule, else: Map.put(rule, "note", fields["note"]))}
    end
  end

  @spec add_endpoint_conditions(map(), map()) :: map()
  defp add_endpoint_conditions(conditions, fields) do
    Enum.reduce(["endpoint_name", "label"], conditions, fn key, acc ->
      if fields[key] == "", do: acc, else: Map.put(acc, key, fields[key])
    end)
  end

  @spec parse_endpoint_id(String.t(), map()) :: {:ok, map()} | {:error, String.t()}
  defp parse_endpoint_id("", labels), do: {:ok, labels}

  defp parse_endpoint_id(input, labels) do
    with {id, ""} <- Integer.parse(String.trim(input)),
         true <- ReadClusterOverrides.valid_endpoint_id?(id) do
      {:ok, Map.put(labels, "endpoint_id", id)}
    else
      _ -> {:error, "endpoint ID must be a positive 64-bit integer"}
    end
  end

  @spec parse_rule_labels(String.t() | map()) :: {:ok, map()} | {:error, String.t()}
  defp parse_rule_labels(labels) when is_map(labels), do: {:ok, labels}
  defp parse_rule_labels(text), do: parse_labels(text)

  @spec label_text(String.t() | map()) :: String.t()
  def label_text(labels) when is_map(labels), do: Jason.encode!(labels)
  def label_text(text), do: text

  @spec parse_labels(String.t()) :: {:ok, map()} | {:error, String.t()}
  defp parse_labels(input) do
    input
    |> String.split(~r/\r?\n/, trim: true)
    |> Enum.reduce_while({:ok, %{}}, &parse_label/2)
  end

  @spec parse_label(String.t(), {:ok, map()}) ::
          {:cont, {:ok, map()}} | {:halt, {:error, String.t()}}
  defp parse_label(line, {:ok, labels}) do
    case String.split(line, "=", parts: 2) do
      [key, value] when key != "" and value != "" and key not in @conditions ->
        if Map.has_key?(labels, key) do
          {:halt, {:error, "label conditions must have unique keys"}}
        else
          {:cont, {:ok, Map.put(labels, key, value)}}
        end

      _ ->
        {:halt, {:error, "use one non-reserved label key=value condition per line"}}
    end
  end
end
