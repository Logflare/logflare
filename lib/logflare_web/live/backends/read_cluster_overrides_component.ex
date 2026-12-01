defmodule LogflareWeb.Backends.ReadClusterOverridesComponent do
  use LogflareWeb, :live_component

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ReadClusterOverrides
  alias Logflare.Endpoints

  @fields ~w(endpoint_id endpoint_name label labels read_cluster note)
  @conditions ~w(endpoint_id endpoint_name label)
  @blank Map.new(@fields, &{&1, ""})
  @invalid_form "Routing rules must contain text fields."
  @no_warnings %{by_rule: %{}, unavailable?: false}

  @impl true
  def update(assigns, socket) do
    {:ok,
     socket
     |> assign(assigns)
     |> assign_new(:saved_rules, fn -> assigns.backend.config[:read_cluster_overrides] || [] end)
     |> assign_new(:rows, fn %{saved_rules: rules} -> Enum.map(rules, &to_row/1) end)
     |> assign_new(:warnings, fn %{rows: rows, saved_rules: rules} ->
       label_warnings(assigns.backend, rows, rules)
     end)
     |> assign_new(:error, fn -> nil end)
     |> assign_new(:message, fn -> nil end)
     |> assign(:targets, targets(assigns.backend.config))}
  end

  @impl true
  def handle_event("edit", payload, socket) do
    case form_rows(socket.assigns.rows, payload) do
      {:ok, rows} ->
        {:noreply, assign(socket, rows: rows, warnings: @no_warnings, error: nil, message: nil)}

      :error ->
        invalid_form(socket)
    end
  end

  def handle_event("add", _payload, socket) do
    change_draft_rows(socket, socket.assigns.rows ++ [{Ecto.UUID.generate(), @blank}])
  end

  def handle_event("remove", %{"id" => id}, socket) do
    rows = List.keydelete(socket.assigns.rows, id, 0)
    warnings = socket.assigns.warnings

    warnings =
      if rows == [],
        do: @no_warnings,
        else: %{warnings | by_rule: Map.delete(warnings.by_rule, id)}

    change_draft_rows(assign(socket, :warnings, warnings), rows)
  end

  def handle_event("move", %{"id" => id, "direction" => direction}, socket)
      when direction in ["up", "down"] do
    change_draft_rows(socket, move(socket.assigns.rows, id, direction))
  end

  def handle_event("save", payload, socket) do
    case form_rows(socket.assigns.rows, payload) do
      {:ok, rows} ->
        socket = assign(socket, rows: rows, warnings: @no_warnings, message: nil)
        if payload["routing_action"] == "check", do: check_rules(socket), else: save(socket)

      :error ->
        invalid_form(socket)
    end
  end

  @spec change_draft_rows(Phoenix.LiveView.Socket.t(), list()) ::
          {:noreply, Phoenix.LiveView.Socket.t()}
  defp change_draft_rows(socket, rows) do
    {:noreply, assign(socket, rows: rows, error: nil, message: nil)}
  end

  @spec check_rules(Phoenix.LiveView.Socket.t()) :: {:noreply, Phoenix.LiveView.Socket.t()}
  defp check_rules(socket) do
    %{actor: actor, backend: backend} = socket.assigns

    case Backends.get_backend_for_read_routing(actor, backend.id) do
      {:ok, current} ->
        socket
        |> assign(backend: current, targets: targets(current.config))
        |> check_current_rules()

      {:error, :forbidden} ->
        {:noreply, assign(socket, :error, save_error(:forbidden))}

      {:error, _reason} ->
        {:noreply,
         assign(socket, :error, "Could not check rules against the current backend. Try again.")}
    end
  end

  @spec check_current_rules(Phoenix.LiveView.Socket.t()) ::
          {:noreply, Phoenix.LiveView.Socket.t()}
  defp check_current_rules(socket) do
    %{backend: backend, rows: rows} = socket.assigns

    with {:ok, rules} <- parse_rows(rows),
         :ok <- Backends.validate_read_cluster_overrides(backend, rules) do
      {:noreply,
       assign(socket,
         warnings: label_warnings(backend, rows, rules),
         error: nil,
         message: "Draft checked. No changes saved."
       )}
    else
      {:error, reason} -> {:noreply, assign(socket, :error, save_error(reason))}
    end
  end

  @spec save(Phoenix.LiveView.Socket.t()) :: {:noreply, Phoenix.LiveView.Socket.t()}
  defp save(socket) do
    %{actor: actor, backend: backend, rows: rows, saved_rules: saved_rules} = socket.assigns

    with {:ok, rules} <- parse_rows(rows),
         {:ok, updated} <-
           Backends.configure_read_cluster_overrides(actor, backend, rules,
             expected_rules: saved_rules
           ) do
      persisted_rules = updated.config[:read_cluster_overrides] || []

      {:noreply,
       assign(socket,
         backend: updated,
         targets: targets(updated.config),
         saved_rules: persisted_rules,
         warnings: label_warnings(updated, rows, persisted_rules),
         error: nil,
         message: "Read routing rules saved"
       )}
    else
      {:error, reason} -> {:noreply, assign(socket, :error, save_error(reason))}
    end
  end

  @spec save_error(term()) :: String.t()
  defp save_error(%Ecto.Changeset{} = changeset),
    do: LogflareWeb.Utils.stringify_changeset_errors(changeset)

  defp save_error(:stale_rules),
    do: "Someone else changed these rules. Reload this page and reapply your changes."

  defp save_error(:forbidden), do: "You no longer have access to edit this backend."

  defp save_error(:database_unavailable),
    do: "Could not reach the database. Try saving again."

  defp save_error(reason) when is_binary(reason), do: reason
  defp save_error(_reason), do: "Could not save read routing rules."

  @spec invalid_form(Phoenix.LiveView.Socket.t()) :: {:noreply, Phoenix.LiveView.Socket.t()}
  defp invalid_form(socket), do: {:noreply, assign(socket, error: @invalid_form, message: nil)}

  @spec targets(map()) :: [String.t()]
  defp targets(config) do
    ReadClusterOverrides.targets(
      config[:read_only_urls] || %{},
      config[:query_class_settings] || %{}
    )
  end

  @spec label_warnings(Logflare.Backends.Backend.t(), list(), [map()]) :: %{
          unavailable?: boolean(),
          by_rule: %{
            String.t() => %{
              version: String.t() | nil,
              missing: [String.t()],
              conflicts: [{String.t(), String.t(), String.t()}]
            }
          }
        }
  defp label_warnings(backend, rows, rules) do
    by_rule =
      for {{id, _fields}, %{"match" => conditions} = rule} <- Enum.zip(rows, rules),
          warning = Endpoints.read_routing_label_warnings(backend, rule),
          warning.missing != [] or warning.conflicts != [],
          into: %{},
          do: {id, Map.put(warning, :version, conditions["endpoint_version"])}

    %{@no_warnings | by_rule: by_rule}
  rescue
    DBConnection.ConnectionError -> %{@no_warnings | unavailable?: true}
  end

  @spec endpoint_version_name(String.t() | nil) :: String.t()
  defp endpoint_version_name(nil), do: "The latest endpoint version"
  defp endpoint_version_name(version), do: "Endpoint version #{version}"

  @spec move(list(), String.t(), String.t()) :: list()
  defp move(rows, id, direction) do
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

  @spec to_row(map()) :: {String.t(), map()}
  defp to_row(%{"match" => conditions, "read_cluster" => target} = rule) do
    fields =
      conditions
      |> Map.take(@conditions)
      |> Map.new(fn {key, value} -> {key, to_string(value)} end)
      |> Map.merge(%{"read_cluster" => target, "note" => rule["note"] || ""})
      |> Map.put("labels", editable_labels(Map.drop(conditions, @conditions)))

    {Ecto.UUID.generate(), Map.merge(@blank, fields)}
  end

  @spec editable_labels(map()) :: String.t() | map()
  defp editable_labels(labels) do
    text = labels |> Enum.sort() |> Enum.map_join("\n", fn {key, value} -> "#{key}=#{value}" end)

    if parse_labels(text) == {:ok, labels} and not String.contains?(text, "\r"),
      do: text,
      else: labels
  end

  @spec form_rows(list(), map()) :: {:ok, list()} | :error
  defp form_rows([], payload) when not is_map_key(payload, "rules"), do: {:ok, []}

  defp form_rows(rows, %{"rules" => fields_by_id}) when is_map(fields_by_id) do
    if map_size(fields_by_id) == length(rows) and
         Enum.all?(rows, fn {id, _fields} -> valid_fields?(fields_by_id[id]) end) do
      {:ok, Enum.map(rows, fn {id, fields} -> {id, update_fields(fields, fields_by_id[id])} end)}
    else
      :error
    end
  end

  defp form_rows(_rows, _payload), do: :error

  @spec update_fields(map(), map()) :: map()
  defp update_fields(fields, submitted) do
    Map.new(@fields, fn key ->
      value = fields[key]
      {key, if(locked_field?(key, value), do: value, else: submitted[key])}
    end)
  end

  @spec locked_field?(String.t(), String.t() | map()) :: boolean()
  defp locked_field?("labels", value), do: is_map(value)
  defp locked_field?(_key, value), do: String.contains?(value, ["\r", "\n"])

  @spec valid_fields?(term()) :: boolean()
  defp valid_fields?(fields) when is_map(fields),
    do: Enum.all?(@fields, &is_binary(fields[&1]))

  defp valid_fields?(_fields), do: false

  @spec parse_rows(list()) :: {:ok, [map()]} | {:error, String.t()}
  defp parse_rows(rows) do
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
  defp label_text(labels) when is_map(labels), do: Jason.encode!(labels)
  defp label_text(text), do: text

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
