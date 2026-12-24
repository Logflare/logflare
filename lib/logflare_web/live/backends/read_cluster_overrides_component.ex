defmodule LogflareWeb.Backends.ReadClusterOverridesComponent do
  use LogflareWeb, :live_component

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ReadClusterOverrides
  alias Logflare.Endpoints
  alias LogflareWeb.Backends.ReadRoutingDraft

  @invalid_form "Routing rules must contain text fields."
  @no_warnings %{by_rule: %{}, unavailable?: false}

  @spec dom_id(pos_integer()) :: String.t()
  def dom_id(backend_id), do: "backend-read-routing-rules-#{backend_id}"

  @impl true
  def update(%{target_config: config}, socket), do: {:ok, assign_targets(socket, config)}

  def update(%{backend: backend} = assigns, socket) do
    socket =
      if socket.assigns[:backend] != backend,
        do: assign_targets(socket, backend.config),
        else: socket

    {:ok,
     socket
     |> assign(assigns)
     |> assign_new(:saved_rules, fn -> backend.config[:read_cluster_overrides] || [] end)
     |> assign_new(:rows, fn %{saved_rules: rules} ->
       Enum.map(rules, &ReadRoutingDraft.from_rule(&1, Ecto.UUID.generate()))
     end)
     |> assign_new(:warnings, fn %{rows: rows, saved_rules: rules} ->
       label_warnings(backend, rows, rules)
     end)
     |> assign_new(:error, fn -> nil end)
     |> assign_new(:message, fn -> nil end)}
  end

  @impl true
  def handle_event("edit", payload, socket) do
    case ReadRoutingDraft.apply_form(socket.assigns.rows, payload) do
      {:ok, rows} ->
        {:noreply, assign(socket, rows: rows, warnings: @no_warnings, error: nil, message: nil)}

      :error ->
        invalid_form(socket)
    end
  end

  def handle_event("add", _payload, socket) do
    row = ReadRoutingDraft.new_row(Ecto.UUID.generate())
    change_draft_rows(socket, socket.assigns.rows ++ [row])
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
    change_draft_rows(socket, ReadRoutingDraft.move(socket.assigns.rows, id, direction))
  end

  def handle_event("save", payload, socket) do
    case ReadRoutingDraft.apply_form(socket.assigns.rows, payload) do
      {:ok, rows} ->
        socket = assign(socket, rows: rows, warnings: @no_warnings, message: nil)
        if payload["routing_action"] == "check", do: check_rules(socket), else: save(socket)

      :error ->
        invalid_form(socket)
    end
  end

  @spec assign_targets(Phoenix.LiveView.Socket.t(), map()) :: Phoenix.LiveView.Socket.t()
  defp assign_targets(socket, config),
    do: assign(socket, :targets, ReadClusterOverrides.targets(config))

  @spec change_draft_rows(Phoenix.LiveView.Socket.t(), [ReadRoutingDraft.row()]) ::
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
        |> assign_targets(current.config)
        |> check_current_rules(current)

      {:error, :forbidden} ->
        {:noreply, assign(socket, :error, save_error(:forbidden))}

      {:error, _reason} ->
        {:noreply,
         assign(socket, :error, "Could not check rules against the current backend. Try again.")}
    end
  end

  @spec check_current_rules(Phoenix.LiveView.Socket.t(), Logflare.Backends.Backend.t()) ::
          {:noreply, Phoenix.LiveView.Socket.t()}
  defp check_current_rules(socket, backend) do
    rows = socket.assigns.rows

    with {:ok, rules} <- ReadRoutingDraft.to_rules(rows),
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

    with {:ok, rules} <- ReadRoutingDraft.to_rules(rows),
         {:ok, updated} <-
           Backends.configure_read_cluster_overrides(actor, backend, rules,
             expected_rules: saved_rules
           ) do
      persisted_rules = updated.config[:read_cluster_overrides] || []

      {:noreply,
       socket
       |> assign_targets(updated.config)
       |> assign(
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

  defp save_error(:read_routing_writes_disabled), do: "Read routing rule saves are disabled."

  defp save_error(:database_unavailable),
    do: "Could not reach the database. Try saving again."

  defp save_error(reason) when is_binary(reason), do: reason
  defp save_error(_reason), do: "Could not save read routing rules."

  @spec invalid_form(Phoenix.LiveView.Socket.t()) :: {:noreply, Phoenix.LiveView.Socket.t()}
  defp invalid_form(socket), do: {:noreply, assign(socket, error: @invalid_form, message: nil)}

  @spec label_warnings(Logflare.Backends.Backend.t(), [ReadRoutingDraft.row()], [map()]) :: %{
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
end
