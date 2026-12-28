defmodule LogflareWeb.Sources.RulesLive do
  @moduledoc """
  Source Rule form edit.
  """
  use LogflareWeb, :live_view

  import LogflareWeb.ModalLiveHelpers
  import LogflareWeb.Utils, only: [stringify_changeset_errors: 1]

  alias Logflare.Lql
  alias Logflare.ManagedBy
  alias Logflare.Rules
  alias Logflare.SourceSchemas
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.Teams.TeamContext
  alias Logflare.Users
  alias LogflareWeb.ManagedByHelpers

  @lql_dialect :routing
  @lql_string ""

  @impl true
  def mount(%{"source_id" => source_id}, _session, socket) do
    effective_user = TeamContext.effective_user(socket.assigns)
    source = Sources.get_by_and_preload(id: source_id) |> Sources.preload_rules()

    if source == nil or
         (not TeamContext.acting_admin?(socket.assigns) and
            Sources.get_by_user_access(effective_user, source.id) == nil) do
      raise LogflareWeb.ErrorsLive.InvalidResourceError
    end

    source_owner = Users.get_by_and_preload(id: source.user_id)

    sources =
      for s <- source_owner.sources do
        if s.token == source.token do
          Map.put(s, :disabled, true)
        else
          Map.put(s, :disabled, false)
        end
      end

    socket =
      socket
      |> assign(:source, source)
      |> assign(:rules, source.rules)
      |> assign(:sources, sources)
      |> assign(:active_modal, nil)
      |> assign(:lql_string, @lql_string)
      |> assign(:error_message, nil)
      |> assign(:show_modal, false)
      |> clear_flash(:warning)

    {:ok, socket}
  end

  @impl true
  def handle_params(_params, _uri, socket) do
    {:noreply, socket}
  end

  @impl true
  def handle_event("fsubmit", %{"rule" => rule_params}, socket) do
    %{source: source, rules: rules} = socket.assigns

    lqlstring = rule_params["lql_string"]

    socket =
      with :ok <- ManagedBy.check_unmanaged(source),
           :ok <- check_rule_target(rule_params, source),
           source_schema <- SourceSchemas.Cache.get_source_schema_by(source_id: source.id),
           schema <- Map.get(source_schema, :bigquery_schema),
           {:ok, lql_rules} <- Lql.Parser.parse(lqlstring, schema),
           {:warnings, nil} <-
             {:warnings, Lql.Rules.get_lql_parser_warnings(lql_rules, dialect: @lql_dialect)} do
        rule_params = Map.put(rule_params, "lql_filters", lql_rules)

        case Rules.create_rule(rule_params, source) do
          {:ok, rule} ->
            socket
            |> assign(:rules, [rule | rules])
            |> put_flash(:info, "LQL source routing rule created successfully!")

          {:error, changeset} ->
            error_message = stringify_changeset_errors(changeset)
            put_flash(socket, :error, error_message)
        end
      else
        {:error, {:managed, lock}} ->
          ManagedByHelpers.put_managed_flash(socket, lock)

        {:error, error} ->
          put_flash(socket, :error, error)

        {:warnings, warning} ->
          put_flash(socket, :info, warning)
      end

    {:noreply, socket}
  end

  def handle_event("delete_rule", %{"rule_id" => rule_id}, socket) do
    source = socket.assigns.source
    rule = rule_id |> String.to_integer() |> Rules.get_rule()

    with {:rule, %{source_id: source_id}} when source_id == source.id <- {:rule, rule},
         :ok <- ManagedBy.check_unmanaged(source) do
      {:ok, _rule} = Rules.delete_rule(rule)
      source = Sources.get_by_and_preload(token: source.token) |> Sources.preload_rules()

      {:noreply,
       socket
       |> assign(:source, source)
       |> assign(:rules, source.rules)}
    else
      {:rule, _rule} ->
        {:noreply, put_flash(socket, :error, "Rule not found on this source.")}

      {:error, {:managed, lock}} ->
        {:noreply, ManagedByHelpers.put_managed_flash(socket, lock)}
    end
  end

  @spec check_rule_target(map(), Source.t()) :: :ok | {:error, String.t()}
  defp check_rule_target(%{"backend_id" => backend_id}, _source)
       when backend_id not in [nil, ""] do
    {:error, "A source rule cannot route to a backend. Add the rule on the backend page."}
  end

  defp check_rule_target(rule_params, source) do
    with {:ok, sink} <- Ecto.UUID.cast(rule_params["sink"]),
         %Source{id: sink_id} when sink_id != source.id <-
           Sources.get_by(token: sink, user_id: source.user_id) do
      :ok
    else
      _invalid -> {:error, "Choose another source of this account as the sink."}
    end
  end
end
