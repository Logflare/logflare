defmodule LogflareWeb.SearchLive.SavedSearchesModalComponent do
  @moduledoc """
  Renders the saved searches modal content for logs search.

  Set `edit-search-id` to the ID of a saved search. The modal shows that search
  first and opens a form to edit its name and description.
  """
  use LogflareWeb, :live_component

  import Logflare.Utils.Guards, only: [is_db_id: 1]

  alias Logflare.SavedSearch
  alias Logflare.SavedSearches
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.User
  alias LogflareWeb.ItemListComponents
  alias Phoenix.LiveView.AsyncResult
  alias Phoenix.LiveView.JS

  @spec update(map(), Phoenix.LiveView.Socket.t()) :: {:ok, Phoenix.LiveView.Socket.t()}
  def update(%{user: user} = assigns, socket) do
    source_id = accessible_source_id(assigns, String.to_integer(assigns.params["source-id"]))
    initial_edit_id = assigns.params["edit-search-id"]
    context = {source_id, user, initial_edit_id}

    socket =
      socket
      |> assign(source_id: source_id)
      |> assign(user: assigns.user, team_user: assigns[:team_user])
      |> assign(team: assigns[:team])

    socket =
      if socket.assigns[:loaded_context] == context do
        socket
      else
        socket
        |> assign(loaded_context: context, name_form: nil, initial_edit_id: initial_edit_id)
        |> assign_saved_searches()
      end

    {:ok, socket}
  end

  @spec handle_event(String.t(), map(), Phoenix.LiveView.Socket.t()) ::
          {:noreply, Phoenix.LiveView.Socket.t()}
  def handle_event("edit_name", %{"id" => saved_search_id}, socket) do
    {:noreply,
     assign(socket,
       name_form: name_form(socket.assigns.saved_searches.result || [], saved_search_id),
       initial_edit_id: nil
     )}
  end

  def handle_event(
        "update_saved_search",
        %{"saved_search" => %{"saved_by_user" => saved_by_user} = params} = event,
        socket
      )
      when saved_by_user in [false, "false"] do
    params = Map.merge(params, %{"name" => nil, "description" => nil, "favorite" => false})
    update_saved_search(%{event | "saved_search" => params}, socket)
  end

  def handle_event("update_saved_search", params, socket) do
    update_saved_search(params, socket)
  end

  def handle_event("cancel_rename", _params, socket) do
    {:noreply, assign(socket, name_form: nil, initial_edit_id: nil)}
  end

  @spec update_saved_search(map(), Phoenix.LiveView.Socket.t()) ::
          {:noreply, Phoenix.LiveView.Socket.t()}
  defp update_saved_search(
         %{"id" => saved_search_id, "saved_search" => params},
         socket
       ) do
    %{user: user, team_user: team_user, source_id: source_id} = socket.assigns
    params = Map.take(params, ["name", "description", "favorite", "saved_by_user"])

    socket =
      with %SavedSearch{source_id: ^source_id} = saved_search <-
             fetch_saved_search(user, saved_search_id),
           true <- Sources.get_by_user_access(team_user || user, source_id) |> is_struct(),
           {:ok, updated} <- SavedSearches.update(saved_search, params) do
        saved_searches = SavedSearches.list_by_sources([source_id])
        send(self(), {:saved_searches_updated, source_id, saved_searches})

        message =
          if updated.saved_by_user, do: "Saved search updated", else: "Saved search deleted"

        send(self(), {:set_flash, {:info, message}})

        socket
        |> assign(:saved_searches, AsyncResult.ok(saved_searches))
        |> assign(:name_form, nil)
        |> assign(:initial_edit_id, nil)
      else
        {:error, %Ecto.Changeset{} = changeset} ->
          assign(socket, :name_form, to_form(changeset))

        nil ->
          send(self(), {:set_flash, {:error, "Saved search not found"}})
          socket

        %SavedSearch{} ->
          send(
            self(),
            {:set_flash, {:error, "You don't have permission to update this saved search"}}
          )

          socket
      end

    {:noreply, socket}
  end

  @spec render(map()) :: Phoenix.LiveView.Rendered.t()
  def render(assigns) do
    assigns =
      assigns
      |> assign_new(:team, fn -> nil end)

    ~H"""
    <div id="saved-searches-modal">
      <div class="tw-px-4">
        <p class="container tw-text-sm tw-text-gray-400 tw-mb-3">
          Star a saved search to add it to the dashboard.
        </p>
      </div>
      <.async_result :let={saved_searches} assign={@saved_searches}>
        <:loading>{live_react_component("Components.Loader", %{}, id: "shared-loader")}</:loading>
        <:failed :let={_failure}>
          <div class="tw-flex tw-items-center tw-justify-center tw-min-h-[320px] tw-w-full tw-text-center tw-text-gray-500 tw-text-sm">
            Failed to load saved searches
          </div>
        </:failed>
        <.saved_searches_list saved_searches={saved_searches} source_id={@source_id} team={@team} myself={@myself} name_form={@name_form} initial_edit_id={@initial_edit_id} />
      </.async_result>
    </div>
    """
  end

  attr :saved_searches, :list, required: true
  attr :source_id, :any, required: true
  attr :team, :any, default: nil
  attr :myself, :any, required: true
  attr :name_form, :any, required: true
  attr :initial_edit_id, :any, required: true

  defp saved_searches_list(assigns) do
    assigns =
      assigns
      |> assign(
        saved_searches:
          Enum.sort_by(assigns.saved_searches, &(to_string(&1.id) != assigns.initial_edit_id)),
        name_form:
          assigns.name_form || name_form(assigns.saved_searches, assigns.initial_edit_id),
        action_button_class:
          "tw-flex tw-items-center tw-justify-center tw-gap-1.5 tw-h-9 tw-p-0 tw-m-0 tw-text-sm tw-text-gray-400 hover:tw-text-white tw-bg-transparent tw-border-0 sm:tw-w-5 sm:tw-h-5 sm:[&>span]:tw-hidden"
      )

    ~H"""
    <ItemListComponents.item_list id="saved-searches-list" items={@saved_searches} class="tw-max-h-[70vh] tw-overflow-y-auto" row_class="tw-group/saved-search tw-relative tw-py-3 hover:tw-bg-[#303030]" row_id={&"saved-search-#{&1.id}"}>
      <:empty>
        <div id="saved-searches-empty" class="tw-flex tw-flex-col tw-items-center tw-justify-center tw-gap-2 tw-min-h-[320px] tw-w-full tw-px-4 tw-text-center tw-text-gray-400 tw-text-sm">
          <p class="tw-m-0">No saved searches yet.</p>
          <p class="tw-m-0">Save a query from the Search page to find it here.</p>
          <.link href="https://docs.logflare.app/concepts/ingestion/#query-saving" target="_blank" rel="noopener noreferrer">
            Query saving documentation
          </.link>
        </div>
      </:empty>
      <:item :let={saved_search}>
        <div class="tw-px-4">
          <div class="container tw-grid tw-grid-cols-[auto_minmax(0,1fr)] sm:tw-grid-cols-[auto_minmax(0,1fr)_auto] tw-items-start">
            <span
              id={"favorite-saved-search-tooltip-#{saved_search.id}"}
              phx-hook="Tooltip"
              data-toggle={if !named?(saved_search), do: "tooltip"}
              data-original-title={if !named?(saved_search), do: "Add a title before favouriting this search."}
              data-placement="top"
              tabindex={if !named?(saved_search), do: "0"}
              class="tw-relative tw-z-20 tw-inline-flex tw-mr-3 tw-shrink-0"
            >
              <button
                id={"favorite-saved-search-#{saved_search.id}"}
                type="button"
                disabled={!named?(saved_search)}
                phx-click={JS.push("update_saved_search", value: %{saved_search: %{favorite: !saved_search.favorite}})}
                phx-value-id={saved_search.id}
                phx-target={@myself}
                aria-pressed={to_string(saved_search.favorite)}
                aria-label={if saved_search.favorite, do: "Unstar saved search", else: "Star saved search"}
                class="tw-text-sm tw-text-yellow-200 tw-bg-transparent tw-border-none tw-p-0 disabled:tw-opacity-40 disabled:tw-pointer-events-none"
              >
                <i class={[if(saved_search.favorite, do: "fas", else: "far"), "fa-star"]} aria-hidden="true"></i>
              </button>
            </span>
            <.saved_search_name saved_search={saved_search} name_form={@name_form} source_id={@source_id} team={@team} myself={@myself} />
            <div
              id={"saved-search-actions-#{saved_search.id}"}
              class="tw-relative tw-z-20 tw-col-start-2 tw-flex tw-flex-wrap tw-gap-4 tw-mt-3 sm:tw-col-start-auto sm:tw-flex-col sm:tw-gap-2.5 sm:tw-mt-0 sm:tw-ml-3 sm:[@media(hover:hover)_and_(pointer:fine)]:tw-opacity-0 group-hover/saved-search:tw-opacity-100 group-focus-within/saved-search:tw-opacity-100"
            >
              <.clipboard_button id={"copy-saved-search-#{saved_search.id}"} phx-hook="Tooltip" text={saved_search.querystring} label="Copy" title="Copy query" aria-label="Copy search query" placement="left" class={@action_button_class} />
              <button
                id={"edit-saved-search-name-#{saved_search.id}"}
                phx-hook="Tooltip"
                type="button"
                phx-click="edit_name"
                phx-target={@myself}
                phx-value-id={saved_search.id}
                aria-label="Edit saved search"
                data-toggle="tooltip"
                data-original-title="Edit saved search"
                data-placement="left"
                class={@action_button_class}
              >
                <i class="fa fa-pencil-alt" aria-hidden="true"></i>
                <span>Edit</span>
              </button>
            </div>
          </div>
        </div>
      </:item>
    </ItemListComponents.item_list>
    """
  end

  attr :saved_search, :map, required: true
  attr :name_form, :any, required: true
  attr :source_id, :any, required: true
  attr :team, :any, default: nil
  attr :myself, :any, required: true

  @spec saved_search_name(map()) :: Phoenix.LiveView.Rendered.t()
  defp saved_search_name(%{name_form: %{data: %{id: id}}, saved_search: %{id: id}} = assigns) do
    ~H"""
    <div class="tw-flex tw-flex-col tw-min-w-0 tw-flex-1">
      <.form for={@name_form} id={"rename-saved-search-#{@saved_search.id}"} phx-submit={JS.push("update_saved_search", value: %{id: @saved_search.id})} phx-target={@myself} phx-keydown="cancel_rename" phx-key="escape">
        <label for={"saved-search-name-#{@saved_search.id}"} class="tw-text-sm tw-mb-1">Name</label>
        {text_input(@name_form, :name,
          id: "saved-search-name-#{@saved_search.id}",
          class: "form-control form-control-sm tw-min-w-0 tw-text-sm",
          maxlength: 255,
          "phx-mounted": JS.focus()
        )}
        {error_tag(@name_form, :name)}
        <label for={"saved-search-description-#{@saved_search.id}"} class="tw-text-sm tw-mt-2 tw-mb-1">Description</label>
        {textarea(@name_form, :description,
          id: "saved-search-description-#{@saved_search.id}",
          class: "form-control form-control-sm tw-text-sm",
          rows: 2
        )}
        {error_tag(@name_form, :description)}
        <.saved_search_query querystring={@saved_search.querystring} />
        <div class="tw-flex tw-gap-2 tw-mt-2">
          <.button variant="primary" type="submit" id={"save-saved-search-name-#{@saved_search.id}"} class="btn-sm tw-mr-0" phx-disable-with="Saving…">Save</.button>
          <.button variant="outline-secondary" id={"cancel-saved-search-name-#{@saved_search.id}"} phx-click="cancel_rename" phx-target={@myself} class="btn-sm tw-mr-0">Cancel</.button>
          <.button
            variant="outline-danger"
            id={"delete-saved-search-#{@saved_search.id}"}
            phx-click={JS.add_class("tw-hidden", to: "#saved-search-#{@saved_search.id}") |> JS.push("update_saved_search", target: @myself, value: %{saved_search: %{saved_by_user: false}})}
            phx-value-id={@saved_search.id}
            data-confirm="Delete saved search?"
            aria-label="Delete saved search"
            class="btn-sm tw-ml-auto tw-mr-0"
          >
            Delete
          </.button>
        </div>
      </.form>
    </div>
    """
  end

  defp saved_search_name(assigns) do
    ~H"""
    <div class="tw-min-w-0 tw-flex-1">
      <.link
        id={"run-saved-search-#{@saved_search.id}"}
        patch={
          LogflareWeb.Utils.with_team_param(
            ~p"/sources/#{@source_id}/search?#{%{querystring: @saved_search.querystring, tailing?: @saved_search.tailing}}",
            @team
          )
        }
        class="stretched-link tw-block tw-cursor-pointer tw-text-white tw-text-sm hover:tw-no-underline focus-visible:tw-outline focus-visible:tw-outline-2 focus-visible:tw-outline-offset-2"
      >
        <span class="tw-block tw-truncate tw-text-base">{display_name(@saved_search)}</span>
        <p :if={@saved_search.description not in [nil, ""]} id={"saved-search-description-#{@saved_search.id}"} class="tw-text-sm tw-truncate tw-mt-2 tw-mb-0">{@saved_search.description}</p>
        <.saved_search_query querystring={@saved_search.querystring} />
      </.link>
    </div>
    """
  end

  attr :querystring, :string, required: true

  defp saved_search_query(assigns) do
    ~H"""
    <code class="tw-block tw-mt-2 tw-font-mono tw-text-sm tw-text-gray-400 tw-whitespace-pre-wrap tw-break-words">{@querystring}</code>
    """
  end

  @spec fetch_saved_search(User.t(), term()) :: SavedSearch.t() | nil
  defp fetch_saved_search(user, saved_search_id) when is_binary(saved_search_id) do
    case Integer.parse(saved_search_id) do
      {id, ""} when is_db_id(id) -> SavedSearches.get_by_user(user, id)
      _invalid -> nil
    end
  end

  defp fetch_saved_search(user, saved_search_id) when is_db_id(saved_search_id) do
    SavedSearches.get_by_user(user, saved_search_id)
  end

  defp fetch_saved_search(_user, _saved_search_id), do: nil

  @spec accessible_source_id(map(), integer()) :: integer() | nil
  defp accessible_source_id(%{user: %User{admin: true}}, source_id), do: source_id

  defp accessible_source_id(assigns, source_id) do
    with %Source{id: id} <-
           Sources.get_by_user_access(assigns[:team_user] || assigns.user, source_id),
         do: id
  end

  @spec display_name(SavedSearch.t()) :: String.t()
  def display_name(%SavedSearch{name: name}), do: name || "untitled"

  @spec named?(SavedSearch.t()) :: boolean()
  defp named?(%SavedSearch{name: name}) do
    is_binary(name) and String.trim(name) != ""
  end

  @spec name_form([SavedSearch.t()], String.t() | nil) :: Phoenix.HTML.Form.t() | nil
  defp name_form(saved_searches, id) do
    case Enum.find(saved_searches, &(to_string(&1.id) == id)) do
      nil -> nil
      saved_search -> to_form(SavedSearch.changeset(saved_search))
    end
  end

  @spec assign_saved_searches(Phoenix.LiveView.Socket.t()) :: Phoenix.LiveView.Socket.t()
  defp assign_saved_searches(socket) do
    %{source_id: source_id, initial_edit_id: initial_edit_id} = socket.assigns
    context = if initial_edit_id, do: SavedSearches, else: SavedSearches.Cache

    assign_async(
      socket,
      :saved_searches,
      fn ->
        saved_searches = if source_id, do: context.list_by_sources([source_id]), else: []
        {:ok, %{saved_searches: saved_searches}}
      end,
      reset: true
    )
  end

  @spec cached_saved_searches(integer() | nil) :: [SavedSearch.t()]
  defp cached_saved_searches(nil), do: []

  defp cached_saved_searches(source_id),
    do: SavedSearches.Cache.list_saved_searches_by_source(source_id)
end
