defmodule LogflareWeb.SearchLive.SavedSearchesModalComponent do
  @moduledoc """
  Renders the saved searches modal content for logs search.
  """
  use LogflareWeb, :live_component

  import Logflare.Utils.Guards, only: [is_db_id: 1]

  alias Logflare.SavedSearch
  alias Logflare.SavedSearches
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.Teams.TeamContext
  alias Phoenix.LiveView.AsyncResult
  alias Phoenix.LiveView.JS

  @spec update(map(), Phoenix.LiveView.Socket.t()) :: {:ok, Phoenix.LiveView.Socket.t()}
  def update(assigns, socket) do
    source_id = accessible_source_id(assigns, String.to_integer(assigns.params["source-id"]))
    source_changed? = source_id != socket.assigns[:source_id]

    socket =
      socket
      |> assign(source_id: source_id)
      |> assign(user: assigns.user, team_user: assigns[:team_user])

    {:ok, assign_saved_searches(socket, source_changed?)}
  end

  @spec handle_event(String.t(), map(), Phoenix.LiveView.Socket.t()) ::
          {:noreply, Phoenix.LiveView.Socket.t()}
  def handle_event("delete_saved_search", %{"id" => saved_search_id}, socket) do
    %{user: user, team_user: team_user, source_id: source_id} = socket.assigns

    socket =
      with %SavedSearch{} = saved_search <- fetch_saved_search(saved_search_id),
           true <-
             Sources.get_by_user_access(team_user || user, saved_search.source_id) |> is_struct(),
           {:ok, _response} <- SavedSearches.delete_by_user(saved_search) do
        send(self(), {:set_flash, {:info, "Saved search deleted"}})

        updated_searches =
          source_id
          |> list_saved_searches()
          |> AsyncResult.ok()

        assign(socket, :saved_searches, updated_searches)
      else
        nil ->
          send(self(), {:set_flash, {:error, "Saved search not found"}})
          socket

        false ->
          send(
            self(),
            {:set_flash, {:error, "You don't have permission to delete this saved search"}}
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
      <.async_result :let={saved_searches} assign={@saved_searches}>
        <:loading>{live_react_component("Components.Loader", %{}, id: "shared-loader")}</:loading>
        <:failed :let={_failure}>
          <div class="tw-flex tw-items-center tw-justify-center tw-min-h-[320px] tw-w-full tw-text-center tw-text-gray-500 tw-text-sm">
            Failed to load saved searches
          </div>
        </:failed>
        <.saved_searches_empty :if={Enum.empty?(saved_searches)} />
        <.saved_searches_list :if={Enum.any?(saved_searches)} saved_searches={saved_searches} source_id={@source_id} team={@team} myself={@myself} />
      </.async_result>
    </div>
    """
  end

  attr :saved_searches, :list, required: true
  attr :source_id, :any, required: true
  attr :team, :any, default: nil
  attr :myself, :any, required: true

  defp saved_searches_list(assigns) do
    ~H"""
    <div class="tw-max-h-[70vh] tw-overflow-y-auto tw-pr-2">
      <ul class="list-unstyled tw-mb-0" id="saved-searches-list">
        <li :for={saved_search <- @saved_searches} id={"saved-search-#{saved_search.id}"} class="tw-flex tw-items-center tw-justify-between tw-py-2">
          <.link
            patch={
              LogflareWeb.Utils.with_team_param(
                ~p"/sources/#{@source_id}/search?#{%{querystring: saved_search.querystring, tailing?: saved_search.tailing}}",
                @team
              )
            }
            class="tw-text-white tw-text-sm"
          >
            {saved_search.querystring}
          </.link>
          <button
            type="button"
            phx-click={JS.add_class("tw-hidden", to: "#saved-search-#{saved_search.id}") |> JS.push("delete_saved_search", target: @myself)}
            phx-value-id={saved_search.id}
            phx-target={@myself}
            phx-confirm="Delete saved search?"
            class="tw-text-xs tw-ml-2 tw-text-white tw-bg-transparent tw-border-none"
          >
            <i class="fa fa-trash"></i>
          </button>
        </li>
      </ul>
    </div>
    """
  end

  defp saved_searches_empty(assigns) do
    ~H"""
    <div id="saved-searches-empty" class="tw-flex tw-items-center tw-justify-center tw-min-h-[320px] tw-w-full tw-text-center tw-text-gray-500 tw-text-sm">
      no saved searches
    </div>
    """
  end

  @spec fetch_saved_search(term()) :: SavedSearch.t() | nil
  defp fetch_saved_search(saved_search_id) when is_binary(saved_search_id) do
    case Integer.parse(saved_search_id) do
      {id, ""} when is_db_id(id) -> SavedSearches.get(id)
      _invalid -> nil
    end
  end

  defp fetch_saved_search(saved_search_id) when is_db_id(saved_search_id) do
    SavedSearches.get(saved_search_id)
  end

  defp fetch_saved_search(_saved_search_id), do: nil

  @spec accessible_source_id(map(), integer()) :: integer() | nil
  defp accessible_source_id(assigns, source_id) do
    accessible_source_id(assigns, source_id, TeamContext.acting_admin?(assigns))
  end

  @spec accessible_source_id(map(), integer(), boolean()) :: integer() | nil
  defp accessible_source_id(_assigns, source_id, true), do: source_id

  defp accessible_source_id(assigns, source_id, false) do
    with %Source{id: id} <-
           Sources.get_by_user_access(TeamContext.effective_user(assigns), source_id),
         do: id
  end

  @spec list_saved_searches(integer() | nil) :: [SavedSearch.t()]
  defp list_saved_searches(nil), do: []
  defp list_saved_searches(source_id), do: SavedSearches.list_saved_searches_by_source(source_id)

  @spec assign_saved_searches(Phoenix.LiveView.Socket.t(), boolean()) ::
          Phoenix.LiveView.Socket.t()
  defp assign_saved_searches(socket, source_changed?) do
    source_id = socket.assigns.source_id

    assign_async(
      socket,
      :saved_searches,
      fn -> {:ok, %{saved_searches: cached_saved_searches(source_id)}} end,
      reset: source_changed?
    )
  end

  @spec cached_saved_searches(integer() | nil) :: [SavedSearch.t()]
  defp cached_saved_searches(nil), do: []

  defp cached_saved_searches(source_id),
    do: SavedSearches.Cache.list_saved_searches_by_source(source_id)
end
