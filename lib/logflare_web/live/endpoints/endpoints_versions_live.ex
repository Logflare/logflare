defmodule LogflareWeb.EndpointsVersionsLive do
  @moduledoc false
  use LogflareWeb, :live_view
  use Phoenix.Component

  import Ecto.Query
  import LogflareWeb.Utils, only: [time_ago: 1]

  alias Logflare.Endpoints
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.ManagedBy
  alias Logflare.Repo
  alias LogflareWeb.Endpoints.Components
  alias LogflareWeb.Endpoints.SnapshotModalComponent

  alias PaperTrail.Version
  alias Phoenix.LiveView.AsyncResult
  alias LogflareWeb.ManagedByHelpers

  @page_size 25

  @impl true
  def render(assigns) do
    ~H"""
    <.subheader>
      <:path>
        ~/<.subheader_path_link to={~p"/endpoints"} team={@team}>endpoints</.subheader_path_link>/<.subheader_path_link to={~p"/endpoints/#{@endpoint.id}"} team={@team}>
          {@endpoint.name}
        </.subheader_path_link>/versions
      </:path>
    </.subheader>
    <section :if={ManagedBy.managed?(@endpoint)} class="mx-auto container pt-3">
      <.managed_notice resource={@endpoint} />
    </section>
    <.versions versions={@streams.versions} current_version_id={@current_version_id} load_more?={not is_nil(@next_cursor_id)} loading?={@load_more_versions.loading} animate?={@animate?}>
      <:col :let={version} class="lg:tw-col-span-1" label="Version">
        <div class="tw-flex tw-w-full tw-flex-col tw-items-start tw-gap-2 lg:tw-items-end">
          <div class="tw-px-2 tw-py-1 tw-text-sm tw-font-medium tw-text-white">
            {version_number(version)}
          </div>
          <div :if={version.id == @current_version_id}>
            <span class="tw-inline-flex tw-items-center tw-rounded-sm tw-bg-[#2155a3] tw-px-2 tw-py-1 tw-text-xs tw-font-medium tw-text-white">
              current
            </span>
          </div>
        </div>
      </:col>
      <:col :let={version} class="lg:tw-col-span-7" label="Changes">
        <div class="tw-flex tw-flex-col tw-gap-2 lg:tw-pl-2">
          <Components.change :for={change <- version_changes(version)} change={change} />
        </div>
      </:col>
      <:col :let={version} class="lg:tw-col-span-2" label="Author">
        <span class="tw-text-sm tw-font-medium tw-text-zinc-300 lg:tw-whitespace-nowrap">{version.origin || "unknown"}</span>
      </:col>
      <:col :let={version} class="lg:tw-col-span-2" label="Updated">
        <.version_updated version={version} current_version_id={@current_version_id} restorable?={!ManagedBy.managed?(@endpoint)} />
      </:col>
    </.versions>

    <.live_component
      :if={@selected_version}
      module={LogflareWeb.ModalComponent}
      id="endpoint-version-snapshot-modal"
      title={@endpoint_snapshot.description}
      return_to={LogflareWeb.Utils.with_team_param(~p"/endpoints/#{@endpoint.id}/versions", @team)}
      component={SnapshotModalComponent}
      is_template?={false}
      opts={
        %{
          id: "endpoint-version-snapshot-content",
          version: @selected_version,
          snapshot: @endpoint_snapshot
        }
      }
    />
    """
  end

  attr :versions, :any, required: true
  attr :current_version_id, :integer, default: nil
  attr :load_more?, :boolean, default: false
  attr :loading?, :boolean, default: false
  attr :animate?, :boolean, default: false

  slot :col do
    attr :label, :string
    attr :class, :string
  end

  def versions(assigns) do
    ~H"""
    <section class="mx-auto container pt-3 tw-flex tw-flex-col tw-gap-5 ">
      <div class="tw-hidden lg:tw-grid tw-grid-cols-12 tw-px-4 tw-text-left tw-text-sm tw-font-semibold tw-text-zinc-400">
        <div :for={col <- @col} class={["first:tw-text-center tw-px-4 tw-py-2", col[:class]]}>{col.label}</div>
      </div>

      <div class="tw-flex tw-flex-col tw-gap-3" id="endpoint-versions" phx-update="stream">
        <div id="versions-empty" class="tw-hidden only:tw-flex tw-min-h-[12rem] tw-w-full tw-items-center tw-justify-center tw-rounded-lg tw-border tw-border-zinc-800 tw-bg-dashboard-grey tw-p-4 tw-text-center">
          <p class="tw-mb-0 tw-text-zinc-400">
            No versions recorded for this endpoint.
          </p>
        </div>
        <div
          :for={{dom_id, version} <- @versions}
          id={dom_id}
          phx-mounted={maybe_slide_in(@animate? && version.id == @current_version_id)}
          class="tw-relative tw-z-0 tw-block tw-rounded tw-border tw-border-zinc-900 tw-bg-dashboard-grey tw-no-underline hover:tw-border-zinc-700 hover:tw-bg-[#232323] focus-within:tw-z-30 focus-within:tw-outline-none focus-within:tw-ring-2 focus-within:tw-ring-[#2155a3] lg:tw-grid tw-grid-cols-12"
        >
          <button type="button" class="tw-absolute tw-inset-0 tw-z-10 tw-w-full tw-border-0 tw-bg-transparent tw-p-0" phx-click="show-version" phx-value-version-number={version_number(version)}>
            <span class="tw-sr-only">Show version {version_number(version)}</span>
          </button>
          <div :for={col <- @col} class={["tw-pointer-events-none tw-relative tw-z-20 tw-px-4 tw-py-2", col[:class]]}>
            <div class="tw-mb-2 lg:tw-hidden tw-text-sm tw-font-semibold tw-text-zinc-400">
              {col.label}
            </div>
            <div class="tw-flex tw-gap-2 lg:tw-pt-1">
              {render_slot(col, version)}
            </div>
          </div>
        </div>
      </div>

      <div :if={@load_more?} class="tw-flex tw-justify-center">
        <button type="button" phx-click="load-more" class="btn btn-primary" disabled={@loading?}>
          {if @loading?, do: "Loading...", else: "Load more"}
        </button>
      </div>
    </section>
    """
  end

  defp maybe_slide_in(true),
    do: JS.transition({"tw-transition-transform", "tw-translate-x-full", "tw-translate-none"})

  defp maybe_slide_in(_), do: false

  attr :version, Version, required: true
  attr :current_version_id, :integer, default: nil
  attr :restorable?, :boolean, default: true

  def version_updated(assigns) do
    ~H"""
    <div class="tw-flex tw-flex-col tw-gap-0.5">
      <span class="tw-text-sm tw-font-medium tw-text-zinc-200 tw-tabular-nums">
        {Calendar.strftime(@version.inserted_at, "%Y-%m-%d %H:%M:%S UTC")}
      </span>
      <div class="tw-flex tw-w-full tw-items-center tw-gap-2 -tw-mr-6">
        <span :if={relative_time_ago(@version.inserted_at)} class="tw-text-xs tw-text-zinc-500 ">
          {relative_time_ago(@version.inserted_at)}
        </span>
        <div :if={@restorable? and @version.id != @current_version_id} class="tw-pointer-events-auto tw-ml-auto tw-shrink-0 -tw-mr-6">
          <.version_actions version={@version} />
        </div>
      </div>
    </div>
    """
  end

  attr :version, Version, required: true

  def version_actions(assigns) do
    ~H"""
    <.button_dropdown id={"endpoint-version-actions-#{@version.id}"} button_class="btn btn-link" placement="below" pin="right">
      <span class="tw-sr-only">Version actions</span>
      <i class="fas fa-ellipsis-h" aria-hidden="true"></i>
      <:menu_item>
        <.button_dropdown_menu_button phx-click={restore_version()} phx-value-version-number={version_number(@version)}>
          Restore
        </.button_dropdown_menu_button>
      </:menu_item>
    </.button_dropdown>
    """
  end

  defp restore_version, do: JS.push("restore-version") |> JS.dispatch("click", to: "body")

  @impl true
  def mount(%{"id" => endpoint_id} = params, _session, socket) do
    user = socket.assigns.team_user || socket.assigns.user

    socket =
      case Endpoints.get_endpoint_query_by_user_access(user, endpoint_id) do
        nil ->
          redirect(socket, to: ~p"/endpoints")

        endpoint ->
          socket
          |> assign(:animate?, false)
          |> assign(:endpoint, endpoint)
          |> assign(:selected_version, nil)
          |> maybe_assign_team_context(params, endpoint)
          |> assign_versions(endpoint)
      end

    {:ok, socket}
  end

  @impl true
  def handle_params(%{"version_number" => version_number}, _uri, socket) do
    endpoint = socket.assigns.endpoint

    socket =
      Repo.with_replica(fn ->
        with {version_number, ""} <- Integer.parse(version_number),
             selected_version when is_struct(selected_version) <-
               Endpoints.get_endpoint_query_version(endpoint.id, version_number),
             {:ok, endpoint_snapshot} <-
               Endpoints.get_endpoint_query_at_version(endpoint, version_number) do
          socket
          |> assign(:selected_version, selected_version)
          |> assign(:endpoint_snapshot, endpoint_snapshot)
        else
          {:error, message} when is_binary(message) -> put_flash(socket, :error, message)
          _ -> socket
        end
      end)

    {:noreply, socket}
  end

  def handle_params(_params, _uri, socket) do
    {:noreply, assign(socket, :selected_version, nil)}
  end

  @impl true
  def handle_event("load-more", _params, %{assigns: %{next_cursor_id: nil}} = socket) do
    {:noreply, socket}
  end

  def handle_event(
        "load-more",
        _params,
        %{assigns: %{load_more_versions: %AsyncResult{loading: loading}}} = socket
      )
      when not is_nil(loading) do
    {:noreply, socket}
  end

  def handle_event("load-more", _params, socket) do
    %{endpoint: %{id: endpoint_id}, next_cursor_id: after_version_id} = socket.assigns

    {:noreply,
     socket
     |> assign(:load_more_versions, AsyncResult.loading())
     |> start_async(:load_more_versions, fn ->
       fetch_page(endpoint_id, after_version_id)
     end)}
  end

  def handle_event("show-version", %{"version-number" => version_number}, socket) do
    endpoint = socket.assigns.endpoint

    {:noreply,
     push_patch(socket,
       to:
         LogflareWeb.Utils.with_team_param(
           ~p"/endpoints/#{endpoint.id}/versions?#{%{version_number: version_number}}",
           socket.assigns[:team]
         )
     )}
  end

  def handle_event("restore-version", %{"version-number" => version_number}, socket) do
    endpoint = socket.assigns.endpoint
    user = socket.assigns.team_user || socket.assigns.user

    with :ok <- ManagedBy.check_unmanaged(endpoint),
         {version_number, ""} <- Integer.parse(version_number) do
      socket =
        socket
        |> start_async(:version_restored, fn ->
          Endpoints.restore_query_version(user, endpoint, version_number, user,
            guard_managed: true
          )
        end)

      {:noreply, socket}
    else
      {:error, {:managed, lock}} ->
        {:noreply, ManagedByHelpers.put_managed_flash(socket, lock)}

      _ ->
        handle_async(:version_restored, {:error, :invalid_version_number}, socket)
    end
  end

  @impl true
  def handle_async(:version_restored, {:ok, {:ok, endpoint, original_version_number}}, socket) do
    socket =
      socket
      |> assign(:endpoint, endpoint)
      |> assign(:animate?, true)
      |> assign_versions(endpoint, replica?: false)

    {:noreply,
     put_flash(
       socket,
       :info,
       "Restored endpoint version #{original_version_number} as new version #{socket.assigns.current_version_number}."
     )}
  end

  def handle_async(
        :version_restored,
        {:ok, {:error, {:saved, endpoint, :cache_invalidation_failed}}},
        socket
      ) do
    {:noreply,
     socket
     |> assign(:endpoint, endpoint)
     |> assign_versions(endpoint, replica?: false)
     |> put_flash(:error, "Version restored, but cached results could not be invalidated.")}
  end

  def handle_async(:version_restored, {:ok, {:error, {:managed, lock}}}, socket) do
    {:noreply,
     socket
     |> assign(:endpoint, Map.merge(socket.assigns.endpoint, lock))
     |> ManagedByHelpers.put_managed_flash(lock)}
  end

  def handle_async(:version_restored, _, socket) do
    {:noreply,
     socket
     |> put_flash(:error, "Unable to restore endpoint version.")}
  end

  def handle_async(:load_more_versions, {:ok, {versions, next_cursor_id}}, socket) do
    {:noreply,
     socket
     |> assign(:next_cursor_id, next_cursor_id)
     |> assign(:load_more_versions, AsyncResult.ok(nil))
     |> stream(:versions, versions)}
  end

  def handle_async(:load_more_versions, {:exit, reason}, socket) do
    {:noreply,
     socket
     |> assign(
       :load_more_versions,
       AsyncResult.failed(socket.assigns.load_more_versions, {:exit, reason})
     )
     |> put_flash(:error, "Unable to load more versions.")}
  end

  @spec fetch_page(integer(), integer() | nil, keyword()) :: {[Version.t()], integer() | nil}
  defp fetch_page(endpoint_id, after_version_id, opts \\ []) do
    fetched_versions = fetch_versions(endpoint_id, after_version_id, opts)

    {Enum.take(fetched_versions, @page_size), next_cursor_id(fetched_versions)}
  end

  @spec fetch_versions(integer(), integer() | nil, keyword()) :: [Version.t()]
  defp fetch_versions(endpoint_id, after_version_id, opts) do
    query = fn ->
      Version
      |> where(
        [version],
        version.item_type == "EndpointQuery" and version.item_id == ^endpoint_id
      )
      |> where([version], fragment("COALESCE(?->>'kind', '')", version.meta) != "endpoint_policy")
      |> maybe_filter_after_version(after_version_id)
      |> order_by([version], desc: version.id)
      |> limit(^(@page_size + 1))
      |> Repo.all()
    end

    Repo.with_read(query, Keyword.get(opts, :replica?, true))
  end

  @spec assign_versions(Phoenix.LiveView.Socket.t(), EndpointQuery.t(), keyword()) ::
          Phoenix.LiveView.Socket.t()
  defp assign_versions(socket, %EndpointQuery{id: endpoint_id}, opts \\ []) do
    {versions, next_cursor_id} = fetch_page(endpoint_id, nil, opts)

    socket
    |> assign(:current_version_id, current_version_id(versions))
    |> assign(:current_version_number, current_version_number(versions))
    |> assign(:next_cursor_id, next_cursor_id)
    |> assign(:load_more_versions, AsyncResult.ok(nil))
    |> stream(:versions, versions, reset: true)
  end

  @spec maybe_filter_after_version(Ecto.Queryable.t(), integer() | nil) :: Ecto.Query.t()
  defp maybe_filter_after_version(query, nil), do: query

  defp maybe_filter_after_version(query, after_version_id) do
    where(query, [version], version.id < ^after_version_id)
  end

  @spec current_version_id([Version.t()]) :: integer() | nil
  defp current_version_id([%Version{id: version_id} | _]), do: version_id
  defp current_version_id(_versions), do: nil

  @spec current_version_number([Version.t()]) :: integer() | nil
  defp current_version_number([%Version{} = version | _]), do: version_number(version)
  defp current_version_number(_versions), do: nil

  @spec next_cursor_id([Version.t()]) :: integer() | nil
  defp next_cursor_id(versions) do
    if length(versions) > @page_size do
      case Enum.at(versions, @page_size - 1) do
        %Version{id: version_id} -> version_id
        _ -> nil
      end
    else
      nil
    end
  end

  @spec version_changes(Version.t()) :: [map()]
  defp version_changes(version) do
    version
    |> Map.get(:item_changes)
    |> Enum.map(fn
      {"query" = field, _value} ->
        %{
          field: field,
          query_diff: version_query_diff(version)
        }

      {field, value} ->
        %{
          field: field,
          value: value
        }
    end)
  end

  defp version_query_diff(%Version{meta: meta}) when is_map(meta) do
    case Map.get(meta, "query_diff") do
      query_diff when is_list(query_diff) -> Enum.map(query_diff, &normalize_query_diff_segment/1)
      _ -> []
    end
  end

  defp version_query_diff(_version), do: []

  @spec relative_time_ago(DateTime.t() | NaiveDateTime.t()) :: String.t() | nil
  defp relative_time_ago(datetime) do
    relative = time_ago(datetime)

    if relative == Calendar.strftime(datetime, "%Y-%m-%d") do
      nil
    else
      relative
    end
  end

  defp query_diff_class("eq"), do: "tw-text-zinc-500"
  defp query_diff_class("del"), do: "tw-bg-red-950/40 tw-text-red-300 tw-line-through"
  defp query_diff_class("ins"), do: "tw-bg-emerald-950/40 tw-font-bold tw-text-emerald-400 px-1"
  defp query_diff_class(_type), do: "tw-text-zinc-500"

  defp normalize_query_diff_segment(%{"type" => type, "value" => value}),
    do: %{value: value, class: query_diff_class(type)}

  defp version_number(%Version{meta: %{"version_number" => version_number}}), do: version_number
  defp version_number(_version), do: nil

  defp maybe_assign_team_context(socket, %{"t" => _team_id}, _endpoint), do: socket

  defp maybe_assign_team_context(socket, _params, endpoint) do
    LogflareWeb.AuthLive.assign_context_by_resource(socket, endpoint, socket.assigns.user.email)
  end
end
