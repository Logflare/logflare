defmodule LogflareWeb.ModalLiveHelpers do
  @moduledoc """
  Modal helpers to be imported where modals may be called
  """
  use Phoenix.Component

  import Logflare.Utils.Guards, only: [is_db_id: 1, is_non_empty_binary: 1]

  alias LogflareWeb.DashboardLive
  alias LogflareWeb.Search.LogEventViewerComponent
  alias LogflareWeb.Search.QueryDebugComponent
  alias LogflareWeb.SearchLive.EventContextComponent
  alias LogflareWeb.SearchLive.SavedSearchesModalComponent
  alias LogflareWeb.SharedView
  alias LogflareWeb.Source.SearchLV
  alias LogflareWeb.SourceBqSchemaComponent
  alias LogflareWeb.Sources.RulesLive
  alias Phoenix.LiveView.JS

  @modal_live_views [SearchLV, DashboardLive, RulesLive]
  @log_event_modals [LogEventViewerComponent, EventContextComponent]
  @first_log_event_timestamp_us DateTime.to_unix(~U[0000-01-02 00:00:00.000000Z], :microsecond)
  @last_log_event_timestamp_us DateTime.to_unix(~U[9999-12-30 23:59:59.999999Z], :microsecond)

  @typep modals :: %{{module() | String.t(), module() | nil} => [String.t()]}

  defmacro __using__(_context) do
    quote do
      def handle_info(:hide_modal, socket) do
        {:noreply, assign(socket, :show_modal, false)}
      end

      def handle_event("show_live_modal", params, socket) do
        case LogflareWeb.ModalLiveHelpers.fetch_modal(params, socket.view) do
          {:ok, modal} -> {:noreply, assign(socket, show_modal: true, modal: modal)}
          :error -> {:noreply, socket}
        end
      end
    end
  end

  @doc false
  @spec fetch_modal(map(), module()) :: {:ok, map()} | :error
  def fetch_modal(
        %{"type" => type, "module-or-template" => name, "id" => id, "title" => title} = params,
        live_view
      )
      when is_non_empty_binary(id) and is_non_empty_binary(title) do
    with {:ok, module_or_template, view} <-
           fetch_modal_body(modals(live_view), type, name, params["view"], id),
         :ok <- validate_params(module_or_template, params) do
      {:ok,
       %{
         body: %{
           module_or_template: module_or_template,
           view: view,
           title: title,
           id: id,
           close: binary_or_nil(params["close"]),
           return_to: nil
         },
         params: params
       }}
    end
  end

  def fetch_modal(_params, _live_view), do: :error

  def live_modal(template, opts)
      when is_binary(template) do
    path = Keyword.fetch!(opts, :return_to)
    title = Keyword.fetch!(opts, :title)

    modal_opts = %{
      module: LogflareWeb.ModalComponent,
      id: :modal,
      return_to: path,
      template: template,
      opts: opts,
      title: title,
      view: Keyword.fetch!(opts, :view),
      is_template?: true
    }

    Phoenix.Component.live_component(modal_opts)
  end

  def live_modal(component, opts) when is_atom(component) do
    path = Keyword.fetch!(opts, :return_to)
    title = Keyword.fetch!(opts, :title)

    modal_opts = %{
      module: LogflareWeb.ModalComponent,
      id: :"logflare-modal",
      close: Keyword.get(opts, :close),
      return_to: path,
      component: component,
      opts: opts,
      title: title,
      is_template?: false
    }

    Phoenix.Component.live_component(modal_opts)
  end

  @doc """
  Creates a link to show a modal when clicked.

  Only components and templates on a LiveView's modal allowlist open there, each with the modal IDs
  listed for it: `show_live_modal` ignores any other request, so rendering a link to a modal that no
  LiveView allows raises. Add a new modal and its modal IDs to `modals/1` for each LiveView that renders
  it.

  ## Customize click behaviour
  You can optionally assign a custom JS command to `click` which will be executed before showing the modal.

  ## Example

      <.modal_link component={LogflareWeb.MyComponent} modal_id="my_modal" title="My Modal">
        <span>Open Modal</span>
      </.modal_link>
  """
  attr :component, :atom, default: nil
  attr :template, :string, default: nil
  attr :modal_id, :string, required: true
  attr :title, :string, required: true
  attr :view, :atom, default: nil
  attr :click, JS, default: nil
  attr :close, JS, default: nil
  attr :class, :string, default: nil
  attr :rest, :global
  slot :inner_block, required: true

  def modal_link(assigns) do
    {type, module_or_template} =
      cond do
        assigns.component -> {:component, assigns.component}
        assigns.template -> {:template, assigns.template}
        true -> raise "Must provide one of :component or :template"
      end

    if not Enum.any?(@modal_live_views, fn live_view ->
         assigns.modal_id in Map.get(modals(live_view), {module_or_template, assigns.view}, [])
       end) do
      raise ArgumentError,
            "#{inspect(type)} #{inspect(module_or_template)} with view #{inspect(assigns.view)} " <>
              "and modal ID #{inspect(assigns.modal_id)} is not on the modal allowlist"
    end

    click =
      case assigns.click do
        nil -> "show_live_modal"
        js_command when is_struct(js_command, JS) -> JS.push(js_command, "show_live_modal")
      end

    assigns =
      assigns
      |> assign(:module_or_template, module_or_template)
      |> assign(:phx_click, click)
      |> assign(:type, type)

    ~H"""
    <.link href="#" class={@class} phx-click={@phx_click} phx-value-close={@close} phx-value-module-or-template={@module_or_template} phx-value-type={@type} phx-value-id={@modal_id} phx-value-title={@title} phx-value-view={@view} {@rest}>
      {render_slot(@inner_block)}
    </.link>
    """
  end

  @spec fetch_modal_body(modals(), term(), term(), term(), String.t()) ::
          {:ok, module() | String.t(), module() | nil} | :error
  defp fetch_modal_body(modals, type, name, view, id) do
    case Enum.find(modals, fn {modal, ids} ->
           request_fields(modal) == {type, name, view} and id in ids
         end) do
      nil -> :error
      {{module_or_template, modal_view}, _ids} -> {:ok, module_or_template, modal_view}
    end
  end

  @spec request_fields({module() | String.t(), module() | nil}) ::
          {String.t(), String.t(), String.t() | nil}
  defp request_fields({component, nil}) when is_atom(component) do
    {"component", Atom.to_string(component), nil}
  end

  defp request_fields({template, view}), do: {"template", template, Atom.to_string(view)}

  @spec binary_or_nil(term()) :: String.t() | nil
  defp binary_or_nil(value) when is_binary(value), do: value
  defp binary_or_nil(_value), do: nil

  @spec validate_params(module() | String.t(), map()) :: :ok | :error
  defp validate_params(component, %{"log-event-id" => id, "log-event-timestamp" => timestamp})
       when component in @log_event_modals and is_non_empty_binary(id) do
    case parse_integer(timestamp) do
      {:ok, microseconds}
      when microseconds in @first_log_event_timestamp_us..@last_log_event_timestamp_us ->
        :ok

      _invalid ->
        :error
    end
  end

  defp validate_params(component, _params) when component in @log_event_modals, do: :error

  defp validate_params(SavedSearchesModalComponent, %{"source-id" => source_id}) do
    case parse_integer(source_id) do
      {:ok, source_id} when is_db_id(source_id) -> :ok
      _invalid -> :error
    end
  end

  defp validate_params(SavedSearchesModalComponent, _params), do: :error
  defp validate_params(_module_or_template, _params), do: :ok

  @spec parse_integer(term()) :: {:ok, integer()} | :error
  defp parse_integer(value) when is_binary(value) do
    case Integer.parse(value) do
      {integer, ""} -> {:ok, integer}
      _invalid -> :error
    end
  end

  defp parse_integer(_value), do: :error

  @spec modals(module()) :: modals()
  defp modals(SearchLV) do
    Map.merge(query_help_modals(), %{
      {LogEventViewerComponent, nil} => ["log_event_viewer"],
      {QueryDebugComponent, nil} => [
        "modal_debug_error_link",
        "modal_debug_log_events_link",
        "modal_debug_log_aggregates_link"
      ],
      {EventContextComponent, nil} => ["log_event_context_viewer"],
      {SavedSearchesModalComponent, nil} => ["saved_searches_link"]
    })
  end

  defp modals(DashboardLive), do: %{{SavedSearchesModalComponent, nil} => ["saved_searches_link"]}
  defp modals(RulesLive), do: query_help_modals()
  defp modals(_live_view), do: %{}

  @spec query_help_modals() :: modals()
  defp query_help_modals do
    %{
      {SourceBqSchemaComponent, nil} => ["bq_schema_link"],
      {"lql_help.html", SharedView} => ["lql_help_link"]
    }
  end
end
