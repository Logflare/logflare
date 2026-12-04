defmodule LogflareWeb.ModalLiveHelpers do
  @moduledoc """
  Modal helpers to be imported where modals may be called
  """
  use Phoenix.Component

  import Logflare.Utils.Guards, only: [is_non_empty_binary: 1]

  alias Phoenix.LiveView.JS

  defmacro __using__(_context) do
    quote do
      def handle_info(:hide_modal, socket) do
        {:noreply, assign(socket, :show_modal, false)}
      end

      def handle_event("show_live_modal", params, socket) do
        case LogflareWeb.ModalLiveHelpers.fetch_modal(params) do
          {:ok, modal} -> {:noreply, assign(socket, show_modal: true, modal: modal)}
          :error -> {:noreply, socket}
        end
      end
    end
  end

  @doc false
  @spec fetch_modal(map()) :: {:ok, map()} | :error
  def fetch_modal(
        %{"type" => type, "module-or-template" => name, "id" => id, "title" => title} = params
      )
      when is_non_empty_binary(id) and is_non_empty_binary(title) do
    with {:ok, module_or_template, view} <- fetch_modal_body(type, name, params["view"], id) do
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

  def fetch_modal(_params), do: :error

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

  Only components and templates on the modal allowlist open, each with the modal IDs listed for it:
  `show_live_modal` ignores any other request, so rendering a link to one raises. Add a new modal and
  its modal IDs to `modals/0`.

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
  attr :return_to, :string, default: nil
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

    if assigns.modal_id not in Map.get(modals(), {module_or_template, assigns.view}, []) do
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
    <.link href="#" class={@class} phx-click={@phx_click} phx-value-close={@close} phx-value-module-or-template={@module_or_template} phx-value-type={@type} phx-value-id={@modal_id} phx-value-title={@title} phx-value-return-to={@return_to} phx-value-view={@view} {@rest}>
      {render_slot(@inner_block)}
    </.link>
    """
  end

  @spec fetch_modal_body(term(), term(), term(), String.t()) ::
          {:ok, module() | String.t(), module() | nil} | :error
  defp fetch_modal_body(type, name, view, id) do
    case Enum.find(modals(), fn {modal, ids} ->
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

  @spec modals() :: %{{module() | String.t(), module() | nil} => [String.t()]}
  defp modals do
    %{
      {LogflareWeb.Search.LogEventViewerComponent, nil} => ["log_event_viewer"],
      {LogflareWeb.Search.QueryDebugComponent, nil} => [
        "modal_debug_error_link",
        "modal_debug_log_events_link",
        "modal_debug_log_aggregates_link"
      ],
      {LogflareWeb.SearchLive.EventContextComponent, nil} => ["log_event_context_viewer"],
      {LogflareWeb.SearchLive.SavedSearchesModalComponent, nil} => ["saved_searches_link"],
      {LogflareWeb.SourceBqSchemaComponent, nil} => ["bq_schema_link"],
      {"lql_help.html", LogflareWeb.SharedView} => ["lql_help_link"]
    }
  end
end
