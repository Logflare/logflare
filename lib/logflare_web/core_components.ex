defmodule LogflareWeb.CoreComponents do
  @moduledoc """
  Global components.
  """
  use LogflareWeb, :routes
  use Phoenix.Component

  alias Logflare.ManagedBy
  alias Logflare.Teams.TeamContext
  alias LogflareWeb.ManagedByHelpers
  alias Phoenix.HTML.Form
  alias Phoenix.LiveView.JS

  @doc "Tabs with client-side LiveView.JS switching and optional on_select commands."
  attr :id, :string, required: true
  attr :class, :any, default: nil
  attr :tab_class, :any, default: nil
  attr :rest, :global

  slot :tab, required: true do
    attr :id, :string, required: true
    attr :label, :string, required: true
    attr :active, :boolean
    attr :on_select, JS
    attr :busy, :boolean
  end

  slot :actions

  @spec tabs(map()) :: Phoenix.LiveView.Rendered.t()
  def tabs(assigns) do
    ~H"""
    <ul :if={length(@tab) > 1} id={@id} class={["nav d-flex", @class]} role="tablist" {@rest}>
      <li :for={tab <- @tab} class="nav-item">
        <button type="button" id={"#{tab.id}-tab"} class={["nav-link tw-bg-transparent tw-border-0", @tab_class, tab[:active] && "active"]} phx-click={select_tab(@id, tab.id) |> JS.concat(tab[:on_select] || %JS{})} role="tab" aria-controls={tab.id} aria-selected={to_string(tab[:active] == true)}>
          {tab.label}
        </button>
      </li>
      <li :if={@actions != []} class="nav-item ml-auto">{render_slot(@actions)}</li>
    </ul>
    <div id={"#{@id}-panels"} class="tab-content">
      <div :for={tab <- @tab} id={tab.id} class={["tab-pane", tab[:active] && "active"]} role="tabpanel" aria-labelledby={if length(@tab) > 1, do: "#{tab.id}-tab"} aria-busy={if is_boolean(tab[:busy]), do: to_string(tab.busy)} tabindex="0">
        {render_slot(tab)}
      </div>
    </div>
    """
  end

  @spec select_tab(String.t(), String.t()) :: JS.t()
  defp select_tab(id, panel_id) do
    tabs = "##{id} > .nav-item > [role=tab]"

    JS.remove_class("active", to: tabs)
    |> JS.set_attribute({"aria-selected", "false"}, to: tabs)
    |> JS.remove_class("active", to: "##{id}-panels > [role=tabpanel]")
    |> JS.add_class("active", to: "##{panel_id}-tab")
    |> JS.set_attribute({"aria-selected", "true"}, to: "##{panel_id}-tab")
    |> JS.add_class("active", to: "##{panel_id}")
  end

  @doc """
  Render an input with id, name, and value from field.

  ## Examples

      <label for={@form[:description].id}>Description</label>
      <.input field={@form[:description]} autofocus />

      <div class="form-check">
        <.input field={@form[:private]} type="checkbox" />
        <label class="form-check-label" for={@form[:private].id}>Private</label>
      </div>
  """
  attr :id, :string, default: nil
  attr :name, :any
  attr :value, :any
  attr :field, Phoenix.HTML.FormField
  attr :type, :string, default: "text"
  attr :class, :any, default: nil
  attr :checked, :boolean

  attr :rest, :global,
    include: ~w(disabled required placeholder autocomplete autofocus min max step form)

  @spec input(map()) :: Phoenix.LiveView.Rendered.t()
  def input(%{field: %Phoenix.HTML.FormField{} = field} = assigns) do
    assigns
    |> assign_form_field(field)
    |> input()
  end

  def input(%{type: "checkbox"} = assigns) do
    assigns =
      assign_new(assigns, :checked, fn -> Form.normalize_value("checkbox", assigns.value) end)

    ~H"""
    <input type="hidden" name={@name} value="false" disabled={@rest[:disabled]} form={@rest[:form]} />
    <input type="checkbox" id={@id} name={@name} value="true" checked={@checked} class={@class || "form-check-input"} {@rest} />
    """
  end

  def input(assigns) do
    ~H"""
    <input type={@type} id={@id} name={@name} value={Form.normalize_value(@type, @value)} checked={assigns[:checked]} class={@class || "form-control"} {@rest} />
    """
  end

  @doc """
  Renders a select element.

  Accepts either `%Phoenix.HTML.FormField{}` (preferred) or individual `name`, `value`, and `id` attrs.
  """
  attr :id, :any, default: nil
  attr :name, :any
  attr :value, :any

  attr :field, Phoenix.HTML.FormField

  attr :prompt, :string, default: nil
  attr :prompt_hidden, :boolean, default: false
  attr :options, :list, required: true
  attr :class, :any, default: "form-control mt-1 form-control-sm"
  attr :multiple, :boolean, default: false

  attr :rest, :global, include: ~w(disabled)

  def select(%{field: %Phoenix.HTML.FormField{} = field} = assigns) do
    assigns
    |> assign_form_field(field)
    |> select()
  end

  def select(assigns) do
    ~H"""
    <select id={@id} name={@name} class={@class} multiple={@multiple} {@rest}>
      <option :if={@prompt} value="" hidden={@prompt_hidden}>{@prompt}</option>
      {Form.options_for_select(@options, @value)}
    </select>
    """
  end

  @doc """
  Renders a searchable combobox with a native select fallback.
  """
  attr :id, :string, default: nil
  attr :name, :any
  attr :value, :any

  attr :field, Phoenix.HTML.FormField,
    doc: "the preferred way to provide a combobox's id, name, and value"

  attr :prompt, :string, default: nil
  attr :prompt_hidden, :boolean, default: false
  attr :options, :list, required: true
  attr :class, :any, default: nil
  attr :empty_text, :string, default: "No options found."
  attr :multiple, :boolean, default: false
  attr :rest, :global, include: ~w(disabled)

  def combobox(%{field: %Phoenix.HTML.FormField{} = field} = assigns) do
    assigns
    |> assign_form_field(field)
    |> combobox()
  end

  def combobox(assigns) do
    assigns =
      assign(assigns, :select_rest, Map.put_new(assigns.rest, :"aria-label", assigns.prompt))

    ~H"""
    <div id={"#{@id}-combobox"} class="tw-w-full [&:has(input[role=combobox])>select]:tw-hidden" data-combobox-empty-text={@empty_text} data-combobox-prompt={@prompt} phx-hook="Combobox">
      <.select id={@id} name={@name} value={@value} prompt={@prompt} prompt_hidden={@prompt_hidden} options={@options} class={@class} multiple={@multiple} {@select_rest} />
      <div id={"#{@id}-react"} class="tw-w-full" data-combobox-container phx-update="ignore"></div>
    </div>
    """
  end

  defp assign_form_field(assigns, field) do
    assigns
    |> assign(field: nil, id: assigns.id || field.id)
    |> assign_new(:name, fn -> field.name end)
    |> assign_new(:value, fn -> field.value end)
  end

  @doc "Alert the user of something"
  attr :variant, :string,
    values: ["primary", "secondary", "success", "danger", "warning", "info", "light", "dark"]

  attr :class, :string, required: false, default: ""
  slot :inner_block, required: true

  def alert(assigns) do
    ~H"""
    <div class={["alert alert-#{@variant}", @class]} role="alert">
      {render_slot(@inner_block)}
    </div>
    """
  end

  @doc """
  Renders a notice when an IaC tool manages the resource. Renders nothing otherwise.

  With `unlock_event`, the notice has an Unlock button that sends this event after the user
  confirms. With `unlock_to`, the Unlock button posts to this path instead, for a page
  without LiveView.
  """
  attr :resource, :map, required: true
  attr :class, :string, default: ""
  attr :unlock_event, :string, default: nil
  attr :unlock_to, :string, default: nil

  @spec managed_notice(map()) :: Phoenix.LiveView.Rendered.t()
  def managed_notice(assigns) do
    ~H"""
    <div :if={ManagedBy.managed?(@resource)} class={["alert alert-info", @class]} role="alert" id="managed-notice">
      <i class="fas fa-lock"></i> {ManagedByHelpers.notice(@resource)}
      <.button :if={@unlock_event} id="managed-unlock" class="btn-sm btn-outline-dark tw-ml-2" phx-click={@unlock_event} data-confirm={ManagedByHelpers.unlock_confirm(@resource)}>
        <i class="fas fa-lock-open"></i> Unlock
      </.button>
      <.link :if={@unlock_to} id="managed-unlock" href={@unlock_to} method="post" class="btn btn-sm btn-outline-dark tw-ml-2" data-confirm={ManagedByHelpers.unlock_confirm(@resource)}>
        <i class="fas fa-lock-open"></i> Unlock
      </.link>
    </div>
    """
  end

  @doc "button"
  attr :variant, :string,
    default: nil,
    values: [nil, "primary", "secondary", "success", "danger", "warning", "info", "light", "dark"]

  attr :class, :string, default: ""
  attr :disabled, :boolean, default: false
  attr :type, :string, default: "button", values: ["button", "submit", "reset"]
  attr :rest, :global
  slot :inner_block, required: true

  def button(assigns) do
    ~H"""
    <button class={["btn", @variant && "btn-#{@variant}", @class]} type={@type} disabled={@disabled} {@rest}>
      {render_slot(@inner_block)}
    </button>
    """
  end

  @doc "Button that copies supplied text or a target element's text to the clipboard"
  attr :text, :string, default: nil
  attr :to, :string, default: nil

  attr :variant, :string,
    default: "secondary",
    values: ["primary", "secondary"]

  attr :class, :string, default: ""
  attr :label, :string, default: "Copy"
  attr :title, :string, default: "Copy to clipboard"
  attr :rest, :global

  def clipboard_button(assigns) do
    ~H"""
    <.button variant={@variant} class={@class} phx-click={JS.dispatch("logflare:copy-to-clipboard", detail: %{text: @text}, to: @to)} data-toggle="tooltip" data-placement="top" title={@title} {@rest}>
      <i class="fa fa-clone" aria-hidden="true"></i> {@label}
    </.button>
    """
  end

  attr :id, :string, required: false
  attr :disabled, :boolean, default: false
  attr :button_class, :any, default: "btn btn-primary"
  attr :placement, :string, default: "below", values: ["above", "below"]
  attr :pin, :string, default: "left", values: ["left", "right"]

  slot :inner_block, required: true

  slot :menu_item, required: true do
    attr :heading, :string
  end

  def button_dropdown(assigns) do
    assigns =
      assigns
      |> assign_new(:id, fn -> "button-dropdown-#{UUID.uuid4()}" end)
      |> assign_new(:menu_class, fn
        %{placement: placement, pin: pin} ->
          [button_dropdown_placement_class(placement), button_dropdown_pin_class(pin)]
      end)

    ~H"""
    <div class="tw-relative" id={@id}>
      <button type="button" class={@button_class} phx-click={JS.toggle(to: "##{@id} ul")} disabled={@disabled}>
        {render_slot(@inner_block)}
      </button>
      <ul phx-click-away={JS.hide()} style="display: none;" class={[@menu_class, "tw-absolute tw-m-0 tw-px-0 tw-bg-white tw-rounded-md tw-border tw-border-gray-300 tw-shadow tw-py-2 tw-min-w-[11rem] tw-list-none tw-z-10"]}>
        <%= for menu_item <- @menu_item do %>
          <li :if={menu_item[:heading]} class="tw-mt-2 first:tw-mt-0 tw-border-0 tw-border-t first:tw-border-t-0 tw-border-solid tw-border-gray-200 tw-px-3 tw-pt-2 tw-pb-1 tw-text-xs tw-font-semibold tw-text-gray-500 tw-uppercase">
            {menu_item.heading}
          </li>
          <li class="tw-block tw-px-3 tw-py-2 tw-text-gray-800 tw-no-underline hover:tw-bg-gray-100">
            {render_slot(menu_item)}
          </li>
        <% end %>
      </ul>
    </div>
    """
  end

  defp button_dropdown_placement_class("above"), do: "tw-mb-2 tw-bottom-full"
  defp button_dropdown_placement_class("below"), do: "tw-mt-2 tw-top-full"

  defp button_dropdown_pin_class("left"), do: "tw-left-0"
  defp button_dropdown_pin_class("right"), do: "tw-right-0"

  attr :href, :string, default: "#"
  attr :class, :any, default: "tw-block tw-text-gray-500"
  attr :rest, :global

  slot :inner_block, required: true

  def button_dropdown_menu_link(assigns) do
    ~H"""
    <a href={@href} class={["tw-no-underline", @class]} {@rest}>
      {render_slot(@inner_block)}
    </a>
    """
  end

  attr :class, :any,
    default:
      "tw-block tw-text-gray-500 tw-w-full tw-border-0 tw-bg-transparent tw-p-0 tw-text-left"

  attr :rest, :global, include: ~w(type)

  slot :inner_block, required: true

  def button_dropdown_menu_button(assigns) do
    ~H"""
    <button type="button" class={@class} {@rest}>
      {render_slot(@inner_block)}
    </button>
    """
  end

  @doc """
  Common subheader used across all pages
  """
  slot :path, required: true

  def subheader(assigns) do
    ~H"""
    <div class="subhead">
      <div class="container mx-auto tw-flex tw-flex-col tw-justify-between">
        <h5>{render_slot(@path)}</h5>
        <div class="tw-flex  tw-flex-row tw-justify-end tw-gap-2">
          {render_slot(@inner_block)}
        </div>
      </div>
    </div>
    """
  end

  @doc """
  Styled link, to be used in the page path header
  """
  attr :to, :string
  attr :live_patch, :boolean, default: false
  attr :team, Logflare.Teams.Team, default: nil
  slot :inner_block, required: true

  def subheader_path_link(assigns) do
    ~H"""
    <.dynamic_link to={LogflareWeb.Utils.with_team_param(@to, @team)} patch={@live_patch} class="tw-text-gray-600 tw-hover:text-black">
      {render_slot(@inner_block)}
    </.dynamic_link>
    """
  end

  @doc """
  A subheader link, to be used together with the subheader component.
  Will be right aligned and placed one row below the subheader path heading.
  """
  attr :text, :string
  attr :to, :string
  attr :fa_icon, :string
  attr :live_patch, :boolean, default: false
  attr :external, :boolean, default: false
  attr :team, :any, default: nil

  def subheader_link(assigns) do
    ~H"""
    <.dynamic_link to={@to} patch={@live_patch} external={@external} team={@team} class="tw-text-black tw-p-1 tw-flex tw-gap-1 tw-items-center tw-justify-center">
      <i :if={@fa_icon} class={"inline-block h-3 w-3 fas fa-#{@fa_icon}"}></i><span>{@text}</span>
    </.dynamic_link>
    """
  end

  attr :text, :string, required: true

  def header_with_anchor(assigns) do
    assigns =
      assign(
        assigns,
        :anchor,
        assigns.text
        |> String.downcase()
        |> String.replace(" ", "-")
      )

    ~H"""
    <h5 id={@anchor} class="tw-mb-2 tw-mt-4 tw-text-white scroll-margin">
      {@text} {PhoenixHTMLHelpers.Link.link("#", to: "#" <> @anchor)}
    </h5>
    """
  end

  attr :to, :string
  attr :patch, :boolean
  attr :attrs, :global
  slot :inner_block, required: true
  attr :external, :boolean, default: false
  attr :team, :any, default: nil

  defp dynamic_link(assigns) do
    if assigns.external do
      ~H"""
      <a href={@to} target="_blank" rel="noopener noreferrer" {@attrs}>
        {render_slot(@inner_block)}
      </a>
      """
    else
      link_type =
        if assigns.patch do
          :patch
        else
          :navigate
        end

      to_with_team = LogflareWeb.Utils.with_team_param(assigns.to, assigns.team)
      assigns = assign(assigns, :to, %{link_type => to_with_team})

      ~H"""
      <.link {@to} {@attrs}>{render_slot(@inner_block)}</.link>
      """
    end
  end

  attr :log_event_id, :string
  attr :timestamp, :integer
  attr :source, Logflare.Source
  attr :lql, :string
  attr :label, :string, default: "permalink"
  attr :class, :string, default: "group-hover:tw-visible tw-invisible"
  attr :icon, :string, default: nil

  def log_event_permalink(assigns) do
    ~H"""
    <.link class={@class} target="_blank" href={~p"/sources/#{@source.id}/event?#{%{uuid: @log_event_id, timestamp: Logflare.Utils.iso_timestamp(@timestamp), lql: @lql}}"}>
      <i :if={@icon} class={@icon <> " tw-mr-1 tw-w-2"}></i>
      {@label}
    </.link>
    """
  end

  @doc """
  Team switcher dropdown for the navbar.
  Displays the current team and allows switching between teams.

  ## Examples

      <.team_switcher teams={@teams} team_context={team_context} current_path={@conn.request_path}  />

  """
  attr :team_context, TeamContext, required: true
  attr :teams, :list, required: true
  attr :current_path, :string, required: true

  def team_switcher(assigns) do
    assigns =
      assigns
      |> assign(:has_multiple_teams, length(assigns.teams) > 1)
      |> assign(:selected_class, fn team_id ->
        if team_id == assigns.team_context.team.id, do: "tw-font-bold tw-text-neutral-900/60"
      end)

    ~H"""
    <li class="nav-item" id="team-switcher">
      <span :if={not @has_multiple_teams} class="tw-font-bold tw-text-black/60">
        {@team_context.team.name}
      </span>
      <a :if={@has_multiple_teams} class="tw-font-bold tw-text-neutral-900/60 nav-link dropdown-toggle" href="#" id="teamDropdown" role="button" data-toggle="dropdown" aria-haspopup="true" aria-expanded="false">
        {@team_context.team.name}
      </a>
      <div :if={@has_multiple_teams} class="dropdown-menu dropdown-menu-right" aria-labelledby="teamDropdown">
        <%= for team <- @teams do %>
          <a href={~p"/teams/switch?#{[team_id: team.id, redirect_to: @current_path]}"} class={["dropdown-item tw-flex tw-items-center tw-gap-2", @selected_class.(team.id)]}>
            <span>{team.name}</span>
            <span :if={TeamContext.home_team?(team, @team_context)} class="tw-text-sm tw-self-end">home team</span>
          </a>
        <% end %>
      </div>
    </li>
    """
  end

  @doc """
  Generate a link with a team_id param.

  ## Examples

      <.team_link href={~p"/dashboard"} team={@team}>Dashboard</.team_link>

  """
  attr :href, :string, default: nil
  attr :navigate, :string, default: nil
  attr :patch, :string, default: nil
  attr :team, :any, required: true
  attr :rest, :global
  slot :inner_block, required: true

  def team_link(assigns) do
    nav_attrs = [:navigate, :patch, :href]

    nav_assign =
      for key <- nav_attrs,
          value = Map.get(assigns, key),
          into: %{} do
        {key, LogflareWeb.Utils.with_team_param(value, assigns.team)}
      end

    assigns
    |> Map.merge(nav_assign)
    |> link()
  end

  @doc """
  Renders a table with generic styling and labeled, stacked cells on small screens.

  ## Examples

      <.table id="users" rows={@users}>
        <:col :let={user} label="id">{user.id}</:col>
        <:col :let={user} label="username">{user.username}</:col>
      </.table>
  """
  attr :id, :string, required: true
  attr :rows, :list, required: true
  attr :row_id, :any, default: nil, doc: "the function for generating the row id"

  attr :row_item, :any,
    default: &Function.identity/1,
    doc: "the function for mapping each row before calling the :col slots"

  slot :col, required: true do
    attr :label, :string
  end

  slot :action, doc: "the slot for showing user actions in the last table column"

  @spec table(map()) :: Phoenix.LiveView.Rendered.t()
  def table(assigns) do
    assigns =
      with %{rows: %Phoenix.LiveView.LiveStream{}} <- assigns do
        assign(assigns, row_id: assigns.row_id || fn {id, _item} -> id end)
      end

    ~H"""
    <table class="table-dark table-auto w-full flex-grow tw-block md:tw-table" role="table">
      <thead class="tw-sr-only md:tw-not-sr-only" role="rowgroup">
        <tr role="row">
          <th :for={col <- @col} class="p-2" role="columnheader">{col[:label]}</th>
          <th :if={@action != []} class="p-2" role="columnheader">
            <span class="tw-sr-only">Actions</span>
          </th>
        </tr>
      </thead>
      <tbody id={@id} class="tw-block md:tw-table-row-group" role="rowgroup" phx-update={is_struct(@rows, Phoenix.LiveView.LiveStream) && "stream"}>
        <tr :for={row <- @rows} id={@row_id && @row_id.(row)} class="tw-block tw-border-0 tw-border-b tw-border-solid tw-border-gray-600 md:tw-table-row md:tw-border-0" role="row">
          <td :for={col <- @col} class="p-2 tw-block tw-break-words md:tw-table-cell" role="cell">
            <div class="tw-mb-1 tw-text-xs tw-font-semibold tw-text-gray-400 md:tw-hidden" aria-hidden="true">{col[:label]}</div>
            {render_slot(col, @row_item.(row))}
          </td>
          <td :if={@action != []} class="p-2 tw-block md:tw-table-cell" role="cell">
            <div class="tw-flex tw-items-center tw-justify-end tw-gap-2">
              <%= for action <- @action do %>
                {render_slot(action, @row_item.(row))}
              <% end %>
            </div>
          </td>
        </tr>
      </tbody>
    </table>
    """
  end
end
