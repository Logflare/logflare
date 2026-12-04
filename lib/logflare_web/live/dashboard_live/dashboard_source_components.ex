defmodule LogflareWeb.DashboardLive.DashboardSourceComponents do
  use LogflareWeb, :html
  use LogflareWeb, :routes
  use Phoenix.Component

  alias Logflare.Backends
  alias Logflare.Backends.DynamicPipeline
  alias Logflare.Sources.Source.BigQuery.Pipeline, as: BigQueryPipeline
  alias Logflare.Sources.Source
  alias Logflare.Utils.NumberFormat
  alias LogflareWeb.ModalLiveHelpers
  alias LogflareWeb.SearchLive.SavedSearchesModalComponent
  alias Phoenix.LiveView.JS

  attr :source, Source, required: true
  attr :metrics, Source.Metrics, required: true
  attr :plan, :map, required: true
  attr :fade_in, :boolean, default: false
  attr :team, :any, default: nil

  def source_item(assigns) do
    ~H"""
    <li class="list-group-item" id={"source-#{@source.token}"}>
      <div class="favorite float-left tw-cursor-pointer tw-text-yellow-200" phx-click="toggle_favorite" phx-value-favorite={!@source.favorite} phx-value-id={@source.id}>
        <span>
          <i class={[if(@source.favorite, do: "fas", else: "far"), "fa-star "]} />
        </span>
      </div>
      <div>
        <div class="float-right">
          <ModalLiveHelpers.modal_link component={SavedSearchesModalComponent} modal_id={"saved-searches-#{@source.id}"} title="Saved Searches" class="dashboard-links tw-mr-2" phx-value-source-id={@source.id}>
            <i class="fas fa-bookmark"></i>
          </ModalLiveHelpers.modal_link>
          <.team_link href={~p"/sources/#{@source}/edit"} team={@team} class="dashboard-links">
            <i class="fas fa-edit"></i>
          </.team_link>
        </div>
        <div class="source-link word-break-all">
          <.team_link href={~p"/sources/#{@source}"} team={@team} class="tw-text-white">{@source.name}</.team_link>
          <span>
            <.inserts_badge count={@metrics.inserts} source_token={@source.token} fade_in={@fade_in} />
          </span>
        </div>
      </div>
      <.source_metadata source={@source} metrics={@metrics} plan={@plan} team={@team} />
      <div :if={@source.saved_searches != []} id={"source-#{@source.id}-saved-searches-panel"} data-expanded="false" class="saved-search-shortcuts-container tw-group/shortcuts [container:saved-search-shortcuts/inline-size] tw-ml-8 tw-mt-3">
        <div id={"source-#{@source.id}-saved-searches"} class="saved-search-shortcuts tw-flex tw-flex-wrap tw-content-start tw-gap-1.5 tw-p-1 -tw-m-1 supports-[container-type:inline-size]:tw-grid" role="group" aria-label={"Favorite searches for #{@source.name}"}>
          <.team_link
            :for={saved_search <- @source.saved_searches}
            id={"saved-search-shortcut-#{saved_search.id}"}
            navigate={~p"/sources/#{@source.id}/search?#{%{querystring: saved_search.querystring, tailing?: saved_search.tailing}}"}
            team={@team}
            data-original-title={saved_search.description}
            data-placement="top"
            class="logflare-tooltip tw-inline-flex tw-box-border tw-w-40 tw-max-w-full tw-h-[1.875rem] tw-flex-none tw-whitespace-nowrap tw-items-center tw-gap-1.5 tw-min-w-0 tw-px-2 tw-py-1 tw-rounded tw-border tw-border-solid tw-border-[#454545] tw-text-white tw-text-[13px] tw-leading-5 hover:tw-bg-[#303030] hover:tw-border-gray-400 hover:tw-no-underline focus-visible:tw-outline focus-visible:tw-outline-2 focus-visible:tw-outline-offset-2"
          >
            <i class="far fa-bookmark tw-text-xs tw-shrink-0" aria-hidden="true"></i>
            <span class="tw-truncate">{SavedSearchesModalComponent.display_name(saved_search)}</span>
          </.team_link>
          <button
            id={"source-#{@source.id}-saved-searches-toggle"}
            type="button"
            phx-click={JS.toggle_attribute({"data-expanded", "true", "false"}, to: "#source-#{@source.id}-saved-searches-panel") |> JS.toggle_attribute({"aria-expanded", "true", "false"})}
            aria-expanded="false"
            aria-controls={"source-#{@source.id}-saved-searches"}
            class="saved-search-shortcuts-toggle tw-hidden tw-box-border tw-w-40 tw-max-w-full tw-h-[1.875rem] tw-flex-none tw-text-start tw-px-2 tw-py-1 tw-border-0 tw-bg-transparent tw-text-gray-400 tw-text-[13px] tw-leading-5 tw-whitespace-nowrap tw-underline hover:tw-text-white supports-[container-type:inline-size]:group-data-[expanded=true]/shortcuts:tw-block"
          >
            <span class="group-data-[expanded=true]/shortcuts:tw-hidden">Show more</span>
            <span class="tw-hidden group-data-[expanded=true]/shortcuts:tw-inline">Show less</span>
          </button>
        </div>
      </div>
    </li>
    """
  end

  attr :source, Logflare.Sources.Source, required: true
  attr :metrics, Logflare.Sources.Source.Metrics, required: true
  attr :plan, :map, required: true
  attr :fade_in, :boolean, default: false
  attr :team, :any, default: nil

  def source_metadata(assigns) do
    ~H"""
    <div class="tw-ml-8">
      <.source_description source={@source} />
      <div>
        <small class="source-details">
          id:
          <span class="pointer-cursor copy-token logflare-tooltip copy-tooltip" phx-click={Phoenix.LiveView.JS.dispatch("logflare:copy-to-clipboard", detail: %{text: @source.token})} data-placement="top" data-title="Copy this" id={String.replace(Atom.to_string(@source.token), ~r/[0-9]|-/, "")}>
            {@source.token}
          </span>
        </small>
      </div>
      <div>
        <.source_metrics source={@source} metrics={@metrics} rate_limit={@plan.limit_source_rate_limit} fields_limit={@plan.limit_source_fields_limit} team={@team} />
      </div>
    </div>
    """
  end

  attr :source, Logflare.Sources.Source, required: true

  def source_description(assigns) do
    description = assigns.source.description

    assigns =
      assigns
      |> assign(:description, description)
      |> assign(:tooltip_description, description_to_html(description))

    ~H"""
    <div :if={@description} class="tw-py-1 tw-text-sm">
      <.tooltip id={"source-#{@source.token}-description"} title={@tooltip_description} tooltip_class="max-w-640 tw-text-left" class="tw-block tw-truncate" html={true}>
        {@description}
      </.tooltip>
    </div>
    """
  end

  attr :source, Logflare.Sources.Source, required: true
  attr :metrics, Logflare.Sources.Source.Metrics, required: true
  attr :rate_limit, :integer, required: true
  attr :fields_limit, :integer, required: true
  attr :team, :any, default: nil

  def source_metrics(assigns) do
    ~H"""
    <div>
      <.metric>
        latest: <span :if={@metrics.latest == 0}>not initialized</span>
        <span :if={@metrics.latest != 0} class="log-datestamp" id={metric_id(@source, "latest")} data-timestamp={@metrics.latest}>
          <span xclass="tw-sr-only tw-inline-block tw-invisible tw-w-24">{@metrics.latest}</span>
        </span>
      </.metric>

      <.metric>
        rate: <span id={metric_id(@source, "rate")}>{@metrics.rate}/s</span>
      </.metric>

      <.metric>
        avg:
        <.tooltip :if={rate_limit_warning?(@source, @rate_limit)} id={metric_id(@source, "avg-rate")} class="my-badge my-badge-warning" placement="left" title={"Source rate limit is avg #{@rate_limit} events/sec! Upgrade for more."}>
          {@metrics.avg}
        </.tooltip>
        <span :if={not rate_limit_warning?(@source, @rate_limit)} id={metric_id(@source, "avg-rate")}>{@metrics.avg}</span>
      </.metric>

      <.metric>
        max: <span id={metric_id(@source, "max-rate")}>{@metrics.max}</span>
      </.metric>

      <.metric>
        buffer:
        <.tooltip title={"Pipelines #{pipeline_count(@source)}"} id={metric_id(@source, "buffer")}>
          {@metrics.buffer}
        </.tooltip>
      </.metric>

      <.metric>
        fields:
        <.tooltip :if={fields_limit_warning?(@source, @fields_limit)} id={metric_id(@source, "fields")} placement="left" class="my-badge my-badge-warning" title={"Max #{@fields_limit} fields per source! Data in new fields are ignored. Upgrade for more."}>
          {@metrics.fields}
        </.tooltip>
        <span :if={not fields_limit_warning?(@source, @fields_limit)}>{@metrics.fields}</span>
      </.metric>

      <.metric>
        rejected:
        <.team_link :if={@metrics.rejected > 0} href={~p"/sources/#{@source}/rejected"} team={@team}>
          <.tooltip class="my-badge my-badge-warning" id={metric_id(@source, "rejected")} placement="left" title="Some events didn't validate!">{@metrics.rejected}</.tooltip>
        </.team_link>
        <span :if={@metrics.rejected == 0} id={metric_id(@source, "rejected")}>{@metrics.rejected}</span>
      </.metric>

      <.metric>
        ttl: {@source.retention_days} {if(@source.retention_days == 1, do: "day", else: "days")}
      </.metric>
    </div>
    """
  end

  slot :inner_block

  def metric(assigns) do
    ~H"""
    <div class="tw-mr-3 tw-inline-block tw-text-sm">
      {render_slot(@inner_block)}
    </div>
    """
  end

  attr :source_token, :any
  attr :count, :string
  attr :fade_in, :boolean, default: false

  def inserts_badge(assigns) do
    assigns = assigns |> assign(:id, "source-#{assigns.source_token}-inserts-#{assigns.count}")

    ~H"""
    <small class="my-badge my-badge-info tw-transition-colors tw-ease-in" id={@id} phx-mounted={if(@fade_in, do: JS.transition("tw-bg-blue-500", time: 500))}>
      {NumberFormat.delimit(@count)}
    </small>
    """
  end

  attr :title, :string, required: true
  attr :id, :string, required: true
  attr :placement, :string, default: "top"
  attr :class, :string, default: ""
  attr :tooltip_class, :string, default: ""
  attr :html, :boolean, default: false
  attr :rest, :global
  slot :inner_block

  def tooltip(assigns) do
    ~H"""
    <span class={["logflare-tooltip", @class]} id={@id} data-placement={@placement} data-title={@title} data-custom-class={@tooltip_class} data-html={@html && "true"} {@rest}>
      {render_slot(@inner_block)}
    </span>
    """
  end

  @spec pipeline_count(Source.t()) :: non_neg_integer()
  def pipeline_count(source) do
    name = Backends.via_source(source.id, BigQueryPipeline, nil)

    if GenServer.whereis(name) do
      DynamicPipeline.pipeline_count(name)
    else
      0
    end
  end

  defp metric_id(source, key), do: [to_string(source.token), "-", key]
  defp rate_limit_warning?(source, limit), do: source.metrics.avg >= 0.80 * limit
  defp fields_limit_warning?(source, limit), do: source.metrics.fields > limit

  defp description_to_html(description) when is_binary(description) do
    description
    |> Phoenix.HTML.html_escape()
    |> Phoenix.HTML.safe_to_string()
    |> String.replace("\n", "<br>")
  end

  defp description_to_html(_), do: nil
end
