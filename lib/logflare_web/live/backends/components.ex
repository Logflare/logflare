defmodule LogflareWeb.Backends.Components do
  use Phoenix.Component

  import LogflareWeb.CoreComponents, only: [button: 1]
  import PhoenixHTMLHelpers.Form
  import Phoenix.HTML.Form

  alias Logflare.Backends.Adaptor.HttpBased.Headers
  alias Logflare.Backends.Backend

  # TODO: Extract common components (e.g. inputs) from backend_form

  attr :form, :any, required: true, doc: "the backend's :config inner form"

  @doc """
  Key/value inputs for a backend's user-supplied HTTP headers.

  Renders one blank row beyond the stored headers so another can always be added. Stored
  values are masked, and the hidden `header{i}_stored_key` carries the original key so
  `BackendsLive.header_value/3` can restore the real value on submit.
  """
  def header_inputs(assigns) do
    stored = input_value(assigns.form, :headers) || %{}

    fields =
      stored
      |> Enum.sort_by(fn {key, _value} -> key end)
      |> Stream.concat(Stream.repeatedly(fn -> {"", ""} end))
      |> Enum.take(max(map_size(stored) + 1, 2))

    assigns = assign(assigns, :fields, fields)

    ~H"""
    <div :for={{{key, value}, i} <- Enum.with_index(@fields, 1)} class="form-group">
      {label(@form, "header#{i}_key", "Custom header #{i} - Key")}
      {text_input(@form, "header#{i}_key", value: key, class: "form-control")}
      {label(@form, "header#{i}_value", "Custom header #{i} - Value")}
      {text_input(@form, "header#{i}_value", value: Headers.mask_value(value), class: "form-control")}
      {hidden_input(@form, "header#{i}_stored_key", value: key)}
    </div>
    """
  end

  @doc "Shows the delivery status and asks for confirmation before disabling a backend."
  attr :backend, Backend, required: true
  attr :id_suffix, :string, default: ""

  @spec backend_toggle(map()) :: Phoenix.LiveView.Rendered.t()
  def backend_toggle(assigns) do
    ~H"""
    <span id={"backend-status#{@id_suffix}"} class={"badge badge-pill #{if @backend.enabled, do: "badge-success", else: "badge-secondary"}"}>
      {if @backend.enabled, do: "Enabled", else: "Disabled"}
    </span>
    <.button
      id={"toggle-backend#{@id_suffix}"}
      phx-click="toggle_backend"
      phx-value-backend_id={@backend.id}
      phx-value-enabled={to_string(!@backend.enabled)}
      variant={if @backend.enabled, do: "warning", else: "success"}
      class="btn-sm tw-mr-0 tw-px-2 tw-py-0.5 tw-text-xs tw-leading-normal"
      data-confirm={
        if @backend.enabled,
          do: "Disable this destination? New events will stop being routed after the change propagates. Queued or in-flight events may still be delivered."
      }
    >
      {if @backend.enabled, do: "Disable", else: "Enable"}
    </.button>
    """
  end

  attr :status, :atom, values: [:ok, :error, :loading]

  def status_indicator(assigns) do
    ~H"""
    <.async_result :let={_ok} assign={@status}>
      <:loading><.indicator icon="spinner" color="tw-text-white" animation="tw-animate-spin" /></:loading>
      <:failed :let={reason}>
        <.indicator icon="times" color="tw-text-red-500" />
        <span class="inline-block tw-mx-15">
          {status_error_message(reason)}
        </span>
      </:failed>
      <.indicator icon="check" color="tw-text-green-500" />
    </.async_result>
    """
  end

  defp indicator(assigns) do
    animation = if assigns[:animation], do: assigns.animation, else: ""
    assigns = assign(assigns, animation: animation)

    ~H"""
    <i class={"inline-block fas fa-#{@icon} #{@color} tw-align-middle tw-text-2xl #{@animation}"}></i>
    """
  end

  defp status_error_message({:error, %Logflare.Backends.QueryError{} = query_error}) do
    LogflareWeb.QueryErrorHelpers.query_error_message(query_error)
  end

  defp status_error_message(_reason) do
    LogflareWeb.QueryErrorHelpers.generic_query_error_message()
  end
end
