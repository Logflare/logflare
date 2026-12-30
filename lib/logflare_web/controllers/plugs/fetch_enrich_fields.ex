defmodule LogflareWeb.Plugs.FetchEnrichFields do
  @moduledoc """
  Parses the `lf-enrich-fields` header into `conn.assigns.enrich_fields`. A malformed header
  rejects the request with a 400 before anything is ingested.
  """

  import Plug.Conn

  alias Logflare.Logs.EnrichFields

  @header "lf-enrich-fields"

  def init(_opts), do: nil

  def call(conn, _opts) do
    case conn |> get_req_header(@header) |> Enum.join(",") |> EnrichFields.parse() do
      {:ok, fields} ->
        assign(conn, :enrich_fields, fields)

      {:error, message} ->
        conn
        |> put_resp_content_type("application/json")
        |> send_resp(400, Jason.encode!(%{message: "#{@header} #{message}"}))
        |> halt()
    end
  end
end
