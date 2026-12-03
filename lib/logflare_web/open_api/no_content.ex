defmodule LogflareWeb.OpenApi.NoContent do
  @moduledoc """
  The OpenAPI response of an operation that returns 204 and no body.
  """

  @spec response() :: String.t()
  def response, do: "No Content"
end
