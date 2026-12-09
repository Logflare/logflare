defmodule LogflareWeb.OpenApiSchemas.TeamMemberParams do
  @moduledoc "The request body to add a team member."

  alias OpenApiSpex.Schema

  @properties %{
    email: %Schema{type: :string, format: :email, maxLength: 254}
  }

  use LogflareWeb.OpenApi, properties: @properties, required: [:email]
end
