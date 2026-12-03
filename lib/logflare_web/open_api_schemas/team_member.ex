defmodule LogflareWeb.OpenApiSchemas.TeamMember do
  @moduledoc "A member of a team. The account owner is not a member."

  alias OpenApiSpex.Schema

  @properties %{
    email: %Schema{type: :string, format: :email},
    name: %Schema{type: :string, nullable: true},
    status: %Schema{
      type: :string,
      enum: ["pending", "active", "expired"],
      description:
        "`pending` until the person signs in with this email, verified by the provider. Then `active`. A pending member that does not join in 30 days is `expired`. Add the email again to renew it."
    },
    inserted_at: %Schema{type: :string, format: :"date-time"},
    updated_at: %Schema{type: :string, format: :"date-time"}
  }

  use LogflareWeb.OpenApi,
    properties: @properties,
    required: [:email, :name, :status, :inserted_at, :updated_at]
end
