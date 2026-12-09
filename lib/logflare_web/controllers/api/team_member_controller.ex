defmodule LogflareWeb.Api.TeamMemberController do
  use LogflareWeb, :controller
  use OpenApiSpex.ControllerSpecs

  alias Logflare.TeamMembers
  alias Logflare.Teams

  alias LogflareWeb.OpenApi.Created
  alias LogflareWeb.OpenApi.List
  alias LogflareWeb.OpenApi.NoContent
  alias LogflareWeb.OpenApi.NotFound
  alias LogflareWeb.OpenApi.One
  alias LogflareWeb.OpenApi.UnprocessableEntity

  alias LogflareWeb.OpenApiSchemas.TeamMember
  alias LogflareWeb.OpenApiSchemas.TeamMemberParams

  action_fallback(LogflareWeb.Api.FallbackController)

  tags(["management"])

  @token_param [token: [in: :path, description: "Team Token", type: :string]]

  operation(:index,
    summary: "List team members",
    parameters: @token_param,
    responses: %{
      200 => List.response(TeamMember),
      404 => NotFound.response()
    }
  )

  @spec index(Plug.Conn.t(), map()) :: Plug.Conn.t() | {:error, :not_found}
  def index(%{assigns: %{user: user}} = conn, %{"token" => token}) do
    with {:ok, team} <- Teams.fetch_team_by(token: token, user_id: user.id) do
      json(conn, TeamMembers.list_members(team))
    end
  end

  operation(:create,
    summary: "Add team member",
    description:
      "Adds a pending member by email. The person joins the team when they sign in with this email, verified by the provider. Returns 200 with the member when the email is already a member.",
    parameters: @token_param,
    request_body: TeamMemberParams.params(),
    responses: %{
      200 => One.response(TeamMember),
      201 => Created.response(TeamMember),
      404 => NotFound.response(),
      422 => UnprocessableEntity.response()
    }
  )

  @spec create(Plug.Conn.t(), map()) :: Plug.Conn.t() | {:error, :not_found | Ecto.Changeset.t()}
  def create(%{assigns: %{user: user}, body_params: body_params} = conn, %{"token" => token}) do
    with {:ok, team} <- Teams.fetch_team_by(token: token, user_id: user.id),
         {:ok, result, member} <- TeamMembers.add_member(team, body_params) do
      conn
      |> put_status(create_status(result))
      |> json(member)
    end
  end

  operation(:delete,
    summary: "Remove team member",
    description:
      "Removes an active or pending member. An active member loses access at once. The account owner cannot be removed.",
    parameters: @token_param ++ [email: [in: :path, description: "Member Email", type: :string]],
    responses: %{
      204 => NoContent.response(),
      404 => NotFound.response(),
      422 => UnprocessableEntity.response()
    }
  )

  @spec delete(Plug.Conn.t(), map()) :: Plug.Conn.t() | {:error, :not_found | Ecto.Changeset.t()}
  def delete(%{assigns: %{user: user}} = conn, %{"token" => token, "email" => email}) do
    with {:ok, team} <- Teams.fetch_team_by(token: token, user_id: user.id),
         :ok <- TeamMembers.remove_member(team, email) do
      send_resp(conn, 204, "")
    end
  end

  @spec create_status(:created | :exists) :: 200 | 201
  defp create_status(:created), do: 201
  defp create_status(:exists), do: 200
end
