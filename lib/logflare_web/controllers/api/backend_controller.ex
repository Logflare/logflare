defmodule LogflareWeb.Api.BackendController do
  use LogflareWeb, :controller
  use OpenApiSpex.ControllerSpecs

  alias Logflare.Backends
  alias LogflareWeb.OpenApi
  alias LogflareWeb.OpenApi.Accepted
  alias LogflareWeb.OpenApi.Created
  alias LogflareWeb.OpenApi.List
  alias LogflareWeb.OpenApi.NotFound
  alias LogflareWeb.OpenApi.Unauthorized
  alias LogflareWeb.OpenApi.UnprocessableEntity
  alias LogflareWeb.OpenApiSchemas.BackendApiParams
  alias LogflareWeb.OpenApiSchemas.BackendApiSchema
  alias LogflareWeb.OpenApiSchemas.BackendConnectionTest
  alias LogflareWeb.OpenApiSchemas.BackendConnectionTestParams

  action_fallback(LogflareWeb.Api.FallbackController)

  tags(["management"])

  operation(:index,
    summary: "List backends. Default managed backends are not included.",
    responses: %{200 => List.response(BackendApiSchema)}
  )

  def index(%{assigns: %{user: user}} = conn, params) do
    backends = Backends.list_backends(user_id: user.id, metadata: params["metadata"])
    json(conn, backends)
  end

  operation(:show,
    summary: "Fetch backend",
    parameters: [token: [in: :path, description: "Backend token", type: :string]],
    responses: %{
      200 => BackendApiSchema.response(),
      404 => NotFound.response()
    }
  )

  def show(%{assigns: %{user: user}} = conn, %{"token" => token}) do
    with {:ok, backend} <- Backends.fetch_backend_by(token: token, user_id: user.id) do
      json(conn, backend)
    end
  end

  operation(
    :create,
    OpenApi.private_admin_scope(
      summary: "Create backend",
      request_body: BackendApiParams.params(),
      responses: %{
        201 => Created.response(BackendApiSchema),
        401 => Unauthorized.response(),
        404 => NotFound.response(),
        422 => UnprocessableEntity.response()
      }
    )
  )

  def create(%{assigns: %{user: user}} = conn, params) do
    with {:ok, backend} <- Backends.create_backend(user, params) do
      conn
      |> put_status(201)
      |> json(backend)
    end
  end

  operation(
    :update,
    OpenApi.private_admin_scope(
      summary: "Update backend",
      parameters: [token: [in: :path, description: "Backend Token", type: :string]],
      request_body: BackendApiParams.params(),
      responses: %{
        204 => Accepted.response(),
        200 => Accepted.response(BackendApiSchema),
        401 => Unauthorized.response(),
        404 => NotFound.response(),
        422 => UnprocessableEntity.response()
      }
    )
  )

  def update(%{assigns: %{user: user}} = conn, %{"token" => token} = params) do
    with {:ok, backend} <- Backends.fetch_backend_by(token: token, user_id: user.id),
         {:ok, updated} <- Backends.update_backend(backend, params) do
      conn
      |> case do
        %{method: "PATCH"} ->
          conn
          |> send_resp(204, "")

        %{method: "PUT"} ->
          put_status(conn, 200)
          |> json(updated)
      end
    end
  end

  operation(
    :delete,
    OpenApi.private_admin_scope(
      summary: "Delete backend",
      parameters: [token: [in: :path, description: "Backend Token", type: :string]],
      responses: %{
        204 => Accepted.response(),
        401 => Unauthorized.response(),
        404 => NotFound.response()
      }
    )
  )

  def delete(%{assigns: %{user: user}} = conn, %{"token" => token}) do
    with {:ok, backend} <- Backends.fetch_backend_by(token: token, user_id: user.id),
         {:ok, _} <- Backends.delete_backend(backend) do
      conn
      |> Plug.Conn.send_resp(204, [])
      |> Plug.Conn.halt()
    end
  end

  operation(
    :test_connection,
    OpenApi.private_admin_scope(
      summary: "Test backend connection",
      parameters: [token: [in: :path, description: "Backend Token", type: :string]],
      responses: %{
        200 => BackendConnectionTest.response(),
        401 => Unauthorized.response(),
        404 => NotFound.response()
      }
    )
  )

  def test_connection(%{assigns: %{user: user}} = conn, %{"token" => token}) do
    with {:ok, backend} <- Backends.fetch_backend_by(token: token, user_id: user.id) do
      render_connection_test(conn, Backends.test_connection(backend))
    end
  end

  operation(:test_unsaved_connection,
    summary: "Test a backend connection without saving the backend",
    request_body: BackendConnectionTestParams.params(),
    responses: %{
      200 => BackendConnectionTest.response(),
      422 => UnprocessableEntity.response()
    }
  )

  def test_unsaved_connection(%{assigns: %{user: user}} = conn, params) do
    case Backends.test_unsaved_connection(user, params) do
      {:error, %Ecto.Changeset{}} = error -> error
      result -> render_connection_test(conn, result)
    end
  end

  defp render_connection_test(conn, :ok), do: json(conn, %{connected?: true})

  defp render_connection_test(conn, {:error, reason}) when is_atom(reason),
    do: json(conn, %{connected?: false, reason: reason})
end
