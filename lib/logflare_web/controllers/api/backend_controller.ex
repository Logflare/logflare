defmodule LogflareWeb.Api.BackendController do
  use LogflareWeb, :controller
  use OpenApiSpex.ControllerSpecs

  alias Ecto.Changeset
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.HttpBased.Headers
  alias Logflare.Backends.Backend
  alias LogflareWeb.OpenApi.Accepted
  alias LogflareWeb.OpenApi.Created
  alias LogflareWeb.OpenApi.List
  alias LogflareWeb.OpenApi.NotFound
  alias LogflareWeb.OpenApi.UnprocessableEntity
  alias LogflareWeb.OpenApiSchemas.BackendApiParams
  alias LogflareWeb.OpenApiSchemas.BackendApiSchema
  alias LogflareWeb.OpenApiSchemas.BackendConnectionTest
  alias LogflareWeb.OpenApiSchemas.BackendConnectionTestConfigParams
  alias LogflareWeb.OpenApiSchemas.BackendConnectionTestParams

  @redacted_value Headers.redacted_value()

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

  operation(:create,
    summary: "Create backend",
    request_body: BackendApiParams.params(),
    responses: %{
      201 => Created.response(BackendApiSchema),
      404 => NotFound.response(),
      422 => UnprocessableEntity.response()
    }
  )

  def create(%{assigns: %{user: user}} = conn, params) do
    with {:ok, backend} <- Backends.create_backend(user, params) do
      conn
      |> put_status(201)
      |> json(backend)
    end
  end

  operation(:update,
    summary: "Update backend",
    parameters: [token: [in: :path, description: "Backend Token", type: :string]],
    request_body: BackendApiParams.params(),
    responses: %{
      204 => Accepted.response(),
      200 => Accepted.response(BackendApiSchema),
      404 => NotFound.response(),
      422 => UnprocessableEntity.response()
    }
  )

  def update(%{assigns: %{user: user}} = conn, %{"token" => token} = params) do
    with {:ok, backend} <- Backends.fetch_backend_by(token: token, user_id: user.id),
         {:ok, updated} <-
           Backends.update_backend(backend, restore_redacted_headers(params, backend)) do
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

  operation(:delete,
    summary: "Delete backend",
    parameters: [token: [in: :path, description: "Backend Token", type: :string]],
    responses: %{
      204 => Accepted.response(),
      404 => NotFound.response()
    }
  )

  def delete(%{assigns: %{user: user}} = conn, %{"token" => token}) do
    with {:ok, backend} <- Backends.fetch_backend_by(token: token, user_id: user.id),
         {:ok, _} <- Backends.delete_backend(backend) do
      conn
      |> Plug.Conn.send_resp(204, [])
      |> Plug.Conn.halt()
    end
  end

  operation(:test_connection,
    summary: "Test backend connection",
    description:
      "Tests the saved backend. A `config` in the body is merged over the saved config, as an update would merge it, and is not saved.",
    parameters: [token: [in: :path, description: "Backend Token", type: :string]],
    request_body:
      {"Config to test in place of the saved values", "application/json",
       BackendConnectionTestConfigParams, required: false},
    responses: %{
      200 => BackendConnectionTest.response(),
      404 => NotFound.response(),
      422 => UnprocessableEntity.response()
    }
  )

  def test_connection(%{assigns: %{user: user}} = conn, %{"token" => token} = params) do
    with {:ok, backend} <- Backends.fetch_backend_by(token: token, user_id: user.id),
         {:ok, backend} <- merge_test_config(backend, params) do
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

  # Merged by the same changeset an update uses, so a test and a save of the same config agree.
  # Only the config is taken: a test never changes the backend's type.
  defp merge_test_config(backend, %{"config" => config}) when is_map(config) do
    params = restore_redacted_headers(%{"config" => config}, backend)

    with {:ok, merged} <- backend |> Backend.changeset(params) |> Changeset.apply_action(:update) do
      {:ok, Backends.typecast_config_string_map_to_atom_map(merged)}
    end
  end

  defp merge_test_config(backend, _params), do: {:ok, backend}

  # Credential-bearing header values are served as the redacted sentinel, so a client that edits
  # one header sends the others back redacted. Swap each for its saved value, matched
  # case-insensitively, so the sentinel is never saved or tested as a secret. Not every adaptor
  # does this in `cast_config/2`. A sentinel with no saved value is dropped.
  defp restore_redacted_headers(
         %{"config" => %{"headers" => %{} = headers} = config} = params,
         %Backend{} = backend
       ) do
    saved = Headers.normalize_keys(Map.get(backend.config_encrypted || %{}, :headers) || %{})

    restored =
      Enum.reduce(headers, %{}, fn
        {key, @redacted_value}, acc ->
          case Map.fetch(saved, Headers.normalize_key(key)) do
            {:ok, value} -> Map.put(acc, key, value)
            :error -> acc
          end

        {key, value}, acc ->
          Map.put(acc, key, value)
      end)

    Map.put(params, "config", Map.put(config, "headers", restored))
  end

  defp restore_redacted_headers(params, _backend), do: params

  defp render_connection_test(conn, :ok), do: json(conn, %{connected?: true})

  defp render_connection_test(conn, {:error, reason}) when is_atom(reason),
    do: json(conn, %{connected?: false, reason: reason})
end
