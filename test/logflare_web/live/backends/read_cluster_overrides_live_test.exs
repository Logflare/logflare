defmodule LogflareWeb.Backends.ReadClusterOverridesLiveTest do
  use LogflareWeb.ConnCase

  alias Logflare.Backends
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.Repo

  @rule %{"match" => %{"endpoint_id" => 42}, "read_cluster" => "quarantine"}
  @other_rule %{"match" => %{"endpoint_name" => "logs"}, "read_cluster" => "quarantine"}
  @form "#read-routing-rules-form"
  @out_of_range_id 9_223_372_036_854_775_808

  setup %{conn: conn} do
    insert(:plan)
    owner = insert(:user, admin: false)
    insert(:team, user: owner)

    backend =
      insert(:backend,
        user: owner,
        type: :clickhouse,
        config: %{url: "http://localhost:8123", port: 8123, database: "default"}
      )

    %{conn: login_user(conn, owner), owner: owner, backend: backend}
  end

  test "pausing writes hides the editor and rejects saves from an open editor",
       %{conn: conn, backend: backend, owner: owner} do
    assert {:ok, _} = Backends.configure_read_cluster_overrides(owner, backend, [@rule])
    path = ~p"/backends/#{backend.id}/edit"
    {:ok, open_view, _html} = live_with_redirect(conn, path)
    open_view |> element(~s(button[aria-label="Remove rule 1"])) |> render_click()

    on_exit(fn ->
      Application.put_env(:logflare, :clickhouse_read_routing_writes_enabled, true)
    end)

    Application.put_env(:logflare, :clickhouse_read_routing_writes_enabled, false)

    {:ok, new_view, _html} = live_with_redirect(conn, path)
    refute has_element?(new_view, @form)
    assert has_element?(new_view, "#backend-query-class-settings-#{backend.id}")

    assert open_view |> form(@form) |> render_submit() =~ "Read routing rule saves are disabled."
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == [@rule]
  end

  test "adds, validates, reorders and clears rules without saving the connection form",
       %{conn: conn, backend: backend, owner: owner} do
    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(owner, backend, [@rule, @other_rule])

    {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")
    assert has_element?(view, @form)
    reject(Backends, :update_backend, 2)

    view |> element(~s(button[aria-label="Move rule 2 up"])) |> render_click()
    view |> form(@form) |> render_submit()
    assert has_element?(view, "[role=status]", "Read routing rules saved")
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == [@other_rule, @rule]

    view |> element("button", "Add rule") |> render_click()
    view |> form(@form, row_fields(view, 3, %{"read_cluster" => "missing"})) |> render_submit()
    assert has_element?(view, "#read-routing-rules-error", "Rule 3:")

    view
    |> form(
      @form,
      row_fields(view, 3, %{"read_cluster" => "quarantine", "labels" => "project=example"})
    )
    |> render_submit()

    assert [@other_rule, @rule, %{"match" => %{"project" => "example"}}] =
             Backends.get_backend(backend.id).config.read_cluster_overrides

    for _ <- 1..3 do
      view |> element(~s(button[aria-label="Remove rule 1"])) |> render_click()
    end

    view |> form(@form) |> render_submit()
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == []
  end

  test "warns about missing labels using the selected historical version", context do
    endpoint =
      insert(:endpoint, user: context.owner, backend: context.backend, labels: "caller_agent")

    insert(:endpoint_version,
      endpoint: endpoint,
      version_number: 2,
      snapshot_overrides: %{"labels" => "project=@ref,region=west", "name" => "old-logs"}
    )

    {:ok, view, _html} =
      live_with_redirect(context.conn, ~p"/backends/#{context.backend.id}/edit")

    view |> element("button", "Add rule") |> render_click()
    assert has_element?(view, "small[id$='-labels-help'] code", "endpoint_version=1")

    view
    |> form(
      @form,
      row_fields(view, 1, %{
        "endpoint_id" => to_string(endpoint.id),
        "endpoint_name" => "old-logs",
        "read_cluster" => "quarantine",
        "labels" => "project=example\ncaller_agent=datadog\nregion=east\nendpoint_version=2"
      })
    )
    |> render_submit()

    assert has_element?(view, "[role=status]", "Read routing rules saved")

    assert has_element?(
             view,
             "[id$='-warning']",
             "Endpoint version 2 does not allow these labels:"
           )

    assert has_element?(view, "[id$='-warning']", "caller_agent.")

    assert has_element?(
             view,
             "[id$='-warning'] p",
             ~s(Endpoint version 2 fixes region to "west", but this rule requires "east".)
           )

    refute has_element?(view, "[id$='-warning']", "project")

    view
    |> form(@form, row_fields(view, 1, %{"endpoint_name" => "", "labels" => "project=example"}))
    |> render_submit()

    assert has_element?(
             view,
             "[id$='-warning']",
             "The latest endpoint version does not allow these labels:"
           )

    assert has_element?(view, "[id$='-warning']", "project.")
    refute has_element?(view, "[id$='-warning']", "will not match")
  end

  test "warns about conflicting fixed labels without rejecting the rule", context do
    endpoint =
      insert(:endpoint,
        user: context.owner,
        backend: context.backend,
        labels: "project=alpha,caller_agent,region=@region"
      )

    {:ok, view, _html} =
      live_with_redirect(context.conn, ~p"/backends/#{context.backend.id}/edit")

    view |> element("button", "Add rule") |> render_click()

    for {project, previous_project} <- [{"beta", nil}, {"alpha", "beta"}] do
      draft =
        row_fields(view, 1, %{
          "endpoint_id" => to_string(endpoint.id),
          "read_cluster" => "quarantine",
          "labels" => "project=#{project}\ncaller_agent=datadog\nregion=east"
        })

      view |> form(@form, draft) |> put_submitter("button[value=check]") |> render_submit()

      assert has_element?(view, "[role=status]", "Draft checked. No changes saved.")

      persisted = Backends.get_backend(context.backend.id).config[:read_cluster_overrides] || []

      assert Enum.map(persisted, & &1["match"]["project"]) ==
               Enum.filter([previous_project], & &1)

      if project == "beta" do
        assert has_element?(
                 view,
                 "[id$='-warning'] p",
                 ~s(The latest endpoint version fixes project to "alpha", but this rule requires "beta".)
               )

        refute has_element?(view, "[id$='-warning']", "caller_agent")
        refute has_element?(view, "[id$='-warning']", "region")
      else
        refute has_element?(view, "[id$='-warning']")
      end

      view |> form(@form, draft) |> render_submit()
      assert has_element?(view, "[role=status]", "Read routing rules saved")
    end
  end

  test "can save and reopen rules whose endpoint name is ambiguous", context do
    for labels <- ["project", "region"] do
      insert(:endpoint,
        user: context.owner,
        backend: context.backend,
        name: "logs",
        labels: labels
      )
    end

    edit_path = ~p"/backends/#{context.backend.id}/edit"
    {:ok, view, _html} = live_with_redirect(context.conn, edit_path)
    view |> element("button", "Add rule") |> render_click()

    view
    |> form(
      @form,
      row_fields(view, 1, %{
        "endpoint_name" => "logs",
        "read_cluster" => "quarantine",
        "labels" => "project=example"
      })
    )
    |> render_submit()

    assert has_element?(view, "[role=status]", "Read routing rules saved")
    refute has_element?(view, "[id$='-warning']")
    {:ok, reopened, _html} = live_with_redirect(context.conn, edit_path)
    assert has_element?(reopened, "textarea", "project=example")
    refute has_element?(reopened, "[id$='-warning']")
  end

  test "rejects an out-of-range endpoint ID before saving", context do
    {:ok, view, _html} =
      live_with_redirect(context.conn, ~p"/backends/#{context.backend.id}/edit")

    view |> element("button", "Add rule") |> render_click()

    view
    |> form(
      @form,
      row_fields(view, 1, %{
        "endpoint_id" => Integer.to_string(@out_of_range_id),
        "labels" => "project=example",
        "read_cluster" => "quarantine"
      })
    )
    |> render_submit()

    assert has_element?(view, "#read-routing-rules-error", "positive 64-bit integer")
    assert Backends.get_backend(context.backend.id).config[:read_cluster_overrides] in [nil, []]
  end

  test "can load and remove a rule with an invalid persisted endpoint ID", context do
    backend = Backends.get_backend(context.backend.id)

    rule = %{
      "match" => %{"endpoint_id" => @out_of_range_id, "project" => "example"},
      "read_cluster" => "quarantine"
    }

    backend
    |> Ecto.Changeset.change(
      config_encrypted: Map.put(backend.config_encrypted, "read_cluster_overrides", [rule])
    )
    |> Repo.update!()

    {:ok, view, _html} = live_with_redirect(context.conn, ~p"/backends/#{backend.id}/edit")
    assert has_element?(view, "#{@form} input[value='#{@out_of_range_id}']")

    view |> element(~s(button[aria-label="Remove rule 1"])) |> render_click()
    view |> form(@form) |> render_submit()

    assert has_element?(view, "[role=status]", "Read routing rules saved")
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == []
  end

  test "saving an unrelated edit preserves the exact target label", context do
    assert {:ok, backend} =
             Backends.update_backend(context.backend, %{
               config: %{
                 read_only_urls: %{
                   "cold" => "http://localhost:8123",
                   "cold " => "http://localhost:8123"
                 }
               }
             })

    rule = %{@rule | "read_cluster" => "cold "}
    assert {:ok, _} = Backends.configure_read_cluster_overrides(context.owner, backend, [rule])
    {:ok, view, _html} = live_with_redirect(context.conn, ~p"/backends/#{backend.id}/edit")

    view |> form(@form, row_fields(view, 1, %{"note" => "Updated note"})) |> render_submit()

    assert has_element?(view, "[role=status]", "Read routing rules saved")

    assert Backends.get_backend(backend.id).config.read_cluster_overrides == [
             Map.put(rule, "note", "Updated note")
           ]
  end

  test "preserves conditions that cannot round-trip through the line editor", context do
    original = %{
      "match" => %{"project" => "weekly\nregion=west", "scope=team" => "read"},
      "read_cluster" => "quarantine"
    }

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.owner, context.backend, [original])

    {:ok, view, _html} =
      live_with_redirect(context.conn, ~p"/backends/#{context.backend.id}/edit")

    assert has_element?(view, "#{@form} textarea[readonly]")

    assert has_element?(view, "#{@form} small", "They will be saved unchanged.")

    view |> form(@form, row_fields(view, 1, %{"note" => "Updated note"})) |> render_submit()

    assert has_element?(view, "[role=status]", "Read routing rules saved")

    assert Backends.get_backend(context.backend.id).config.read_cluster_overrides == [
             Map.put(original, "note", "Updated note")
           ]
  end

  test "preserves single-line fields that a browser cannot round-trip", context do
    original = %{@rule | "match" => %{"endpoint_name" => "daily\r\nlogs", "label" => "api\npaid"}}

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.owner, context.backend, [original])

    {:ok, view, _html} =
      live_with_redirect(context.conn, ~p"/backends/#{context.backend.id}/edit")

    assert has_element?(view, "#{@form} input[readonly][name$='[endpoint_name]']")
    assert has_element?(view, "#{@form} input[readonly][name$='[label]']")
    assert has_element?(view, "#{@form} small", "This value contains line breaks")

    fields = %{"endpoint_name" => "dailylogs", "label" => "apipaid", "note" => "Updated note"}
    view |> form(@form, row_fields(view, 1, fields)) |> render_change()
    view |> form(@form, row_fields(view, 1, fields)) |> render_submit()

    assert has_element?(view, "[role=status]", "Read routing rules saved")

    assert Backends.get_backend(context.backend.id).config.read_cluster_overrides == [
             Map.put(original, "note", "Updated note")
           ]
  end

  test "saving a class refreshes all target suggestions without resetting a draft or its save baseline",
       %{conn: conn, owner: owner, backend: backend} do
    url = "http://localhost:8123"

    assert {:ok, backend} =
             Backends.update_backend(backend, %{
               config: %{read_only_urls: %{"west" => url}, default_read_cluster: "west"}
             })

    {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")
    assert has_element?(view, "datalist option[value='west']")
    refute has_element?(view, "datalist option[value='api_paid']")

    assert {:ok, backend} =
             Backends.update_backend(backend, %{
               config: %{read_only_urls: %{"east" => url}, default_read_cluster: "east"}
             })

    view |> element("button", "Add rule") |> render_click()
    draft = row_fields(view, 1, %{"endpoint_name" => "draft", "read_cluster" => "east"})
    view |> form(@form, draft) |> put_submitter("button[value=check]") |> render_submit()
    assert has_element?(view, "datalist option[value='east']")
    refute has_element?(view, "datalist option[value='west']")

    assert {:ok, _} = Backends.configure_read_cluster_overrides(owner, backend, [@rule])

    view
    |> form("#query-class-settings-form",
      query_class_settings: %{
        "default" => %{"priority" => "5"},
        "api_paid" => %{"priority" => "10"}
      }
    )
    |> render_submit()

    TestUtils.retry_assert(fn ->
      assert has_element?(view, "datalist option[value='api_paid']")
    end)

    assert has_element?(view, "datalist option[value='east']")
    refute has_element?(view, "datalist option[value='west']")
    assert has_element?(view, "#{@form} input[value='draft']")
    assert has_element?(view, "#{@form} input[value='east']")

    view |> element("#query-class-settings-form button[phx-click=clear]") |> render_click()

    TestUtils.retry_assert(fn ->
      refute has_element?(view, "datalist option[value='api_paid']")
    end)

    assert has_element?(view, "datalist option[value='east']")
    assert has_element?(view, "#{@form} input[value='draft']")

    view |> form(@form) |> render_submit()
    assert has_element?(view, "#read-routing-rules-error", "Reload this page")
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == [@rule]
  end

  test "a stale browser draft cannot overwrite another save", %{
    conn: conn,
    backend: backend,
    owner: owner
  } do
    {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")
    assert {:ok, _} = Backends.configure_read_cluster_overrides(owner, backend, [@rule])

    view |> element("button", "Add rule") |> render_click()

    view
    |> form(
      @form,
      row_fields(view, 1, %{"endpoint_name" => "logs", "read_cluster" => "quarantine"})
    )
    |> render_submit()

    assert has_element?(view, "#read-routing-rules-error", "Reload this page")
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == [@rule]
  end

  test "a database connection failure preserves the draft for retry", %{
    conn: conn,
    owner: owner,
    backend: backend
  } do
    assert {:ok, _} = Backends.configure_read_cluster_overrides(owner, backend, [@rule])
    {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")
    view |> element("button", "Add rule") |> render_click()
    draft = row_fields(view, 2, %{"endpoint_name" => "logs", "read_cluster" => "quarantine"})

    stub(Repo, :transact, fn _fun ->
      raise DBConnection.ConnectionError, message: "database unavailable"
    end)

    view |> form(@form, draft) |> render_submit()
    assert has_element?(view, "#read-routing-rules-error", "Try saving again")
    assert has_element?(view, "#{@form} input[value='logs']")
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == [@rule]

    stub(Repo, :transact, &Mimic.call_original(Repo, :transact, [&1]))
    view |> form(@form) |> render_submit()
    refute has_element?(view, "#read-routing-rules-error")
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == [@rule, @other_rule]
  end

  test "reordering and removing rules clears outdated validation positions", %{
    conn: conn,
    owner: owner,
    backend: backend
  } do
    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(owner, backend, [@rule, @other_rule])

    {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")
    draft = row_fields(view, 1, %{"read_cluster" => "missing"})

    view |> form(@form, draft) |> render_submit()
    assert has_element?(view, "#read-routing-rules-error", "Rule 1:")
    view |> element(~s(button[aria-label="Move rule 1 down"])) |> render_click()
    refute has_element?(view, "#read-routing-rules-error")

    view |> form(@form) |> render_submit()
    assert has_element?(view, "#read-routing-rules-error", "Rule 2:")
    view |> element(~s(button[aria-label="Remove rule 2"])) |> render_click()
    refute has_element?(view, "#read-routing-rules-error")

    view |> form(@form) |> render_submit()
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == [@other_rule]
  end

  test "Check rules validates against the current targets without saving the draft", context do
    %{conn: conn, owner: owner, backend: backend} = context
    policy = %{"default" => %{"priority" => 5}, "api_paid" => %{"priority" => 10}}
    assert {:ok, _} = Backends.configure_query_class_settings(owner, backend, policy)
    {:ok, view, _html} = live_with_redirect(conn, ~p"/backends/#{backend.id}/edit")
    assert has_element?(view, "datalist option[value='api_paid']")

    assert {:ok, _} = Backends.configure_query_class_settings(owner, backend, %{})
    view |> element("button", "Add rule") |> render_click()
    draft = row_fields(view, 1, %{"endpoint_name" => "logs", "read_cluster" => "api_paid"})
    view |> form(@form, draft) |> put_submitter("button[value=check]") |> render_submit()

    assert has_element?(
             view,
             "#read-routing-rules-error",
             "target must have a read cluster or query-class policy"
           )

    refute has_element?(view, "datalist option[value='api_paid']")
    assert has_element?(view, "#{@form} input[value='api_paid']")

    assert {:ok, _} = Backends.configure_query_class_settings(owner, backend, policy)
    view |> form(@form) |> put_submitter("button[value=check]") |> render_submit()

    assert has_element?(view, "[role=status]", "Draft checked. No changes saved.")
    assert Backends.get_backend(backend.id).config[:read_cluster_overrides] in [nil, []]
  end

  test "label warning lookup failures do not block saving, checking, or reopening rules", %{
    conn: conn,
    owner: owner,
    backend: backend
  } do
    endpoint = insert(:endpoint, user: owner, backend: backend, labels: "project=example")
    endpoint_id = endpoint.id
    owner_id = owner.id
    path = ~p"/backends/#{backend.id}/edit"
    {:ok, view, _html} = live_with_redirect(conn, path)

    stub(Repo, :get_by, fn
      EndpointQuery, [id: ^endpoint_id, user_id: ^owner_id] ->
        raise DBConnection.ConnectionError, message: "label lookup unavailable"

      query, filters ->
        Mimic.call_original(Repo, :get_by, [query, filters])
    end)

    view |> element("button", "Add rule") |> render_click()

    draft =
      row_fields(view, 1, %{
        "endpoint_id" => Integer.to_string(endpoint_id),
        "labels" => "project=example",
        "read_cluster" => "quarantine"
      })

    view |> form(@form, draft) |> render_submit()
    assert has_element?(view, "[role=status]", "Read routing rules saved")
    assert has_element?(view, "#read-routing-label-warnings-unavailable")

    assert [%{"match" => %{"endpoint_id" => ^endpoint_id, "project" => "example"}}] =
             Backends.get_backend(backend.id).config.read_cluster_overrides

    {:ok, reopened, _html} = live_with_redirect(conn, path)
    assert has_element?(reopened, "#read-routing-label-warnings-unavailable")
    reopened |> form(@form) |> put_submitter("button[value=check]") |> render_submit()
    assert has_element?(reopened, "[role=status]", "Draft checked. No changes saved.")
    assert has_element?(reopened, "#read-routing-label-warnings-unavailable")

    reopened |> element(~s(button[aria-label="Remove rule 1"])) |> render_click()
    refute has_element?(reopened, "#read-routing-label-warnings-unavailable")

    reopened |> form(@form) |> render_submit()
    refute has_element?(reopened, "#read-routing-label-warnings-unavailable")
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == []
  end

  defp row_fields(view, index, fields) do
    id =
      view
      |> render()
      |> Floki.parse_fragment!()
      |> Floki.find("#{@form} fieldset")
      |> Enum.at(index - 1)
      |> Floki.attribute("id")
      |> List.first()
      |> String.replace_prefix("routing-rule-", "")

    %{"rules" => %{id => fields}}
  end
end
