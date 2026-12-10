defmodule LogflareWeb.OpenApiSchemas do
  alias OpenApiSpex.Schema

  defmodule ManagedBy do
    require OpenApiSpex

    OpenApiSpex.schema(%{
      type: :string,
      nullable: true,
      maxLength: 64,
      pattern: "^[A-Za-z0-9][A-Za-z0-9._-]*$",
      description:
        "The tool that manages this resource, for example `logflare-iac`. When set, the web UI cannot edit or delete the resource. The API is not locked. Set to null to unlock the resource; also set managed_by_url to null when it is set. An empty string is rejected.",
      example: "logflare-iac"
    })
  end

  defmodule ManagedByUrl do
    require OpenApiSpex

    OpenApiSpex.schema(%{
      type: :string,
      format: :uri,
      nullable: true,
      maxLength: 2048,
      pattern: "^https?://",
      description:
        "An absolute http or https URL where the resource is managed, for example the repository of its IaC definition. Needs managed_by. The web UI links to it in the notice of a managed resource. Set to null to clear it. An empty string is rejected.",
      example: "https://github.com/acme/logflare-infra"
    })
  end

  defmodule EndpointQuery do
    @properties %{
      result: %Schema{type: :array, items: %Schema{type: :object}},
      error: %Schema{
        oneOf: [
          %Schema{type: :object},
          %Schema{type: :string}
        ]
      }
    }
    use LogflareWeb.OpenApi, properties: @properties, required: []
  end

  defmodule Event do
    @properties %{
      timestamp: %Schema{type: :integer},
      event_message: %Schema{type: :string}
    }
    use LogflareWeb.OpenApi, properties: @properties, required: []
  end

  defmodule LogsCreated do
    @properties %{
      message: %Schema{type: :string, example: "Logged!"}
    }
    use LogflareWeb.OpenApi, properties: @properties, required: []
  end

  defmodule QueryParseResult do
    @properties %{
      result: %Schema{type: :object},
      errors: %Schema{
        oneOf: [
          %Schema{type: :object},
          %Schema{type: :string}
        ]
      }
    }
    use LogflareWeb.OpenApi, properties: @properties, required: [:result]
  end

  defmodule QueryResult do
    @properties %{
      result: %Schema{type: :array, items: %Schema{type: :object}}
    }
    use LogflareWeb.OpenApi, properties: @properties, required: [:result]
  end

  defmodule EndpointApiSchema do
    @properties %{
      id: %Schema{type: :integer},
      description: %Schema{type: :string, nullable: true},
      token: %Schema{type: :string},
      name: %Schema{type: :string},
      query: %Schema{type: :string},
      language: %Schema{type: :string},
      source_mapping: %Schema{type: :object, nullable: true},
      filesystem_cache_policy: %Schema{type: :object, nullable: true, additionalProperties: true},
      sandboxable: %Schema{type: :boolean, nullable: true},
      cache_duration_seconds: %Schema{type: :integer, nullable: true},
      proactive_requerying_seconds: %Schema{type: :integer, nullable: true},
      max_limit: %Schema{type: :integer},
      enable_auth: %Schema{type: :boolean},
      redact_pii: %Schema{type: :boolean},
      enable_dynamic_reservation: %Schema{type: :boolean},
      labels: %Schema{type: :string, nullable: true},
      backend_id: %Schema{type: :integer, nullable: true},
      managed_by: LogflareWeb.OpenApiSchemas.ManagedBy,
      managed_by_url: LogflareWeb.OpenApiSchemas.ManagedByUrl
    }
    use LogflareWeb.OpenApi, properties: @properties, required: [:name, :query]
  end

  defmodule EndpointApiParams do
    @properties %{
      filesystem_cache_policy: %Schema{type: :object, nullable: true, additionalProperties: true},
      description: %Schema{type: :string, nullable: true},
      name: %Schema{type: :string},
      query: %Schema{type: :string},
      language: %Schema{type: :string},
      sandboxable: %Schema{type: :boolean, nullable: true},
      cache_duration_seconds: %Schema{type: :integer, nullable: true},
      proactive_requerying_seconds: %Schema{type: :integer, nullable: true},
      max_limit: %Schema{type: :integer},
      enable_auth: %Schema{type: :boolean},
      redact_pii: %Schema{type: :boolean},
      enable_dynamic_reservation: %Schema{type: :boolean},
      labels: %Schema{type: :string, nullable: true},
      backend_id: %Schema{type: :integer, nullable: true},
      managed_by: LogflareWeb.OpenApiSchemas.ManagedBy,
      managed_by_url: LogflareWeb.OpenApiSchemas.ManagedByUrl
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:name, :query]
  end

  defmodule AccessToken do
    @properties %{
      id: %Schema{type: :integer},
      token: %Schema{type: :string, nullable: true},
      description: %Schema{type: :string, nullable: true},
      scopes: %Schema{type: :string},
      inserted_at: %Schema{type: :string, format: :"date-time"}
    }
    use LogflareWeb.OpenApi, properties: @properties, required: []
  end

  defmodule Notification do
    @properties %{
      team_user_ids_for_email: %Schema{type: :array, items: %Schema{type: :string}},
      team_user_ids_for_sms: %Schema{type: :array, items: %Schema{type: :string}},
      team_user_ids_for_schema_updates: %Schema{type: :array, items: %Schema{type: :string}},
      other_email_notifications: %Schema{type: :string},
      user_email_notifications: %Schema{type: :boolean},
      user_text_notifications: %Schema{type: :boolean},
      user_schema_update_notifications: %Schema{type: :boolean}
    }
    use LogflareWeb.OpenApi, properties: @properties, required: []
  end

  defmodule IngestSource do
    @properties %{
      token: %Schema{type: :string},
      name: %Schema{type: :string}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:token, :name]
  end

  defmodule EnrichmentRule do
    @properties %{
      match: %Schema{type: :string, enum: ["all", "any"]},
      conditions: %Schema{
        type: :array,
        items: %Schema{
          type: :object,
          properties: %{
            path: %Schema{type: :string},
            predicate: %Schema{type: :string},
            value: %Schema{},
            case_insensitive: %Schema{type: :boolean}
          },
          required: [:path, :predicate]
        }
      },
      set_fields: %Schema{type: :object}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:conditions, :set_fields]
  end

  defmodule Source do
    @properties %{
      name: %Schema{type: :string},
      description: %Schema{type: :string, nullable: true},
      service_name: %Schema{type: :string, nullable: true},
      token: %Schema{type: :string},
      id: %Schema{type: :integer},
      favorite: %Schema{type: :boolean},
      webhook_notification_url: %Schema{type: :string, nullable: true},
      api_quota: %Schema{type: :integer},
      slack_hook_url: %Schema{type: :string, nullable: true},
      bigquery_table_ttl: %Schema{type: :integer, nullable: true},
      public_token: %Schema{type: :string, nullable: true},
      bq_table_id: %Schema{type: :string, nullable: true},
      has_rejected_events: %Schema{type: :boolean},
      metrics: %Schema{type: :object, nullable: true},
      notifications: %Schema{type: :object, items: Notification, nullable: true},
      custom_event_message_keys: %Schema{type: :string, nullable: true},
      backends: %Schema{type: :array, items: LogflareWeb.OpenApiSchemas.BackendApiSchema},
      retention_days: %Schema{type: :integer, nullable: true},
      transform_copy_fields: %Schema{type: :string, nullable: true},
      transform_key_values: %Schema{type: :string, nullable: true},
      transform_drop_fields: %Schema{type: :string, nullable: true},
      enrichment_rules: %Schema{
        type: :array,
        items: LogflareWeb.OpenApiSchemas.EnrichmentRule,
        description: "The source's enrichment rules, in order. Sending it replaces every rule."
      },
      bigquery_clustering_fields: %Schema{type: :string, nullable: true},
      default_ingest_backend_enabled?: %Schema{
        type: :boolean,
        description: "Whether this source sends events to the account's default ingest backends."
      },
      notifications_every: %Schema{type: :integer},
      lock_schema: %Schema{type: :boolean},
      validate_schema: %Schema{type: :boolean},
      drop_lql_string: %Schema{type: :string, nullable: true},
      default_search_lql: %Schema{type: :string, nullable: true},
      suggested_keys: %Schema{type: :string, nullable: true},
      disable_tailing: %Schema{type: :boolean, nullable: true},
      bq_storage_write_api: %Schema{type: :boolean, nullable: true},
      labels: %Schema{type: :string, nullable: true},
      managed_by: LogflareWeb.OpenApiSchemas.ManagedBy,
      managed_by_url: LogflareWeb.OpenApiSchemas.ManagedByUrl
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:name]
  end

  defmodule SourceParams do
    @properties %{
      name: %Schema{type: :string},
      description: %Schema{type: :string, nullable: true},
      service_name: %Schema{type: :string, nullable: true},
      favorite: %Schema{type: :boolean},
      webhook_notification_url: %Schema{type: :string, nullable: true},
      bigquery_table_ttl: %Schema{type: :integer, nullable: true},
      slack_hook_url: %Schema{type: :string, nullable: true},
      custom_event_message_keys: %Schema{type: :string, nullable: true},
      notifications: Notification,
      retention_days: %Schema{type: :integer, nullable: true},
      transform_copy_fields: %Schema{type: :string, nullable: true},
      transform_key_values: %Schema{type: :string, nullable: true},
      transform_drop_fields: %Schema{type: :string, nullable: true},
      enrichment_rules: %Schema{
        type: :array,
        items: LogflareWeb.OpenApiSchemas.EnrichmentRule,
        description: "The source's enrichment rules, in order. Sending it replaces every rule."
      },
      bigquery_clustering_fields: %Schema{type: :string, nullable: true},
      default_ingest_backend_enabled?: %Schema{
        type: :boolean,
        description:
          "Whether this source sends events to the account's default ingest backends. Defaults to true on creation. Omitting this field on update leaves the current value unchanged."
      },
      notifications_every: %Schema{type: :integer},
      lock_schema: %Schema{type: :boolean},
      validate_schema: %Schema{type: :boolean},
      drop_lql_string: %Schema{type: :string, nullable: true},
      default_search_lql: %Schema{type: :string, nullable: true},
      suggested_keys: %Schema{type: :string, nullable: true},
      disable_tailing: %Schema{type: :boolean, nullable: true},
      enable_spooling: %Schema{type: :boolean, nullable: true},
      bq_storage_write_api: %Schema{type: :boolean, nullable: true},
      labels: %Schema{type: :string, nullable: true},
      managed_by: LogflareWeb.OpenApiSchemas.ManagedBy,
      managed_by_url: LogflareWeb.OpenApiSchemas.ManagedByUrl
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:name]
  end

  defmodule SourceSchema do
    @properties %{}

    use LogflareWeb.OpenApi, properties: @properties, required: []
  end

  defmodule RuleApiSchema do
    @properties %{
      id: %Schema{type: :integer},
      token: %Schema{type: :string},
      lql_string: %Schema{type: :string},
      backend_id: %Schema{type: :integer},
      source_id: %Schema{type: :integer},
      sink: %Schema{type: :string, nullable: true}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:lql_string]
  end

  defmodule RuleParams do
    @properties %{
      lql_string: %Schema{type: :string},
      backend_id: %Schema{type: :integer},
      source_id: %Schema{type: :integer},
      sink: %Schema{type: :string, nullable: true}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:lql_string]
  end

  defmodule RuleBatchResponse do
    @properties %{
      errors: %Schema{type: :array, items: %Schema{type: :string}},
      results: %Schema{type: :array, items: RuleApiSchema}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:errors, :results]
  end

  defmodule RuleCreateResponse do
    require OpenApiSpex

    OpenApiSpex.schema(%{anyOf: [RuleApiSchema, RuleBatchResponse]})

    def response, do: {"Rule create response", "application/json", __MODULE__}
  end

  defmodule AlertApiCreateParams do
    @properties %{
      name: %Schema{type: :string},
      description: %Schema{type: :string, nullable: true},
      language: %Schema{type: :string},
      query: %Schema{type: :string},
      cron: %Schema{type: :string},
      slack_hook_url: %Schema{type: :string, nullable: true},
      webhook_notification_url: %Schema{type: :string, nullable: true},
      enabled: %Schema{type: :boolean},
      managed_by: LogflareWeb.OpenApiSchemas.ManagedBy,
      managed_by_url: LogflareWeb.OpenApiSchemas.ManagedByUrl,
      backend_ids: %Schema{
        type: :array,
        items: %Schema{type: :integer, minimum: 1},
        description: "Complete replacement set of attached backend IDs"
      }
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:name, :query, :cron]
  end

  defmodule AlertApiUpdateParams do
    @properties %{
      name: %Schema{type: :string},
      description: %Schema{type: :string, nullable: true},
      language: %Schema{type: :string},
      query: %Schema{type: :string},
      cron: %Schema{type: :string},
      slack_hook_url: %Schema{type: :string, nullable: true},
      webhook_notification_url: %Schema{type: :string, nullable: true},
      enabled: %Schema{type: :boolean},
      managed_by: LogflareWeb.OpenApiSchemas.ManagedBy,
      managed_by_url: LogflareWeb.OpenApiSchemas.ManagedByUrl,
      backend_ids: %Schema{
        type: :array,
        items: %Schema{type: :integer, minimum: 1},
        description: "Complete replacement set of attached backend IDs"
      }
    }

    use LogflareWeb.OpenApi, properties: @properties, required: []
  end

  defmodule AlertApiSchema do
    @properties %{
      id: %Schema{type: :integer},
      token: %Schema{type: :string},
      name: %Schema{type: :string},
      description: %Schema{type: :string, nullable: true},
      language: %Schema{type: :string},
      query: %Schema{type: :string},
      cron: %Schema{type: :string},
      slack_hook_url: %Schema{type: :string, nullable: true},
      webhook_notification_url: %Schema{type: :string, nullable: true},
      enabled: %Schema{type: :boolean},
      managed_by: LogflareWeb.OpenApiSchemas.ManagedBy,
      managed_by_url: LogflareWeb.OpenApiSchemas.ManagedByUrl,
      backends: %Schema{type: :array, items: LogflareWeb.OpenApiSchemas.BackendApiSchema}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:name, :query, :cron, :language]
  end

  defmodule KeyValueApiSchema do
    @properties %{
      id: %Schema{type: :integer},
      key: %Schema{type: :string},
      value: %Schema{type: :object}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:key, :value]
  end

  defmodule KeyValueBulkUpsertResponse do
    @properties %{inserted_count: %Schema{type: :integer}}

    use LogflareWeb.OpenApi, properties: @properties, required: [:inserted_count]
  end

  defmodule WebhookConfigSchema do
    @properties %{
      url: %Schema{type: :string},
      headers: %Schema{type: :object},
      http: %Schema{type: :string, nullable: true},
      gzip: %Schema{type: :boolean}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:url]
  end

  defmodule DatadogConfigSchema do
    @properties %{
      api_key: %Schema{type: :string},
      region: %Schema{type: :string}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:api_key, :region]
  end

  defmodule SentryConfigSchema do
    @properties %{
      dsn: %Schema{type: :string}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:dsn]
  end

  defmodule PostgresConfigSchema do
    @properties %{
      url: %Schema{type: :string, nullable: true},
      username: %Schema{type: :string, nullable: true},
      password: %Schema{type: :string, nullable: true},
      hostname: %Schema{type: :string, nullable: true},
      database: %Schema{type: :string, nullable: true},
      schema: %Schema{type: :string, nullable: true},
      port: %Schema{type: :integer, nullable: true},
      pool_size: %Schema{type: :integer, nullable: true}
    }

    # Either url, or hostname plus the other connection fields, must be
    # provided -- Postgres.Adaptor.validate_config/1 enforces this at the
    # changeset level; it isn't expressible as a plain `required` list.
    use LogflareWeb.OpenApi, properties: @properties, required: []
  end

  defmodule BigQueryConfigSchema do
    @properties %{
      project_id: %Schema{type: :string, nullable: true},
      dataset_id: %Schema{type: :string, nullable: true}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: []
  end

  defmodule LokiConfigSchema do
    @properties %{
      url: %Schema{type: :string},
      headers: %Schema{type: :object},
      username: %Schema{type: :string, nullable: true},
      password: %Schema{type: :string, nullable: true}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:url]
  end

  defmodule ClickhouseConfigSchema do
    alias Logflare.Backends.Adaptor.ClickHouseAdaptor

    @async_insert_flush_bounds ClickHouseAdaptor.async_insert_flush_bounds()
    @properties %{
      url: %Schema{type: :string},
      database: %Schema{type: :string},
      port: %Schema{type: :integer},
      username: %Schema{type: :string, nullable: true},
      password: %Schema{type: :string, nullable: true},
      query_user: %Schema{type: :string, nullable: true},
      query_password: %Schema{type: :string, nullable: true},
      read_pool_size: %Schema{type: :integer, nullable: true},
      labeled_read_pool_size: %Schema{type: :integer, nullable: true},
      read_only_urls: %Schema{
        type: :object,
        additionalProperties: %Schema{type: :string, format: :uri},
        nullable: true,
        description: "Read cluster label to ClickHouse HTTP URL",
        example: %{"prod-a" => "https://reads-a.example.com:8443"}
      },
      default_read_cluster: %Schema{
        type: :string,
        nullable: true,
        description: "Label from read_only_urls used when a query names no cluster",
        example: "prod-a"
      },
      use_async_inserts_for_small_batches: %Schema{type: :boolean, nullable: true},
      use_async_inserts_only: %Schema{
        type: :boolean,
        nullable: true,
        description:
          "Send every batch as an async insert; overrides use_async_inserts_for_small_batches"
      },
      async_insert_cluster_url: %Schema{type: :string, nullable: true},
      async_insert_max_rows: %Schema{type: :integer, nullable: true},
      async_insert_busy_timeout_max_ms: %Schema{
        type: :integer,
        nullable: true,
        minimum: @async_insert_flush_bounds.async_insert_busy_timeout_max_ms.min,
        maximum: @async_insert_flush_bounds.async_insert_busy_timeout_max_ms.max,
        description:
          "Longest ClickHouse buffers async inserts before flushing, in milliseconds; when unset, Logflare sends #{ClickHouseAdaptor.default_async_insert_busy_timeout_max_ms()} ms. The maximum leaves at least half the insert execution timeout for flushing."
      },
      async_insert_max_data_size: %Schema{
        type: :integer,
        nullable: true,
        minimum: @async_insert_flush_bounds.async_insert_max_data_size.min,
        maximum: @async_insert_flush_bounds.async_insert_max_data_size.max,
        description:
          "Buffered bytes that trigger an async insert flush; when unset, the ClickHouse settings profile applies"
      },
      batch_size: %Schema{
        type: :integer,
        nullable: true,
        minimum: 1_000,
        maximum: 60_000,
        description: "Maximum rows per insert"
      },
      batch_timeout: %Schema{
        type: :integer,
        nullable: true,
        minimum: 1_000,
        maximum: 30_000,
        description: "Milliseconds a partial batch waits before being inserted"
      },
      max_event_age_hours: %Schema{type: :integer, nullable: true},
      replica_routing_param: %Schema{type: :string, nullable: true}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:url, :database, :port]
  end

  defmodule IncidentioConfigSchema do
    @properties %{
      api_token: %Schema{type: :string},
      alert_source_config_id: %Schema{type: :string},
      metadata: %Schema{type: :object}
    }

    use LogflareWeb.OpenApi,
      properties: @properties,
      required: [:api_token, :alert_source_config_id]
  end

  defmodule S3ConfigSchema do
    @properties %{
      endpoint: %Schema{type: :string, nullable: true},
      s3_bucket: %Schema{type: :string},
      storage_region: %Schema{type: :string},
      access_key_id: %Schema{type: :string},
      secret_access_key: %Schema{type: :string},
      batch_timeout: %Schema{type: :integer, nullable: true}
    }

    use LogflareWeb.OpenApi,
      properties: @properties,
      required: [:s3_bucket, :storage_region, :access_key_id, :secret_access_key]
  end

  defmodule AxiomConfigSchema do
    @properties %{
      domain: %Schema{type: :string},
      api_token: %Schema{type: :string},
      dataset_name: %Schema{type: :string}
    }

    use LogflareWeb.OpenApi,
      properties: @properties,
      required: [:domain, :api_token, :dataset_name]
  end

  defmodule OtlpConfigSchema do
    @properties %{
      endpoint: %Schema{type: :string},
      protocol: %Schema{type: :string, nullable: true},
      gzip: %Schema{type: :boolean},
      headers: %Schema{type: :object},
      flatten_to_attributes: %Schema{
        type: :boolean,
        nullable: true,
        description:
          "Sends the log event_message as a text string in the body field and flattens other fields into individual attributes, instead of the default nested body. Defaults to false."
      }
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:endpoint]
  end

  defmodule Last9ConfigSchema do
    @properties %{
      region: %Schema{type: :string},
      username: %Schema{type: :string},
      password: %Schema{type: :string}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:region, :username, :password]
  end

  defmodule SplunkConfigSchema do
    @properties %{
      url: %Schema{type: :string},
      token: %Schema{type: :string},
      index: %Schema{type: :string, nullable: true},
      source: %Schema{type: :string, nullable: true},
      sourcetype: %Schema{type: :string, nullable: true},
      host: %Schema{type: :string, nullable: true}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:url, :token]
  end

  defmodule SigNozConfigSchema do
    @properties %{
      endpoint: %Schema{type: :string},
      ingestion_key: %Schema{type: :string, nullable: true}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:endpoint]
  end

  defmodule GoogleSecOpsConfigSchema do
    @properties %{
      region: %Schema{type: :string},
      project_number: %Schema{type: :string},
      instance_id: %Schema{type: :string},
      feed_id: %Schema{type: :string},
      api_key: %Schema{type: :string},
      secret: %Schema{type: :string}
    }

    use LogflareWeb.OpenApi,
      properties: @properties,
      required: [:region, :project_number, :instance_id, :feed_id, :api_key, :secret]
  end

  defmodule SyslogConfigSchema do
    @properties %{
      host: %Schema{type: :string},
      port: %Schema{type: :integer},
      tls: %Schema{type: :boolean},
      cipher_key: %Schema{type: :string, nullable: true},
      ca_cert: %Schema{type: :string, nullable: true},
      client_cert: %Schema{type: :string, nullable: true},
      client_key: %Schema{type: :string, nullable: true},
      structured_data: %Schema{type: :string, nullable: true},
      max_message_bytes: %Schema{type: :integer, nullable: true}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:host, :port]
  end

  defmodule BackendApiSchema do
    @properties %{
      name: %Schema{type: :string},
      id: %Schema{type: :integer},
      token: %Schema{type: :string},
      type: %Schema{type: :string},
      description: %Schema{type: :string, nullable: true},
      config: %Schema{
        anyOf: [
          LogflareWeb.OpenApiSchemas.WebhookConfigSchema,
          LogflareWeb.OpenApiSchemas.DatadogConfigSchema,
          LogflareWeb.OpenApiSchemas.SentryConfigSchema,
          LogflareWeb.OpenApiSchemas.PostgresConfigSchema,
          LogflareWeb.OpenApiSchemas.BigQueryConfigSchema,
          LogflareWeb.OpenApiSchemas.LokiConfigSchema,
          LogflareWeb.OpenApiSchemas.ClickhouseConfigSchema,
          LogflareWeb.OpenApiSchemas.IncidentioConfigSchema,
          LogflareWeb.OpenApiSchemas.S3ConfigSchema,
          LogflareWeb.OpenApiSchemas.AxiomConfigSchema,
          LogflareWeb.OpenApiSchemas.OtlpConfigSchema,
          LogflareWeb.OpenApiSchemas.Last9ConfigSchema,
          LogflareWeb.OpenApiSchemas.SigNozConfigSchema,
          LogflareWeb.OpenApiSchemas.SyslogConfigSchema,
          LogflareWeb.OpenApiSchemas.SplunkConfigSchema,
          LogflareWeb.OpenApiSchemas.GoogleSecOpsConfigSchema
        ]
      },
      metadata: %Schema{type: :object, nullable: true},
      default_ingest?: %Schema{
        type: :boolean,
        description:
          "When true, every source in the account with default ingest enabled sends events to this backend. Only backends with a consolidated ingest pipeline can be the default, one per backend type per account."
      },
      inserted_at: %Schema{type: :string},
      updated_at: %Schema{type: :string}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:name, :type, :config]
  end

  defmodule BackendApiParams do
    @properties %{
      name: %Schema{type: :string},
      type: %Schema{type: :string},
      description: %Schema{type: :string, nullable: true},
      config: BackendApiSchema.schema().properties.config,
      metadata: %Schema{type: :object, nullable: true},
      default_ingest?: %Schema{
        type: :boolean,
        description:
          "When true, every source in the account with default ingest enabled sends events to this backend. Only backends with a consolidated ingest pipeline can be the default, one per backend type per account."
      }
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:name, :type, :config]
  end

  defmodule BackendConnectionTest do
    @properties %{
      connected?: %Schema{type: :boolean},
      reason: %Schema{type: :string}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:connected?]
  end

  defmodule User do
    @properties %{
      email: %Schema{type: :string},
      provider: %Schema{type: :string},
      api_key: %Schema{type: :string},
      email_preferred: %Schema{type: :string},
      name: %Schema{type: :string},
      image: %Schema{type: :string, nullable: true},
      email_me_product: %Schema{type: :boolean},
      phone: %Schema{type: :string, nullable: true},
      bigquery_project_id: %Schema{type: :string, nullable: true},
      bigquery_dataset_location: %Schema{type: :string, nullable: true},
      bigquery_dataset_id: %Schema{type: :string, nullable: true},
      bigquery_reservation_search: %Schema{type: :string, nullable: true},
      bigquery_reservation_alerts: %Schema{type: :string, nullable: true},
      bigquery_processed_bytes_limit: %Schema{type: :integer, nullable: true},
      bigquery_enable_managed_service_accounts: %Schema{type: :boolean, nullable: true},
      bigquery_additional_projects: %Schema{type: :string, nullable: true},
      api_quota: %Schema{type: :integer},
      company: %Schema{type: :string, nullable: true},
      token: %Schema{type: :string},
      metadata: %Schema{type: :object, nullable: true},
      partner_upgraded: %Schema{type: :boolean, nullable: true},
      system_monitoring: %Schema{type: :boolean},
      managed_by: LogflareWeb.OpenApiSchemas.ManagedBy,
      managed_by_url: LogflareWeb.OpenApiSchemas.ManagedByUrl
    }
    use LogflareWeb.OpenApi,
      properties: @properties,
      required: [:email, :provider, :token, :api_key]
  end

  defmodule TeamParams do
    @properties %{name: %Schema{type: :string}}

    use LogflareWeb.OpenApi, properties: @properties, required: [:name]
  end

  defmodule AccountParams do
    @properties %{
      name: %Schema{type: :string, nullable: true},
      email_preferred: %Schema{type: :string, nullable: true},
      email_me_product: %Schema{type: :boolean},
      system_monitoring: %Schema{type: :boolean},
      bigquery_project_id: %Schema{type: :string, nullable: true},
      bigquery_dataset_location: %Schema{type: :string, nullable: true},
      bigquery_dataset_id: %Schema{type: :string, nullable: true},
      bigquery_reservation_search: %Schema{type: :string, nullable: true},
      bigquery_reservation_alerts: %Schema{type: :string, nullable: true},
      bigquery_processed_bytes_limit: %Schema{
        type: :integer,
        nullable: true,
        description: "The most bytes a query can process. null resets it to the default."
      },
      bigquery_enable_managed_service_accounts: %Schema{type: :boolean},
      bigquery_additional_projects: %Schema{type: :string, nullable: true},
      managed_by: LogflareWeb.OpenApiSchemas.ManagedBy,
      managed_by_url: LogflareWeb.OpenApiSchemas.ManagedByUrl,
      team: LogflareWeb.OpenApiSchemas.TeamParams
    }

    use LogflareWeb.OpenApi, properties: @properties, required: []
  end

  defmodule TeamUser do
    @properties %{
      email: %Schema{type: :string},
      name: %Schema{type: :string}
    }

    use LogflareWeb.OpenApi, properties: @properties, required: [:email, :name]
  end

  defmodule Team do
    @properties %{
      name: %Schema{type: :string},
      token: %Schema{type: :string},
      user: User,
      team_users: %Schema{type: :array, items: TeamUser}
    }
    use LogflareWeb.OpenApi, properties: @properties, required: [:name]
  end
end
