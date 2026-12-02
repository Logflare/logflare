---
sidebar_position: 7
---

# Managed Resources

Mark a source, an endpoint or an alert as managed by an infrastructure as code (IaC) tool. Logflare then locks it in the web UI. The Management API keeps full access, so the tool can still create, change and delete it.

Use this when a tool such as `logflare-iac` keeps the resource definitions in git. A change in the web UI does not go into git. The next apply of the tool reverts the change, or the resource drifts from git. The lock prevents this.

## The `managed_by` field

Sources, endpoints and alerts have an optional `managed_by` string. It names the tool that manages the resource, for example `logflare-iac`.

- Set it with a `POST` or `PUT` request to `/api/sources`, `/api/endpoints` or `/api/alerts`. Use a private access token.
- Read it from the `GET` responses of the same routes.
- It is `null` by default. A `null` value means that the resource is not managed.
- The value has at most 64 characters. It starts with a letter or a digit. It contains only letters, digits, `.`, `_` and `-`.

```bash
curl -X PUT 'https://api.logflare.app/api/alerts/YOUR-ALERT-TOKEN' \
  -H 'X-API-KEY: YOUR-ACCESS-TOKEN' \
  -H 'Content-Type: application/json' \
  -d '{"managed_by": "logflare-iac"}'
```

## What the web UI does

When `managed_by` is set, the web UI shows this notice on the resource:

> Managed by logflare-iac. Change it in code, not here.

The web UI does not let you edit or delete the resource:

- **Sources:** the settings page is read-only. You cannot delete the source, connect or remove a Slack hook, attach or detach backends, or add or remove routing rules and enrichment rules. "Opt in all sources" and "Opt out all sources" on a backend skip managed sources.
- **Endpoints:** the edit form and the delete button are not shown. You cannot restore an older version.
- **Alerts:** the edit form and the delete button are not shown. You cannot connect or remove a Slack hook, or attach or detach backends.
- **Backends:** you cannot delete a backend while a managed alert sends to it, a managed endpoint queries it, or a managed source has a routing rule to it. The delete button is not shown. The page lists the managed resources that use the backend, so you know what to change in code.

Actions that do not change the resource still work. You can view it, search and query its events, run an endpoint or alert query, trigger an alert, and test a webhook. You can also star a source as a favorite, clear the events of a source, copy the public path of a source, and unsubscribe from source emails. An admin can also change the enforced ClickHouse settings of a managed endpoint, because the Management API cannot set them.

The API does not check `managed_by`. A write through the API always works, also when the resource is managed.

## Unlock a resource

Set `managed_by` to `null` through the Management API:

```bash
curl -X PUT 'https://api.logflare.app/api/sources/YOUR-SOURCE-TOKEN' \
  -H 'X-API-KEY: YOUR-ACCESS-TOKEN' \
  -H 'Content-Type: application/json' \
  -d '{"managed_by": null}'
```

The web UI cannot set or clear `managed_by`. If an IaC tool still manages the resource, remove it from the tool first, or the next apply locks it again.
