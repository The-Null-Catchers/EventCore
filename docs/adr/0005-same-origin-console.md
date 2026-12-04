# 0005. Embed the console in the broker HTTP process

Date: 2026-12-04

Status: Accepted

## Context

The broker already implements session authentication, CSRF, workspace isolation and operational endpoints. The console is another client of those contracts.

## Decision and rationale

Embed browser modules and CSS in the Go binary. Route browser API requests to the same origin and keep the CSRF token in tab memory. Use backend scopes and roles for authorization. Add bounded inventory reads where operators would otherwise need to know internal IDs.

## Alternatives considered

A separate frontend runtime and reverse proxy would add a deployment dependency and session routing configuration. Server-rendering each data view would make interactive paging and monitoring more cumbersome.

## Consequences and risks

Console changes ship with the broker image. The browser can only graph samples taken during a console session. Long-lived time series belong in a separate metrics scraper.

## Related references

[API reference](../API.md), [security](../SECURITY.md), [metrics](../METRICS.md)
