# Find the rs-server logs of a Prefect flow run

The goal of this page is to **see the rs-server logs (rs-server-catalog, staging, ...) that correspond to a
given Prefect flow run**. This is done with the **trace_id** of the flow run:

1. Get the trace_id in the Prefect UI.
2. Paste it in Grafana to filter the rs-server logs of the calls made by this flow run.

The trace_id is the key that links a Prefect flow run to all the calls it made to the RS-Python services,
thanks to OpenTelemetry. The steps are described below; the principles (OpenTelemetry, trace, span, propagation) are summarised at the
end of this page.

## 1. Get the trace_id in the Prefect UI

The trace_id is written in the logs of the Prefect flow run, as `OpenTelemetry trace_id=<id>`.
Open the flow run in the Prefect UI, go to the **Logs** tab and search for `trace_id`
(Ctrl+F in the browser). It is logged at the start of each task, and is the same for the whole flow run.

![trace_id in the Prefect UI](../../images/trace-id-prefect-ui.png)

Copy the 32-character value.

## 2. See the rs-server logs of the flow run in Grafana (Loki)

In Grafana, open **Explore**, select the **Loki** data source and filter the logs of a service with the
trace_id. For example for rs-server-catalog, with a *Line contains* operation (or in the code mode):

```logql
{service_name="rs.server.catalog"} |= "ed7dc03a844762e9a1ed6d61b7ae3436"
```

Only the logs of the calls made by this flow run are returned. Each log line displays the `trace_id` and the `span_id`. Use the same filter with another `service_name`
to follow the same flow in the other services. Adjust the time range so that it covers the flow run.

![Filter the rs-server-catalog logs by trace_id](../../images/trace-id-grafana-loki.png)

## 3. Visualise the whole trace in Grafana (Tempo)

In Grafana **Explore**, select the **Tempo** data source, then:

1. Click **TraceQL** in the *Query type* row (next to *Search*).
2. Paste only the trace_id in the query box, e.g. `ed7dc03a844762e9a1ed6d61b7ae3436`.
3. Click **Run query**.

The trace is displayed as a tree of spans, with the duration of each one, over all the services involved
(here `rs.client`, `dpr-processing` and `rs.server.catalog`): this shows how the trace is propagated from the
client to the services. Make sure the time range covers the flow run, otherwise the trace is not found.

From a Loki log line, if a derived field is configured for `trace_id`, a **Tempo** button next to the field
in the expanded log line opens the trace directly.

![The same trace in Tempo](../../images/trace-id-grafana-tempo.png)

## How it works: OpenTelemetry in a nutshell

[OpenTelemetry](https://opentelemetry.io/) (OTel) is a vendor-neutral standard to produce *telemetry*
(traces, metrics, logs) from applications. In RS-Python, the client libraries and the services are
instrumented with OpenTelemetry and export their data to the monitoring stack, which is browsed from Grafana
(logs in **Loki**, traces in **Tempo**).

### Trace and span

- A **trace** is the full story of one operation, from start to end, across all the services involved.
  It is identified by a **trace_id** (32 hexadecimal characters), e.g. `ed7dc03a844762e9a1ed6d61b7ae3436`.
- A **span** is one unit of work inside a trace: a Prefect task, an HTTP call, a database query...
  It is identified by a **span_id** (16 hexadecimal characters). Spans are organised as a tree: each span
  has a parent, and the first one is the *root span*.
- All the spans, and all the log lines emitted during them, share the same trace_id.
  Each log line also carries the span_id of the span in which it was emitted.

### Propagation from the client to the services

When a flow calls a service over HTTP, the client libraries add a `traceparent` header
(W3C Trace Context) to the request:

```
traceparent: 00-<trace_id>-<span_id of the calling span>-01
```

The service reads this header and creates its own spans *as children* of the calling span, using the **same
trace_id**. The trace therefore follows the request: `rs.client` (the flow) -> `dpr-processing` ->
`rs.server.catalog` -> database queries, etc.

In the code, `rs_common.init_opentelemetry.start_span` creates the root span (or a child span, when a parent
span context is given, e.g. in a Dask worker) and logs its trace_id.
