INSERT INTO spans
SELECT
    ?, ?,
    span->>'traceId', span->>'spanId', nullif(span->>'parentSpanId', ''),
    span->>'name', CAST(span->>'kind' AS INTEGER), scoped.scope.name,
    CAST(span->>'startTimeUnixNano' AS BIGINT), CAST(span->>'endTimeUnixNano' AS BIGINT),
    span->'attributes', resource.resource->'attributes', span->'links', span->'status'
FROM read_ndjson(?, columns = {
    resourceSpans: 'STRUCT(resource JSON, scopeSpans STRUCT(scope STRUCT(name VARCHAR), spans JSON[])[])[]'
}, maximum_object_size = 134217728)
CROSS JOIN UNNEST(resourceSpans) AS resources(resource)
CROSS JOIN UNNEST(resource.scopeSpans) AS scopes(scoped)
CROSS JOIN UNNEST(scoped.spans) AS records(span)
