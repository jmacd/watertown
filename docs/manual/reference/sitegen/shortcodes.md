---
title: Shortcodes
doc_id: reference:shortcodes
---

# Sitegen shortcodes

Shortcodes expand declared site data into HTML during a build. They do not run
shell commands or execute Markdown fences. Expansion uses the current page's
captures, content lists, exports, and configured metadata.

## Registered interfaces

| Shortcode | Arguments and behavior |
|---|---|
| `cap0` through `cap9` | Capture by zero-based index; `{{ $0 }}` is rewritten to `cap0` outside literal code. Missing captures produce empty text; configured labels replace display values, not slugs. |
| `chart` | Optional `range`; time/value chart with page export manifest, metric registry/captions, optional explorer link and annotations. |
| `overlay_chart` | Pump-cycle overlay using the page's files and optional explorer link; no shortcode arguments. |
| `log_viewer` | Log viewer for the page's files; no shortcode arguments. |
| `viz` | `renderer` defaults to `chart`, also `overlay`, `logs`, or `stacked-area`; optional `range` for `chart`. Unknown renderers produce an explicit error container. |
| `explore` | `table` defaults to `data`; `label` defaults to that table. Configured multi-dataset exports supersede the fallback page dataset. |
| `nav_list` | `collection`; `base` (alias `path`) supplies the link prefix. Legacy spelling `nav-list` is normalized outside code. |
| `breadcrumb` | Current route breadcrumbs; no arguments. |
| `site_title` | Configured site title; no arguments. |
| `base_url` | Configured project prefix; no arguments. |
| `content_nav` | `content` names the content stage; renders ordered, active-page-aware navigation. |
| `figure` | `src`, optional `caption` and `float` (`left` / `right`); emits a figure, not a file copy. |
| `blog_grid` | `content` stage and `section` filter; visible dated entries form cards. |
| `monitor_status` | Required `src` is a same-origin report path starting with `/`. Optional `title` labels the loading and error messages. |
| `pond_status_grid` | Build-time configured status records and refresh label; no arguments. |
| `source` | Documentation-only literal inclusion: `path`, optional `region` and `language`, described below. |
| `data_table` | Build-time pivot of a `matrix` panel, optionally filtered by `series`. |
| `data_bars` | Signed stacked bars for colored series in a `matrix` panel. |

[Browser behavior](browser.md) explains data assets and coverage boundaries;
[configuration](configuration.md) supplies stages/routes and
[frontmatter](frontmatter.md) supplies page metadata.

## Build-time tables and charts

Set `matrix.source` to a queryable URL such as `file:///figures` for a
SQL-derived table. The query must return text columns `panel`, `period`,
`series`, and a non-null BIGINT `amount`. An optional nullable BIGINT `trend`
supplies line points. Use an ordered `matrix.series` list with `key`, `label`
and optional `color` (`#RRGGBB`), `href` (site-relative), and `subtotal`
(bold row). Set `matrix.usd_cents: true` to display integer cents as dollars.
The build reads this small result once without copying the source to the site.
The rendered values are public. Only use approved aggregate data.

```text
{{ data_table panel="monthly" heading="Month" layout="columns" order="desc" /}}
{{ data_bars panel="monthly" trend="total" /}}
```

Periods sort as text, ascending by default. Tables put one series per row
unless `layout="columns"`. Charts stack colored series only. Set `series`
on either shortcode for a single series; the chart then uses that series'
trend by default. Nulls break the line. A panel requires one amount per
period and series; missing cells, duplicate cells and unknown series fail.

## Monitoring tiles

Place one shortcode per [monitor report](../factories/monitor-report.md)
on a `page` layout:

```text
{{ monitor_status src="/reports/station/status.json" title="Station" /}}
```

Sitegen includes the shared JavaScript and stylesheet once per page.
Serve the JSON at the specified path on the same origin, independently
of the site build. `src` and the report's check links are relative to the
origin root, even when the site lives under a prefix.

The browser fetches the report on page load and once a minute while
visible. Cards link to the configured detail pages. The reported state
and reason come from the monitor. The sparkline uses observation times,
oldest on the left and now on the right. Empty space after the last point
shows missing recent observations. A short-window mean can have an hour
of display history even when the check window is empty.

A report older than six hours is labeled stale. A healthy check also
ages to stale if its last observation leaves the check window before the
next report. The tile identifies the last reported state in either case.
A failed refresh shows a warning and keeps the last readable report.

Older version 4 reports still display their summary without the new
evidence. This shortcode reads sensor reports only. Use `pond_status_grid`
for build-time service summaries from the journal.

## Daily stacked areas

A data-layout template can render an exported daily dataset directly:

```text
{{ viz renderer="stacked-area" x="timestamp" y="views" color="section" days="30" y_title="Reported page views" order="Blog,Static content,Monitoring,Noyo,Other / unclassified" /}}
```

`x`, `y`, and `color` name the timestamp, count, and category columns; defaults
are `timestamp`, `value`, and `series`. Input timestamps must be UTC midnight,
counts nonnegative integers within JavaScript's exact integer range, and
categories nonempty strings. Files must be disjoint parts of one daily dataset,
not overlapping resolution tiers. Repeated day/category rows are summed.

`days` defaults to 30 UTC calendar days including today. `y_title` labels the
count axis. Optional comma-separated `order` fixes category order and color
assignments even when a named category is absent; additional categories follow
alphabetically. As with other visualization renderers, use one instance per page.

The chart uses Vega-Lite stacking and step areas spanning each observed day.
An absent category on a day with reported rows contributes zero; an entirely
missing day remains a gap. Today is shaded and labeled partial. No collection
coverage or freshness is inferred from the counts. Missing files fail the whole
chart rather than display an incomplete total.

The page's route supplies its exported Parquet files. The template does not
ingest observations or query a live pond, and browser date filtering is not a
privacy boundary: export only the permitted public dataset.

## Literal examples

In documentation mode, fenced blocks, indented blocks, and inline code bypass
both variable rewriting and shortcode expansion:

```text
{{ chart /}}
{{ $0 }}
{{ source path="/testsuite/examples/synthetic-timeseries/config.yaml" language="yaml" /}}
<script>throw new Error("literal only")</script>
$(touch /must-not-run)
```

Inline `{{ nav-list collection="params" /}}` keeps its spelling too.

    {{ source path="/not-a-real-include" /}}

## Source inclusion

An active directive includes escaped source, without recursive shortcode or
Markdown expansion:

```text
{{ source path="/testsuite/examples/synthetic-timeseries/run.sh" region="create-and-query" language="bash" /}}
```

`path` is an absolute **input-root** path, restricted by
`documentation.include_roots`. It is not a host absolute path or a URL.
`region` is optional; omit it for the complete file. `language` labels a plain
code block; it does not enable syntax highlighting.

Regions use `# docs:start NAME` and `# docs:end NAME` comment lines, not line
numbers. Missing files/regions, duplicate or unbalanced markers, and paths
outside approved directories fail with the referring source and requested
input in the diagnostic. Regions cannot nest.

This fixture deliberately contains HTML, shell text, shortcodes, and fences:

{{ source path="/testsuite/examples/documentation-pilot/literal.txt" language="text" /}}

[Complete literal fixture](/testsuite/examples/documentation-pilot/literal.txt).

## Navigation

{{ breadcrumb /}}

The sidebar uses `{{ content_nav /}}` with nested `sidebar` entries in
`docs/site.yaml`. Native links remain keyboard-accessible without JavaScript.
Per-page contents use the same unique IDs as headings.

Relative Markdown links such as
[the timeseries guide](../../guides/timeseries.md#inspect-1) resolve through
the canonical source/output index, including the GitHub Pages `/watertown/`
prefix. Explicit frontmatter `slug` values override source-relative paths;
duplicate output assignments fail rather than overwrite a page.

## Strict builds

`build OUTPUT --strict` rejects missing internal targets/fragments, invalid
navigation, output collisions, missing includes, partial errors, and unknown
layouts. `documentation.version: 1` opts in to literal preprocessing,
source-relative nested slugs, `_generated` discovery exclusion, and lean
assets. Existing sites without this block retain the legacy renderer.

The pilot layout uses local CSS and system fonts only. Data layouts can
explicitly request visualization scripts and their vendor assets; ordinary
manual pages do not require them. Search, highlighting, code-copy controls,
and live reload are deferred.
