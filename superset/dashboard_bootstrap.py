"""Idempotent Superset dashboard bootstrap (Step 4).

Runs after `superset/bootstrap.py` and builds the "Trend Detection" dashboard:
1. two virtual datasets derived from `analytics.cube_trends` / `analytics.spikes`;
2. four charts (comments over time, negative share by operator/theme,
   spikes table, theme distribution by operator);
3. the published "Trend Detection" dashboard with a 2x2 grid layout.

Safe to run on every container start: existing objects are updated in place.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from typing import Any

ANALYTICS_SCHEMA = "analytics"

DATASETS: dict[str, dict[str, str]] = {
    "negative_share_operator_theme": {
        "title": "Negative share by operator and theme (virtual)",
        "sql": """
SELECT
    operator,
    theme,
    COALESCE(SUM(CASE WHEN sentiment = 'negatif' THEN comment_count ELSE 0 END), 0) AS negative_count,
    SUM(CASE WHEN sentiment = 'ALL' THEN comment_count ELSE 0 END) AS total_count,
    CASE
        WHEN SUM(CASE WHEN sentiment = 'ALL' THEN comment_count ELSE 0 END) > 0
        THEN COALESCE(SUM(CASE WHEN sentiment = 'negatif' THEN comment_count ELSE 0 END), 0)::double precision
             / SUM(CASE WHEN sentiment = 'ALL' THEN comment_count ELSE 0 END)
        ELSE 0
    END AS negative_share
FROM analytics.cube_trends
WHERE hour = 'ALL'
  AND operator <> 'ALL'
  AND theme <> 'ALL'
  AND sentiment IN ('negatif', 'ALL')
GROUP BY operator, theme
""",
    },
    "spikes_overview": {
        "title": "Spikes overview (virtual)",
        "sql": """
SELECT
    operator,
    hour_bucket AS hour,
    negative_count AS neg_count,
    z_score
FROM analytics.spikes
""",
    },
}

DASHBOARD_TITLE = "Trend Detection"
DASHBOARD_SLUG = "trend-detection"
CHART_COMMENTS_TIME = "Comments over time by operator"
CHART_NEGATIVE_SHARE = "Negative share by operator and theme"
CHART_SPIKES = "Spikes (operator, hour, neg_count, z_score)"
CHART_THEME_DIST = "Theme distribution by operator"


def get_column(table: Any, name: str) -> Any:
    for column in table.columns:
        if column.column_name == name:
            return column
    raise RuntimeError(f"Column {name!r} not found on dataset {table.table_name!r}")


def simple_metric(table: Any, column_name: str, aggregate: str, label: str) -> dict[str, Any]:
    column = get_column(table, column_name)
    return {
        "expressionType": "SIMPLE",
        "column": {
            "id": column.id,
            "column_name": column.column_name,
            "verbose_name": column.verbose_name,
            "type": column.type,
        },
        "aggregate": aggregate,
        "label": label,
        "hasCustomLabel": True,
        "optionName": f"metric_{table.table_name}_{aggregate.lower()}_{column_name}",
    }


def adhoc_filter(subject: str, operator: str, comparator: str) -> dict[str, Any]:
    return {
        "clause": "WHERE",
        "comparator": comparator,
        "datasourceWarning": False,
        "expressionType": "SIMPLE",
        "filterOptionName": f"filter_{subject}_{operator.replace('=', 'eq').replace('!', 'ne')}_{comparator}",
        "operator": operator,
        "subject": subject,
    }


def query_filter(col: str, op: str, val: str) -> dict[str, Any]:
    return {"col": col, "op": op, "val": val}


def base_axis(column_name: str, time_grain: str | None = None) -> dict[str, Any]:
    axis: dict[str, Any] = {
        "columnType": "BASE_AXIS",
        "sqlExpression": column_name,
        "label": column_name,
        "expressionType": "SQL",
    }
    if time_grain:
        axis["timeGrain"] = time_grain
    return axis


def build_query_context(
    table: Any,
    *,
    viz_type: str,
    params: dict[str, Any],
    query: dict[str, Any],
) -> dict[str, Any]:
    return {
        "datasource": {"id": table.id, "type": "table"},
        "force": False,
        "queries": [query],
        "form_data": params,
        "result_type": "full",
        "result_format": "json",
    }


def comments_time_spec(table: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    metric = simple_metric(table, "comment_count", "SUM", "Comments")
    params = {
        "datasource": f"{table.id}__table",
        "viz_type": "echarts_timeseries_line",
        "x_axis": "hour_bucket",
        "granularity_sqla": "hour_bucket",
        "time_grain_sqla": "P1M",
        "time_range": "2019-01-01 : 2026-12-31",
        "metrics": [metric],
        "groupby": ["operator"],
        "adhoc_filters": [],
        "annotation_layers": [],
        "row_limit": 10000,
        "series_limit": 0,
        "order_desc": True,
        "truncate_metric": True,
        "show_legend": True,
        "legendType": "scroll",
        "legendOrientation": "top",
        "rich_tooltip": True,
        "markerEnabled": False,
        "markerSize": 6,
        "line_interpolation": "linear",
        "area": False,
        "stack": None,
        "opacity": 0.2,
        "color_scheme": "supersetColors",
        "x_axis_title": "Month",
        "y_axis_title": "Comments",
        "x_axis_time_format": "smart_date",
        "tooltipTimeFormat": "smart_date",
        "y_axis_format": "SMART_NUMBER",
        "truncateXAxis": True,
        "truncateYAxis": False,
        "extra_form_data": {},
    }
    query = {
        "filters": [],
        "extras": {"having": "", "where": "", "time_grain_sqla": "P1M"},
        "applied_time_extras": {},
        "columns": [base_axis("hour_bucket", "P1M"), "operator"],
        "metrics": [metric],
        "orderby": [],
        "annotation_layers": [],
        "row_limit": 10000,
        "series_limit": 0,
        "order_desc": True,
        "url_params": {},
        "custom_params": {},
        "custom_form_data": {},
        "time_range": "2019-01-01 : 2026-12-31",
        "granularity": "hour_bucket",
        "series_columns": ["operator"],
        "post_processing": [
            {
                "operation": "pivot",
                "options": {
                    "index": ["hour_bucket"],
                    "columns": ["operator"],
                    "aggregates": {"Comments": {"operator": "mean"}},
                    "drop_missing_columns": True,
                },
            },
            {
                "operation": "rename",
                "options": {"columns": {"Comments": None}, "level": 0, "inplace": True},
            },
            {"operation": "flatten"},
        ],
        "is_timeseries": False,
        "adhoc_filters": [],
    }
    return params, query


def negative_share_spec(table: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    metric = simple_metric(table, "negative_share", "AVG", "Negative share")
    params = {
        "datasource": f"{table.id}__table",
        "viz_type": "echarts_timeseries_bar",
        "x_axis": "theme",
        "time_range": "No filter",
        "metrics": [metric],
        "groupby": ["operator"],
        "adhoc_filters": [],
        "annotation_layers": [],
        "row_limit": 10000,
        "series_limit": 0,
        "order_desc": True,
        "truncate_metric": True,
        "show_legend": True,
        "legendType": "scroll",
        "legendOrientation": "top",
        "rich_tooltip": True,
        "stack": None,
        "color_scheme": "supersetColors",
        "x_axis_title": "Theme",
        "y_axis_title": "Negative share",
        "x_axis_time_format": "smart_date",
        "y_axis_format": ".1%",
        "truncateXAxis": True,
        "truncateYAxis": False,
        "extra_form_data": {},
    }
    query = {
        "filters": [],
        "extras": {"having": "", "where": ""},
        "applied_time_extras": {},
        "columns": [base_axis("theme"), "operator"],
        "metrics": [metric],
        "orderby": [],
        "annotation_layers": [],
        "row_limit": 10000,
        "series_limit": 0,
        "order_desc": True,
        "url_params": {},
        "custom_params": {},
        "custom_form_data": {},
        "time_range": "No filter",
        "granularity": None,
        "series_columns": ["operator"],
        "post_processing": [
            {
                "operation": "pivot",
                "options": {
                    "index": ["theme"],
                    "columns": ["operator"],
                    "aggregates": {"Negative share": {"operator": "mean"}},
                    "drop_missing_columns": True,
                },
            },
            {
                "operation": "rename",
                "options": {
                    "columns": {"Negative share": None},
                    "level": 0,
                    "inplace": True,
                },
            },
            {"operation": "flatten"},
        ],
        "is_timeseries": False,
        "adhoc_filters": [],
    }
    return params, query


def spikes_spec(table: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    columns = ["operator", "hour", "neg_count", "z_score"]
    params = {
        "datasource": f"{table.id}__table",
        "viz_type": "table",
        "query_mode": "raw",
        "all_columns": columns,
        "order_by_cols": [json.dumps(["z_score", False])],
        "row_limit": 15,
        "include_search": False,
        "show_cell_bars": True,
        "align_pn": False,
        "color_pn": True,
        "table_timestamp_format": "smart_date",
        "time_range": "No filter",
        "adhoc_filters": [],
        "extra_form_data": {},
    }
    query = {
        "filters": [],
        "extras": {"having": "", "where": ""},
        "applied_time_extras": {},
        "columns": columns,
        "orderby": [["z_score", False]],
        "annotation_layers": [],
        "row_limit": 15,
        "series_limit": 0,
        "order_desc": True,
        "url_params": {},
        "custom_params": {},
        "custom_form_data": {},
        "time_range": "No filter",
        "post_processing": [],
        "is_timeseries": False,
        "adhoc_filters": [],
    }
    return params, query


def theme_distribution_spec(table: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    metric = simple_metric(table, "comment_count", "SUM", "Comments")
    adhoc_filters = [
        adhoc_filter("operator", "!=", "ALL"),
        adhoc_filter("theme", "!=", "ALL"),
        adhoc_filter("sentiment", "==", "ALL"),
        adhoc_filter("hour", "==", "ALL"),
    ]
    params = {
        "datasource": f"{table.id}__table",
        "viz_type": "echarts_timeseries_bar",
        "x_axis": "operator",
        "time_range": "No filter",
        "metrics": [metric],
        "groupby": ["theme"],
        "adhoc_filters": adhoc_filters,
        "annotation_layers": [],
        "row_limit": 10000,
        "series_limit": 0,
        "order_desc": True,
        "truncate_metric": True,
        "show_legend": True,
        "legendType": "scroll",
        "legendOrientation": "top",
        "rich_tooltip": True,
        "stack": "Stack",
        "color_scheme": "supersetColors",
        "x_axis_title": "Operator",
        "y_axis_title": "Comments",
        "x_axis_time_format": "smart_date",
        "y_axis_format": "SMART_NUMBER",
        "truncateXAxis": True,
        "truncateYAxis": False,
        "extra_form_data": {},
    }
    query = {
        "filters": [
            query_filter("operator", "!=", "ALL"),
            query_filter("theme", "!=", "ALL"),
            query_filter("sentiment", "==", "ALL"),
            query_filter("hour", "==", "ALL"),
        ],
        "extras": {"having": "", "where": ""},
        "applied_time_extras": {},
        "columns": [base_axis("operator"), "theme"],
        "metrics": [metric],
        "orderby": [],
        "annotation_layers": [],
        "row_limit": 10000,
        "series_limit": 0,
        "order_desc": True,
        "url_params": {},
        "custom_params": {},
        "custom_form_data": {},
        "time_range": "No filter",
        "granularity": None,
        "series_columns": ["theme"],
        "post_processing": [
            {
                "operation": "pivot",
                "options": {
                    "index": ["operator"],
                    "columns": ["theme"],
                    "aggregates": {"Comments": {"operator": "mean"}},
                    "drop_missing_columns": True,
                },
            },
            {
                "operation": "rename",
                "options": {"columns": {"Comments": None}, "level": 0, "inplace": True},
            },
            {"operation": "flatten"},
        ],
        "is_timeseries": False,
        "adhoc_filters": [],
    }
    return params, query


def upsert_virtual_dataset(database: Any, table_name: str, sql: str, owner: Any) -> Any:
    from superset import db
    from superset.connectors.sqla.models import SqlaTable

    table = (
        db.session.query(SqlaTable)
        .filter(
            SqlaTable.database_id == database.id,
            SqlaTable.table_name == table_name,
            SqlaTable.sql.isnot(None),
        )
        .one_or_none()
    )
    created = table is None
    if created:
        table = SqlaTable(
            table_name=table_name,
            sql=sql,
            database=database,
            schema=None,
        )
        table.owners = [owner]
        db.session.add(table)
        db.session.commit()
    else:
        changed = False
        if (table.sql or "").strip() != sql.strip():
            table.sql = sql
            changed = True
        if owner not in table.owners:
            table.owners.append(owner)
            changed = True
        if changed:
            db.session.commit()

    table.fetch_metadata(commit=True)
    print(
        f"SUPERSET_DASHBOARD dataset_{'create' if created else 'sync'} "
        f"table={table_name} id={table.id} columns={len(table.columns)}"
    )
    return table


def upsert_chart(
    *,
    slice_name: str,
    table: Any,
    viz_type: str,
    params: dict[str, Any],
    query: dict[str, Any],
    description: str,
    owner: Any,
) -> Any:
    from superset import db
    from superset.models.slice import Slice

    chart = db.session.query(Slice).filter_by(slice_name=slice_name).one_or_none()
    created = chart is None
    if created:
        chart = Slice(
            slice_name=slice_name,
            datasource_type="table",
            datasource_id=table.id,
            datasource_name=table.table_name,
        )
        db.session.add(chart)
        db.session.flush()

    params = dict(params)
    params["slice_id"] = chart.id
    query_context = build_query_context(
        table, viz_type=viz_type, params=params, query=query
    )

    chart.datasource_id = table.id
    chart.datasource_type = "table"
    chart.datasource_name = table.table_name
    chart.viz_type = viz_type
    chart.params = json.dumps(params, sort_keys=True, separators=(",", ":"))
    chart.query_context = json.dumps(
        query_context, sort_keys=True, separators=(",", ":")
    )
    chart.description = description
    chart.owners = [owner]
    chart.created_by = chart.created_by or owner
    chart.changed_by = owner
    chart.last_saved_by = owner
    chart.last_saved_at = datetime.now(timezone.utc).replace(tzinfo=None)
    db.session.commit()
    print(
        f"SUPERSET_DASHBOARD chart_{'create' if created else 'update'} "
        f"id={chart.id} name={slice_name!r} dataset={table.table_name}"
    )
    return chart


def build_position(title: str, charts: list[Any]) -> dict[str, Any]:
    rows = [
        ("ROW-trend-detection-1", charts[0:2]),
        ("ROW-trend-detection-2", charts[2:4]),
    ]
    position: dict[str, Any] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {
            "type": "GRID",
            "id": "GRID_ID",
            "children": [row_id for row_id, _ in rows],
            "parents": ["ROOT_ID"],
        },
        "HEADER_ID": {
            "type": "HEADER",
            "id": "HEADER_ID",
            "meta": {"text": title},
        },
    }
    for row_id, row_charts in rows:
        chart_ids: list[str] = []
        for chart in row_charts:
            chart_node_id = f"CHART-{chart.id}"
            chart_ids.append(chart_node_id)
            position[chart_node_id] = {
                "type": "CHART",
                "id": chart_node_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {
                    "chartId": chart.id,
                    "width": 6,
                    "height": 50,
                    "sliceName": chart.slice_name,
                    "uuid": str(chart.uuid),
                },
            }
        position[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": chart_ids,
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
    return position


def upsert_dashboard(charts: list[Any], owner: Any) -> Any:
    from superset import db
    from superset.models.dashboard import Dashboard

    dashboard = (
        db.session.query(Dashboard).filter_by(slug=DASHBOARD_SLUG).one_or_none()
    )
    if dashboard is None:
        dashboard = (
            db.session.query(Dashboard)
            .filter_by(dashboard_title=DASHBOARD_TITLE)
            .one_or_none()
        )
    created = dashboard is None
    if created:
        dashboard = Dashboard(dashboard_title=DASHBOARD_TITLE, slug=DASHBOARD_SLUG)
        db.session.add(dashboard)

    metadata = {
        "timed_refresh_immune_slices": [],
        "expanded_slices": {},
        "refresh_frequency": 0,
        "color_scheme": "",
        "label_colors": {},
        "shared_label_colors": {},
        "color_scheme_domain": [],
        "cross_filters_enabled": True,
    }
    dashboard.dashboard_title = DASHBOARD_TITLE
    dashboard.slug = DASHBOARD_SLUG
    dashboard.published = True
    dashboard.position_json = json.dumps(
        build_position(DASHBOARD_TITLE, charts), sort_keys=True, separators=(",", ":")
    )
    dashboard.json_metadata = json.dumps(metadata, sort_keys=True, separators=(",", ":"))
    dashboard.slices = charts
    dashboard.owners = [owner]
    dashboard.created_by = dashboard.created_by or owner
    dashboard.changed_by = owner
    db.session.commit()
    print(
        f"SUPERSET_DASHBOARD dashboard_{'create' if created else 'update'} "
        f"id={dashboard.id} slug={dashboard.slug} charts={[c.id for c in charts]}"
    )
    return dashboard


def main() -> int:
    username = os.environ["SUPERSET_ADMIN_USERNAME"]
    trends_db_name = os.environ.get("SUPERSET_TRENDS_DB_NAME", "trend_analytics")

    from superset.app import create_app

    app = create_app()
    with app.app_context():
        from superset import db, security_manager
        from superset.connectors.sqla.models import SqlaTable
        from superset.models.core import Database

        owner = security_manager.find_user(username=username)
        if owner is None:
            raise RuntimeError(f"Superset admin user {username!r} not found")

        database = (
            db.session.query(Database)
            .filter_by(database_name=trends_db_name)
            .one_or_none()
        )
        if database is None:
            raise RuntimeError(f"Superset database {trends_db_name!r} not found")

        tables: dict[str, Any] = {}
        for table_name, spec in DATASETS.items():
            tables[table_name] = upsert_virtual_dataset(
                database, table_name, spec["sql"], owner
            )

        physical: dict[str, Any] = {}
        for table_name in ("operator_hourly", "cube_trends", "spikes"):
            table = (
                db.session.query(SqlaTable)
                .filter_by(
                    database_id=database.id,
                    schema=ANALYTICS_SCHEMA,
                    table_name=table_name,
                )
                .one()
            )
            physical[table_name] = table

        specs = [
            (
                CHART_COMMENTS_TIME,
                physical["operator_hourly"],
                "echarts_timeseries_line",
                comments_time_spec,
                "Monthly comment volume per operator (analytics.operator_hourly).",
            ),
            (
                CHART_NEGATIVE_SHARE,
                tables["negative_share_operator_theme"],
                "echarts_timeseries_bar",
                negative_share_spec,
                "Share of negative comments per theme and operator, from analytics.cube_trends.",
            ),
            (
                CHART_SPIKES,
                tables["spikes_overview"],
                "table",
                spikes_spec,
                "Top negative-comment spikes sorted by z_score (analytics.spikes).",
            ),
            (
                CHART_THEME_DIST,
                physical["cube_trends"],
                "echarts_timeseries_bar",
                theme_distribution_spec,
                "Comment volume per operator and theme from analytics.cube_trends (ALL subtotals excluded).",
            ),
        ]

        charts: list[Any] = []
        for slice_name, table, viz_type, spec_fn, description in specs:
            params, query = spec_fn(table)
            charts.append(
                upsert_chart(
                    slice_name=slice_name,
                    table=table,
                    viz_type=viz_type,
                    params=params,
                    query=query,
                    description=description,
                    owner=owner,
                )
            )

        dashboard = upsert_dashboard(charts, owner)
        print(f"SUPERSET_DASHBOARD_OK dashboard_id={dashboard.id} slug={dashboard.slug}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
