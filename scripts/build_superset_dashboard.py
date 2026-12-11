"""Construit de façon idempotente le dashboard décisionnel Apache Superset (Membre 3).

Dashboard : "CryptoSentinel Executive & Compliance"
Visualisations (9 graphiques) :
  1. KPI — Volume analysé (USDT)
  2. KPI — Alertes Pump & Dump
  3. KPI — Volatilité moyenne réalisée (bps)
  4. KPI — Taux de qualité Great Expectations (%)
  5. Heatmap — Manipulations par session (Asie, Europe, US) x catégorie d'actifs
  6. Top cryptomonnaies les plus risquées (alertes)
  7. Volatilité prédite vs volatilité réalisée (bps, hors échantillon)
  8. Évolution temporelle des alertes Pump & Dump
  9. Journal des incidents (exportable CSV)

Filtres globaux natifs (3) : Actif (`symbol`), Catégorie (`category`), Période (`window_start`).

Exécution :
  docker exec -i cs-superset python - < scripts/build_superset_dashboard.py
"""
import json

from superset.app import create_app

DB_NAME = "CryptoSentinel Analytics"
DASHBOARD_TITLE = "CryptoSentinel Executive & Compliance"
DASHBOARD_SLUG = "cryptosentinel-executive-compliance"


def get_or_create_dataset(db_session, database, schema, table_name):
    """Récupère ou crée un dataset Superset et synchronise ses métadonnées colonnes."""
    from superset.connectors.sqla.models import SqlaTable

    ds = (
        db_session.query(SqlaTable)
        .filter_by(database_id=database.id, schema=schema, table_name=table_name)
        .one_or_none()
    )
    if ds is None:
        ds = SqlaTable(database_id=database.id, schema=schema, table_name=table_name)
        db_session.add(ds)
        db_session.flush()
    ds.fetch_metadata()
    db_session.commit()
    return ds


def upsert_chart(db_session, slice_name, viz_type, datasource, params_dict, owner):
    """Crée ou met à jour un graphique Superset de manière idempotente."""
    from superset.models.slice import Slice

    params = dict(params_dict)
    params["datasource"] = "%d__table" % datasource.id
    params["viz_type"] = viz_type

    slc = db_session.query(Slice).filter_by(slice_name=slice_name).one_or_none()
    if slc is None:
        slc = Slice(
            slice_name=slice_name,
            viz_type=viz_type,
            datasource_id=datasource.id,
            datasource_type="table",
            params=json.dumps(params, ensure_ascii=False),
        )
        if owner is not None:
            slc.owners = [owner]
        db_session.add(slc)
    else:
        slc.viz_type = viz_type
        slc.datasource_id = datasource.id
        slc.datasource_type = "table"
        slc.params = json.dumps(params, ensure_ascii=False)
    db_session.commit()
    return slc


def metric_expr(label, sql_expression):
    """Construit un objet métrique adhoc SQL Superset 4.x."""
    return {
        "expressionType": "SQL",
        "sqlExpression": sql_expression,
        "label": label,
        "optionName": "metric_" + label.lower().replace(" ", "_").replace("(", "").replace(")", "").replace("%", "pct"),
    }


def main():
    app = create_app()
    with app.app_context():
        from superset import db, security_manager
        from superset.models.core import Database
        from superset.models.dashboard import Dashboard

        database = db.session.query(Database).filter_by(database_name=DB_NAME).one_or_none()
        if database is None:
            raise RuntimeError("Base Superset '%s' introuvable. Exécuter l'étape 2.6 d'abord." % DB_NAME)

        # Activer l'export CSV sur la base si besoin
        database.allow_csv_upload = False
        db.session.commit()

        admin_user = security_manager.find_user(username="admin")

        # 1. Datasets sur nos vues BI (schémas analytics & serving)
        ds_market = get_or_create_dataset(db.session, database, "analytics", "v_market_windows_enriched")
        ds_alerts = get_or_create_dataset(db.session, database, "serving", "v_realtime_alerts_export")
        ds_gx = get_or_create_dataset(db.session, database, "serving", "gx_quality_latest")

        # 2. Création / mise à jour des 9 graphiques
        c_kpi_vol = upsert_chart(
            db.session,
            "KPI — Volume analysé (USDT)",
            "big_number_total",
            ds_market,
            {
                "metric": metric_expr("Volume USDT", "SUM(volume_usdt)"),
                "header_font_size": 0.4,
                "subheader_font_size": 0.15,
                "subheader": "Volume total analysé (couche Gold)",
                "y_axis_format": "$,.2s",
                "time_range": "No filter",
            },
            admin_user,
        )

        c_kpi_alerts = upsert_chart(
            db.session,
            "KPI — Alertes Pump & Dump",
            "big_number_total",
            ds_market,
            {
                "metric": metric_expr("Alertes Pump & Dump", "SUM(is_alert_int)"),
                "header_font_size": 0.4,
                "subheader_font_size": 0.15,
                "subheader": "Fenêtres suspectes détectées",
                "y_axis_format": ",d",
                "time_range": "No filter",
            },
            admin_user,
        )

        c_kpi_volat = upsert_chart(
            db.session,
            "KPI — Volatilité moyenne (bps)",
            "big_number_total",
            ds_market,
            {
                "metric": metric_expr("Volatilité réalisée (bps)", "AVG(realized_vol_bps)"),
                "header_font_size": 0.4,
                "subheader_font_size": 0.15,
                "subheader": "Écart-type moyen des rendements (bps)",
                "y_axis_format": ",.2f",
                "time_range": "No filter",
            },
            admin_user,
        )

        c_kpi_gx = upsert_chart(
            db.session,
            "KPI — Taux de qualité GX (%)",
            "big_number_total",
            ds_gx,
            {
                "metric": metric_expr("Qualité GX (%)", "AVG(success_percent)"),
                "adhoc_filters": [
                    {
                        "clause": "WHERE",
                        "expressionType": "SIMPLE",
                        "subject": "suite_name",
                        "operator": "==",
                        "comparator": "__ALL__",
                    }
                ],
                "header_font_size": 0.4,
                "subheader_font_size": 0.15,
                "subheader": "Règles Great Expectations validées",
                "y_axis_format": ",.1f",
                "time_range": "No filter",
            },
            admin_user,
        )

        c_heatmap = upsert_chart(
            db.session,
            "Heatmap — Manipulations par session × catégorie (%)",
            "heatmap",
            ds_market,
            {
                "x_axis": "market_session",
                "groupby": "category",
                "metric": metric_expr("Taux alertes (%)", "AVG(alert_rate_pct)"),
                "linear_color_scheme": "red_yellow_blue",
                "show_values": True,
                "show_legend": True,
                "show_percentage": False,
                "y_axis_format": ",.2f",
                "xscale_interval": -1,
                "yscale_interval": -1,
                "time_range": "No filter",
            },
            admin_user,
        )

        c_top_risky = upsert_chart(
            db.session,
            "Top cryptomonnaies les plus risquées",
            "echarts_timeseries_bar",
            ds_market,
            {
                "x_axis": "symbol",
                "metrics": [metric_expr("Alertes Pump & Dump", "SUM(is_alert_int)")],
                "order_desc": True,
                "row_limit": 7,
                "orientation": "horizontal",
                "show_legend": False,
                "show_value": True,
                "color_scheme": "supersetColors",
                "time_range": "No filter",
            },
            admin_user,
        )

        c_vol_compare = upsert_chart(
            db.session,
            "Volatilité prédite vs réalisée (bps — hors échantillon)",
            "echarts_timeseries_line",
            ds_market,
            {
                "x_axis": "window_start",
                "time_grain_sqla": "P1D",
                "metrics": [
                    metric_expr("Volatilité réalisée (bps)", "AVG(realized_vol_bps)"),
                    metric_expr("Volatilité prédite (bps)", "AVG(predicted_vol_bps)"),
                ],
                "adhoc_filters": [
                    {
                        "clause": "WHERE",
                        "expressionType": "SIMPLE",
                        "subject": "scored_out_of_sample",
                        "operator": "==",
                        "comparator": True,
                    }
                ],
                "show_legend": True,
                "markerEnabled": True,
                "rich_tooltip": True,
                "y_axis_format": ",.2f",
                "time_range": "No filter",
            },
            admin_user,
        )

        c_alerts_trend = upsert_chart(
            db.session,
            "Évolution temporelle des alertes",
            "echarts_timeseries_bar",
            ds_market,
            {
                "x_axis": "window_start",
                "time_grain_sqla": "P1D",
                "groupby": ["risk_label"],
                "metrics": [metric_expr("Alertes", "SUM(is_alert_int)")],
                "adhoc_filters": [
                    {
                        "clause": "WHERE",
                        "expressionType": "SIMPLE",
                        "subject": "is_alert",
                        "operator": "==",
                        "comparator": True,
                    }
                ],
                "stack": "Stack",
                "show_legend": True,
                "rich_tooltip": True,
                "time_range": "No filter",
            },
            admin_user,
        )

        c_incidents = upsert_chart(
            db.session,
            "Journal des incidents (exportable CSV)",
            "table",
            ds_alerts,
            {
                "query_mode": "raw",
                "all_columns": [
                    "created_at",
                    "symbol",
                    "category",
                    "risk_level",
                    "pump_score",
                    "predicted_vol_bps",
                    "reason",
                ],
                "order_by_cols": [["created_at", False]],
                "row_limit": 200,
                "page_length": 15,
                "include_search": True,
                "table_timestamp_format": "smart_date",
                "time_range": "No filter",
            },
            admin_user,
        )

        charts = [
            c_kpi_vol,
            c_kpi_alerts,
            c_kpi_volat,
            c_kpi_gx,
            c_heatmap,
            c_top_risky,
            c_vol_compare,
            c_alerts_trend,
            c_incidents,
        ]

        # 3. Mise en page 12 colonnes propre (4 rangées)
        def chart_node(key, slc, width, height):
            return {
                "type": "CHART",
                "id": key,
                "children": [],
                "meta": {
                    "width": width,
                    "height": height,
                    "chartId": slc.id,
                    "sliceName": slc.slice_name,
                },
            }

        position = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
            "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": DASHBOARD_TITLE}},
            "GRID_ID": {
                "type": "GRID",
                "id": "GRID_ID",
                "children": ["ROW-1", "ROW-2", "ROW-3", "ROW-4"],
                "parents": ["ROOT_ID"],
            },
            "ROW-1": {
                "type": "ROW",
                "id": "ROW-1",
                "children": ["CHART-KPI1", "CHART-KPI2", "CHART-KPI3", "CHART-KPI4"],
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            },
            "ROW-2": {
                "type": "ROW",
                "id": "ROW-2",
                "children": ["CHART-HEATMAP", "CHART-TOP"],
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            },
            "ROW-3": {
                "type": "ROW",
                "id": "ROW-3",
                "children": ["CHART-VOL", "CHART-TREND"],
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            },
            "ROW-4": {
                "type": "ROW",
                "id": "ROW-4",
                "children": ["CHART-TABLE"],
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            },
            "CHART-KPI1": chart_node("CHART-KPI1", c_kpi_vol, 3, 20),
            "CHART-KPI2": chart_node("CHART-KPI2", c_kpi_alerts, 3, 20),
            "CHART-KPI3": chart_node("CHART-KPI3", c_kpi_volat, 3, 20),
            "CHART-KPI4": chart_node("CHART-KPI4", c_kpi_gx, 3, 20),
            "CHART-HEATMAP": chart_node("CHART-HEATMAP", c_heatmap, 6, 48),
            "CHART-TOP": chart_node("CHART-TOP", c_top_risky, 6, 48),
            "CHART-VOL": chart_node("CHART-VOL", c_vol_compare, 6, 48),
            "CHART-TREND": chart_node("CHART-TREND", c_alerts_trend, 6, 48),
            "CHART-TABLE": chart_node("CHART-TABLE", c_incidents, 12, 50),
        }

        # 4. Filtres globaux natifs : Actif, Catégorie, Période (exclus du KPI GX global)
        metadata = {
            "timed_refresh_immune_slices": [],
            "expanded_slices": {},
            "refresh_frequency": 0,
            "color_scheme": "supersetColors",
            "cross_filters_enabled": True,
            "native_filter_configuration": [
                {
                    "id": "NATIVE_FILTER-ASSET",
                    "name": "Actif",
                    "filterType": "filter_select",
                    "targets": [{"datasetId": ds_market.id, "column": {"name": "symbol"}}],
                    "defaultDataMask": {"extraFormData": {}, "filterState": {}},
                    "controlValues": {"enableEmptyFilter": False, "multiSelect": True, "searchAllOptions": False},
                    "cascadeParentIds": [],
                    "scope": {"rootPath": ["ROOT_ID"], "excluded": [c_kpi_gx.id]},
                    "type": "NATIVE_FILTER",
                },
                {
                    "id": "NATIVE_FILTER-CATEGORY",
                    "name": "Catégorie",
                    "filterType": "filter_select",
                    "targets": [{"datasetId": ds_market.id, "column": {"name": "category"}}],
                    "defaultDataMask": {"extraFormData": {}, "filterState": {}},
                    "controlValues": {"enableEmptyFilter": False, "multiSelect": True, "searchAllOptions": False},
                    "cascadeParentIds": [],
                    "scope": {"rootPath": ["ROOT_ID"], "excluded": [c_kpi_gx.id]},
                    "type": "NATIVE_FILTER",
                },
                {
                    "id": "NATIVE_FILTER-PERIOD",
                    "name": "Période",
                    "filterType": "filter_time",
                    "targets": [{}],
                    "defaultDataMask": {"extraFormData": {}, "filterState": {}},
                    "controlValues": {},
                    "cascadeParentIds": [],
                    "scope": {"rootPath": ["ROOT_ID"], "excluded": [c_kpi_gx.id]},
                    "type": "NATIVE_FILTER",
                },
            ],
        }

        dash = db.session.query(Dashboard).filter_by(slug=DASHBOARD_SLUG).one_or_none()
        if dash is None:
            dash = Dashboard(
                dashboard_title=DASHBOARD_TITLE,
                slug=DASHBOARD_SLUG,
                published=True,
                position_json=json.dumps(position, ensure_ascii=False),
                json_metadata=json.dumps(metadata, ensure_ascii=False),
                slices=charts,
            )
            if admin_user is not None:
                dash.owners = [admin_user]
            db.session.add(dash)
        else:
            dash.dashboard_title = DASHBOARD_TITLE
            dash.published = True
            dash.position_json = json.dumps(position, ensure_ascii=False)
            dash.json_metadata = json.dumps(metadata, ensure_ascii=False)
            dash.slices = charts

        db.session.commit()
        print(
            "[OK] Dashboard '%s' (id=%d, slug=%s) créé/mis à jour avec %d visualisations et 3 filtres globaux."
            % (dash.dashboard_title, dash.id, dash.slug, len(charts))
        )


if __name__ == "__main__":
    main()
