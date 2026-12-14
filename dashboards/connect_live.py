"""Connect the existing IL-07 dashboard to PostgreSQL's live projection."""

import os
import re
from zipfile import ZipFile

import yaml
from flask import g
from sqlalchemy import text
from superset.app import create_app

with create_app().app_context():
    from superset.commands.dashboard.importers.dispatcher import ImportDashboardsCommand
    from superset.commands.importers.v1.utils import get_contents_from_bundle
    from superset.extensions import db, security_manager
    from superset.models.dashboard import Dashboard

    with ZipFile("/tmp/il07_dashboard.zip") as bundle:
        contents = get_contents_from_bundle(bundle)

    dashboard_path = next(name for name in contents if name.startswith("dashboards/"))
    dashboard_uuid = yaml.safe_load(contents[dashboard_path])["uuid"]
    database_path = next(name for name in contents if name.startswith("databases/"))

    g.user = security_manager.find_user(username=os.getenv("SUPERSET_ADMIN_USER", "admin"))
    dashboard = db.session.query(Dashboard).filter_by(uuid=dashboard_uuid).one_or_none()
    if dashboard is None:
        ImportDashboardsCommand(
            contents,
            passwords={database_path: os.environ["KPI_DB_PASSWORD"]},
        ).run()
        dashboard = db.session.query(Dashboard).filter_by(uuid=dashboard_uuid).one()

    for chart in dashboard.slices:
        dataset = chart.datasource
        query = re.sub(r"\bFROM\s+gold_tickets\b", "FROM gold_tickets_live",
                       dataset.sql, flags=re.IGNORECASE)
        query = query.replace(" / count(*)", " / NULLIF(count(*), 0)")
        if "gold_tickets_live" not in query.lower():
            raise ValueError(f"Check the SQL for dataset {dataset.table_name} manually.")
        with dataset.database.get_sqla_engine() as engine, engine.connect() as connection:
            connection.execute(text("SET TRANSACTION READ ONLY"))
            connection.execute(text(query)).fetchone()
        dataset.sql = query

    db.session.commit()
    print(f"Dashboard connected: {len(dashboard.slices)} charts on gold_tickets_live.")
