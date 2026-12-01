"""SQL connections and strict contract validation, shared semantics with HW02."""
from datetime import date, datetime, timezone
from decimal import Decimal
import os
import re
import json
TYPES = {
    "text": {"text", "varchar", "character varying", "char", "character", "string"},
    "int": {"smallint", "integer", "int", "bigint", "tinyint"},
    "numeric": {"numeric", "decimal"},
    "boolean": {"bool", "boolean"},
    "date": {"date"},
    "timestamptz": {"timestamp", "timestamp with time zone", "timestamp without time zone", "datetime"},
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def ident(value):
    require(isinstance(value, str) and re.fullmatch(r"[a-z_][a-z_0-9]*", value),
            f"Недопустимое SQL-имя {value!r}")
    return value


def canonical_json(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def normalize(value, kind):
    if value is None:
        return None
    if kind == "text" and isinstance(value, str):
        return value
    if kind == "int" and type(value) is int:
        return value
    if kind == "boolean" and (type(value) is bool or type(value) is int and value in (0, 1)):
        return bool(value)
    if kind == "numeric" and isinstance(value, Decimal) and value.is_finite():
        return value
    if kind == "date" and type(value) is date:
        return value
    if kind == "timestamptz" and isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
    raise ValueError(f"Ожидался {kind}, получен {type(value).__name__}")


class Database:
    def __init__(self, engine, conn, timeout, schema="contract", catalog=None):
        self.engine = engine
        self.schema = ident(schema)
        self.catalog = ident(catalog) if catalog else None
        self.conn = None
        self.config = conn
        self.timeout = timeout

    def connect(self):
        if self.conn is not None:
            return
        if self.engine in ("postgres", "greenplum"):
            import psycopg2

            self.conn = psycopg2.connect(
                os.environ[self.config["dsn_env"]], connect_timeout=self.timeout,
                options=f"-c statement_timeout={self.timeout * 1000} -c timezone=UTC",
            )
            self.conn.set_session(readonly=True, autocommit=True)
        else:
            settings = self.config
            password = os.environ[settings["password_env"]] if settings.get("password_env") else None
            if self.engine == "starrocks":
                import pymysql

                self.conn = pymysql.connect(
                    host=settings["host"], port=settings["port"], user=settings["user"],
                    password=password or "", connect_timeout=self.timeout,
                    read_timeout=self.timeout, write_timeout=self.timeout, autocommit=True,
                )
            else:
                import trino.dbapi
                from trino.auth import BasicAuthentication

                self.conn = trino.dbapi.connect(
                    host=settings["host"], port=settings["port"], user=settings["user"],
                    http_scheme=settings.get("http_scheme", "http"),
                    auth=BasicAuthentication(settings["user"], password) if password else None,
                    catalog=self.catalog, schema=self.schema, timezone="UTC",
                    request_timeout=self.timeout, max_attempts=1,
                    session_properties={"query_max_run_time": f"{self.timeout}s"},
                )

    def query(self, sql):
        self.connect()
        cursor = self.conn.cursor()
        try:
            cursor.execute(sql)
            names = [col[0].lower() for col in cursor.description]
            return [dict(zip(names, row)) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def relation(self, name):
        prefix = f"{self.catalog}." if self.catalog else ""
        return f"{prefix}{self.schema}.{ident(name)}"

    def read(self, name, columns):
        fields = ", ".join(map(ident, columns))
        return self.query(f"SELECT {fields} FROM {self.relation(name)}")

    def metadata(self, name):
        prefix = f"{self.catalog}." if self.catalog else ""
        where = f"table_schema = '{self.schema}' AND table_name = '{ident(name)}'"
        views = self.query(f"SELECT table_name FROM {prefix}information_schema.views WHERE {where}")
        require(views, f"{name}: представление отсутствует")
        rows = self.query(
            f"SELECT column_name, data_type FROM {prefix}information_schema.columns WHERE {where}"
        )
        return {row["column_name"].lower(): row["data_type"].lower() for row in rows}

    def close(self):
        if self.conn is not None:
            self.conn.close()


def check_types(db, name, columns):
    metadata = db.metadata(name)
    for field, spec in columns.items():
        actual = metadata.get(field, "")
        base = re.sub(r"\([^)]*\)", "", actual).strip()
        kind = spec["type"]
        compatible = base in TYPES[kind] or (
            db.engine == "starrocks" and kind == "boolean" and base == "tinyint"
        )
        require(compatible, f"{name}.{field}: ожидался {kind}, получен {actual or 'нет колонки'}")



def typed_rows(db, name, spec):
    check_types(db, name, spec['columns'])
    result = []
    for row in db.read(name, spec['columns']):
        out = {}
        for field, col in spec['columns'].items():
            v = normalize(row[field], col['type'])
            require(v is not None or col['nullable'], f'{name}.{field}: NULL')
            out[field] = v
        result.append(out)
    return result


def physical_rows(db, config, spec):
    schema, table = ident(config['schema']), ident(config['table'])
    cat = f'{db.catalog}.' if db.catalog else ''
    rows = db.query(f"SELECT table_type FROM {cat}information_schema.tables WHERE table_schema='{schema}' AND table_name='{table}'")
    require(len(rows) == 1 and rows[0]['table_type'].upper() in ('BASE TABLE', 'TABLE'), f'{schema}.{table}: нужна физическая таблица')
    mapping = config.get('columns', {})
    fields = ', '.join(f'{ident(mapping.get(c,c))} AS {ident(c)}' for c in spec['columns'])
    rows = db.query(f'SELECT {fields} FROM {cat}{schema}.{table}')
    return [{c: normalize(r[c], t['type']) for c,t in spec['columns'].items()} for r in rows]
