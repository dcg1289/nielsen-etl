"""Join subset data with custom SQL catalogs."""

from __future__ import annotations

import csv
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import duckdb

from src.ddm_folders import iter_category_folders
from src.settings import load_settings
from src.transformation.period_subset import (
    DEFAULT_INPUT_FILE as SUBSET_SOURCE_FILE,
    catalog_output_file,
    detect_latest_period,
    subset_output_file,
)

DEFAULT_INPUT_FILE = "joined.txt"
DEFAULT_OUTPUT_FILE = "joined_catalog.txt"
DEFAULT_HIERARCHY_LEVEL_NAMES = ("SEGMENTO I", "PRESENTACION REGULAR")
SEGMENTO_I_LEVEL = "SEGMENTO I"
CONTROLLED_LABEL_CORP = "CONTROLLED LABEL"
CONTROLLED_LABEL_CORP_COLUMN = "CSTM_948001"
SEGMENTO_I_COLUMN = "CSTM_940105"
JUGOS_CATEGORIES = frozenset({"JUGOS_RT", "JUGOS_ST"})
ST_UPC_CATEGORIES = frozenset({"CSD_ST", "JUGOS_ST"})
ST_UPC_LEVEL = "UPC"
JUGOS_PESO_LEVEL = "PESO CONVERTIDO"
JUGOS_FABRICANTE_LEVEL = "FABRICANTE UNIF.I"
JUGOS_CONTROLLED_LABEL_CORP_COLUMN = "CSTM_309849"
DOL_POSITIVE_FILTER = "try_cast(DOL AS DOUBLE) > 0"
CATALOG_COLUMNS = ("ID_PRODUCT", "ID_P", "ID_MARKET")

CONTROLLED_LABEL_PRODUCT_MAP: tuple[dict[str, str], ...] = (
    {
        "CSTM_948001": CONTROLLED_LABEL_CORP,
        "CSTM_940105": "COLAS GENERICAS",
        "ID_PRODUCT": "P10002",
    },
    {
        "CSTM_948001": CONTROLLED_LABEL_CORP,
        "CSTM_940105": "OTHERS",
        "ID_PRODUCT": "P10004",
    },
    {
        "CSTM_948001": CONTROLLED_LABEL_CORP,
        "CSTM_940105": "SABORES GENERICAS",
        "ID_PRODUCT": "P10003",
    },
    {
        "CSTM_948001": CONTROLLED_LABEL_CORP,
        "CSTM_940105": "AGUA MIN. GENERICAS",
        "ID_PRODUCT": "P10001",
    },
)

HIERARCHY_ROLE_RULES: tuple[tuple[str, Callable[[str], bool]], ...] = (
    ("prod_corporativo", lambda name: "FABRICANTE" in name or "CORPORATIVO" in name),
    ("segmento", lambda name: "SEGMENTO UNIF" in name),
    ("marca", lambda name: "MARCA" in name and "SEGMENTO" not in name),
    ("l_e", lambda name: name == "CONTENIDO" or ("CONTENIDO" in name and "CALORICO" not in name)),
    ("sabor", lambda name: "SABOR" in name),
    ("calorico", lambda name: "CALORICO" in name),
    ("presentacion", lambda name: "PRESENTACION" in name),
)

RT_PERIOD_JOIN = """
    LEFT JOIN read_csv('{periods}', header = true, encoding = 'latin-1') AS periods
        ON extract(year FROM cast(d.period_ending_datetime AS DATE)) = periods.YEAR
       AND extract(month FROM cast(d.period_ending_datetime AS DATE)) = periods.MONTH
"""

ST_PERIOD_JOIN = """
    LEFT JOIN read_csv('{periods}', header = true, encoding = 'latin-1') AS periods
        ON d.period_id - {period_offset} = periods.ID_P
"""

MARKET_JOIN = """
    LEFT JOIN read_csv('{markets}', header = true, encoding = 'latin-1') AS markets
        ON trim(d.MRKT_DSC_SHRT) = trim(markets.MKT_LDESC_2)
"""

ST_PRODUCT_JOIN = """
    LEFT JOIN read_csv('{products}', header = true, encoding = 'latin-1') AS products
        ON d.product_id = products.ID_PRODUCT
"""


def _posix(path: Path) -> str:
    return path.as_posix()


def _catalog_files(catalog_path: Path, is_st: bool) -> tuple[Path, Path, Path]:
    if is_st:
        return (
            catalog_path / "PRODUCTS_ST.csv",
            catalog_path / "PERIODS_ST.csv",
            catalog_path / "MARKETS.csv",
        )
    return (
        catalog_path / "PRODUCTS.csv",
        catalog_path / "PERIODS.csv",
        catalog_path / "MARKETS.csv",
    )


def _resolve_rt_product_columns(folder_path: Path) -> dict[str, str]:
    hierar_path = folder_path / "hierar.txt"
    if not hierar_path.exists():
        raise FileNotFoundError(f"No existe hierar.txt en {folder_path}")

    columns: dict[str, str] = {}
    with hierar_path.open(encoding="utf-8", errors="replace", newline="") as handle:
        reader = csv.DictReader(handle, delimiter="|")
        for row in reader:
            level_name = row["hierarchy_level_name"].upper()
            column_name = row["column_name"]

            for role, matcher in HIERARCHY_ROLE_RULES:
                if role in columns:
                    continue
                if matcher(level_name):
                    columns[role] = column_name

    required = ("prod_corporativo", "segmento", "marca")
    missing = [role for role in required if role not in columns]
    if missing:
        raise ValueError(
            f"No se pudieron resolver columnas RT {missing} en {folder_path / 'hierar.txt'}"
        )
    return columns


def _build_rt_product_sql(folder_path: Path, products: str) -> tuple[str, str]:
    columns = _resolve_rt_product_columns(folder_path)
    prod_corporativo = columns["prod_corporativo"]
    segmento = columns["segmento"]
    marca = columns["marca"]
    l_e = columns.get("l_e")
    sabor = columns.get("sabor")
    calorico = columns.get("calorico")
    presentacion = columns.get("presentacion")

    join_conditions = [
        f"d.{prod_corporativo} = p.PROD_CORPORATIVO",
        f"d.{segmento} = p.SEGMENTO",
        f"d.{marca} = p.MARCA",
    ]
    group_columns = [
        "d.product_id",
        f"d.{prod_corporativo}",
        f"d.{segmento}",
        f"d.{marca}",
    ]
    product_join_keys = [
        "d.product_id = products.product_id",
        f"d.{prod_corporativo} = products.prod_corporativo",
        f"d.{segmento} = products.segmento",
        f"d.{marca} = products.marca",
    ]

    if l_e:
        join_conditions.append(f"d.{l_e} = p.L_E")
        group_columns.append(f"d.{l_e}")
        product_join_keys.append(f"d.{l_e} = products.l_e")

    if sabor:
        join_conditions.append(
            f"coalesce(d.{sabor}, CASE WHEN d.{segmento} = 'COLAS' THEN 'COLA' END) = p.SABOR"
        )
    if calorico:
        join_conditions.append(
            f"(d.{calorico} IS NULL OR d.{calorico} = p.CONTENIDO_CALORICO)"
        )
    if presentacion:
        join_conditions.append(
            f"(d.{presentacion} IS NULL OR d.{presentacion} = p.PROD_PRESENTACION_REGULAR)"
        )

    l_e_select = f"d.{l_e} AS l_e," if l_e else "cast(NULL AS VARCHAR) AS l_e,"

    product_map = f"""
    product_map AS (
        SELECT
            d.product_id,
            d.{prod_corporativo} AS prod_corporativo,
            d.{segmento} AS segmento,
            d.{marca} AS marca,
            {l_e_select}
            min(cast(p.ID_PRODUCT AS VARCHAR)) AS ID_PRODUCT
        FROM source_data AS d
        LEFT JOIN read_csv('{products}', header = true, encoding = 'latin-1') AS p
            ON {" AND ".join(join_conditions)}
        GROUP BY {", ".join(group_columns)}
    )
    """

    product_join = f"""
    LEFT JOIN product_map AS products
        ON {" AND ".join(product_join_keys)}
    """
    return product_map, product_join


def _jugos_prod_ldesc_sql(table_alias: str = "d") -> str:
    prefix = f"{table_alias}."
    parts = [
        f"coalesce(trim(cast({prefix}CSTM_309849 AS VARCHAR)), '')",
        f"coalesce(trim(cast({prefix}INP_57030 AS VARCHAR)), '')",
        f"coalesce(trim(cast({prefix}CSTM_305562 AS VARCHAR)), '')",
        f"concat(coalesce(trim(cast({prefix}INP_57051 AS VARCHAR)), ''), 'ml')",
        f"coalesce(trim(cast({prefix}INP_56997 AS VARCHAR)), '')",
        f"coalesce(trim(cast({prefix}INP_56988 AS VARCHAR)), '')",
        "'REGULAR'",
        "'INDIVIDUAL'",
    ]
    return f"concat_ws('_', {', '.join(parts)})"


def _build_jugos_rt_product_sql(products: str) -> tuple[str, str]:
    prod_ldesc = _jugos_prod_ldesc_sql("d")
    product_map = f"""
    product_map AS (
        SELECT
            d.product_id,
            {prod_ldesc} AS prod_ldesc,
            min(cast(p.ID_PRODUCT AS VARCHAR)) AS ID_PRODUCT
        FROM source_data AS d
        LEFT JOIN read_csv('{products}', header = true, encoding = 'latin-1') AS p
            ON trim(cast(p.PROD_LDESC AS VARCHAR)) = trim({prod_ldesc})
        GROUP BY d.product_id, {prod_ldesc}
    )
    """

    product_join = f"""
    LEFT JOIN product_map AS products
        ON d.product_id = products.product_id
       AND trim(products.prod_ldesc) = trim({_jugos_prod_ldesc_sql("d")})
    """
    return product_map, product_join


def _sql_string_list(values: list[str]) -> str:
    return ", ".join(f"'{value.replace(chr(39), chr(39) * 2)}'" for value in values)


def _sql_literal(value: str) -> str:
    return f"'{value.replace(chr(39), chr(39) * 2)}'"


def _build_hierarchy_where_sql(hierarchy_level_names: list[str]) -> str:
    conditions: list[str] = []

    for level_name in hierarchy_level_names:
        if level_name == SEGMENTO_I_LEVEL:
            conditions.append(
                "("
                f"hierarchy_level_name = {_sql_literal(SEGMENTO_I_LEVEL)} "
                f"AND {CONTROLLED_LABEL_CORP_COLUMN} = {_sql_literal(CONTROLLED_LABEL_CORP)}"
                ")"
            )
        else:
            conditions.append(f"hierarchy_level_name = {_sql_literal(level_name)}")

    return " OR ".join(conditions)


def _is_jugos_category(category: str) -> bool:
    return category.upper() in JUGOS_CATEGORIES


def _is_st_upc_category(category: str) -> bool:
    return category.upper() in ST_UPC_CATEGORIES


def _build_st_upc_hierarchy_where_sql() -> str:
    return f"hierarchy_level_name = {_sql_literal(ST_UPC_LEVEL)}"


def _build_jugos_hierarchy_where_sql() -> str:
    return (
        f"hierarchy_level_name = {_sql_literal(JUGOS_PESO_LEVEL)} "
        f"OR ("
        f"hierarchy_level_name = {_sql_literal(JUGOS_FABRICANTE_LEVEL)} "
        f"AND {JUGOS_CONTROLLED_LABEL_CORP_COLUMN} = {_sql_literal(CONTROLLED_LABEL_CORP)}"
        ")"
    )


def _source_columns(connection: duckdb.DuckDBPyConnection, source: str) -> set[str]:
    columns = connection.execute(
        f"""
        SELECT column_name
        FROM (DESCRIBE SELECT * FROM read_csv('{source}', header = true, delim = '|', auto_detect = true))
        """
    ).fetchall()
    return {column_name for column_name, in columns}


def _has_controlled_label_columns(columns: set[str]) -> bool:
    return (
        CONTROLLED_LABEL_CORP_COLUMN in columns
        and SEGMENTO_I_COLUMN in columns
    )


def _build_controlled_label_cte() -> str:
    rows = ", ".join(
        (
            f"({_sql_literal(row['CSTM_948001'])}, "
            f"{_sql_literal(row['CSTM_940105'])}, "
            f"{_sql_literal(row['ID_PRODUCT'])})"
        )
        for row in CONTROLLED_LABEL_PRODUCT_MAP
    )
    return f"""
    controlled_label_products AS (
        SELECT *
        FROM (VALUES {rows}) AS t(
            {CONTROLLED_LABEL_CORP_COLUMN},
            {SEGMENTO_I_COLUMN},
            ID_PRODUCT
        )
    ),
    """


@dataclass(frozen=True)
class JoinedSourceSpec:
    path: Path
    period_ids: tuple[str, ...]


@dataclass(frozen=True)
class CatalogJobPaths:
    input_path: Path
    output_path: Path
    year: int | None
    month: int | None
    period_ids: tuple[str, ...] = ()
    joined_sources: tuple[JoinedSourceSpec, ...] = ()


def _parse_joined_sources(
    folder_path: Path,
    raw_sources: list,
    default_period_ids: tuple[str, ...],
    joined_file: str,
) -> tuple[JoinedSourceSpec, ...]:
    if not raw_sources:
        joined_path = folder_path / joined_file
        return (JoinedSourceSpec(path=joined_path, period_ids=default_period_ids),)

    specs: list[JoinedSourceSpec] = []
    for entry in raw_sources:
        if isinstance(entry, str):
            specs.append(
                JoinedSourceSpec(
                    path=(folder_path / entry).resolve(),
                    period_ids=default_period_ids,
                )
            )
            continue
        if not isinstance(entry, dict):
            continue
        relative_path = entry.get("path")
        if not relative_path:
            continue
        entry_period_ids = tuple(entry.get("period_ids", default_period_ids))
        specs.append(
            JoinedSourceSpec(
                path=(folder_path / str(relative_path)).resolve(),
                period_ids=entry_period_ids,
            )
        )
    return tuple(specs)


def _load_period_calendar(periods_file: Path) -> dict[str, tuple[int, int]]:
    calendar: dict[str, tuple[int, int]] = {}
    with periods_file.open(encoding="latin-1", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            period_id = row.get("ID_P")
            year = row.get("YEAR")
            month = row.get("MONTH")
            if not period_id or year is None or month is None:
                continue
            calendar[period_id] = (int(year), int(month))
    return calendar


def _source_period_filter_sql(
    period_ids: tuple[str, ...],
    calendar: dict[str, tuple[int, int]],
) -> str:
    clauses: list[str] = []
    for period_id in period_ids:
        year_month = calendar.get(period_id)
        if year_month is None:
            continue
        year, month = year_month
        clauses.append(
            "("
            f"EXTRACT(YEAR FROM TRY_CAST(period_ending_datetime AS DATE)) = {year} "
            f"AND EXTRACT(MONTH FROM TRY_CAST(period_ending_datetime AS DATE)) = {month}"
            ")"
        )
    if not clauses:
        return ""
    return "WHERE " + " OR ".join(clauses)


def _get_jugos_rt_folder_config(folder_path: Path) -> dict | None:
    settings = load_settings()
    jugos_rt = settings.get("transformation", {}).get("catalog", {}).get("jugos_rt", {})
    folder_periods = jugos_rt.get("folder_periods", {})
    config = folder_periods.get(folder_path.name)
    return config if isinstance(config, dict) else None


def _resolve_catalog_paths(
    folder_path: Path,
    category: str = "",
    joined_file: str = SUBSET_SOURCE_FILE,
) -> CatalogJobPaths | None:
    jugos_cfg = _get_jugos_rt_folder_config(folder_path) if category.upper() == "JUGOS_RT" else None
    period_ids = tuple(jugos_cfg.get("period_ids", [])) if jugos_cfg else ()

    if period_ids:
        raw_sources = jugos_cfg.get("joined_sources") if jugos_cfg else []
        joined_sources = _parse_joined_sources(
            folder_path,
            raw_sources,
            period_ids,
            joined_file,
        )
        if not joined_sources or not all(spec.path.exists() for spec in joined_sources):
            return None

        joined_path = joined_sources[0].path
        output_name = jugos_cfg.get("catalog_output") if jugos_cfg else None
        output_path = folder_path / (output_name or "joined_catalog.txt")
        return CatalogJobPaths(
            input_path=joined_path,
            output_path=output_path,
            year=None,
            month=None,
            period_ids=period_ids,
            joined_sources=joined_sources,
        )

    joined_path = folder_path / joined_file
    if not joined_path.exists():
        return None

    connection = duckdb.connect()
    try:
        year, month = detect_latest_period(connection, _posix(joined_path))
    finally:
        connection.close()

    subset_path = folder_path / subset_output_file(year, month)
    if not subset_path.exists():
        return None

    return CatalogJobPaths(
        input_path=subset_path,
        output_path=folder_path / catalog_output_file(year, month),
        year=year,
        month=month,
    )


def _period_ids_filter_sql(period_ids: tuple[str, ...]) -> str:
    if not period_ids:
        return ""
    listed = _sql_string_list(list(period_ids))
    return f"AND cast(ID_P AS VARCHAR) IN ({listed})"


def _build_source_data_sql(
    joined_sources: tuple[JoinedSourceSpec, ...],
    periods_file: Path,
) -> str:
    calendar = _load_period_calendar(periods_file)
    union_parts: list[str] = []
    for spec in joined_sources:
        source = _posix(spec.path)
        period_filter = _source_period_filter_sql(spec.period_ids, calendar)
        union_parts.append(
            f"""
                SELECT *
                FROM read_csv('{source}', header = true, delim = '|', auto_detect = true)
                {period_filter}
            """
        )
    if len(union_parts) == 1:
        return union_parts[0]
    return "\nUNION ALL\n".join(union_parts)


def _jugos_rt_catalog_copy_select() -> str:
    return """
        SELECT
            catalog_joined.* EXCLUDE (product_id, market_id),
            cast(catalog_joined.product_id AS VARCHAR) AS product_id,
            cast(catalog_joined.market_id AS VARCHAR) AS market_id
        FROM catalog_joined
    """


def catalog_join_folder(
    folder_path: Path,
    catalog_path: Path,
    is_st: bool,
    category: str = "",
    input_file: str | None = None,
    output_file: str | None = None,
    period_offset: int = 5800,
    hierarchy_level_names: list[str] | None = None,
) -> tuple[int, int] | None:
    resolved = _resolve_catalog_paths(folder_path, category=category)
    if resolved is None:
        print(f"  [SKIP] No existe entrada de catalogo en {folder_path}")
        return None

    input_path = resolved.input_path
    output_path = resolved.output_path
    year = resolved.year
    month = resolved.month
    period_ids = resolved.period_ids
    period_ids_sql = _period_ids_filter_sql(period_ids)
    joined_sources = resolved.joined_sources or (
        JoinedSourceSpec(path=input_path, period_ids=period_ids),
    )

    products_file, periods_file, markets_file = _catalog_files(catalog_path, is_st)
    for catalog_file in (products_file, periods_file, markets_file):
        if not catalog_file.exists():
            print(f"  [SKIP] No existe catalogo: {catalog_file}")
            return None

    output = _posix(output_path)
    products = _posix(products_file)
    periods = _posix(periods_file)
    markets = _posix(markets_file)
    source_data_sql = _build_source_data_sql(joined_sources, periods_file)
    source = _posix(input_path)

    if is_st:
        product_cte = ""
        product_join = ST_PRODUCT_JOIN.format(products=products)
        id_product_expr = "coalesce(cast(products.ID_PRODUCT AS VARCHAR), 'NEW')"
    elif category.upper() == "JUGOS_RT":
        product_cte, product_join = _build_jugos_rt_product_sql(products)
        product_cte = product_cte + ","
        id_product_expr = "coalesce(products.ID_PRODUCT, 'NEW')"
    else:
        product_cte, product_join = _build_rt_product_sql(folder_path, products)
        product_cte = product_cte + ","
        id_product_expr = "coalesce(products.ID_PRODUCT, 'NEW')"

    period_join = (
        ST_PERIOD_JOIN.format(periods=periods, period_offset=period_offset)
        if is_st
        else RT_PERIOD_JOIN.format(periods=periods)
    )
    market_join = MARKET_JOIN.format(markets=markets)
    hierarchy_filter = hierarchy_level_names or list(DEFAULT_HIERARCHY_LEVEL_NAMES)
    catalog_id_product_expr = id_product_expr

    connection = duckdb.connect()
    try:
        source_columns = _source_columns(connection, source)
        is_st_upc = _is_st_upc_category(category)
        is_jugos = _is_jugos_category(category) and not is_st_upc

        if is_st_upc:
            hierarchy_where_sql = _build_st_upc_hierarchy_where_sql()
            controlled_label_cte = ""
            controlled_label_join = ""
            final_id_product_expr = catalog_id_product_expr
        elif is_jugos:
            hierarchy_where_sql = _build_jugos_hierarchy_where_sql()
            controlled_label_cte = ""
            controlled_label_join = ""
            final_id_product_expr = catalog_id_product_expr
        elif _has_controlled_label_columns(source_columns):
            hierarchy_where_sql = _build_hierarchy_where_sql(hierarchy_filter)
            controlled_label_cte = _build_controlled_label_cte()
            controlled_label_join = f"""
                LEFT JOIN controlled_label_products
                    ON d.{CONTROLLED_LABEL_CORP_COLUMN} = controlled_label_products.{CONTROLLED_LABEL_CORP_COLUMN}
                   AND d.{SEGMENTO_I_COLUMN} = controlled_label_products.{SEGMENTO_I_COLUMN}
            """
            final_id_product_expr = (
                f"coalesce(controlled_label_products.ID_PRODUCT, {catalog_id_product_expr})"
            )
        else:
            effective_filter = [
                level
                for level in hierarchy_filter
                if level != SEGMENTO_I_LEVEL
            ]
            if not effective_filter:
                print(
                    f"  [SKIP] Sin columnas CONTROLLED LABEL en {folder_path}; "
                    "no aplica filtro SEGMENTO I"
                )
                return None
            hierarchy_where_sql = _build_hierarchy_where_sql(effective_filter)
            controlled_label_cte = ""
            controlled_label_join = ""
            final_id_product_expr = catalog_id_product_expr

        print(f"\nAplicando catalogos en: {folder_path}")
        if period_ids:
            print(f"  Periodos ID_P: {', '.join(period_ids)}")
        else:
            print(f"  Periodo seleccionado: {year}-{month:02d}")
        if len(joined_sources) > 1:
            print(
                "  Entradas: "
                + ", ".join(
                    f"{spec.path.parent.name}/{spec.path.name}"
                    for spec in joined_sources
                )
            )
        else:
            print(f"  Entrada: {input_path.name}")
        if is_st_upc:
            print(f"  Filtro: hierarchy_level_name = {ST_UPC_LEVEL}")
        elif is_jugos:
            if category.upper() == "JUGOS_RT":
                print(
                    "  Product join: PRODUCTS.PROD_LDESC = "
                    "CSTM_309849_INP_57030_CSTM_305562_INP_57051ml_INP_56997_INP_56988_REGULAR_INDIVIDUAL"
                )
            print(f"  Filtro 1: hierarchy_level_name = {JUGOS_PESO_LEVEL} (todos los {JUGOS_CONTROLLED_LABEL_CORP_COLUMN})")
            print(
                f"  Filtro 2: hierarchy_level_name = {JUGOS_FABRICANTE_LEVEL} "
                f"AND {JUGOS_CONTROLLED_LABEL_CORP_COLUMN} = {CONTROLLED_LABEL_CORP}"
            )
            print("  Resultado: union de ambos filtros")
        else:
            print(f"  Filtro hierarchy_level_name IN ({', '.join(hierarchy_filter)})")
            if _has_controlled_label_columns(source_columns) and SEGMENTO_I_LEVEL in hierarchy_filter:
                print(
                    f"  SEGMENTO I requiere {CONTROLLED_LABEL_CORP_COLUMN} = "
                    f"{CONTROLLED_LABEL_CORP}"
                )
        print(f"  Filtro DOL > 0")

        connection.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE catalog_joined AS
            WITH source_data AS (
                {source_data_sql}
            ),
            {controlled_label_cte}
            {product_cte}
            enriched AS (
                SELECT
                    d.*,
                    {final_id_product_expr} AS ID_PRODUCT,
                    cast(periods.ID_P AS VARCHAR) AS ID_P,
                    markets.ID_MARKET AS ID_MARKET
                FROM source_data AS d
                {market_join}
                {period_join}
                {product_join}
                {controlled_label_join}
            )
            SELECT *
            FROM enriched
            WHERE ({hierarchy_where_sql})
              AND {DOL_POSITIVE_FILTER}
              {period_ids_sql}
            """
        )

        row_count = connection.execute("SELECT count(*) FROM catalog_joined").fetchone()[0]
        col_count = connection.execute(
            "SELECT count(*) FROM (DESCRIBE catalog_joined)"
        ).fetchone()[0]
        new_products = connection.execute(
            "SELECT count(*) FROM catalog_joined WHERE ID_PRODUCT = 'NEW'"
        ).fetchone()[0]

        copy_query = (
            _jugos_rt_catalog_copy_select()
            if category.upper() == "JUGOS_RT"
            else "SELECT * FROM catalog_joined"
        )
        connection.execute(
            f"COPY ({copy_query}) TO '{output}' (HEADER, DELIMITER '|')"
        )
    finally:
        connection.close()

    print(f"  [OK] Guardado en: {output_path}")
    print(f"  [OK] Shape: ({row_count}, {col_count})")
    print(f"  [OK] Productos NEW: {new_products}")
    return row_count, col_count


def catalog_join_categories(
    base_path: Path,
    categories: list[str],
    catalog_path: Path,
    input_file: str | None = None,
    output_file: str | None = None,
    period_offset: int = 5800,
    hierarchy_level_names: list[str] | None = None,
    *,
    latest_folder_only: bool = True,
) -> None:
    processed_folders = 0

    for categoria in categories:
        categoria_path = base_path / categoria

        if not categoria_path.exists():
            print(f"\nNo existe la carpeta: {categoria_path}")
            continue

        is_st = categoria.upper().endswith("_ST")

        print(f"\n{'=' * 50}")
        print(f"CATEGORIA: {categoria} ({'ST' if is_st else 'RT'})")
        print(f"{'=' * 50}")

        folders = list(iter_category_folders(categoria_path, latest_only=latest_folder_only))
        if latest_folder_only and folders:
            print(f"Carpeta de entrega (mas reciente): {folders[0].name}")

        for folder in folders:
            try:
                result = catalog_join_folder(
                    folder,
                    catalog_path,
                    is_st=is_st,
                    category=categoria,
                    input_file=input_file,
                    output_file=output_file,
                    period_offset=period_offset,
                    hierarchy_level_names=hierarchy_level_names,
                )
            except (FileNotFoundError, ValueError) as exc:
                print(f"  [ERROR] {folder}: {exc}")
                continue
            if result is not None:
                processed_folders += 1

    print(f"\nCatalogos aplicados. Carpetas procesadas: {processed_folders}")
