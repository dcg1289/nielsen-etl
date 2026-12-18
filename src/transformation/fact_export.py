"""Export joined catalog Nielsen facts to a normalized CSV."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import duckdb

from src.ddm_folders import iter_category_folders

CATALOG_FILE_PATTERN = re.compile(r"^joined_(\d{4})_(\d{2})_catalog\.txt$")


@dataclass(frozen=True)
class FactExportSpec:
    target: str
    sources: tuple[str, ...]
    scale_in_000: bool = False
    as_varchar: bool = False


# CSD_RT / CSD_ST — Nielsen fact_column mapping.
CSD_FACT_EXPORT_SPECS: tuple[FactExportSpec, ...] = (
    FactExportSpec("ID_P", ("ID_P",), as_varchar=True),
    FactExportSpec("ID_PRODUCT", ("ID_PRODUCT",), as_varchar=True),
    FactExportSpec("ID_MARKET", ("ID_MARKET",), as_varchar=True),
    FactExportSpec("FCT_VENTAS_EN_UNIDADES_IN_000_LITROS", ("E2",), scale_in_000=True),
    FactExportSpec("FCT_VENTAS_EN_UNIDADES_IN_000", ("U",), scale_in_000=True),
    FactExportSpec("FCT_VENTAS_EN_VALOR_IN_000_PESOS", ("DOL",), scale_in_000=True),
    FactExportSpec(
        "FCT_DISTRIBUCION_PONDERADA_MANEJANTES",
        ("DOL_CCV_NON_REACH_CONTEXT_HANDL",),
    ),
    FactExportSpec("INVENTORY_LITRES_IN_000", ("STOCK_E2",), scale_in_000=True),
    FactExportSpec("INVENTORY_IN_STORES_LITRES_IN_000", ("STOCK_F_E2",), scale_in_000=True),
    FactExportSpec("INVENTORY_IN_WAREHOUSES_LITRES_IN_000", ("STOCK_B_E2",), scale_in_000=True),
    FactExportSpec("RATIO_SALES_VALUE", ("DOL_ROS_SELL",)),
    FactExportSpec("RATIO_SALES_UNITS", ("U_ROS_SELL",)),
    FactExportSpec("RATIO_SALES_LITERS", ("E2_ROS_SELL",)),
    FactExportSpec("DIST_NUM_STORE_HANDLING", ("NUM_DIST_HANDL",)),
    FactExportSpec("DIST_NUM_STORE_SELLERS", ("NUM_DIST_SELL",)),
    FactExportSpec("DIST_NUM_OUT_OF_STOCK", ("NUM_DIST_OOSTOCK",)),
    FactExportSpec("product_id", ("product_id",), as_varchar=True),
)

# JUGOS_RT / JUGOS_ST — Nielsen fact_column mapping (E = ventas en litros).
JUGOS_FACT_EXPORT_SPECS: tuple[FactExportSpec, ...] = (
    FactExportSpec("ID_P", ("ID_P",), as_varchar=True),
    FactExportSpec("ID_PRODUCT", ("ID_PRODUCT",), as_varchar=True),
    FactExportSpec("ID_MARKET", ("ID_MARKET",), as_varchar=True),
    FactExportSpec("Value", ("DOL",)),
    FactExportSpec("Liters", ("E",)),
    FactExportSpec("Dist_Pond", ("DOL_CCV_REACH_CONTEXT",)),
)

# Backwards-compatible alias.
FACT_EXPORT_SPECS = CSD_FACT_EXPORT_SPECS


def _posix(path: Path) -> str:
    return path.as_posix()


def facts_output_path(catalog_path: Path) -> Path:
    if not catalog_path.name.endswith("_catalog.txt"):
        raise ValueError(f"No es un archivo catalog: {catalog_path}")
    return catalog_path.with_name(catalog_path.name.replace("_catalog.txt", "_facts.csv"))


def find_latest_catalog_file(folder_path: Path) -> Path | None:
    candidates: list[tuple[int, int, Path]] = []

    for path in folder_path.glob("joined_*_catalog.txt"):
        match = CATALOG_FILE_PATTERN.match(path.name)
        if not match:
            continue
        year, month = int(match.group(1)), int(match.group(2))
        candidates.append((year, month, path))

    if not candidates:
        return None

    return max(candidates, key=lambda item: (item[0], item[1]))[2]


def _source_columns(connection: duckdb.DuckDBPyConnection, source: str) -> set[str]:
    rows = connection.execute(
        f"""
        SELECT column_name
        FROM (
            DESCRIBE SELECT * FROM read_csv(
                '{source}',
                header = true,
                delim = '|',
                auto_detect = true
            )
        )
        """
    ).fetchall()
    return {str(row[0]) for row in rows}


def _select_expression(spec: FactExportSpec, available: set[str]) -> str:
    present = [name for name in spec.sources if name in available]
    if not present:
        return f"NULL AS {spec.target}"

    if spec.as_varchar:
        casts = ", ".join(f"TRY_CAST({name} AS VARCHAR)" for name in present)
        inner = casts if len(present) == 1 else f"coalesce({casts})"
        return f"{inner} AS {spec.target}"

    casts = ", ".join(f"TRY_CAST({name} AS DOUBLE)" for name in present)
    inner = casts if len(present) == 1 else f"coalesce({casts})"
    if spec.scale_in_000:
        inner = f"({inner}) / 1000.0"
    return f"{inner} AS {spec.target}"


def export_facts_file(
    catalog_path: Path,
    specs: tuple[FactExportSpec, ...],
    output_path: Path | None = None,
) -> tuple[int, int] | None:
    if not catalog_path.exists():
        return None

    resolved_output = output_path or facts_output_path(catalog_path)
    source = _posix(catalog_path)
    output = _posix(resolved_output)

    connection = duckdb.connect()
    try:
        available = _source_columns(connection, source)
        projections = ",\n            ".join(
            _select_expression(spec, available) for spec in specs
        )

        connection.execute(
            f"""
            COPY (
                SELECT
                    {projections}
                FROM read_csv('{source}', header = true, delim = '|', auto_detect = true)
            ) TO '{output}' (HEADER, DELIMITER ',')
            """
        )

        row_count = connection.execute(
            f"SELECT count(*) FROM read_csv('{source}', header = true, delim = '|', auto_detect = true)"
        ).fetchone()[0]
    finally:
        connection.close()

    col_count = len(specs)
    return int(row_count), col_count


def export_facts_folder(
    folder_path: Path,
    specs: tuple[FactExportSpec, ...] = CSD_FACT_EXPORT_SPECS,
) -> tuple[int, int] | None:
    catalog_path = find_latest_catalog_file(folder_path)
    if catalog_path is None:
        print(f"  [SKIP] No existe joined_*_catalog.txt en {folder_path}")
        return None

    output_path = facts_output_path(catalog_path)
    print(f"\nExportando facts CSV: {folder_path}")
    print(f"  Entrada: {catalog_path.name}")
    print(f"  Salida: {output_path.name}")

    result = export_facts_file(catalog_path, specs, output_path)
    if result is None:
        return None

    row_count, col_count = result
    print(f"  [OK] Guardado en: {output_path}")
    print(f"  [OK] Shape: ({row_count}, {col_count})")
    return row_count, col_count


def export_facts_categories(
    base_path: Path,
    categories: Sequence[str],
    *,
    specs: tuple[FactExportSpec, ...] = CSD_FACT_EXPORT_SPECS,
    latest_folder_only: bool = True,
    summary_label: str = "Export facts",
) -> None:
    processed_folders = 0

    for categoria in categories:
        categoria_path = base_path / categoria

        if not categoria_path.exists():
            print(f"\nNo existe la carpeta: {categoria_path}")
            continue

        print(f"\n{'=' * 50}")
        print(f"CATEGORIA: {categoria}")
        print(f"{'=' * 50}")

        folders = list(iter_category_folders(categoria_path, latest_only=latest_folder_only))
        if latest_folder_only and folders:
            print(f"Carpeta de entrega (mas reciente): {folders[0].name}")

        for folder in folders:
            result = export_facts_folder(folder, specs=specs)
            if result is not None:
                processed_folders += 1

    print(f"\n{summary_label} terminado. Carpetas procesadas: {processed_folders}")


def export_jugos_facts_categories(
    base_path: Path,
    categories: Sequence[str],
    *,
    latest_folder_only: bool = True,
) -> None:
    export_facts_categories(
        base_path,
        categories,
        specs=JUGOS_FACT_EXPORT_SPECS,
        latest_folder_only=latest_folder_only,
        summary_label="Export facts JUGOS",
    )