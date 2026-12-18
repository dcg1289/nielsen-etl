"""Entry point for Nielsen ETL orchestration."""

from pathlib import Path

from src.ingestion.gz_extractor import extract_categories
from src.settings import load_settings
from src.transformation.catalog_joiner import catalog_join_categories
from src.transformation.fact_export import export_facts_categories, export_jugos_facts_categories
from src.transformation.period_subset import subset_categories
from src.transformation.txt_joiner import join_categories


def main() -> int:
    settings = load_settings()

    base_path = Path(settings["paths"]["ddm_base"])
    catalog_path = Path(settings["paths"]["catalogs"])
    categories = settings["ingestion"]["categories"]
    join_output = settings["transformation"]["join"]["output_file"]
    subset_settings = settings["transformation"]["subset"]
    catalog_settings = settings["transformation"]["catalog"]

    pipeline = settings.get("pipeline", {})
    latest_folder_only = bool(pipeline.get("latest_folder_only", True))

    extract_categories(base_path, categories, latest_folder_only=latest_folder_only)
    join_categories(
        base_path,
        categories,
        join_output,
        latest_folder_only=latest_folder_only,
    )
    subset_categories(
        base_path,
        categories,
        input_file=subset_settings["input_file"],
        latest_folder_only=latest_folder_only,
    )
    catalog_join_categories(
        base_path,
        categories,
        catalog_path,
        period_offset=catalog_settings["st_period_offset"],
        hierarchy_level_names=catalog_settings["hierarchy_level_names"],
        latest_folder_only=latest_folder_only,
    )
    fact_export_settings = settings.get("transformation", {}).get("fact_export", {})
    fact_export_categories = fact_export_settings.get("categories", [])
    if fact_export_categories:
        export_facts_categories(
            base_path,
            fact_export_categories,
            latest_folder_only=latest_folder_only,
        )

    jugos_export_settings = settings.get("transformation", {}).get("jugos_fact_export", {})
    jugos_export_categories = jugos_export_settings.get("categories", [])
    if jugos_export_categories:
        export_jugos_facts_categories(
            base_path,
            jugos_export_categories,
            latest_folder_only=latest_folder_only,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
