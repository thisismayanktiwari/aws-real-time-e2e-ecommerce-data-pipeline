from pathlib import Path


SQL_DIRECTORY = Path(__file__).resolve().parent / "sql"


def load_sql_template(filename: str, **values: str) -> str:
    template_path = (SQL_DIRECTORY / filename).resolve()
    try:
        template_path.relative_to(SQL_DIRECTORY)
    except ValueError as error:
        raise ValueError(f"Unknown Redshift SQL script: {filename}") from error
    if not template_path.is_file():
        raise ValueError(f"Unknown Redshift SQL script: {filename}")
    return template_path.read_text(encoding="utf-8").format(**values).strip()
