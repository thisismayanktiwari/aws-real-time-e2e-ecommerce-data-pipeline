from .catalog import setup_catalog
from .client import create_client
from .config import load_settings


def main() -> None:
    settings = load_settings()
    setup_catalog(create_client(settings), settings)
    print(
        f"Athena table {settings.database}.{settings.table} is ready "
        f"for {settings.silver_path}"
    )


if __name__ == "__main__":
    main()
