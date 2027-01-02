import time
from typing import Any, Optional

from .config import AthenaSettings


POLL_INTERVAL_SECONDS = 2
QUERY_TIMEOUT_SECONDS = 1800


def create_client(settings: AthenaSettings):
    try:
        import boto3
    except ImportError as error:
        raise RuntimeError(
            "boto3 is required to use Athena; install it with "
            "'python -m pip install boto3'"
        ) from error
    return boto3.client("athena", region_name=settings.region)


def execute_query(
    client: Any,
    settings: AthenaSettings,
    query: str,
    database: Optional[str] = None,
) -> str:
    request: dict[str, Any] = {
        "QueryString": query,
        "WorkGroup": settings.workgroup,
        "ResultConfiguration": {"OutputLocation": settings.output_path},
    }
    if database:
        request["QueryExecutionContext"] = {"Database": database}

    response = client.start_query_execution(**request)
    execution_id = response["QueryExecutionId"]
    deadline = time.monotonic() + QUERY_TIMEOUT_SECONDS
    while True:
        execution = client.get_query_execution(
            QueryExecutionId=execution_id
        )["QueryExecution"]
        status = execution["Status"]
        state = status["State"]
        if state == "SUCCEEDED":
            return execution_id
        if state in {"FAILED", "CANCELLED"}:
            reason = status.get("StateChangeReason", "no reason provided")
            raise RuntimeError(
                f"Athena query {execution_id} {state.lower()}: {reason}"
            )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(
                f"Athena query {execution_id} did not finish within "
                f"{QUERY_TIMEOUT_SECONDS} seconds"
            )
        time.sleep(min(POLL_INTERVAL_SECONDS, remaining))


def fetch_query_rows(
    client: Any, execution_id: str
) -> list[dict[str, Optional[str]]]:
    results: list[dict[str, Optional[str]]] = []
    next_token = None
    column_names: list[str] = []
    is_first_page = True

    while True:
        request = {"QueryExecutionId": execution_id}
        if next_token:
            request["NextToken"] = next_token
        response = client.get_query_results(**request)
        result_set = response["ResultSet"]
        if not column_names:
            column_names = [
                column["Name"]
                for column in result_set["ResultSetMetadata"]["ColumnInfo"]
            ]

        rows = result_set.get("Rows", [])
        if is_first_page and rows and column_names:
            first_row = [
                cell.get("VarCharValue")
                for cell in rows[0].get("Data", [])
            ]
            if first_row == column_names:
                rows = rows[1:]
        is_first_page = False

        for row in rows:
            values = [cell.get("VarCharValue") for cell in row.get("Data", [])]
            results.append(
                {
                    name: values[index] if index < len(values) else None
                    for index, name in enumerate(column_names)
                }
            )

        next_token = response.get("NextToken")
        if not next_token:
            return results
