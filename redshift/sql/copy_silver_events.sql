COPY {staging_table}
FROM {silver_path}
IAM_ROLE {role_arn}
FORMAT AS PARQUET;
