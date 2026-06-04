# =============================================================================
# Gold / Data-Warehouse Layer — DW Loader Lambda + Athena fact tables
# =============================================================================
# Adds to the existing AeroInsights infrastructure (main.tf, silver.tf):
#   1. DW Loader Lambda — triggered by S3 PUT on silver/*.json
#      Splits silver JSON Lines into separate fact-table prefixes:
#        data_warehouse/fact_flights/
#        data_warehouse/fact_weather_hourly/
#        data_warehouse/fact_weather_daily/
#   2. S3 event notification:  silver bucket → DW Lambda
#   3. Glue catalog tables with partition projection for each fact table
#   4. Athena named queries (samples + star-schema join)
#
# Prerequisites from main.tf:
#   - aws_iam_role.exec          (shared execution role with S3 read/write)
#   - aws_s3_bucket.silver       (silver S3 bucket — DW output also goes here)
#   - aws_athena_workgroup.airoinsights
#   - aws_glue_catalog_database.airoinsights
#   - var.silver_bucket_name
# =============================================================================

# ── DW Lambda package ─────────────────────────────────────────────────────────
data "archive_file" "dw_lambda_zip" {
  type        = "zip"
  source_dir  = "${path.module}/../../lambda_dw"
  output_path = "${path.module}/../lambda_dw.zip"
}

# ── DW Lambda function ────────────────────────────────────────────────────────
resource "aws_lambda_function" "dw_loader" {
  function_name    = "aeroinsights-dw-loader"
  filename         = data.archive_file.dw_lambda_zip.output_path
  source_code_hash = data.archive_file.dw_lambda_zip.output_base64sha256
  handler          = "handler.lambda_handler"
  runtime          = "python3.12"
  role             = var.exec_role_arn
  timeout          = 120
  memory_size      = 256

  environment {
    variables = {
      # Write to the same silver bucket under the data_warehouse/ prefix
      DW_BUCKET = var.silver_bucket_name
    }
  }

  tags = { Project = "aeroinsights", Layer = "gold" }
}

# ── S3 permission: allow silver bucket to invoke the DW Lambda ────────────────
resource "aws_lambda_permission" "allow_silver_s3_dw" {
  statement_id  = "AllowSilverS3InvokeDW"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.dw_loader.function_name
  principal     = "s3.amazonaws.com"
  source_arn    = var.silver_bucket_arn
}

# ── S3 event notification: silver/*.json → DW Lambda ─────────────────────────
# NOTE: Only one aws_s3_bucket_notification resource is allowed per bucket.
#       silver.tf manages the bronze bucket notification; this one owns the
#       silver bucket notification.
resource "aws_s3_bucket_notification" "silver_to_dw" {
  bucket = var.silver_bucket_id

  lambda_function {
    lambda_function_arn = aws_lambda_function.dw_loader.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "silver/"
    filter_suffix       = ".json"
  }

  depends_on = [aws_lambda_permission.allow_silver_s3_dw]
}

# =============================================================================
# Glue Catalog — fact tables (partition projection, no crawlers needed)
# =============================================================================

# ── fact_flights ──────────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "fact_flights" {
  name          = "fact_flights"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                    = "TRUE"
    "classification"            = "json"
    "projection.enabled"        = "true"
    "projection.city.type"      = "enum"
    "projection.city.values"    = "zurich,frankfurt,london,paris,unknown"
    "projection.date.type"      = "date"
    "projection.date.range"     = "2026-01-01,NOW"
    "projection.date.format"    = "yyyy-MM-dd"
    "storage.location.template" = "s3://${var.silver_bucket_name}/data_warehouse/fact_flights/city=$${city}/date=$${date}"
  }

  partition_keys {
    name = "city"
    type = "string"
  }
  partition_keys {
    name = "date"
    type = "string"
  }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/fact_flights/"
    input_format      = "org.apache.hadoop.mapred.TextInputFormat"
    output_format     = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
      parameters = {
        "ignore.malformed.json" = "TRUE"
        "case.insensitive"      = "TRUE"
      }
    }

    columns {
      name = "flight_iata"
      type = "string"
    }
    columns {
      name = "departure_iata"
      type = "string"
    }
    columns {
      name = "arrival_iata"
      type = "string"
    }
    columns {
      name = "airline_iata"
      type = "string"
    }
    columns {
      name = "airline_icao"
      type = "string"
    }
    columns {
      name = "aircraft_type"
      type = "string"
    }
    columns {
      name = "flight_status"
      type = "string"
    }
    columns {
      name = "departure_time"
      type = "string"
    }
    columns {
      name = "arrival_time"
      type = "string"
    }
    columns {
      name = "departure_actual"
      type = "string"
    }
    columns {
      name = "arrival_actual"
      type = "string"
    }
    columns {
      name = "departure_delay_min"
      type = "int"
    }
    columns {
      name = "arrival_delay_min"
      type = "int"
    }
    columns {
      name = "duration_minutes"
      type = "int"
    }
    columns {
      name = "delayed_flag"
      type = "int"
    }
    columns {
      name = "departure_datetime_key"
      type = "int"
    }
    columns {
      name = "source_iata"
      type = "string"
    }
    columns {
      name = "is_mock"
      type = "boolean"
    }
    columns {
      name = "ingested_at_utc"
      type = "string"
    }
  }
}

# ── fact_weather_hourly ────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "fact_weather_hourly" {
  name          = "fact_weather_hourly"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                    = "TRUE"
    "classification"            = "json"
    "projection.enabled"        = "true"
    "projection.city.type"      = "enum"
    "projection.city.values"    = "zurich,frankfurt,london,paris"
    "projection.date.type"      = "date"
    "projection.date.range"     = "2026-01-01,NOW"
    "projection.date.format"    = "yyyy-MM-dd"
    "storage.location.template" = "s3://${var.silver_bucket_name}/data_warehouse/fact_weather_hourly/city=$${city}/date=$${date}"
  }

  partition_keys {
    name = "city"
    type = "string"
  }
  partition_keys {
    name = "date"
    type = "string"
  }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/fact_weather_hourly/"
    input_format      = "org.apache.hadoop.mapred.TextInputFormat"
    output_format     = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
      parameters = {
        "ignore.malformed.json" = "TRUE"
        "case.insensitive"      = "TRUE"
      }
    }

    columns {
      name = "record_type"
      type = "string"
    }
    columns {
      name = "observation_time"
      type = "string"
    }
    columns {
      name = "datetime_key"
      type = "int"
    }
    columns {
      name = "temperature_c"
      type = "double"
    }
    columns {
      name = "humidity_pct"
      type = "double"
    }
    columns {
      name = "precipitation_mm"
      type = "double"
    }
    columns {
      name = "wind_speed_kmh"
      type = "double"
    }
    columns {
      name = "latitude"
      type = "double"
    }
    columns {
      name = "longitude"
      type = "double"
    }
    columns {
      name = "is_mock"
      type = "boolean"
    }
    columns {
      name = "ingested_at_utc"
      type = "string"
    }
  }
}

# ── fact_weather_daily ─────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "fact_weather_daily" {
  name          = "fact_weather_daily"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                    = "TRUE"
    "classification"            = "json"
    "projection.enabled"        = "true"
    "projection.city.type"      = "enum"
    "projection.city.values"    = "zurich,frankfurt,london,paris"
    "projection.date.type"      = "date"
    "projection.date.range"     = "2026-01-01,NOW"
    "projection.date.format"    = "yyyy-MM-dd"
    "storage.location.template" = "s3://${var.silver_bucket_name}/data_warehouse/fact_weather_daily/city=$${city}/date=$${date}"
  }

  partition_keys {
    name = "city"
    type = "string"
  }
  partition_keys {
    name = "date"
    type = "string"
  }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/fact_weather_daily/"
    input_format      = "org.apache.hadoop.mapred.TextInputFormat"
    output_format     = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
      parameters = {
        "ignore.malformed.json" = "TRUE"
        "case.insensitive"      = "TRUE"
      }
    }

    columns {
      name = "record_type"
      type = "string"
    }
    columns {
      name = "forecast_date"
      type = "string"
    }
    columns {
      name = "weather_code"
      type = "int"
    }
    columns {
      name = "weather_description"
      type = "string"
    }
    columns {
      name = "temperature_max_c"
      type = "double"
    }
    columns {
      name = "temperature_min_c"
      type = "double"
    }
    columns {
      name = "latitude"
      type = "double"
    }
    columns {
      name = "longitude"
      type = "double"
    }
    columns {
      name = "is_mock"
      type = "boolean"
    }
    columns {
      name = "ingested_at_utc"
      type = "string"
    }
  }
}

# =============================================================================
# Dimension Tables
# =============================================================================
# Written to S3 by the DW Loader Lambda:
#   data_warehouse/dim_airport/data.json        (seeded + enriched from flights)
#   data_warehouse/dim_airline/data.json        (discovered from flights)
#   data_warehouse/dim_aircraft/data.json       (discovered from flights)
#   data_warehouse/dim_city/data.json           (static seed — 4 weather cities)
#   data_warehouse/dim_weather_code/data.json   (static WMO codes)
# All dims are small single-file tables — no partition projection needed.
# =============================================================================

locals {
  dim_serde = {
    serialization_library = "org.openx.data.jsonserde.JsonSerDe"
    parameters            = { "ignore.malformed.json" = "TRUE", "case.insensitive" = "TRUE" }
  }
  dim_input_format  = "org.apache.hadoop.mapred.TextInputFormat"
  dim_output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
}

# ── dim_airport ───────────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "dim_airport" {
  name          = "dim_airport"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { EXTERNAL = "TRUE", "classification" = "json" }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/dim_airport/"
    input_format      = local.dim_input_format
    output_format     = local.dim_output_format
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = local.dim_serde.serialization_library
      parameters            = local.dim_serde.parameters
    }

    columns {
      name = "airport_iata"
      type = "string"
    }
    columns {
      name = "city"
      type = "string"
    }
    columns {
      name = "city_name"
      type = "string"
    }
    columns {
      name = "country"
      type = "string"
    }
    columns {
      name = "continent"
      type = "string"
    }
    columns {
      name = "latitude"
      type = "double"
    }
    columns {
      name = "longitude"
      type = "double"
    }
  }
}

# ── dim_airline ───────────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "dim_airline" {
  name          = "dim_airline"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { EXTERNAL = "TRUE", "classification" = "json" }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/dim_airline/"
    input_format      = local.dim_input_format
    output_format     = local.dim_output_format
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = local.dim_serde.serialization_library
      parameters            = local.dim_serde.parameters
    }

    columns {
      name = "airline_iata"
      type = "string"
    }
    columns {
      name = "airline_icao"
      type = "string"
    }
  }
}

# ── dim_aircraft ──────────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "dim_aircraft" {
  name          = "dim_aircraft"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { EXTERNAL = "TRUE", "classification" = "json" }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/dim_aircraft/"
    input_format      = local.dim_input_format
    output_format     = local.dim_output_format
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = local.dim_serde.serialization_library
      parameters            = local.dim_serde.parameters
    }

    columns {
      name = "aircraft_type"
      type = "string"
    }
  }
}

# ── dim_city ──────────────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "dim_city" {
  name          = "dim_city"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { EXTERNAL = "TRUE", "classification" = "json" }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/dim_city/"
    input_format      = local.dim_input_format
    output_format     = local.dim_output_format
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = local.dim_serde.serialization_library
      parameters            = local.dim_serde.parameters
    }

    columns {
      name = "city"
      type = "string"
    }
    columns {
      name = "country"
      type = "string"
    }
    columns {
      name = "continent"
      type = "string"
    }
    columns {
      name = "latitude"
      type = "double"
    }
    columns {
      name = "longitude"
      type = "double"
    }
  }
}

# ── dim_weather_code ──────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "dim_weather_code" {
  name          = "dim_weather_code"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { EXTERNAL = "TRUE", "classification" = "json" }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/dim_weather_code/"
    input_format      = local.dim_input_format
    output_format     = local.dim_output_format
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = local.dim_serde.serialization_library
      parameters            = local.dim_serde.parameters
    }

    columns {
      name = "weather_code"
      type = "int"
    }
    columns {
      name = "weather_description"
      type = "string"
    }
  }
}

# ── dim_datetime ──────────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "dim_datetime" {
  name          = "dim_datetime"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { EXTERNAL = "TRUE", "classification" = "json" }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/dim_datetime/"
    input_format      = local.dim_input_format
    output_format     = local.dim_output_format
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = local.dim_serde.serialization_library
      parameters            = local.dim_serde.parameters
    }

    columns {
      name = "datetime_key"
      type = "int"
    }
    columns {
      name = "date"
      type = "string"
    }
    columns {
      name = "year"
      type = "int"
    }
    columns {
      name = "month"
      type = "int"
    }
    columns {
      name = "day"
      type = "int"
    }
    columns {
      name = "hour"
      type = "int"
    }
    columns {
      name = "day_of_week"
      type = "int"
    }
    columns {
      name = "day_name"
      type = "string"
    }
    columns {
      name = "month_name"
      type = "string"
    }
    columns {
      name = "quarter"
      type = "int"
    }
    columns {
      name = "is_weekend"
      type = "boolean"
    }
  }
}

# ── dim_weather ───────────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "dim_weather" {
  name          = "dim_weather"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { EXTERNAL = "TRUE", "classification" = "json" }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/dim_weather/"
    input_format      = local.dim_input_format
    output_format     = local.dim_output_format
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = local.dim_serde.serialization_library
      parameters            = local.dim_serde.parameters
    }

    columns {
      name = "weather_key"
      type = "string"
    }
    columns {
      name = "city"
      type = "string"
    }
    columns {
      name = "datetime_key"
      type = "int"
    }
    columns {
      name = "date"
      type = "string"
    }
    columns {
      name = "hour"
      type = "int"
    }
    columns {
      name = "temperature_c"
      type = "double"
    }
    columns {
      name = "humidity_pct"
      type = "double"
    }
    columns {
      name = "precipitation_mm"
      type = "double"
    }
    columns {
      name = "wind_speed_kmh"
      type = "double"
    }
    columns {
      name = "latitude"
      type = "double"
    }
    columns {
      name = "longitude"
      type = "double"
    }
  }
}

# =============================================================================
# Athena named queries
# =============================================================================

# ── fact_events ───────────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "fact_events" {
  name          = "fact_events"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                        = "TRUE"
    "classification"                = "json"
    "projection.enabled"            = "true"
    "projection.city.type"          = "enum"
    "projection.city.values"        = "zurich,frankfurt,london,paris"
    "projection.date.type"          = "date"
    "projection.date.format"        = "yyyy-MM-dd"
    "projection.date.range"         = "2025-01-01,NOW"
    "projection.date.interval"      = "1"
    "projection.date.interval.unit" = "DAYS"
    "storage.location.template"     = "s3://${var.silver_bucket_name}/data_warehouse/fact_events/city=$${city}/date=$${date}"
  }

  partition_keys {
    name = "city"
    type = "string"
  }
  partition_keys {
    name = "date"
    type = "string"
  }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/fact_events/"
    input_format      = "org.apache.hadoop.mapred.TextInputFormat"
    output_format     = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
      parameters            = { "serialization.format" = "1" }
    }

    columns {
      name = "event_id"
      type = "string"
    }
    columns {
      name = "event_name"
      type = "string"
    }
    columns {
      name = "event_url"
      type = "string"
    }
    columns {
      name = "event_date"
      type = "string"
    }
    columns {
      name = "event_time"
      type = "string"
    }
    columns {
      name = "event_status"
      type = "string"
    }
    columns {
      name = "datetime_key"
      type = "int"
    }
    columns {
      name = "venue_id"
      type = "string"
    }
    columns {
      name = "attraction_id"
      type = "string"
    }
    columns {
      name = "segment"
      type = "string"
    }
    columns {
      name = "genre"
      type = "string"
    }
    columns {
      name = "sub_genre"
      type = "string"
    }
    columns {
      name = "attraction_count"
      type = "int"
    }
    columns {
      name = "price_min"
      type = "double"
    }
    columns {
      name = "price_max"
      type = "double"
    }
    columns {
      name = "currency"
      type = "string"
    }
    columns {
      name = "is_mock"
      type = "boolean"
    }
    columns {
      name = "ingested_at_utc"
      type = "string"
    }
  }
}

# ── dim_venue ─────────────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "dim_venue" {
  name          = "dim_venue"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { EXTERNAL = "TRUE", "classification" = "json" }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/dim_venue/"
    input_format      = local.dim_input_format
    output_format     = local.dim_output_format
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = local.dim_serde.serialization_library
      parameters            = local.dim_serde.parameters
    }

    columns {
      name = "venue_id"
      type = "string"
    }
    columns {
      name = "venue_name"
      type = "string"
    }
    columns {
      name = "city"
      type = "string"
    }
    columns {
      name = "country"
      type = "string"
    }
    columns {
      name = "country_code"
      type = "string"
    }
    columns {
      name = "latitude"
      type = "double"
    }
    columns {
      name = "longitude"
      type = "double"
    }
  }
}

# ── dim_attraction ────────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "dim_attraction" {
  name          = "dim_attraction"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { EXTERNAL = "TRUE", "classification" = "json" }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/dim_attraction/"
    input_format      = local.dim_input_format
    output_format     = local.dim_output_format
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = local.dim_serde.serialization_library
      parameters            = local.dim_serde.parameters
    }

    columns {
      name = "attraction_id"
      type = "string"
    }
    columns {
      name = "attraction_name"
      type = "string"
    }
    columns {
      name = "segment"
      type = "string"
    }
    columns {
      name = "genre"
      type = "string"
    }
  }
}

# ── dim_event_category ────────────────────────────────────────────────────────
resource "aws_glue_catalog_table" "dim_event_category" {
  name          = "dim_event_category"
  database_name = var.glue_database_name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { EXTERNAL = "TRUE", "classification" = "json" }

  storage_descriptor {
    location          = "s3://${var.silver_bucket_name}/data_warehouse/dim_event_category/"
    input_format      = local.dim_input_format
    output_format     = local.dim_output_format
    compressed        = false
    number_of_buckets = -1

    ser_de_info {
      serialization_library = local.dim_serde.serialization_library
      parameters            = local.dim_serde.parameters
    }

    columns {
      name = "category_key"
      type = "string"
    }
    columns {
      name = "segment"
      type = "string"
    }
    columns {
      name = "genre"
      type = "string"
    }
    columns {
      name = "sub_genre"
      type = "string"
    }
  }
}

# =============================================================================
# Athena named queries
# =============================================================================

resource "aws_athena_named_query" "fact_flights" {
  name      = "aeroinsights-fact-flights"
  workgroup = var.athena_workgroup_name
  database  = var.glue_database_name
  query     = <<-SQL
    SELECT
      city,
      date,
      flight_iata,
      departure_iata,
      arrival_iata,
      airline_iata,
      flight_status,
      departure_time,
      arrival_time,
      duration_minutes,
      departure_delay_min,
      arrival_delay_min,
      delayed_flag
    FROM airoinsights.fact_flights
    WHERE city IS NOT NULL
    ORDER BY departure_time DESC
    LIMIT 500;
  SQL
}

resource "aws_athena_named_query" "fact_weather_hourly" {
  name      = "aeroinsights-fact-weather-hourly"
  workgroup = var.athena_workgroup_name
  database  = var.glue_database_name
  query     = <<-SQL
    SELECT
      city,
      date,
      observation_time,
      temperature_c,
      humidity_pct,
      precipitation_mm,
      wind_speed_kmh
    FROM airoinsights.fact_weather_hourly
    WHERE city IS NOT NULL
    ORDER BY city, observation_time
    LIMIT 500;
  SQL
}

resource "aws_athena_named_query" "fact_weather_daily" {
  name      = "aeroinsights-fact-weather-daily"
  workgroup = var.athena_workgroup_name
  database  = var.glue_database_name
  query     = <<-SQL
    SELECT
      city,
      date,
      forecast_date,
      weather_description,
      temperature_max_c,
      temperature_min_c
    FROM airoinsights.fact_weather_daily
    WHERE city IS NOT NULL
    ORDER BY city, forecast_date
    LIMIT 500;
  SQL
}

resource "aws_athena_named_query" "flights_weather_join" {
  name      = "aeroinsights-flights-weather-join"
  workgroup = var.athena_workgroup_name
  database  = var.glue_database_name
  query     = <<-SQL
    -- Star-schema join: flights enriched with hourly weather at departure time
    -- Rounds departure_time to the nearest hour to join with hourly weather.
    SELECT
      f.city,
      f.date,
      f.flight_iata,
      f.departure_iata,
      f.arrival_iata,
      f.airline_iata,
      f.flight_status,
      f.departure_time,
      f.duration_minutes,
      f.departure_delay_min,
      w.temperature_c,
      w.humidity_pct,
      w.precipitation_mm,
      w.wind_speed_kmh
    FROM airoinsights.fact_flights   f
    LEFT JOIN airoinsights.fact_weather_hourly w
      ON  f.city = w.city
      AND f.date = w.date
      AND date_trunc('hour', date_parse(f.departure_time, '%Y-%m-%d %H:%i'))
          = date_parse(w.observation_time, '%Y-%m-%dT%H:%i')
    WHERE f.city IS NOT NULL
    ORDER BY f.city, f.departure_time
    LIMIT 500;
  SQL
}

resource "aws_athena_named_query" "fact_events" {
  name      = "aeroinsights-fact-events"
  workgroup = var.athena_workgroup_name
  database  = var.glue_database_name
  query     = <<-SQL
    -- Events with venue and category dimensions
    SELECT
      e.city,
      e.date,
      e.event_id,
      e.event_name,
      e.event_date,
      e.event_time,
      e.event_status,
      e.price_min,
      e.price_max,
      e.currency,
      e.attraction_count,
      v.venue_name,
      v.country,
      a.attraction_name,
      c.segment,
      c.genre,
      c.sub_genre
    FROM airoinsights.fact_events        e
    LEFT JOIN airoinsights.dim_venue     v ON e.venue_id    = v.venue_id
    LEFT JOIN airoinsights.dim_attraction a ON e.attraction_id = a.attraction_id
    LEFT JOIN airoinsights.dim_event_category c ON CONCAT(COALESCE(e.segment,'Unknown'), '_', COALESCE(e.genre,'Unknown')) = c.category_key
    WHERE e.event_status != 'cancelled'
    ORDER BY e.city, e.event_date, e.event_time
    LIMIT 500;
  SQL
}

# =============================================================================
# Outputs
# =============================================================================

output "dw_loader_arn" {
  description = "ARN of the DW Loader Lambda"
  value       = aws_lambda_function.dw_loader.arn
}

output "dw_s3_prefix" {
  description = "S3 base prefix where DW fact tables are written"
  value       = "s3://${var.silver_bucket_name}/data_warehouse/"
}
