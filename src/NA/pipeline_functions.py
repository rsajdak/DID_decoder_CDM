import json
import pandas as pd
import os
from pyspark.sql.functions import (
    udf,
    col,
    to_timestamp,
    length,
    to_date,
    regexp_replace,
    date_format,
)
from pathlib import Path
from pyspark.sql.types import StringType, IntegerType, FloatType, BooleanType
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from functools import reduce
from pyspark.sql import types as T
from decode_func import decode_ddt


def get_current_directory():
    """Get current directory in a way that works in both scripts and notebooks"""
    try:
        return Path(__file__).parent.absolute()
    except NameError:
        return Path(os.getcwd()).absolute()


def load_config(relative_path, abs_path):
    """Load config and convert relative paths to absolute paths"""
    config_path = os.path.join(abs_path, relative_path)
    with open(config_path, "r") as f:
        config = json.load(f)
    return config


def load_json_file(family, model_year, ecu, ddt_msg, base_dir=None):
    """Load DDT JSON structure file"""
    ddt_filename = f"{base_dir}{family}/{model_year}/DDT_{ecu}_{ddt_msg}_{family}_{model_year}.json"
    print(ddt_filename)

    if not os.path.exists(ddt_filename):
        print("failed...")
        return None

    with open(ddt_filename, "r") as file:
        json_structure = json.load(file)
    return json_structure


def load_conversion_tables(model_code, model_year, config):
    """Load conversion tables for a specific family and year"""
    conversions_path = config["paths"]["conversions"]

    conv_L = f"conv_L_BCM_{model_code}_{model_year}.csv"
    conv_T = f"conv_T_BCM_{model_code}_{model_year}.csv"

    conv_L_path = os.path.join(conversions_path, model_code, str(model_year), conv_L)
    conv_T_path = os.path.join(conversions_path, model_code, str(model_year), conv_T)

    try:
        print("🔄 Trying pandas direct read...")
        conv_tbl_pd_T = pd.read_csv(conv_T_path)
        conv_tbl_pd_T["ID"] = conv_tbl_pd_T["ID"].astype(int)

        conv_tbl_pd_L = pd.read_csv(conv_L_path)
        conv_tbl_pd_L["ID"] = conv_tbl_pd_L["ID"].astype(int)
        conv_tbl_pd_L["Decimal Places"] = (
            conv_tbl_pd_L["Decimal Places"]
            .replace([float("inf"), float("-inf")], 0)
            .fillna(0)
            .astype(int)
        )
        return conv_tbl_pd_L, conv_tbl_pd_T

    except Exception as e2:
        print(f"❌ Reading failed also failed: {e2}")
        return None, None


def create_decode_udf(conversion_data_dict):
    """Factory function that creates decode UDF with data captured in closure"""
    from pyspark.sql.types import StringType
    import pyspark.sql.functions as F
    import json
    from decode_func import decode_ddt

    @F.udf(StringType())
    def decode_inner(ddt_string, model_code, model_year, ddt_msg_code):
        try:
            key = f"{model_code}_{model_year}"
            conv_data = conversion_data_dict[key]

            result = decode_ddt(
                ddt_string,
                conv_data[ddt_msg_code],
                conv_data["table"],
                conv_data["linear"],
            )

            result["vehicle_family"] = model_code
            result["model_year"] = model_year
            result["ddt_type"] = ddt_msg_code
            return json.dumps(result)
        except Exception as e:
            # Return error info for debugging
            return json.dumps(
                {
                    "error": str(e),
                    "key": f"{model_code}_{model_year}",
                    "msg": ddt_msg_code,
                }
            )

    return decode_inner


def create_length_lookup_udf(config_dict):
    """Factory function that creates length_lookup UDF with config captured in closure"""
    from pyspark.sql.types import IntegerType
    import pyspark.sql.functions as F

    def length_lookup_inner(model_name, model_year, diagnostic_message):
        try:
            return config_dict["diagnostic_messages"][diagnostic_message]["versions"][
                model_name
            ][str(model_year)]["length"]
        except KeyError:
            return None

    return F.udf(length_lookup_inner, IntegerType())


def load_data_chunk(
    spark,
    config,
    diagnostic_columns,
    chunk_start_date=None,
    chunk_end_date=None,
):
    """Load data from the specified table with optional date filtering for chunking"""
    condition = None

    if chunk_start_date and chunk_end_date:
        condition = (F.col("dt") >= chunk_start_date) & (F.col("dt") < chunk_end_date)
        print(f"Loading chunk: {chunk_start_date} to {chunk_end_date}")
    else:
        condition = None

    try:
        cols_to_load = config["input_data"]["ada_datastream"]["cols_to_load"].items()
        col_names = list(config["input_data"]["ada_datastream"]["cols_to_load"].keys())

        df = spark.read.table(config["input_data"]["ada_datastream"]["path"]).select(
            *col_names,
            *diagnostic_columns,
        )
        if condition is not None:
            df = df.filter(condition)
        for col_config in cols_to_load:
            df = df.withColumn(
                col_config[0], F.col(col_config[0]).try_cast(col_config[1])
            )

        df_vehicle = spark.read.table(config["input_data"]["vehicle_data"]).select(
            "VIN",
            "MODEL_YEAR",
            F.expr("substring(MODEL_CODE, 1, 2)").alias("MODEL_CODE"),
            "MODEL_NAME",
        )

        df = df.join(df_vehicle, on="vin", how="inner")

        w = (
            Window.partitionBy("vin")
            .orderBy("app_timestamp")
            .rowsBetween(Window.unboundedPreceding, 0)
        )
        for c in config["input_data"]["ada_datastream"]["cols_to_ffill"]:
            df = df.withColumn(f"{c}_reference", F.last(c, ignorenulls=True).over(w))

        df = df.withColumn(
            "app_timestamp", to_timestamp(col("app_timestamp"), "yyyy-MM-dd HH:mm:ss")
        )

        return df
    except Exception as e:
        print(f"Error loading data: {e}")
        return None


def apply_forward_fill(df):
    """Apply forward fill for trip_id and odometer"""
    w = (
        Window.partitionBy("vin")
        .orderBy(F.col("app_timestamp").asc())
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )

    df = df.withColumn("12v_trip_id", F.last("12v_trip_id", ignorenulls=True).over(w))
    df = df.withColumn(
        "totalodometer", F.last("totalodometer", ignorenulls=True).over(w)
    )
    return df


def filter_event_types(df):
    """Filter for specific event types"""
    df = df.filter(
        (F.col("12v_data_event") == "KeyOn")
        | (F.col("12v_data_event") == "Shift2Park_data")
        | (F.col("12v_data_event") == "KeyOff")
    )
    return df


def create_event_flags(df):
    """Create boolean flags for event types"""
    df = df.withColumn("KeyOn", F.when(F.col("12v_data_event") == "KeyOn", F.lit(True)))
    df = df.withColumn(
        "KeyOff", F.when(F.col("12v_data_event") == "KeyOff", F.lit(True))
    )
    df = df.withColumn(
        "Shift2Park_data",
        F.when(F.col("12v_data_event") == "Shift2Park_data", F.lit(True)),
    )
    return df


def calculate_time_metrics(df):
    """Calculate time from park to keyoff"""
    cols_to_lead = ["KeyOn", "KeyOff", "app_timestamp"]
    w2 = Window.partitionBy("vin").orderBy(F.col("app_timestamp").asc())
    for c in cols_to_lead:
        df = df.withColumn(f"next_{c}", F.lead(c).over(w2))

    df = df.withColumn(
        "time_from_park_to_keyoff",
        F.when(
            (F.col("Shift2Park_data") == True) & (F.col("next_KeyOff") == True),
            F.unix_timestamp(F.col("next_app_timestamp"))
            - F.unix_timestamp(F.col("app_timestamp")),
        ),
    )
    return df


def filter_diagnostic_data(df, diagnostic_columns):
    """Filter for rows with valid diagnostic data"""
    condition = reduce(
        lambda a, b: a | b,
        [(F.col(c).isNotNull()) & (F.col(c) != "E#1") for c in diagnostic_columns],
    )
    df = df.filter(condition)
    return df


def decode_diagnostic_messages(df, config, decode_udf, lookup_udf):
    """Decode diagnostic messages"""
    for key, value in config["diagnostic_messages"].items():
        print(key)
        df = df.withColumn(f"{key}_actual_len", F.length(F.col(value["column_name"])))
        df = df.withColumn(
            f"{key}_reference_len",
            lookup_udf(F.col("MODEL_CODE"), F.col("MODEL_YEAR"), F.lit(key)),
        )
        df = df.withColumn(
            f"{key}_decode",
            F.when(
                (F.col(value["column_name"]) != "E#1")
                & (F.col(f"{key}_reference_len") == F.col(f"{key}_actual_len")),
                decode_udf(
                    F.col(value["column_name"]),
                    F.col("MODEL_CODE"),
                    F.col("MODEL_YEAR"),
                    F.lit(key),
                ),
            ),
        )
    return df


def parse_decoded_json(df, config):
    """Parse decoded JSON and extract columns"""
    schema = T.StructType(
        [
            T.StructField(
                "decoded_values",
                T.MapType(T.StringType(), T.MapType(T.StringType(), T.StringType())),
            ),
        ]
    )

    type_mapping = {
        "string": T.StringType(),
        "str": T.StringType(),
        "int": T.IntegerType(),
        "integer": T.IntegerType(),
        "float": T.DoubleType(),
        "double": T.DoubleType(),
        "bool": T.BooleanType(),
        "boolean": T.BooleanType(),
    }

    for key, value in config["diagnostic_messages"].items():
        df = df.withColumn(f"{key}_parsed", F.from_json(F.col(f"{key}_decode"), schema))
        # error_col_name = f"{key}_errors"
        # df = df.withColumn(error_col_name, F.lit(""))
        #
        # print(f"error col name: {error_col_name}")

        for col_name, col_values in value["columns"].items():
            cast_col_name = f"{key}_{col_values['clean_name']}"
            uncast_col_name = f"{cast_col_name}_uncast"

            if col_values["type"] == "string":
                # Extract string values without casting
                df = df.withColumn(
                    cast_col_name,
                    F.col(f"{key}_parsed.decoded_values")[col_name]["decoded_value"],
                )
            else:
                # Cast non-string types
                df = df.withColumn(
                    cast_col_name,
                    F.col(f"{key}_parsed.decoded_values")[col_name][
                        "decoded_value"
                    ].try_cast(type_mapping[col_values["type"]]),
                )

        #     df = df.withColumn(
        #         uncast_col_name,
        #         F.col(f"{key}_parsed.decoded_values")[col_name]["decoded_value"],
        #     )
        #     df = df.withColumn(
        #         cast_col_name,
        #         F.col(uncast_col_name).try_cast(type_mapping[col_values["type"]]),
        #     )
        #
        #     df = df.withColumn(
        #         error_col_name,
        #         F.when(
        #             F.col(cast_col_name).isNull() & F.col(uncast_col_name).isNotNull(),
        #             F.concat(
        #                 F.col(error_col_name),
        #                 F.lit(col_name),
        #                 F.lit(":"),
        #                 F.col(uncast_col_name),
        #                 F.lit("; "),
        #             ),
        #         ).otherwise(F.col(error_col_name)),
        #     )
        #     df = df.drop(uncast_col_name)
        #
        # df = df.withColumn(f"{key}_decode_success", F.col(error_col_name) == "")
    return df


def load_all_conversion_data(
    config, diagnostic_messages, model_name_year_combos, ecu, conversions_path
):
    """Load all conversion data into memory and convert to optimized dict structures"""
    conversion_data = {}
    for model_name, model_year in model_name_year_combos:
        print(f"\nLoading family: {model_name} {model_year}")
        key = f"{model_name}_{model_year}"
        linear_df, table_df = load_conversion_tables(model_name, model_year, config)
        if linear_df is not None and table_df is not None:
            conversion_data[key] = {}

            # Convert linear conversion table to nested dict for O(1) lookup
            linear_dict = {}
            for _, row in linear_df.iterrows():
                entry_id = int(row["ID"])
                if entry_id not in linear_dict:
                    linear_dict[entry_id] = []
                linear_dict[entry_id].append(
                    {
                        "raw_min": (
                            str(row["Raw Min"]).strip()
                            if pd.notna(row["Raw Min"])
                            else None
                        ),
                        "raw_max": (
                            str(row["Raw Max"]).strip()
                            if pd.notna(row["Raw Max"])
                            else None
                        ),
                        "encoding_name": (
                            row["Encoding Name"]
                            if pd.notna(row["Encoding Name"])
                            else None
                        ),
                        "factor": row["Factor (m)"],
                        "offset": row["Offset (b)"],
                        "decimal_places": int(row["Decimal Places"]),
                        "units": row["Units"] if pd.notna(row["Units"]) else None,
                    }
                )
            conversion_data[key]["linear"] = linear_dict

            # Convert table conversion to nested dict for O(1) lookup
            table_dict = {}
            for _, row in table_df.iterrows():
                entry_id = int(row["ID"])
                min_val = str(row["Min"]).strip()
                if entry_id not in table_dict:
                    table_dict[entry_id] = {}
                table_dict[entry_id][min_val] = row["Encoding Name"]
            conversion_data[key]["table"] = table_dict

            for d in diagnostic_messages:
                print(
                    f"Loading {d} for {model_name} {model_year} {ecu} {conversions_path}"
                )
                structure_df = load_json_file(
                    model_name, model_year, ecu, d, conversions_path
                )
                if structure_df is not None:
                    conversion_data[key][d] = structure_df
                else:
                    print(f"issue: {conversions_path}")
    return conversion_data


from datetime import datetime, date, time, timedelta


def to_datetime(x):
    """Normalize string/date/datetime to python datetime.datetime."""
    if x is None:
        return None
    if isinstance(x, datetime):
        return x
    if isinstance(x, date):  # covers datetime.date (but not datetime.datetime)
        return datetime.combine(x, time.min)
    if isinstance(x, str):
        return datetime.strptime(x, "%Y-%m-%d")
    raise TypeError(f"Unsupported type for date conversion: {type(x)}")


def get_date_chunks(spark, table_path, start_date, end_date, days_per_chunk=7):
    """Generate date chunks for processing large datasets"""
    from datetime import datetime, timedelta

    if start_date and end_date:
        current_date = to_datetime(start_date)
        end_dt = to_datetime(end_date)

    elif start_date:
        current_date = to_datetime(start_date)
        df_max = spark.read.table(table_path).agg(F.max("dt")).collect()[0][0]
        end_dt = to_datetime(df_max)

    else:
        df_min = spark.read.table(table_path).agg(F.min("dt")).collect()[0][0]
        df_max = spark.read.table(table_path).agg(F.max("dt")).collect()[0][0]
        current_date = to_datetime(df_min)
        end_dt = to_datetime(df_max)

    # --- chunk loop ---
    chunks = []
    while current_date < end_dt:
        chunk_end = min(current_date + timedelta(days=days_per_chunk), end_dt)
        chunks.append(
            (current_date.strftime("%Y-%m-%d"), chunk_end.strftime("%Y-%m-%d"))
        )
        current_date = chunk_end

    return chunks


def process_pipeline_chunk(
    spark,
    config,
    diagnostic_columns,
    diagnostic_messages,
    conversion_data,
    decode_udf,
    lookup_udf,
    chunk_start_date,
    chunk_end_date,
):
    """Process a single chunk of data through the entire pipeline"""
    print(f"\n{'='*60}")
    print(f"Processing chunk: {chunk_start_date} to {chunk_end_date}")
    print(f"{'='*60}\n")

    df = load_data_chunk(
        spark,
        config,
        diagnostic_columns,
        chunk_start_date=chunk_start_date,
        chunk_end_date=chunk_end_date,
    )

    if df is None:
        print(f"No data loaded for chunk {chunk_start_date} to {chunk_end_date}")
        return None

    df = apply_forward_fill(df)
    df = filter_event_types(df)
    df = create_event_flags(df)
    df = calculate_time_metrics(df)
    df = filter_diagnostic_data(df, diagnostic_columns)

    # Dynamic repartitioning based on row count
    # Target: 20,000-30,000 rows per partition for optimal UDF performance
    row_count = df.count()
    target_rows_per_partition = 25000
    num_partitions = max(1, min(int(row_count / target_rows_per_partition), 1000))
    print(f"Row count: {row_count:,}, Repartitioning to {num_partitions} partitions")
    df = df.repartition(num_partitions)

    df = decode_diagnostic_messages(df, config, decode_udf, lookup_udf)
    df = parse_decoded_json(df, config)

    return df


def save_chunk(df, dest_table_name, is_first_chunk, overwrite_mode):
    """Save a chunk to the destination table"""

    # Clean up duplicate accuracy strings in specific columns that contain "Accuracy" in the name
    accuracy_cols = [
        col for col in df.columns if "Accuracy" in col or "accuracy" in col
    ]
    for col_name in accuracy_cols:
        df = df.withColumn(
            col_name,
            F.when(F.col(col_name) == "Accurate / Accurate", "Accurate")
            .when(F.col(col_name) == "Inaccurate / Inaccurate", "Inaccurate")
            .otherwise(F.col(col_name)),
        )

    # Normalize overwrite_mode to boolean
    should_overwrite = overwrite_mode in ["true", "True", True]

    if is_first_chunk and should_overwrite:
        print(f"Writing first chunk with overwrite to {dest_table_name}")
        df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(
            dest_table_name
        )
    else:
        print(f"Appending chunk to {dest_table_name}")
        df.write.mode("append").option("mergeSchema", True).saveAsTable(dest_table_name)
