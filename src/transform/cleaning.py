"""Cleaning rules that turn a bronze table into a silver table."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

FAKE_DATE = 365243

# Decimal columns that only hold whole numbers
WHOLE_NUMBERS = {
    "application_train": [
        "own_car_age", "cnt_fam_members", "days_last_phone_change",
        "obs_30_cnt_social_circle", "def_30_cnt_social_circle",
        "obs_60_cnt_social_circle", "def_60_cnt_social_circle",
        "amt_req_credit_bureau_hour", "amt_req_credit_bureau_day",
        "amt_req_credit_bureau_week", "amt_req_credit_bureau_mon",
        "amt_req_credit_bureau_qrt", "amt_req_credit_bureau_year",
    ],
    "bureau": ["days_credit_enddate", "days_enddate_fact"],
    "previous_application": [
        "cnt_payment", "days_first_drawing", "days_first_due",
        "days_last_due_1st_version", "days_last_due", "days_termination",
        "nflag_insured_on_approval",
    ],
    "installments_payments": [
        "num_instalment_version", "days_instalment", "days_entry_payment",
    ],
    "pos_cash_balance": ["cnt_instalment", "cnt_instalment_future"],
    "credit_card_balance": [
        "cnt_drawings_atm_current", "cnt_drawings_other_current",
        "cnt_drawings_pos_current", "cnt_instalment_mature_cum",
    ],
}

# Columns where 365243 means "no real date"
FAKE_DATES = {
    "application_train": ["days_employed"],
    "previous_application": [
        "days_first_drawing", "days_first_due", "days_last_due_1st_version",
        "days_last_due", "days_termination",
    ],
}


def lowercase_columns(df: DataFrame) -> DataFrame:
    return df.toDF(*[c.lower() for c in df.columns])


def text_placeholders_to_null(df: DataFrame) -> DataFrame:
    return df.replace(["XNA", "XAP"], None)


def whole_numbers_to_int(df: DataFrame, columns: list[str]) -> DataFrame:
    return df.withColumns({c: F.col(c).cast("int") for c in columns})


def add_flag(df: DataFrame, name: str, condition) -> DataFrame:
    """Add a true/false column. An unknown value counts as false."""
    return df.withColumn(name, F.coalesce(condition, F.lit(False)))


def clean_fake_date(df: DataFrame, column: str) -> DataFrame:
    """Flag 365243 first, then make it null."""
    flag = f"is_{column}_placeholder"
    df = add_flag(df, flag, F.col(column) == FAKE_DATE)
    return df.withColumn(column, F.when(~F.col(flag), F.col(column)))


def clean_table(df: DataFrame, table: str) -> DataFrame:
    """Apply every rule that belongs to this table. Never drops a row."""
    df = lowercase_columns(df)
    df = text_placeholders_to_null(df)
    if table in WHOLE_NUMBERS:
        df = whole_numbers_to_int(df, WHOLE_NUMBERS[table])
    for column in FAKE_DATES.get(table, []):
        df = clean_fake_date(df, column)

    if table == "application_train":
        df = add_flag(df, "is_income_suspect", F.col("amt_income_total") > 50_000_000)
    elif table == "bureau":
        df = add_flag(df, "is_debt_negative", F.col("amt_credit_sum_debt") < 0)
    elif table == "bureau_balance":
        df = df.replace("X", None, subset=["status"])
    elif table == "installments_payments":
        df = add_flag(df, "is_unpaid", F.col("days_entry_payment").isNull())
    return df