from pyspark.ml.feature import (
    SQLTransformer,
    StringIndexer,
    OneHotEncoder,
    VectorAssembler,
    StandardScaler
)

NUMERIC_FEATURES = [
    "air_temperature",
    "process_temperature",
    "rotational_speed",
    "torque",
    "tool_wear",
    "temperature_difference",
    "mechanical_power",
    "wear_torque_interaction"
]


def build_preprocessing(scale=False):

    feature_engineering = SQLTransformer(
        statement="""
        SELECT *,
            process_temperature - air_temperature
                AS temperature_difference,

            torque * rotational_speed * 2 * PI() / 60
                AS mechanical_power,

            tool_wear * torque
                AS wear_torque_interaction

        FROM __THIS__
        """
    )

    type_indexer = StringIndexer(
        inputCol="type",
        outputCol="type_index",
        handleInvalid="keep"
    )

    type_encoder = OneHotEncoder(
        inputCols=["type_index"],
        outputCols=["type_encoded"],
        handleInvalid="keep"
    )

    assembler = VectorAssembler(
        inputCols=NUMERIC_FEATURES + ["type_encoded"],
        outputCol="features"
    )

    stages = [
        feature_engineering,
        type_indexer,
        type_encoder,
        assembler
    ]

    if scale:
        scaler = StandardScaler(
            inputCol="features",
            outputCol="scaled_features",
            withStd=True,
            withMean=False
        )

        stages.append(scaler)

    return stages
