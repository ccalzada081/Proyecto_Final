# ============================================================
# PROYECTO FINAL - PROCESAMIENTO DE DATOS MASIVOS
# Parte I: Batch Processing Pipeline con Apache Spark en AWS EMR
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    BooleanType,
    TimestampType,
)


# ============================================================
# 1. SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("ProyectoFinalMusica")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# 2. RUTAS S3
# ============================================================

RAW_PATH = (
    "s3://iteso-clase-14-carlos-2026/"
    "final-project/raw/"
)

CATALOG_PATH = (
    "s3://iteso-clase-14-carlos-2026/"
    "final-project/catalog/track_catalog.csv"
)

OUTPUT_PATH = (
    "s3://iteso-clase-14-carlos-2026/"
    "final-project/output/artist_metrics/"
)


# ============================================================
# 3. SCHEMA DEL DATASET PRINCIPAL
# ============================================================

schema_musica = StructType([
    StructField(
        "listen_id",
        StringType(),
        True
    ),

    StructField(
        "user_id",
        StringType(),
        True
    ),

    StructField(
        "track_id",
        StringType(),
        True
    ),

    StructField(
        "artist_id",
        StringType(),
        True
    ),

    StructField(
        "artist_name",
        StringType(),
        True
    ),

    StructField(
        "track_name",
        StringType(),
        True
    ),

    StructField(
        "album_name",
        StringType(),
        True
    ),

    StructField(
        "genre",
        StringType(),
        True
    ),

    StructField(
        "country",
        StringType(),
        True
    ),

    StructField(
        "city",
        StringType(),
        True
    ),

    StructField(
        "device_type",
        StringType(),
        True
    ),

    StructField(
        "platform",
        StringType(),
        True
    ),

    StructField(
        "subscription_type",
        StringType(),
        True
    ),

    StructField(
        "duration_seconds",
        IntegerType(),
        True
    ),

    StructField(
        "listened_seconds",
        IntegerType(),
        True
    ),

    StructField(
        "skipped",
        BooleanType(),
        True
    ),

    StructField(
        "playlist_name",
        StringType(),
        True
    ),

    StructField(
        "play_context",
        StringType(),
        True
    ),

    StructField(
        "recommendation_source",
        StringType(),
        True
    ),

    StructField(
        "network_type",
        StringType(),
        True
    ),

    StructField(
        "event_timestamp",
        TimestampType(),
        True
    ),
])


# ============================================================
# 4. LECTURA DEL DATASET DESDE S3
# ============================================================

df_raw = (
    spark.read
    .option(
        "header",
        "true"
    )
    .schema(
        schema_musica
    )
    .csv(
        RAW_PATH
    )
)


# ============================================================
# TRANSFORMACIÓN 1
# DATA CLEANING
# ============================================================

df_clean = (
    df_raw

    # Convertir strings vacíos a NULL
    .withColumn(
        "album_name",
        F.when(
            F.trim(
                F.col("album_name")
            ) == "",
            None
        ).otherwise(
            F.col("album_name")
        )
    )

    .withColumn(
        "city",
        F.when(
            F.trim(
                F.col("city")
            ) == "",
            None
        ).otherwise(
            F.col("city")
        )
    )

    .withColumn(
        "playlist_name",
        F.when(
            F.trim(
                F.col("playlist_name")
            ) == "",
            None
        ).otherwise(
            F.col("playlist_name")
        )
    )

    # Eliminar duraciones inválidas
    .filter(
        F.col("duration_seconds") > 0
    )

    # El tiempo escuchado no puede
    # superar la duración de la canción
    .filter(
        F.col("listened_seconds")
        <=
        F.col("duration_seconds")
    )

    # El tiempo escuchado tampoco
    # puede ser negativo
    .filter(
        F.col("listened_seconds") >= 0
    )

    # Eliminar eventos duplicados
    .dropDuplicates(
        ["listen_id"]
    )
)


# ============================================================
# TRANSFORMACIÓN 2
# COLUMN DERIVATION
# ============================================================

df_enriched = (
    df_clean

    # Porcentaje realmente escuchado
    .withColumn(
        "listened_percentage",
        F.round(
            (
                F.col("listened_seconds")
                /
                F.col("duration_seconds")
            )
            * 100,
            2
        )
    )

    # Se considera escucha completa
    # cuando se reprodujo al menos 80%
    .withColumn(
        "completed_listen",
        F.when(
            F.col("listened_percentage")
            >= 80,
            True
        ).otherwise(
            False
        )
    )

    # Fecha del evento
    .withColumn(
        "event_date",
        F.to_date(
            F.col("event_timestamp")
        )
    )

    # Hora de escucha
    .withColumn(
        "event_hour",
        F.hour(
            F.col("event_timestamp")
        )
    )

    # Año
    .withColumn(
        "event_year",
        F.year(
            F.col("event_timestamp")
        )
    )
)


# ============================================================
# 5. SCHEMA DEL CATÁLOGO
# ============================================================

schema_catalogo = StructType([
    StructField(
        "track_id",
        StringType(),
        True
    ),

    StructField(
        "artist_id",
        StringType(),
        True
    ),

    StructField(
        "artist_name",
        StringType(),
        True
    ),

    StructField(
        "track_name",
        StringType(),
        True
    ),

    StructField(
        "album_name",
        StringType(),
        True
    ),

    StructField(
        "genre",
        StringType(),
        True
    ),

    StructField(
        "duration_seconds",
        IntegerType(),
        True
    ),

    StructField(
        "release_year",
        IntegerType(),
        True
    ),
])


df_catalog = (
    spark.read
    .option(
        "header",
        "true"
    )
    .schema(
        schema_catalogo
    )
    .csv(
        CATALOG_PATH
    )
)


df_catalog_join = (
    df_catalog
    .select(
        "track_id",
        "release_year"
    )
    .dropDuplicates(
        ["track_id"]
    )
)


# ============================================================
# TRANSFORMACIÓN 3
# JOIN
# ============================================================

# El catálogo tiene pocas filas comparado con
# los 147 millones de eventos, por lo que usamos
# broadcast join.

df_joined = (
    df_enriched
    .join(
        F.broadcast(
            df_catalog_join
        ),
        on="track_id",
        how="left"
    )
)


# ============================================================
# TRANSFORMACIÓN 4
# FILTERING
# ============================================================

df_filtered = (
    df_joined

    # Solo eventos dentro del rango temporal
    # definido para el proyecto
    .filter(
        F.col("event_year")
        .between(
            2024,
            2026
        )
    )

    # Mantener únicamente eventos
    # con artista identificado
    .filter(
        F.col("artist_id")
        .isNotNull()
    )
)


# ============================================================
# TRANSFORMACIÓN 5
# AGGREGATION
# ============================================================

df_metrics = (
    df_filtered

    .groupBy(
        "event_year",
        "platform",
        "artist_id",
        "artist_name",
        "genre",
        "release_year"
    )

    .agg(

        # Total de reproducciones
        F.count("*")
        .alias(
            "total_listens"
        ),

        # Usuarios únicos
        F.countDistinct(
            "user_id"
        )
        .alias(
            "unique_users"
        ),

        # Porcentaje promedio escuchado
        F.round(
            F.avg(
                "listened_percentage"
            ),
            2
        )
        .alias(
            "avg_listened_percentage"
        ),

        # Tasa de reproducción completa
        F.round(
            F.avg(
                F.col(
                    "completed_listen"
                ).cast(
                    "double"
                )
            )
            * 100,
            2
        )
        .alias(
            "completion_rate"
        ),

        # Tasa de skip
        F.round(
            F.avg(
                F.col(
                    "skipped"
                ).cast(
                    "double"
                )
            )
            * 100,
            2
        )
        .alias(
            "skip_rate"
        ),

        # Tiempo promedio escuchado
        F.round(
            F.avg(
                "listened_seconds"
            ),
            2
        )
        .alias(
            "avg_listened_seconds"
        )
    )
)


# ============================================================
# TRANSFORMACIÓN 6
# SORTING
# ============================================================

# El sort se realiza después de la agregación,
# cuando el volumen de datos ya es mucho menor.

df_final = (
    df_metrics
    .orderBy(
        F.col(
            "event_year"
        ).asc(),

        F.col(
            "platform"
        ).asc(),

        F.col(
            "total_listens"
        ).desc()
    )
)


# ============================================================
# SECCIÓN 3
# DATA PERSISTENCE
# ============================================================

# Persistimos los resultados en Parquet.
# event_year es una partición semánticamente útil:
# permite consultar y analizar cada año por separado.

(
    df_final
    .write
    .mode(
        "overwrite"
    )
    .partitionBy(
        "event_year"
    )
    .parquet(
        OUTPUT_PATH
    )
)


# ============================================================
# FIN
# ============================================================

print(
    "Pipeline completado correctamente."
)

print(
    f"Resultados almacenados en: "
    f"{OUTPUT_PATH}"
)

spark.stop()
