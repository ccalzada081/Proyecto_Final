"""
Proyecto Final - Procesamiento de Datos Masivos
Generador sintético de eventos de escucha musical.

Objetivo:
- Generar al menos 30 GB de datos crudos.
- Formato CSV.
- Generar varios archivos de aproximadamente 1 GiB.
- Los eventos simulan reproducciones musicales entre 2024 y 2026.
- Usa Faker para generar nombres sintéticos de canciones,
  álbumes y playlists.
- Incluye intencionalmente algunos NULL, duplicados y
  valores inválidos para posteriormente realizar data cleaning.

IMPORTANTE:
Los nombres de artistas son reales y se utilizan únicamente como
categorías para generar un dataset académico sintético.
Las canciones, álbumes, playlists, usuarios y eventos son ficticios.
"""

import csv
import os
import random
from datetime import datetime, timedelta
from pathlib import Path

from faker import Faker


# ============================================================
# CONFIGURACIÓN GENERAL
# ============================================================

SEED = 2026

random.seed(SEED)

fake = Faker()
Faker.seed(SEED)


# Carpeta de salida.
# Se recomienda NO usar OneDrive para evitar sincronizar 30+ GB.
OUTPUT_DIR = Path(
    r"C:\ITESO\ProyectoFinal\dataset_music_2026"
)

OUTPUT_DIR.mkdir(
    parents=True,
    exist_ok=True
)


# Generaremos aproximadamente 32 GiB.
# Esto nos deja margen por encima del requisito de 30 GB.
TARGET_SIZE_GIB = 32.0

# Cada archivo tendrá aproximadamente 1 GiB.
PART_SIZE_GIB = 1.0

BYTES_PER_GIB = 1024 ** 3

TARGET_SIZE_BYTES = int(
    TARGET_SIZE_GIB * BYTES_PER_GIB
)

PART_SIZE_BYTES = int(
    PART_SIZE_GIB * BYTES_PER_GIB
)


# Número de filas que generamos antes de revisar
# el tamaño físico del archivo.
BATCH_SIZE = 50_000


# ============================================================
# CALIDAD DE DATOS
# ============================================================

# 0.5 % de registros tendrán algún campo NULL.
NULL_RATE = 0.005

# 0.2 % serán duplicados exactos.
DUPLICATE_RATE = 0.002

# 0.2 % tendrán alguna inconsistencia numérica.
INVALID_VALUE_RATE = 0.002


# ============================================================
# ARTISTAS
# ============================================================

# Artistas reales utilizados solamente como categorías.
# Las canciones y álbumes generados NO representan
# discografías reales.

ARTISTS = [
    ("ART001", "Karol G", "Latin"),
    ("ART002", "Tate McRae", "Pop"),
    ("ART003", "Olivia Rodrigo", "Pop Rock"),
    ("ART004", "Taylor Swift", "Pop"),
    ("ART005", "Dua Lipa", "Pop"),
    ("ART006", "Ariana Grande", "Pop"),
    ("ART007", "Shakira", "Latin Pop"),
    ("ART008", "Burna Boy", "Afrobeats"),
    ("ART009", "Tame Impala", "Alternative"),
    ("ART010", "JENNIE", "K-Pop"),
    ("ART011", "Chappell Roan", "Pop"),
    ("ART012", "Justin Bieber", "Pop"),
    ("ART013", "Olivia Dean", "Soul"),
    ("ART014", "Alex Warren", "Pop"),
    ("ART015", "Ella Langley", "Country"),
    ("ART016", "Jamie Miller", "Pop"),
    ("ART017", "Ashe", "Alternative Pop"),
    ("ART018", "ADELA", "Pop"),
    ("ART019", "Judeline", "Alternative"),
    ("ART020", "rusowsky", "Alternative"),
]


# ============================================================
# CATÁLOGOS AUXILIARES
# ============================================================

PLATFORMS = (
    ["Spotify"] * 40
    + ["Apple Music"] * 20
    + ["YouTube Music"] * 20
    + ["Amazon Music"] * 10
    + ["Deezer"] * 5
    + ["Tidal"] * 5
)

DEVICE_TYPES = (
    ["mobile"] * 55
    + ["desktop"] * 20
    + ["tablet"] * 10
    + ["smart_tv"] * 10
    + ["smart_speaker"] * 5
)

SUBSCRIPTION_TYPES = (
    ["premium"] * 50
    + ["free"] * 25
    + ["family"] * 15
    + ["student"] * 10
)

PLAY_CONTEXTS = (
    ["playlist"] * 35
    + ["album"] * 15
    + ["artist_page"] * 10
    + ["radio"] * 15
    + ["recommendation"] * 15
    + ["search"] * 10
)

RECOMMENDATION_SOURCES = (
    ["daily_mix"] * 20
    + ["discover"] * 15
    + ["radio"] * 15
    + ["search"] * 20
    + ["playlist"] * 20
    + ["direct"] * 10
)

NETWORK_TYPES = (
    ["wifi"] * 60
    + ["5g"] * 25
    + ["4g"] * 10
    + ["ethernet"] * 5
)

LOCATIONS = [
    ("Mexico", "Guadalajara"),
    ("Mexico", "Ciudad de Mexico"),
    ("Mexico", "Monterrey"),
    ("United States", "New York"),
    ("United States", "Los Angeles"),
    ("United States", "Miami"),
    ("United Kingdom", "London"),
    ("Spain", "Madrid"),
    ("Spain", "Barcelona"),
    ("Colombia", "Bogota"),
    ("Colombia", "Medellin"),
    ("Argentina", "Buenos Aires"),
    ("Brazil", "Sao Paulo"),
    ("Chile", "Santiago"),
    ("France", "Paris"),
    ("Germany", "Berlin"),
    ("Japan", "Tokyo"),
    ("South Korea", "Seoul"),
    ("Canada", "Toronto"),
    ("Australia", "Sydney"),
]


# ============================================================
# RANGO TEMPORAL
# ============================================================

START_DATE = datetime(
    2024,
    1,
    1,
    0,
    0,
    0
)

END_DATE = datetime(
    2026,
    11,
    29,
    23,
    59,
    59
)

TOTAL_SECONDS = int(
    (
        END_DATE
        - START_DATE
    ).total_seconds()
)


# ============================================================
# CREACIÓN DE POOLS
# ============================================================

print(
    "Generando catálogos sintéticos..."
)


# ------------------------------------------------------------
# PLAYLISTS
# ------------------------------------------------------------

PLAYLISTS = []

for _ in range(500):
    nombre = fake.catch_phrase()

    PLAYLISTS.append(
        nombre[:80]
    )


# ------------------------------------------------------------
# TIMESTAMPS
# ------------------------------------------------------------

# Pre-generamos timestamps para evitar crear fechas
# mediante Faker millones de veces.

TIMESTAMP_POOL = []

for _ in range(100_000):

    seconds = random.randint(
        0,
        TOTAL_SECONDS
    )

    timestamp = (
        START_DATE
        + timedelta(
            seconds=seconds
        )
    )

    TIMESTAMP_POOL.append(
        timestamp.strftime(
            "%Y-%m-%d %H:%M:%S"
        )
    )


# ============================================================
# CATÁLOGO DE CANCIONES
# ============================================================

TRACK_CATALOG_PATH = (
    OUTPUT_DIR
    / "track_catalog.csv"
)

TRACKS = []


def generar_catalogo_tracks():
    """
    Genera un catálogo sintético de canciones.

    Cada artista tendrá varias canciones ficticias.
    """

    tracks = []

    track_counter = 1

    for (
        artist_id,
        artist_name,
        genre
    ) in ARTISTS:

        # 400 canciones sintéticas por artista.
        for _ in range(400):

            track_id = (
                f"TRK{track_counter:07d}"
            )

            track_name = (
                fake.sentence(
                    nb_words=random.randint(
                        2,
                        5
                    )
                )
                .replace(".", "")
                [:100]
            )

            album_name = (
                fake.sentence(
                    nb_words=random.randint(
                        2,
                        4
                    )
                )
                .replace(".", "")
                [:100]
            )

            duration_seconds = random.randint(
                90,
                420
            )

            release_year = random.choice(
                [
                    2024,
                    2025,
                    2026
                ]
            )

            tracks.append(
                {
                    "track_id": track_id,
                    "artist_id": artist_id,
                    "artist_name": artist_name,
                    "track_name": track_name,
                    "album_name": album_name,
                    "genre": genre,
                    "duration_seconds": duration_seconds,
                    "release_year": release_year,
                }
            )

            track_counter += 1

    return tracks


def guardar_catalogo_tracks(
    tracks
):
    """
    Guarda el catálogo como CSV.
    """

    with open(
        TRACK_CATALOG_PATH,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "track_id",
                "artist_id",
                "artist_name",
                "track_name",
                "album_name",
                "genre",
                "duration_seconds",
                "release_year",
            ]
        )

        writer.writeheader()

        writer.writerows(
            tracks
        )


def cargar_catalogo_tracks():
    """
    Carga el catálogo existente.
    """

    tracks = []

    with open(
        TRACK_CATALOG_PATH,
        "r",
        newline="",
        encoding="utf-8"
    ) as file:

        reader = csv.DictReader(
            file
        )

        for row in reader:

            row[
                "duration_seconds"
            ] = int(
                row[
                    "duration_seconds"
                ]
            )

            row[
                "release_year"
            ] = int(
                row[
                    "release_year"
                ]
            )

            tracks.append(
                row
            )

    return tracks


if TRACK_CATALOG_PATH.exists():

    TRACKS = cargar_catalogo_tracks()

else:

    TRACKS = generar_catalogo_tracks()

    guardar_catalogo_tracks(
        TRACKS
    )


print(
    f"Tracks disponibles: "
    f"{len(TRACKS):,}"
)


# ============================================================
# COLUMNAS DEL DATASET PRINCIPAL
# ============================================================

HEADERS = [
    "listen_id",
    "user_id",
    "track_id",
    "artist_id",
    "artist_name",
    "track_name",
    "album_name",
    "genre",
    "country",
    "city",
    "device_type",
    "platform",
    "subscription_type",
    "duration_seconds",
    "listened_seconds",
    "skipped",
    "playlist_name",
    "play_context",
    "recommendation_source",
    "network_type",
    "event_timestamp",
]


# ============================================================
# FUNCIONES DE GENERACIÓN
# ============================================================

def generar_evento(
    part_number,
    row_number
):
    """
    Genera un evento sintético de escucha musical.
    """

    track = random.choice(
        TRACKS
    )

    country, city = random.choice(
        LOCATIONS
    )

    duration = int(
        track[
            "duration_seconds"
        ]
    )

    # Aproximadamente 30 % de skips.
    skipped = (
        random.random()
        < 0.30
    )

    if skipped:

        max_listen = max(
            10,
            int(
                duration
                * 0.60
            )
        )

        listened_seconds = (
            random.randint(
                5,
                max_listen
            )
        )

    else:

        minimum_listen = max(
            1,
            int(
                duration
                * 0.80
            )
        )

        listened_seconds = (
            random.randint(
                minimum_listen,
                duration
            )
        )

    listen_id = (
        f"L"
        f"{part_number:04d}"
        f"{row_number:010d}"
    )

    user_id = (
        f"USR"
        f"{random.randint(1, 2_000_000):08d}"
    )

    row = [
        listen_id,
        user_id,
        track["track_id"],
        track["artist_id"],
        track["artist_name"],
        track["track_name"],
        track["album_name"],
        track["genre"],
        country,
        city,
        random.choice(
            DEVICE_TYPES
        ),
        random.choice(
            PLATFORMS
        ),
        random.choice(
            SUBSCRIPTION_TYPES
        ),
        duration,
        listened_seconds,
        skipped,
        random.choice(
            PLAYLISTS
        ),
        random.choice(
            PLAY_CONTEXTS
        ),
        random.choice(
            RECOMMENDATION_SOURCES
        ),
        random.choice(
            NETWORK_TYPES
        ),
        random.choice(
            TIMESTAMP_POOL
        ),
    ]

    return row


def introducir_error(
    row
):
    """
    Introduce errores controlados para que después
    puedan limpiarse con Spark.
    """

    row = row.copy()

    probability = random.random()

    # NULL intencional.
    if probability < NULL_RATE:

        field = random.choice(
            [
                6,   # album_name
                9,   # city
                16,  # playlist_name
            ]
        )

        row[field] = ""

    # Valor numérico inválido.
    elif probability < (
        NULL_RATE
        + INVALID_VALUE_RATE
    ):

        error_type = random.choice(
            [
                "negative_duration",
                "listen_over_duration",
            ]
        )

        if (
            error_type
            == "negative_duration"
        ):

            row[13] = -1

        else:

            duration = int(
                row[13]
            )

            row[14] = (
                duration
                + random.randint(
                    30,
                    600
                )
            )

    return row


# ============================================================
# REVISAR ARCHIVOS EXISTENTES
# ============================================================

existing_parts = sorted(
    OUTPUT_DIR.glob(
        "music_events_*.csv"
    )
)


existing_bytes = sum(
    file.stat().st_size
    for file
    in existing_parts
)


existing_numbers = []

for file in existing_parts:

    try:

        number = int(
            file.stem.split(
                "_"
            )[-1]
        )

        existing_numbers.append(
            number
        )

    except ValueError:

        pass


if existing_numbers:

    next_part_number = (
        max(
            existing_numbers
        )
        + 1
    )

else:

    next_part_number = 1


def bytes_to_gib(
    value
):
    return (
        value
        / BYTES_PER_GIB
    )


print()
print(
    "=========================================="
)
print(
    "GENERADOR DATASET MUSICAL"
)
print(
    "=========================================="
)
print(
    f"Objetivo: "
    f"{TARGET_SIZE_GIB:.2f} GiB"
)
print(
    f"Ya existentes: "
    f"{bytes_to_gib(existing_bytes):.2f} GiB"
)
print(
    f"Siguiente archivo: "
    f"{next_part_number}"
)
print(
    "=========================================="
)
print()


# ============================================================
# GENERACIÓN PRINCIPAL
# ============================================================

total_bytes = existing_bytes

part_number = (
    next_part_number
)

rows_generated_this_run = 0


while (
    total_bytes
    < TARGET_SIZE_BYTES
):

    file_path = (
        OUTPUT_DIR
        / (
            f"music_events_"
            f"{part_number:03d}.csv"
        )
    )

    print(
        f"Creando {file_path.name}..."
    )

    row_number = 1

    previous_row = None

    with open(
        file_path,
        "w",
        newline="",
        encoding="utf-8",
        buffering=8 * 1024 * 1024
    ) as file:

        writer = csv.writer(
            file
        )

        writer.writerow(
            HEADERS
        )

        part_finished = False

        while not part_finished:

            batch = []

            for _ in range(
                BATCH_SIZE
            ):

                # Generar duplicado exacto.
                if (
                    previous_row is not None
                    and random.random()
                    < DUPLICATE_RATE
                ):

                    row = (
                        previous_row.copy()
                    )

                else:

                    row = generar_evento(
                        part_number,
                        row_number
                    )

                    row = introducir_error(
                        row
                    )

                    previous_row = (
                        row.copy()
                    )

                batch.append(
                    row
                )

                row_number += 1

            writer.writerows(
                batch
            )

            file.flush()

            current_size = (
                file_path
                .stat()
                .st_size
            )

            if (
                current_size
                >= PART_SIZE_BYTES
            ):

                part_finished = True

    part_size = (
        file_path
        .stat()
        .st_size
    )

    total_bytes += (
        part_size
    )

    rows_in_part = (
        row_number
        - 1
    )

    rows_generated_this_run += (
        rows_in_part
    )

    print(
        f"Archivo terminado: "
        f"{file_path.name}"
    )

    print(
        f"Tamaño archivo: "
        f"{bytes_to_gib(part_size):.2f} GiB"
    )

    print(
        f"Registros archivo: "
        f"{rows_in_part:,}"
    )

    print(
        f"Dataset acumulado: "
        f"{bytes_to_gib(total_bytes):.2f} GiB"
    )

    print(
        "------------------------------------------"
    )

    part_number += 1


# ============================================================
# RESULTADO FINAL
# ============================================================

print()
print(
    "=========================================="
)
print(
    "DATASET TERMINADO"
)
print(
    "=========================================="
)

print(
    f"Tamaño total: "
    f"{bytes_to_gib(total_bytes):.2f} GiB"
)

print(
    f"Registros generados en esta ejecución: "
    f"{rows_generated_this_run:,}"
)

print(
    f"Carpeta: "
    f"{OUTPUT_DIR}"
)

print()
print(
    "El dataset supera el mínimo requerido "
    "de 30 GB."
)
