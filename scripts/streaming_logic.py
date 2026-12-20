"""Logique de transformation du pipeline streaming (Parties 4 et 5).

Les fonctions prennent et retournent des DataFrames de streaming ; elles ne dependent ni de Kafka
ni de Delta, ce qui permet de les tester avec une source fichier.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import ORDERS_SCHEMA


def parse_kafka(kafka_df: DataFrame) -> DataFrame:
    """value (binaire) -> colonnes typees via from_json (schema de la Partie 3)."""
    parsed = kafka_df.select(
        F.from_json(F.col("value").cast("string"), ORDERS_SCHEMA).alias("o"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    )
    return parsed.select("o.*", "kafka_partition", "kafka_offset").filter(F.col("order_id").isNotNull())


def distance_band():
    """Version native (sans UDF) : court < 2 km, moyen 2 a 5 km, long > 5 km."""
    return (F.when(F.col("distance_km") < 2, "court")
             .when(F.col("distance_km") <= 5, "moyen")
             .otherwise("long"))


def dedupe(orders: DataFrame, watermark: str) -> DataFrame:
    """Watermark puis dedoublonnage sur (order_id, status).

    dropDuplicatesWithinWatermark (Spark >= 3.5) borne l'etat : une cle n'est gardee que pendant
    la duree du watermark, meme si le doublon arrive avec un event_time different."""
    return (orders.withWatermark("event_time", watermark)
                  .dropDuplicatesWithinWatermark(["order_id", "status"]))


def enrich(clean: DataFrame, restaurants: DataFrame) -> DataFrame:
    """Jointure stream-static avec le referentiel + distance_band + date (pour le partitionnement)."""
    ref = restaurants.select("restaurant_id", F.col("name").alias("restaurant_name"),
                             F.col("category"))
    return (clean.join(F.broadcast(ref), on="restaurant_id", how="left")
                 .withColumn("distance_band", distance_band())
                 .withColumn("date", F.to_date("event_time")))


def tumbling_kpi(clean: DataFrame) -> DataFrame:
    """Fenetre tumbling 10 min par ville : nb de commandes creees, nb livrees, CA des livrees."""
    return (clean.groupBy(F.window("event_time", "10 minutes").alias("w"), "city")
            .agg(F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("nb_commandes"),
                 F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias("nb_livrees"),
                 F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad"))
                                .otherwise(0.0)), 2).alias("ca_mad"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "city", "nb_commandes", "nb_livrees", "ca_mad"))


def cancel_rate_sliding(clean: DataFrame) -> DataFrame:
    """Fenetre glissante 10 min / pas de 5 min : taux d'annulation = CANCELLED / CREATED."""
    agg = (clean.groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("w"), "city")
           .agg(F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("nb_created"),
                F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("nb_cancelled")))
    return agg.select(
        F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "city",
        "nb_created", "nb_cancelled",
        F.when(F.col("nb_created") > 0,
               F.round(F.col("nb_cancelled") / F.col("nb_created"), 3)).alias("taux_annulation"))


def courier_sessions(clean: DataFrame, gap_minutes: int = 5) -> DataFrame:
    """Fenetre de session (inactivite gap_minutes) par livreur.

    session_window.end = derniere activite + gap : la duree reelle de travail retire ce gap.
    En streaming, session_window n'accepte que outputMode("append") : une session n'est emise
    qu'une fois le watermark passe au-dela de sa fin. Le meme code s'applique aussi en batch."""
    agg = (clean.groupBy("courier_id",
                         F.session_window("event_time", f"{gap_minutes} minutes").alias("s"))
           .agg(F.count("*").alias("nb_evenements")))
    return agg.select(
        "courier_id", F.col("s.start").alias("session_start"), F.col("s.end").alias("session_end"),
        "nb_evenements",
        F.round((F.col("s.end").cast("long") - F.col("s.start").cast("long") - gap_minutes * 60) / 60, 1)
         .alias("duree_min"))
