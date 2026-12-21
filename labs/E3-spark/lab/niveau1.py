"""Niveau 1 : lire, filtrer, agréger, écrire. Complète les TODO.

Rappel : en Spark, les transformations (select, filter, withColumn, groupBy...) ne calculent rien.
Seule une action (count, show, write...) déclenche le travail.
"""
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import DateType, StringType, StructField, StructType
from pyspark.sql.functions import col, substring

RACINE = Path(__file__).resolve().parent.parent
CSV_ETAB = str(RACINE / "data" / "etablissements.csv")
SORTIE = str(RACINE / "data" / "sortie" / "actifs_par_departement")


def lire_etablissements(spark):
    """TODO 1 : lire le CSV avec un schéma EXPLICITE (pas inferSchema).

    Colonnes : siret, code_naf, code_postal, etat_administratif (texte) et date_creation (date).
    Pourquoi pas inferSchema ? Réfléchis à ce qu'il oblige Spark à faire avant même ta première transformation.
    """
    schema = StructType([
    StructField("siret", StringType(), False),
    StructField("code_naf", StringType(), True),
    StructField("code_postal", StringType(), True),
    StructField("etat_administratif", StringType(), True),
    StructField("date_creation", DateType(), True)
    ])
    
    df = spark.read.csv(CSV_ETAB, header = True, schema = schema)

    return df


def actifs_avec_departement(df):
    """TODO 2 : ne garder que les établissements actifs (etat_administratif == 'A')
    et ajouter une colonne `departement` = les 2 premiers caractères de code_postal.
    """

    df_etb_actifs = df.filter(col("etat_administratif") == 'A')
    df_departements = df_etb_actifs.withColumn("departement", substring(col("code_postal"),1,2))

    df = df_departements
    return df


def compter_par_departement(df):
    """TODO 3 : nombre d'établissements par `departement`, colonne `nb`, triés du plus grand au plus petit.
    Ce groupBy provoque un shuffle : repère la ligne `Exchange` dans df.explain().
    """

    df_comptage = df.groupBy(col("departement")).agg(F.count("siret").alias("nb")).orderBy(col("nb").desc())

    return df_comptage

def ecrire_parquet(df):
    """TODO 4 : écrire df (le résultat de TODO 2, pas le comptage) en Parquet dans SORTIE,
    partitionné par `departement`, en écrasant l'existant. Pourquoi Parquet plutôt que CSV ?
    """
    df.write.mode("overwrite").partitionBy("departement").parquet(SORTIE)
    
    return "done"
