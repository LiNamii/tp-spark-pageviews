"""Analyse RDD des pageviews horaires de Wikipédia en français."""

import re
import sys
from datetime import datetime, timedelta
from pathlib import Path

from pyspark import SparkConf, SparkContext, StorageLevel


DATA_ROOT = Path("/work/data/pageviews")
PROJECTS = {"fr", "fr.m"}


def parse_line(line):
    """Retourne (titre, vues) pour une ligne valide du dump, sinon None."""
    fields = line.split()
    if len(fields) != 4:
        return None

    project, title, views, _ = fields
    if project not in PROJECTS or title == "-" or ":" in title:
        return None

    try:
        return title, int(views)
    except ValueError:
        return None


def fmt(number):
    return f"{number:,}".replace(",", " ")


def main():
    date = sys.argv[1] if len(sys.argv) > 1 else "20261101"
    if not re.fullmatch(r"\d{8}", date):
        raise SystemExit("La date doit être au format AAAAMMJJ, par exemple 20261101.")

    jour = datetime.strptime(date, "%Y%m%d").date()
    lendemain = (jour + timedelta(days=1)).strftime("%Y%m%d")
    files = [
        DATA_ROOT / date / f"pageviews-{date}-{heure:02d}0000.gz"
        for heure in range(1, 24)
    ]
    files.append(DATA_ROOT / lendemain / f"pageviews-{lendemain}-000000.gz")
    manquants = [path for path in files if not path.is_file()]
    if manquants:
        raise SystemExit(
            f"{len(manquants)} dump(s) manquant(s), dont {manquants[0]}. Lance d'abord : "
            f"python telecharger.py {date}"
        )

    conf = SparkConf().setAppName(f"pageviews-fr-{date}")
    sc = SparkContext.getOrCreate(conf)
    try:
        paths = ",".join(str(path) for path in files)
        records = (
            sc.textFile(paths)
            .map(parse_line)
            .filter(lambda row: row is not None)
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        q1 = records.map(lambda row: row[0]).distinct().count()
        q2 = records.map(lambda row: row[1]).sum()
        by_article = records.reduceByKey(lambda a, b: a + b).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        q3 = by_article.takeOrdered(10, key=lambda row: (-row[1], row[0]))
        q4 = (
            by_article
            .map(lambda row: (len(row[0].split("_")), row[1]))
            .reduceByKey(lambda a, b: a + b)
            .sortByKey()
            .collect()
        )

        print(f"Date analysée : {date}")
        print(f"Fichiers horaires analysés : {len(files)}/24 (journée UTC)")
        print(f"Q1 — Pages distinctes vues : {fmt(q1)}")
        print(f"Q2 — Vues totales : {fmt(q2)}")
        print("Q3 — Top 10 des articles :")
        for rank, (title, views) in enumerate(q3, start=1):
            print(f"  {rank:2}. {title} — {fmt(views)} vues")
        print("Q4 — Vues par nombre de mots du titre :")
        for words, views in q4:
            print(f"  {words} mot(s) — {fmt(views)} vues")

        by_article.unpersist()
        records.unpersist()
    finally:
        sc.stop()


if __name__ == "__main__":
    main()
