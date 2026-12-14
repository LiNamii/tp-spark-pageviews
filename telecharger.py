import sys
import time
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path


JOURS = sys.argv[1:] or ["20261101"]
RACINE = Path(__file__).resolve().parent / "data" / "pageviews"
URL = "https://dumps.wikimedia.org/other/pageviews/{a}/{a}-{m}/pageviews-{j}-{h:02d}0000.gz"
UA = {"User-Agent": "spark-cours/1.0 (exercice crunch, telechargement pedagogique)"}

echecs = 0
for jour in JOURS:
    try:
        date = datetime.strptime(jour, "%Y%m%d").date()
    except ValueError:
        sys.exit(f"Date invalide : {jour}. Format attendu : AAAAMMJJ.")

    # Le timestamp du fichier correspond à la fin de l'heure agrégée.
    # Une journée UTC va donc de D-010000 à D+1-000000 inclus.
    heures = [(date, h) for h in range(1, 24)]
    heures.append((date + timedelta(days=1), 0))

    for date_fichier, heure in heures:
        fichier_jour = date_fichier.strftime("%Y%m%d")
        dossier = RACINE / fichier_jour
        dossier.mkdir(parents=True, exist_ok=True)
        cible = dossier / f"pageviews-{fichier_jour}-{heure:02d}0000.gz"
        if cible.exists() and cible.stat().st_size > 0:
            print(f"{cible.name} : déjà là")
            continue

        url = URL.format(
            a=fichier_jour[:4], m=fichier_jour[4:6], j=fichier_jour, h=heure
        )
        tmp = cible.with_suffix(".part")
        t0 = time.time()
        try:
            request = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(request, timeout=120) as response, open(tmp, "wb") as out:
                while bloc := response.read(1 << 20):
                    out.write(bloc)
        except Exception as error:
            echecs += 1
            tmp.unlink(missing_ok=True)
            print(f"{cible.name} : échec ({error})")
            continue

        tmp.replace(cible)
        print(f"{cible.name} : {cible.stat().st_size / 1e6:.0f} Mo en {time.time() - t0:.0f} s")
        time.sleep(0.3)

if echecs:
    sys.exit(f"{echecs} fichier(s) en échec : relancer la même commande.")
