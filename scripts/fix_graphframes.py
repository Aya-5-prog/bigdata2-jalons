"""Depannage : rend le module Python `graphframes` importable si Spark ne l'a pas ajoute tout seul.

    docker compose exec jupyter python3 /workspace/scripts/fix_graphframes.py

Le jar GraphFrames telecharge par --packages contient le dossier Python graphframes/ : on l'extrait dans site-packages.
(Lancer d'abord part6_graphframes.py une fois pour que le jar soit telecharge dans /root/.ivy2.)
"""
import glob
import site
import zipfile

jars = glob.glob("/root/.ivy2/jars/*graphframes*.jar") + glob.glob("/root/.ivy2/**/graphframes*.jar", recursive=True)
if not jars:
    raise SystemExit("Aucun jar graphframes dans /root/.ivy2 : lancez d'abord part6_graphframes.py une fois.")
dest = site.getsitepackages()[0]
with zipfile.ZipFile(jars[0]) as z:
    members = [m for m in z.namelist() if m.startswith("graphframes/")]
    z.extractall(dest, members)
print(f"{len(members)} fichiers extraits de {jars[0]} vers {dest}")
