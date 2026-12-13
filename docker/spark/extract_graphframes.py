"""Extrait le package Python `graphframes` du jar GraphFrames vers site-packages."""
import site
import sys
import zipfile

jar = sys.argv[1]
target = site.getsitepackages()[0]
with zipfile.ZipFile(jar) as z:
    members = [m for m in z.namelist() if m.startswith("graphframes/") and m.endswith(".py")]
    for m in members:
        z.extract(m, target)
print(f"{len(members)} fichiers graphframes extraits dans {target}")
