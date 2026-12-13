"""Genere le referentiel statique data/restaurants.json (200 lignes, JSON Lines, graine fixe)."""
import argparse
import json
import random
from pathlib import Path

CITIES = {
    # ville: (lat, lon, poids)
    "Casablanca": (33.5731, -7.5898, 0.30),
    "Rabat": (34.0209, -6.8416, 0.18),
    "Marrakech": (31.6295, -7.9811, 0.17),
    "Fes": (34.0181, -5.0078, 0.12),
    "Tanger": (35.7595, -5.8340, 0.13),
    "Agadir": (30.4278, -9.5981, 0.10),
}
CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "libanais", "italien", "healthy", "patisserie", "asiatique"]
PREFIXES = ["Dar", "Chez", "Le", "La", "Bab", "Riad", "Snack", "Maison", "Atlas", "Oasis", "Medina", "Corniche"]
SUFFIXES = ["Saveurs", "Gourmand", "Express", "Palace", "Delice", "Bistro", "Corner", "House", "Kitchen", "Grill", "Zitoun", "Argan"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--n", type=int, default=200)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", default=str(Path(__file__).resolve().parent.parent / "data" / "restaurants.json"))
    a = p.parse_args()

    rnd = random.Random(a.seed)
    cities = list(CITIES)
    weights = [CITIES[c][2] for c in cities]
    rows = []
    for i in range(1, a.n + 1):
        city = rnd.choices(cities, weights)[0]
        lat, lon, _ = CITIES[city]
        cat = rnd.choice(CATEGORIES)
        rows.append({
            "restaurant_id": f"R-{i:03d}",
            "name": f"{rnd.choice(PREFIXES)} {rnd.choice(SUFFIXES)} {cat.capitalize()}",
            "city": city,
            "category": cat,
            "latitude": round(lat + rnd.uniform(-0.06, 0.06), 6),
            "longitude": round(lon + rnd.uniform(-0.06, 0.06), 6),
        })
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"{len(rows)} restaurants ecrits dans {out}")


if __name__ == "__main__":
    main()
