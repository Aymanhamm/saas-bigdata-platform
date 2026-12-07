#!/usr/bin/env python3
"""
producer.py - generateur d'evenements "orders" (livraison de repas).

Un evenement JSON par changement d'etat d'une commande : CREATED -> PICKED_UP -> DELIVERED | CANCELLED.
Cas reels simules volontairement :
  * ~5 % d'evenements en retard (jusqu'a 15 min, livreur hors reseau) : l'evenement garde son event_time
    d'origine mais n'est publie qu'apres le delai ;
  * ~2 % de doublons (meme order_id + meme status, renvoi identique).

Modes :
  python producer.py --mode file  --n 50000                 -> data/orders_history.jsonl (historique 30 jours)
  python producer.py --mode kafka --rate 20                  -> topic Kafka "orders" (temps reel)

NB : si l'enseignant fournit son propre producer.py, il peut remplacer celui-ci ; le schema est identique.
"""
import argparse
import heapq
import json
import random
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CITY_CODES = {"Casablanca": "CAS", "Rabat": "RAB", "Marrakech": "MAR", "Fes": "FES", "Tanger": "TNG", "Agadir": "AGA"}
COURIERS_PER_CITY = 12


def iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_restaurants(path):
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


class OrderFactory:
    def __init__(self, restaurants, rnd):
        self.restaurants = restaurants
        self.rnd = rnd
        self.seq = 0
        self.couriers = {c: [f"L-{code}-{i:02d}" for i in range(1, COURIERS_PER_CITY + 1)]
                         for c, code in CITY_CODES.items()}

    def new_order(self, courier_pick=None):
        r = self.rnd
        self.seq += 1
        resto = r.choice(self.restaurants)
        city = resto["city"]
        items = r.choices([1, 2, 3, 4, 5, 6], [20, 30, 25, 13, 8, 4])[0]
        amount = round(max(25.0, r.gauss(45 * items, 18)), 2)
        distance = round(min(15.0, max(0.3, r.gammavariate(2.2, 1.8))), 1)
        courier = courier_pick(city) if courier_pick else r.choice(self.couriers[city])
        return {
            "order_id": f"ORD-{self.seq:07d}",
            "restaurant_id": resto["restaurant_id"],
            "customer_id": f"C-{r.randint(1, 30000):05d}",
            "city": city,
            "status": "CREATED",
            "amount_mad": amount,
            "items_count": items,
            "distance_km": distance,
            "courier_id": courier,
        }

    def lifecycle(self):
        """Suite des statuts qui suivront CREATED."""
        x = self.rnd.random()
        if x < 0.07:
            return ["CANCELLED"]
        if x < 0.11:
            return ["PICKED_UP", "CANCELLED"]
        return ["PICKED_UP", "DELIVERED"]


def event(order, status, ts):
    e = dict(order)
    e["status"] = status
    e["event_time"] = iso(ts)
    return e


# ------------------------------------------------------------------------------------------------ mode file
def run_file(a, factory, rnd):
    now = datetime.now(timezone.utc).replace(microsecond=0)
    start = now - timedelta(days=a.days)
    events = []
    while len(events) < a.n:
        order = factory.new_order()
        t = start + timedelta(seconds=rnd.uniform(0, a.days * 86400))
        events.append(event(order, "CREATED", t))
        for status in factory.lifecycle():
            t = t + timedelta(minutes=rnd.uniform(8, 35) if status == "PICKED_UP" else rnd.uniform(5, 30))
            events.append(event(order, status, t))
    events = events[: a.n]
    events.sort(key=lambda e: e["event_time"])

    out_lines = []
    n_dup = n_late = 0
    late_buffer = []  # (index d'insertion, event)
    for i, e in enumerate(events):
        if rnd.random() < a.late_ratio:
            # arrive plus tard dans le fichier (comme s'il etait recu en retard)
            heapq.heappush(late_buffer, (i + rnd.randint(50, 400), i, e))
            n_late += 1
        else:
            out_lines.append(e)
        while late_buffer and late_buffer[0][0] <= i:
            out_lines.append(heapq.heappop(late_buffer)[2])
        if rnd.random() < a.dup_ratio:
            out_lines.append(dict(out_lines[-1]))
            n_dup += 1
    out_lines.extend(e for _, _, e in sorted(late_buffer))

    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8") as f:
        for e in out_lines:
            f.write(json.dumps(e) + "\n")
    print(f"{len(out_lines)} lignes ecrites dans {out} ({n_late} hors ordre, {n_dup} doublons)")


# ------------------------------------------------------------------------------------------------ mode kafka
class CourierPool:
    """Livreurs avec pauses (> 5 min) pour que les fenetres session se ferment."""

    def __init__(self, factory, rnd):
        self.factory = factory
        self.rnd = rnd
        self.break_until = {}

    def pick(self, city):
        now = time.time()
        free = [c for c in self.factory.couriers[city] if self.break_until.get(c, 0) <= now]
        return self.rnd.choice(free or self.factory.couriers[city])

    def maybe_break(self, courier):
        if self.rnd.random() < 0.25:
            self.break_until[courier] = time.time() + self.rnd.uniform(6 * 60, 10 * 60)


def run_kafka(a, factory, rnd):
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=a.bootstrap,
        key_serializer=lambda k: k.encode(),
        value_serializer=lambda v: json.dumps(v).encode(),
        acks="all",
        linger_ms=20,
    )
    pool = CourierPool(factory, rnd)
    pending = []   # heap (due_time, seq, order, [statuts restants])
    delayed = []   # heap (send_at, seq, event) : evenements en retard
    seq = 0
    sent = late = dups = 0
    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    late_log = open(ROOT / "results" / "producer_late_events.log", "a", encoding="utf-8") \
        if (ROOT / "results").exists() else None

    def send(e, tag=""):
        nonlocal sent
        producer.send(a.topic, key=e["order_id"], value=e)
        sent += 1
        if a.verbose or tag:
            print(f"{tag}{e['event_time']} {e['order_id']} {e['city']:<10} {e['status']:<10} {e['courier_id']}")

    t_end = time.time() + a.duration if a.duration > 0 else float("inf")
    interval = 1.0 / a.rate
    last_report = time.time()
    while not stop["flag"] and time.time() < t_end:
        tick = time.time()
        now_dt = datetime.now(timezone.utc).replace(microsecond=0)

        # 1. evenements retardes dont l'heure d'envoi est arrivee
        while delayed and delayed[0][0] <= tick:
            _, _, e = heapq.heappop(delayed)
            delay = (now_dt - datetime.strptime(e["event_time"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc))
            msg = f"[LATE {delay.total_seconds() / 60:.1f} min] "
            send(e, tag=msg)
            if late_log:
                late_log.write(f"{now_dt.isoformat()} sent={e['order_id']} status={e['status']} "
                               f"event_time={e['event_time']} delay_min={delay.total_seconds() / 60:.1f}\n")
                late_log.flush()

        # 2. faire avancer une commande en cours, ou en creer une nouvelle
        if pending and pending[0][0] <= tick:
            _, _, order, rest = heapq.heappop(pending)
            status = rest.pop(0)
            e = event(order, status, now_dt)
            if status in ("DELIVERED", "CANCELLED"):
                pool.maybe_break(order["courier_id"])
            if rest:
                seq += 1
                heapq.heappush(pending, (tick + rnd.uniform(20, 90), seq, order, rest))
        else:
            order = factory.new_order(courier_pick=pool.pick)
            e = event(order, "CREATED", now_dt)
            seq += 1
            heapq.heappush(pending, (tick + rnd.uniform(20, 90), seq, order, factory.lifecycle()))

        # 3. retard / doublon
        if rnd.random() < a.late_ratio:
            seq += 1
            heapq.heappush(delayed, (tick + rnd.uniform(60, a.max_late_min * 60), seq, e))
            late += 1
        else:
            send(e)
            if rnd.random() < a.dup_ratio:
                send(dict(e), tag="[DUP] " if a.verbose else "")
                dups += 1

        if tick - last_report >= 10:
            print(f"-- {sent} envoyes | {late} retardes ({len(delayed)} en attente) | {dups} doublons | "
                  f"{len(pending)} commandes en cours", flush=True)
            last_report = tick
        time.sleep(max(0.0, interval - (time.time() - tick)))

    producer.flush()
    producer.close()
    print(f"Fin : {sent} envoyes, {late} retardes, {dups} doublons, {len(delayed)} retardes non envoyes")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["file", "kafka"], required=True)
    p.add_argument("--n", type=int, default=50000, help="mode file : nombre d'evenements")
    p.add_argument("--days", type=int, default=30, help="mode file : profondeur de l'historique")
    p.add_argument("--out", default=str(ROOT / "data" / "orders_history.jsonl"))
    p.add_argument("--rate", type=float, default=20, help="mode kafka : evenements par seconde")
    p.add_argument("--duration", type=int, default=0, help="mode kafka : duree en secondes (0 = infini)")
    p.add_argument("--bootstrap", default=None, help="kafka:9092 (dans Docker) ou localhost:9094 (Windows)")
    p.add_argument("--topic", default="orders")
    p.add_argument("--restaurants", default=str(ROOT / "data" / "restaurants.json"))
    p.add_argument("--late-ratio", type=float, default=0.05)
    p.add_argument("--max-late-min", type=float, default=15)
    p.add_argument("--dup-ratio", type=float, default=0.02)
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--verbose", action="store_true")
    a = p.parse_args()

    import os
    a.bootstrap = a.bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")
    rnd = random.Random(a.seed if a.seed is not None else (42 if a.mode == "file" else None))
    factory = OrderFactory(load_restaurants(a.restaurants), rnd)
    if a.mode == "kafka":
        # order_id uniques d'un lancement a l'autre (le compteur repart d'une base horodatee)
        factory.seq = (int(time.time()) % 10**6) * 1000
    if a.mode == "file":
        run_file(a, factory, rnd)
    else:
        run_kafka(a, factory, rnd)


if __name__ == "__main__":
    sys.exit(main())
