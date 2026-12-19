from __future__ import annotations

import argparse
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Iterator

from ingestion.common import env, hash_author, json_dumps, logger, make_kafka_producer
from ingestion.schemas import CommentEvent, detect_script

OPERATORS = ["maroc_telecom", "inwi", "orange"]

# Templates are intentionally short/colloquial to mimic Moroccan social comments.
# Darija/arabizi/French mix. {op} is replaced with operator display name.
TEMPLATES = {
    "negative": [
        "Khassni ndir reclamation chaque semaine, {op} kheddama khayba bzaf.",
        "Connexion kat9ta3 ga3 laayla, {op} wach kayn chi solution?",
        "Service client ma kayjawbch, 3tito lina wa3d w ma wfaach.",
        "3andkom mochkil kbir f reseau, ma3ndich reseau f dar.",
        "Ana kanchof {op} ghaliya w lservice ma kaystahelch.",
        "J ai la fibre coupee depuis 2 jours, aucune reponse du support.",
        "Panne internet encore une fois, c est la 3eme fois ce mois ci.",
        "Kaygoulou 100 mega w kayji ghir 10, hadi khiyana.",
        "Application dyalkom ma khdama, t3tlat kol nhar.",
        "Nchreb chi cafee mzyan 9bal ma yjawbni chi agent mn {op}.",
    ],
    "neutral": [
        "Wach kayn offre jdid l etudiants f {op}?",
        "Chhal taman forfait illimite 3and {op}?",
        "Kifach nbadal l offre dyali bla ma nmchi l agence?",
        "Est ce que la fibre est dispo a Temara?",
        "Wach {op} khadma mzyan f Casa centre?",
        "Salam, bghit n3ref wach kayn recharge 20 dh.",
        "Fin kayn agence {op} qrib mn Hay Riad?",
        "Chno far9 bin forfait 99dh w 149dh?",
        "Howa had l prix fih tva ola la?",
        "Mer7ba, bghit nchouf les offres roaming.",
    ],
    "positive": [
        "Hamdlilah fibre khdama mezian had lyouma, merci {op}.",
        "Service rapide, agent jawbni f 2 d9aye9, bravo.",
        "L offre nouvelle zwina w thamen mzyan.",
        "Connexion stable f Agadir, ma3ndich mochkil.",
        "Merci {op} 3la tafa3ol, tmchi lmochkil f sa3a.",
        "Bonne couverture 4G f Safi, chapeau l equipe.",
        "Khdma nqiya, mzyan hadi.",
        "Je recommande {op} pour la fibre, tres stable.",
        "Satisfait b service, tbarkellah 3likom.",
        "Tbarakallah 3la support, raddo 3liya bzerba.",
    ],
    "offtopic": [
        "Chkon chaf match lbarah? kan zwin bzaf.",
        "L7amdolah 3la koulchi.",
        "Sbah lkhir ljam3.",
        "Chi wa7ed 3ndo lien dyal chi film?",
        "😂😂😂 hhhh zwina hadi",
        "Mabrouk lmaghrib!",
        "Bghit nchri telephone jdid, chno tans7oni?",
        "Fin kayn chi restaurant mzyan f rabat?",
        "Kolchi ghi tmenyat.",
        "Salam khouya kif dayr?",
    ],
}

# Spike templates: obvious outage/panne cluster for one operator.
SPIKE_TEMPLATES = [
    "PANNE {op} depuis ce matin, internet mchat totalement!",
    "Panne generale {op} a Casablanca, ma kaykhdemch du tout.",
    "Coupure fibre {op} maintenant, urgence svp.",
    "{op} panne reseau f Rabat, kolchi bloqué.",
    "Impossible de se connecter, panne {op} en cours?",
    "SOS {op} makaynch reseau mn 9h, panne grave.",
]

OP_DISPLAY = {
    "maroc_telecom": "Maroc Telecom",
    "inwi": "inwi",
    "orange": "Orange",
}


def make_content(operator: str, rng: random.Random) -> str:
    group = rng.choices(
        ["negative", "neutral", "positive", "offtopic"],
        weights=[0.45, 0.20, 0.25, 0.10],
        k=1,
    )[0]
    template = rng.choice(TEMPLATES[group])
    text = template.format(op=OP_DISPLAY[operator])
    suffix = rng.choice(["", "", "", f" #{rng.randint(1, 9999)}", f" ({rng.randint(1, 999)})"])
    return text + suffix


def make_spike_content(operator: str, rng: random.Random) -> str:
    text = rng.choice(SPIKE_TEMPLATES).format(op=OP_DISPLAY[operator])
    return f"{text} #{rng.randint(1000,9999)}"


def generate_events(
    total: int,
    batch_id: str,
    *,
    realtime: bool = False,
    spike: bool = False,
    spike_operator: str = "orange",
    spike_duration_seconds: int = 120,
    spike_multiplier: int = 5,
    rate: float = 500.0,
) -> Iterator[dict]:
    """Yield CommentEvent dicts.
    - realtime: published_at near now (simulates live traffic)
    - spike: for a window, emit mostly negative outage comments for spike_operator
    """
    rng = random.Random(42)
    now = datetime.now(timezone.utc)
    base_time = now - timedelta(days=30)
    spike_start = now
    spike_end = now + timedelta(seconds=spike_duration_seconds)

    for i in range(total):
        operator = OPERATORS[i % len(OPERATORS)]
        is_spike_event = False

        if spike:
            # Concentrate spike events in the first spike_duration_seconds worth of emission.
            # We approximate position by index/rate.
            emitted_at = now + timedelta(seconds=i / max(rate, 1.0))
            in_window = spike_start <= emitted_at <= spike_end
            if in_window and (rng.random() < min(0.95, 0.5 + spike_multiplier / 20)):
                operator = spike_operator
                content = make_spike_content(operator, rng)
                is_spike_event = True
            else:
                content = make_content(operator, rng)
        else:
            content = make_content(operator, rng)

        if realtime or is_spike_event:
            published_at = now - timedelta(seconds=rng.randint(0, 120))
        else:
            published_at = base_time + timedelta(seconds=i * (30 * 24 * 3600 / max(total, 1)))

        comment_id = f"synth-{uuid.uuid4().hex}"
        parent_id = None
        if i > 100 and rng.random() < 0.10:
            parent_id = f"synth-{uuid.uuid4().hex}"

        author_hash = hash_author(f"synthetic-author-{rng.randint(1, 500000)}")
        event = CommentEvent(
            comment_id=comment_id,
            parent_id=parent_id,
            video_id=f"synthetic-video-{rng.randint(1, 200)}",
            operator=operator,  # type: ignore[arg-type]
            author_hash=author_hash,
            content=content,
            published_at=published_at.isoformat(),
            collected_at=datetime.now(timezone.utc).isoformat(),
            script=detect_script(content),
            source="synthetic",
            is_synthetic=True,
            batch_id=batch_id,
        )
        event.validate()
        yield event.to_dict()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Generate synthetic telecom comments to Kafka.")
    p.add_argument("--rate", type=float, default=float(env("SYNTH_RATE", "500")), help="events per second")
    p.add_argument("--total", type=int, default=int(env("SYNTH_TOTAL", "1000000")), help="total events (demo: 1M, full: 10000000)")
    p.add_argument("--topic", default=env("KAFKA_TOPIC_RAW", "comments.raw"))
    p.add_argument("--batch-id", default=None)
    p.add_argument("--log-every", type=int, default=10000)
    p.add_argument("--dry-run", action="store_true", help="generate and validate only, do not publish")
    p.add_argument("--realtime", action="store_true", help="set published_at close to now")
    p.add_argument("--spike", action="store_true", help="emit a burst of negative outage comments for one operator")
    p.add_argument("--spike-operator", choices=OPERATORS, default="orange")
    p.add_argument("--spike-duration-seconds", type=int, default=120)
    p.add_argument("--spike-multiplier", type=int, default=5, help="higher = denser spike")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    batch_id = args.batch_id or f"synth-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    logger.info("synthetic generator start batch_id=%s total=%s rate=%s topic=%s dry_run=%s realtime=%s spike=%s spike_operator=%s",
                batch_id, args.total, args.rate, args.topic, args.dry_run, args.realtime, args.spike, args.spike_operator)

    producer = None if args.dry_run else make_kafka_producer()
    interval = 1.0 / max(args.rate, 1.0)
    next_t = time.perf_counter()
    sent = 0
    t0 = time.perf_counter()

    try:
        for event in generate_events(
            args.total,
            batch_id,
            realtime=args.realtime,
            spike=args.spike,
            spike_operator=args.spike_operator,
            spike_duration_seconds=args.spike_duration_seconds,
            spike_multiplier=args.spike_multiplier,
            rate=args.rate,
        ):
            if producer is not None:
                producer.send(args.topic, key=event["comment_id"], value=event)
            sent += 1

            if sent % 100 == 0:
                next_t += interval * 100
                sleep_for = next_t - time.perf_counter()
                if sleep_for > 0:
                    time.sleep(sleep_for)

            if sent % args.log_every == 0:
                elapsed = time.perf_counter() - t0
                rate_actual = sent / elapsed if elapsed > 0 else 0
                logger.info("progress sent=%s elapsed=%.1fs actual_rate=%.0f/s", sent, elapsed, rate_actual)

        if producer is not None:
            producer.flush()
    finally:
        if producer is not None:
            producer.close()

    elapsed = time.perf_counter() - t0
    actual_rate = sent / elapsed if elapsed > 0 else 0
    summary = {
        "batch_id": batch_id,
        "sent": sent,
        "elapsed_seconds": round(elapsed, 3),
        "actual_rate_per_sec": round(actual_rate, 2),
        "requested_rate_per_sec": args.rate,
        "topic": args.topic,
        "spike": args.spike,
        "spike_operator": args.spike_operator if args.spike else None,
        "realtime": args.realtime,
    }
    logger.info("done %s", summary)
    print("GENERATOR_SUMMARY " + json_dumps(summary))


if __name__ == "__main__":
    main()
