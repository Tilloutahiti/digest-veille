#!/usr/bin/env python3
"""Digest : récupère les nouveaux posts d'une source et les transfère sur Telegram.

À chaque passage (déclenché toutes les heures) :
  1. Récupération auprès de la source au plus une fois par heure ; les nouveaux
     posts passent par un filtre puis vont dans une file d'attente.
  2. Envoi des posts en attente (quelques-uns par passage).
  3. L'état (posts vus + file) est sauvegardé après chaque envoi.

Configuration : config.toml (réglages publics) + variable d'environnement
PRIVATE_CONFIG (ou fichier private.toml, non versionné) pour la source suivie,
le scraper et les filtres.

Variables d'environnement : APIFY_TOKEN, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID,
PRIVATE_CONFIG.

Usage :
  python digest.py                       # passage normal
  python digest.py --dry-run             # n'envoie rien, affiche les messages
  python digest.py --from-file x.json    # utilise un export local
  python digest.py --force-fetch         # ignore le délai d'1 h entre récupérations
"""
from __future__ import annotations

import argparse
import html
import json
import os
import re
import sys
import time
import tomllib
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent
CONFIG_PATH = ROOT / "config.toml"
PRIVATE_PATH = ROOT / "private.toml"
STATE_PATH = ROOT / "state" / "seen.json"
TG_LIMIT = 4096          # limite de caractères d'un message Telegram
SEEN_KEEP = 300          # nb d'IDs mémorisés par profil
NOW = datetime.now(timezone.utc)


# ───────────────────────────── utilitaires ─────────────────────────────

def log(*a):
    print(*a, file=sys.stderr, flush=True)


def first(d: dict, *keys, default=None):
    """Renvoie la première clé présente et non vide (supporte 'a.b')."""
    for k in keys:
        cur = d
        for part in k.split("."):
            if isinstance(cur, dict) and part in cur:
                cur = cur[part]
            else:
                cur = None
                break
        if cur not in (None, "", [], {}):
            return cur
    return default


def norm_profile_url(url: str) -> str:
    return url.split("?")[0].rstrip("/").lower().rsplit("/", 1)[-1]


def load_config() -> dict:
    """config.toml (public) fusionné avec la config privée (secret ou private.toml)."""
    cfg = tomllib.loads(CONFIG_PATH.read_text())
    private = os.environ.get("PRIVATE_CONFIG") or \
        (PRIVATE_PATH.read_text() if PRIVATE_PATH.exists() else "")
    for k, v in (tomllib.loads(private) if private.strip() else {}).items():
        if isinstance(v, dict) and isinstance(cfg.get(k), dict):
            cfg[k].update(v)
        else:
            cfg[k] = v
    if not cfg.get("profiles") or not cfg.get("apify", {}).get("actor"):
        sys.exit("Configuration privée manquante (secret PRIVATE_CONFIG)")
    return cfg


def redact(text: str) -> str:
    """Masque les URL dans ce qui part dans les journaux (publics)."""
    return re.sub(r"https?://\S+", "<url>", text)


# ──────────────────────────── état ─────────────────────────────────────

def load_state() -> dict:
    st = json.loads(STATE_PATH.read_text()) if STATE_PATH.exists() else {}
    st.setdefault("seen", {})
    st.setdefault("queue", [])
    st.setdefault("last_fetch", None)
    st.setdefault("budget_alert_month", None)
    return st


class StateSaver:
    def __init__(self, enabled: bool):
        self.enabled = enabled

    def __call__(self, st: dict) -> None:
        if not self.enabled:
            return
        STATE_PATH.parent.mkdir(exist_ok=True)
        for k, ids in st["seen"].items():
            st["seen"][k] = ids[-SEEN_KEEP:]
        tmp = STATE_PATH.with_suffix(".tmp")
        tmp.write_text(json.dumps(st, indent=2, ensure_ascii=False) + "\n")
        tmp.replace(STATE_PATH)


# ─────────────────────────────── Apify ─────────────────────────────────

def fetch_posts_apify(cfg: dict, token: str, n: int) -> list[dict]:
    """Lance le scraper, attend la fin, renvoie les posts.
    Si rien n'est renvoyé, affiche le statut et la fin du journal Apify (diagnostic)."""
    ap = cfg["apify"]
    payload = {
        ap.get("url_field", "targetUrls"): [p["url"].split("?")[0] for p in cfg["profiles"]],
        ap.get("max_posts_field", "maxPosts"): n,
        **ap.get("extra_input", {}),
    }
    api = "https://api.apify.com/v2"
    r = requests.post(f"{api}/acts/{ap['actor']}/runs",
                      params={"token": token, "waitForFinish": 240}, json=payload, timeout=300)
    if r.status_code >= 400:
        raise RuntimeError(f"Apify {r.status_code}: {r.text[:500]}")
    run = r.json()["data"]
    items = requests.get(f"{api}/datasets/{run['defaultDatasetId']}/items",
                         params={"token": token, "clean": "true"}, timeout=60).json()
    log(f"Apify : {len(items)} éléments reçus (maxPosts={n}, statut {run.get('status')})")
    if not items or any(isinstance(i, dict) and i.get("error") for i in items):
        try:
            txt = requests.get(f"{api}/logs/{run['id']}", params={"token": token},
                               timeout=60).text
            errs = [redact(l) for l in txt.splitlines() if re.search(r"error|not found|fail", l, re.I)]
            log("── Erreurs de la source ──\n" + "\n".join(errs[-10:] or ["(aucune)"]))
        except Exception as e:
            log("Journal Apify indisponible :", e)
    return [i for i in items if isinstance(i, dict) and not i.get("error")]


def apify_usage(token: str) -> tuple[float, float] | None:
    try:
        r = requests.get("https://api.apify.com/v2/users/me/limits",
                         params={"token": token}, timeout=30)
        d = r.json()["data"]
        return float(d["current"]["monthlyUsageUsd"]), float(d["limits"]["maxMonthlyUsageUsd"])
    except Exception as e:
        log("Conso Apify indisponible :", e)
        return None


# ───────────────────── normalisation d'un post ─────────────────────────

def extract_images(item: dict) -> list[str]:
    raw = first(item, "postImages", "images", "imageUrls", "media.images",
                "content.images", default=[])
    if isinstance(raw, (str, dict)):
        raw = [raw]
    out = []
    for x in raw or []:
        url = x if isinstance(x, str) else first(x, "url", "src", "imageUrl")
        if url and url not in out:
            out.append(url)
    single = first(item, "image", "imageUrl", "media.url")
    if isinstance(single, str) and single.startswith("http") and single not in out \
            and first(item, "media.type", "type") != "video":
        out.append(single)
    return out[:10]


def parse_date(item: dict) -> str | None:
    v = first(item, "postedAt.timestamp", "postedAt.date", "postedAt",
              "postedAtTimestamp", "postedAtISO", "publishedAt", "date",
              "createdAt", "time")
    if v is None or isinstance(v, dict):
        return None
    try:
        if isinstance(v, (int, float)) or (isinstance(v, str) and v.isdigit()):
            v = float(v)
            d = datetime.fromtimestamp(v / 1000 if v > 1e11 else v, tz=timezone.utc)
        else:
            d = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
        return d.isoformat()
    except Exception:
        return None


def normalize(item: dict) -> dict | None:
    url = first(item, "socialContent.shareUrl", "postUrl", "url", "shareUrl", "link")
    pid = first(item, "id", "urn", "postId", "activityUrn", "entityId", default=url)
    if not pid:
        return None
    text = first(item, "content", "text", "commentary", "postText",
                 "description", default="") or ""
    if isinstance(text, dict):
        text = first(text, "text", default="") or ""
    repost = first(item, "repost", "reshared", "resharedPost", "repostedPost")
    repost_text = ""
    if isinstance(repost, dict):
        repost_text = first(repost, "content", "text", "commentary", default="") or ""
        if not url:
            url = first(repost, "postUrl", "url")
    doc = first(item, "document", "postDocument", "media.document")
    return {
        "id": str(pid),
        "url": url,
        "author": first(item, "author.name", "authorName", "author.fullName", default=""),
        "author_key": norm_profile_url(first(item, "query.targetUrl", "inputUrl",
                                             "authorProfileUrl", "author.url",
                                             default="") or ""),
        "text": text.strip(),
        "is_repost": bool(repost) or bool(first(item, "isRepost", "isReshare")),
        "repost_text": repost_text.strip(),
        "images": extract_images(item),
        "document": first(doc, "title", default="Document") if isinstance(doc, dict) else None,
        "has_video": bool(first(item, "postVideo", "video", "media.video")),
        "date": parse_date(item),
    }


def match_profile(post: dict, profiles: list[dict]) -> dict | None:
    for p in profiles:
        if post["author_key"] and post["author_key"] == norm_profile_url(p["url"]):
            return p
    for p in profiles:
        if post["author"] and post["author"].lower().startswith(p["name"].lower()):
            return p
    return profiles[0] if len(profiles) == 1 else None


def date_key(post: dict) -> str:
    return post.get("date") or "0000"


# ────────────────────────── mise en forme ──────────────────────────────

def build_messages(post: dict) -> list[str]:
    e = html.escape
    # Pas de date/heure ni de lien : messages propres à transférer tels quels.
    head = "🔁 repost" if post["is_repost"] else ""

    body = post["text"]
    if post["repost_text"]:
        body = (body + "\n\n— Post partagé —\n" + post["repost_text"]).strip()

    extras = []
    if post.get("document"):
        extras.append(f"📄 Document : {e(post['document'])}")
    if post.get("has_video"):
        extras.append("🎬 Vidéo")
    footer = "\n".join(extras)

    msgs = chunk(e(body) or "<i>(post sans texte)</i>", reserve=len(head) + len(footer) + 10)
    if head:
        msgs[0] = f"{head}\n\n{msgs[0]}"
    if footer:
        if len(msgs[-1]) + len(footer) + 2 <= TG_LIMIT:
            msgs[-1] += f"\n\n{footer}"
        else:
            msgs.append(footer)
    return msgs


def chunk(text: str, reserve: int = 0) -> list[str]:
    size = TG_LIMIT - reserve - 20
    parts, cur = [], ""
    for para in text.split("\n"):
        while len(para) > size:
            if cur:
                parts.append(cur)
                cur = ""
            parts.append(para[:size])
            para = para[size:]
        if len(cur) + len(para) + 1 > size:
            parts.append(cur)
            cur = ""
        cur += para + "\n"
    if cur.strip():
        parts.append(cur)
    return [p.rstrip() for p in parts if p.strip()] or [""]


# ───────────────────────────── Telegram ────────────────────────────────

class Telegram:
    def __init__(self, token: str, chat_id: str, dry: bool, silent: bool = False):
        self.base = f"https://api.telegram.org/bot{token}"
        self.chat_id = chat_id
        self.dry = dry
        self.silent = silent  # la nuit : messages reçus sans son ni vibration

    def _post(self, method: str, data: dict, files: dict | None = None):
        for attempt in range(3):
            try:
                if self.silent:
                    data = {**data, "disable_notification": True}
                if files:
                    r = requests.post(f"{self.base}/{method}",
                                      data={"chat_id": self.chat_id, **data},
                                      files=files, timeout=120)
                else:
                    r = requests.post(f"{self.base}/{method}",
                                      json={"chat_id": self.chat_id, **data}, timeout=60)
            except requests.ConnectionError:
                time.sleep(5)
                continue
            if r.status_code == 429:
                time.sleep(r.json().get("parameters", {}).get("retry_after", 5) + 1)
                continue
            if r.ok:
                return r.json()
            raise RuntimeError(f"Telegram {method} {r.status_code}: {r.text[:300]}")
        raise RuntimeError(f"Telegram {method} : échec après plusieurs essais")

    def text(self, msg: str):
        if self.dry:
            print(f"\n──[message]──\n{msg}")
            return
        self._post("sendMessage", {"text": msg, "parse_mode": "HTML",
                                   "link_preview_options": {"is_disabled": True}})

    def images(self, urls: list[str]):
        """Télécharge les images nous-mêmes puis les envoie (plus fiable que de
        laisser Telegram aller les chercher à la source)."""
        if not urls:
            return
        if self.dry:
            print(f"──[{len(urls)} image(s)]──")
            return
        blobs = []
        for u in urls:
            try:
                r = requests.get(u, timeout=30)
                r.raise_for_status()
                blobs.append(r.content)
            except Exception as e:
                log("Image ignorée :", type(e).__name__)
        if len(blobs) == 1:
            self._post("sendPhoto", {}, files={"photo": ("img.jpg", blobs[0])})
        elif blobs:
            media = [{"type": "photo", "media": f"attach://p{i}"} for i in range(len(blobs))]
            files = {f"p{i}": (f"p{i}.jpg", b) for i, b in enumerate(blobs)}
            self._post("sendMediaGroup", {"media": json.dumps(media)}, files=files)


# ─────────────────────────────── main ──────────────────────────────────

def skip_reason(post: dict, cfg: dict) -> str | None:
    """Renvoie le motif qui fait ignorer ce post (filtres de config.toml), sinon None."""
    text = f"{post.get('text', '')}\n{post.get('repost_text', '')}"
    for pattern in cfg.get("filter", {}).get("skip_patterns", []):
        m = re.search(pattern, text, flags=re.IGNORECASE)
        if m:
            return m.group(0)
    return None


def ingest(items: list[dict], cfg: dict, state: dict) -> tuple[int, bool]:
    """Ajoute les nouveaux posts à la file. Renvoie (nb nouveaux, tous_nouveaux)."""
    profiles = cfg["profiles"]
    first_n = cfg["settings"]["first_run_send"]
    queued_ids = {p["id"] for p in state["queue"]}
    by_profile: dict[str, list[dict]] = {}
    for it in items:
        if not isinstance(it, dict) or it.get("error"):
            continue
        post = normalize(it)
        prof = match_profile(post, profiles) if post else None
        if prof:
            by_profile.setdefault(prof.get("key") or norm_profile_url(prof["url"]), []).append(post)

    total_new, all_new = 0, False
    for key, posts in by_profile.items():
        first_time = key not in state["seen"]
        seen = set(state["seen"].get(key, []))
        new = sorted((p for p in posts if p["id"] not in seen and p["id"] not in queued_ids),
                     key=date_key)
        to_queue = new[-first_n:] if first_time else new
        kept = []
        for p in to_queue:
            why = skip_reason(p, cfg)
            if why:
                log("1 post ignoré (filtre)")
            else:
                kept.append(p)
        to_queue = kept
        state["queue"].extend(to_queue)
        state["seen"].setdefault(key, []).extend(p["id"] for p in new)
        total_new += len(new)
        if not first_time and posts and len(new) == len(posts):
            all_new = True
        log(f"Source : {len(new)} nouveau(x), {len(to_queue)} mis en file"
            + (" [premier passage]" if first_time else ""))
    state["queue"].sort(key=date_key)
    return total_new, all_new


def check_breakdown(items: list, state: dict, tg: "Telegram", st: dict) -> None:
    """Si le scraper ne renvoie plus rien plusieurs heures de suite, prévient (1×/24 h)."""
    if items:
        state["empty_fetches"] = 0
        return
    state["empty_fetches"] = state.get("empty_fetches", 0) + 1
    last = state.get("breakdown_alert_at")
    recent = last and NOW - datetime.fromisoformat(last) < timedelta(hours=24)
    if state["empty_fetches"] >= st.get("breakdown_after_empty_fetches", 6) and not recent:
        tg.text("🛠 Digest : la source ne renvoie plus aucun post depuis "
                f"{state['empty_fetches']} passages. Il faut sans doute vérifier le profil "
                "ou le scraper.")
        state["breakdown_alert_at"] = NOW.isoformat()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--from-file")
    ap.add_argument("--force-fetch", action="store_true")
    ap.add_argument("--no-state", action="store_true")
    args = ap.parse_args()

    cfg = load_config()
    st = cfg["settings"]
    state = {"seen": {}, "queue": [], "last_fetch": None, "budget_alert_month": None} \
        if args.no_state else load_state()
    save = StateSaver(enabled=not (args.no_state or args.dry_run))

    hour = NOW.astimezone().hour
    q0, q1 = st["quiet_hours"]
    silent = (hour >= q0 or hour < q1) if q0 > q1 else (q0 <= hour < q1)
    tg = Telegram(os.environ.get("TELEGRAM_BOT_TOKEN", ""),
                  os.environ.get("TELEGRAM_CHAT_ID", ""), args.dry_run, silent)
    if not args.dry_run and not (tg.chat_id and os.environ.get("TELEGRAM_BOT_TOKEN")):
        sys.exit("TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID manquants")
    apify_token = os.environ.get("APIFY_TOKEN", "")

    # ── 1. Récupération (au plus 1×/heure) ──
    last = datetime.fromisoformat(state["last_fetch"]) if state["last_fetch"] else None
    gap = (NOW - last) if last else None
    due = args.from_file or args.force_fetch or gap is None \
        or gap >= timedelta(minutes=st["fetch_every_minutes"] - 5)
    if due:
        try:
            if args.from_file:
                items = json.loads(Path(args.from_file).read_text())
            else:
                if not apify_token:
                    sys.exit("APIFY_TOKEN manquant")
                # Longue absence (passages sautés) : on en prend plus d'un coup
                n = st["max_posts_per_profile"]
                if gap and gap > timedelta(hours=2):
                    n = st["max_posts_catchup"]
                items = fetch_posts_apify(cfg, apify_token, n)
                check_breakdown(items, state, tg, st)
            _, all_new = ingest(items, cfg, state)
            # Tous nouveaux → il y en a peut-être d'autres : rattrapage silencieux
            if all_new and not args.from_file:
                log("Tous les posts sont nouveaux : rattrapage plus large")
                ingest(fetch_posts_apify(cfg, apify_token, st["max_posts_catchup"]), cfg, state)
            state["last_fetch"] = NOW.isoformat()
            save(state)
        except Exception as e:
            log("Récupération échouée (on envoie quand même la file) :", redact(str(e))[:300])
    else:
        log(f"Pas de récupération (dernière il y a {int(gap.total_seconds() // 60)} min)")

    # ── 2. Envoi ──
    q = state["queue"]
    # Posts trop vieux (ex. retard accumulé) : on les abandonne plutôt que d'envoyer du réchauffé
    limit = (NOW - timedelta(hours=st["max_age_hours"])).isoformat()
    stale = [p for p in q if p.get("date") and p["date"] < limit]
    if stale:
        log(f"{len(stale)} post(s) de plus de {st['max_age_hours']} h abandonné(s)")
        q[:] = [p for p in q if p not in stale]
        save(state)
    n_send = st["max_send_per_run"]
    log(f"File : {len(q)} post(s) en attente, envoi de {min(n_send, len(q))}"
        + (" (silencieux)" if silent else ""))
    for _ in range(min(n_send, len(q))):
        post = q[0]
        try:
            for msg in build_messages(post):
                tg.text(msg)
            try:
                tg.images(post.get("images", []))
            except Exception as e:  # le texte est parti : on n'insiste pas
                log("Images non envoyées :", type(e).__name__)
            q.pop(0)
        except Exception as e:
            post["attempts"] = post.get("attempts", 0) + 1
            log(f"Envoi échoué (essai {post['attempts']}) :", redact(str(e))[:200])
            if post["attempts"] >= 3:
                log("Post abandonné après 3 essais")
                q.pop(0)
            save(state)
            break
        save(state)
        time.sleep(2)

    # ── 3. Alerte budget (1×/mois max) ──
    if due and apify_token and not args.from_file:
        usage = apify_usage(apify_token)
        month = NOW.strftime("%Y-%m")
        if usage and usage[1] > 0:
            pct = 100 * usage[0] / usage[1]
            log(f"Conso Apify : {usage[0]:.2f}$ / {usage[1]:.2f}$ ({pct:.0f} %)")
            if pct >= st["budget_alert_percent"] and state.get("budget_alert_month") != month:
                tg.text(f"💳 Crédit Apify : {pct:.0f} % utilisé ce mois-ci "
                        f"({usage[0]:.2f}$ / {usage[1]:.2f}$).")
                state["budget_alert_month"] = month
                save(state)
    return 0


if __name__ == "__main__":
    sys.exit(main())
