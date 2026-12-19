from __future__ import annotations

import argparse
import csv
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Optional

import requests
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from ingestion.common import env, hash_author, logger, upsert_comments, pg_connect
from ingestion.schemas import CommentEvent, detect_script

YT_BASE = "https://www.googleapis.com/youtube/v3"

# Seed channels (official/known). The collector resolves their uploads playlists
# and pulls recent videos. Adjust as needed.
DEFAULT_CHANNELS = {
    "maroc_telecom": [
        "https://www.youtube.com/@MarocTelecom",
    ],
    "inwi": [
        "https://www.youtube.com/@inwi",
    ],
    "orange": [
        "https://www.youtube.com/@OrangeMaroc",
    ],
}

# Fallback: explicit video IDs (use when channel resolution/quota is tight).
DEFAULT_VIDEO_IDS: Dict[str, List[str]] = {
    "maroc_telecom": [],
    "inwi": [],
    "orange": [],
}

ROOT = Path(__file__).resolve().parent.parent
POLLING_FILE = ROOT / "data" / "polling_videos.txt"
VIDEOS_CSV = ROOT / "data" / "videos.csv"


def load_curated_videos(
    operators: List[str], only_ids: Optional[set[str]] = None
) -> Optional[Dict[str, List[str]]]:
    """Load the curated polling corpus copied from Trend_Detection.

    Returns None when the corpus is absent so the channel-resolution fallback
    still works on a fresh checkout. Videos without a usable operator label are
    skipped (they cannot satisfy the canonical CommentEvent schema).
    """
    if not POLLING_FILE.exists():
        return None

    operator_by_id: Dict[str, str] = {}
    if VIDEOS_CSV.exists():
        with VIDEOS_CSV.open(encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                video_id = (row.get("video_id") or "").strip()
                operator = (row.get("operator") or "").strip()
                if video_id and operator:
                    operator_by_id[video_id] = operator
    else:
        logger.warning("missing %s; operator labels unavailable", VIDEOS_CSV.name)

    curated: Dict[str, List[str]] = {operator: [] for operator in operators}
    skipped = 0
    for line in POLLING_FILE.read_text(encoding="utf-8").splitlines():
        video_id = line.strip()
        if not video_id:
            continue
        if only_ids is not None and video_id not in only_ids:
            continue
        operator = operator_by_id.get(video_id)
        if operator in curated:
            curated[operator].append(video_id)
        else:
            skipped += 1
    if skipped:
        logger.warning("polling corpus: skipped %s video(s) without operator label", skipped)
    if not any(curated.values()):
        raise RuntimeError(
            "No curated videos with usable operator labels; "
            "check data/videos.csv and data/polling_videos.txt"
        )
    return curated


def select_poll_videos(
    curated: Optional[Dict[str, List[str]]],
    operators: List[str],
    window_days: int,
    max_videos: int,
) -> Dict[str, List[str]]:
    """Pick at most `max_videos` curated videos with recent comment activity.

    Fallback (cold start) is also capped, so a poll cycle never turns into a
    full 75-video backfill. Quota estimate is logged by run_once.
    """
    out: Dict[str, List[str]] = {operator: [] for operator in operators}
    if curated is None:
        return out

    recent: Dict[str, datetime] = {}
    try:
        with pg_connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT video_id, max(published_at) AS last_at
                    FROM comments
                    WHERE is_synthetic = false AND source = 'youtube'
                    GROUP BY video_id
                    HAVING max(published_at) >= now() - (%s * interval '1 day')
                    """,
                    (window_days,),
                )
                for video_id, last_at in cur.fetchall():
                    if last_at is None:
                        continue
                    if last_at.tzinfo is None:
                        last_at = last_at.replace(tzinfo=timezone.utc)
                    recent[video_id] = last_at.astimezone(timezone.utc)
    except Exception as exc:
        logger.warning("poll activity lookup failed: %s; using cold-start fallback", exc)
        recent = {}

    candidates = [
        (recent[video_id], operator, video_id)
        for operator in operators
        for video_id in curated.get(operator, [])
        if video_id in recent
    ]
    if candidates:
        candidates.sort(reverse=True)  # most recently active first
        selected = candidates[:max_videos]
        logger.info(
            "poll corpus: %s video(s) active in last %s days; selecting %s",
            len(candidates), window_days, len(selected),
        )
    else:
        flat = [(operator, video_id) for operator in operators for video_id in curated.get(operator, [])]
        selected = [(None, operator, video_id) for operator, video_id in flat[:max_videos]]
        logger.warning(
            "poll corpus: no video active in last %s days; cold-start fallback capped at %s",
            window_days, max_videos,
        )

    for _, operator, video_id in selected:
        out[operator].append(video_id)
    return out


class QuotaTracker:
    # https://developers.google.com/youtube/v3/determine_quota_cost
    COST = {
        "channels.list": 1,
        "playlistItems.list": 1,
        "commentThreads.list": 1,
        "comments.list": 1,
        "videos.list": 1,
    }

    def __init__(self) -> None:
        self.units = 0
        self.calls: Dict[str, int] = {}

    def charge(self, endpoint: str) -> None:
        cost = self.COST.get(endpoint, 1)
        self.units += cost
        self.calls[endpoint] = self.calls.get(endpoint, 0) + 1

    def report(self) -> str:
        parts = " ".join(f"{k}={v}" for k, v in sorted(self.calls.items()))
        return f"quota_units={self.units} calls[{parts}]"


class YouTubeClient:
    def __init__(self, api_key: str):
        self.api_key = api_key
        self.session = requests.Session()
        self.quota = QuotaTracker()

    @retry(
        reraise=True,
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        retry=retry_if_exception_type((requests.RequestException, RuntimeError)),
    )
    def _get(self, path: str, params: dict) -> dict:
        endpoint = f"{path}.list"
        params = {**params, "key": self.api_key}
        resp = self.session.get(f"{YT_BASE}/{path}", params=params, timeout=30)
        self.quota.charge(endpoint)
        if resp.status_code == 403:
            detail = resp.text[:500]
            raise RuntimeError(f"YouTube API 403 (quota/permission?): {detail}")
        if resp.status_code >= 500:
            raise RuntimeError(f"YouTube API {resp.status_code}: {resp.text[:300]}")
        resp.raise_for_status()
        return resp.json()

    def resolve_channel_uploads_playlist(self, channel_handle_or_url: str) -> Optional[str]:
        handle = channel_handle_or_url.rstrip("/").split("/")[-1]
        if not handle.startswith("@"):
            handle = "@" + handle
        data = self._get("channels", {"part": "contentDetails", "forHandle": handle, "maxResults": 1})
        items = data.get("items", [])
        if not items:
            logger.warning("No channel found for handle %s", handle)
            return None
        return items[0]["contentDetails"]["relatedPlaylists"]["uploads"]

    def list_playlist_video_ids(self, playlist_id: str, max_videos: int) -> List[str]:
        video_ids: List[str] = []
        page_token = None
        while len(video_ids) < max_videos:
            params = {"part": "contentDetails", "playlistId": playlist_id, "maxResults": min(50, max_videos - len(video_ids))}
            if page_token:
                params["pageToken"] = page_token
            data = self._get("playlistItems", params)
            for item in data.get("items", []):
                vid = item["contentDetails"]["videoId"]
                video_ids.append(vid)
            page_token = data.get("nextPageToken")
            if not page_token:
                break
        return video_ids

    def iter_comment_threads(self, video_id: str) -> Iterable[dict]:
        page_token = None
        while True:
            params = {
                "part": "snippet,replies",
                "videoId": video_id,
                "maxResults": 100,
                "textFormat": "plainText",
                "order": "time",
            }
            if page_token:
                params["pageToken"] = page_token
            try:
                data = self._get("commentThreads", params)
            except requests.HTTPError as e:
                status = e.response.status_code if e.response is not None else None
                logger.warning("commentThreads failed for video %s (status=%s): %s", video_id, status, e)
                return
            except RuntimeError as e:
                logger.warning("commentThreads skipped for video %s: %s", video_id, e)
                return
            for item in data.get("items", []):
                yield item
            page_token = data.get("nextPageToken")
            if not page_token:
                break

    def iter_replies(self, parent_id: str) -> Iterable[dict]:
        page_token = None
        while True:
            params = {"part": "snippet", "parentId": parent_id, "maxResults": 100, "textFormat": "plainText"}
            if page_token:
                params["pageToken"] = page_token
            try:
                data = self._get("comments", params)
            except Exception as e:
                logger.warning("replies fetch failed for parent %s: %s", parent_id, e)
                return
            for item in data.get("items", []):
                yield item
            page_token = data.get("nextPageToken")
            if not page_token:
                break


def to_event(snippet: dict, *, comment_id: str, parent_id: Optional[str], video_id: str, operator: str, batch_id: str) -> dict:
    author_channel_id = (snippet.get("authorChannelId") or {}).get("value")
    published = snippet.get("publishedAt") or snippet.get("updatedAt")
    published_at = datetime.fromisoformat(published.replace("Z", "+00:00")).astimezone(timezone.utc).isoformat()
    content = (snippet.get("textDisplay") or snippet.get("textOriginal") or "").strip()
    event = CommentEvent(
        comment_id=comment_id,
        parent_id=parent_id,
        video_id=video_id,
        operator=operator,  # type: ignore[arg-type]
        author_hash=hash_author(author_channel_id),
        content=content,
        published_at=published_at,
        collected_at=datetime.now(timezone.utc).isoformat(),
        script=detect_script(content),
        source="youtube",
        is_synthetic=False,
        batch_id=batch_id,
    )
    event.validate()
    return event.to_dict()


def get_video_watermark(video_id: str) -> Optional[datetime]:
    """Max published_at already stored for this video (incremental poll watermark)."""
    with pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT max(published_at) FROM comments WHERE video_id = %s", (video_id,))
            row = cur.fetchone()
    if not row or row[0] is None:
        return None
    val = row[0]
    if val.tzinfo is None:
        val = val.replace(tzinfo=timezone.utc)
    return val.astimezone(timezone.utc)


def get_known_comment_ids(comment_ids: List[str]) -> set[str]:
    if not comment_ids:
        return set()
    with pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT comment_id FROM comments WHERE comment_id = ANY(%s)", (comment_ids,))
            return {r[0] for r in cur.fetchall()}


def collect_for_video(client: YouTubeClient, video_id: str, operator: str, batch_id: str, *, incremental: bool) -> tuple[List[dict], bool]:
    """Return (rows, stopped_early). In incremental mode, stop paging when we hit
    comments at/before the stored watermark AND the comment is already known."""
    watermark = get_video_watermark(video_id) if incremental else None
    rows: List[dict] = []
    stopped_early = False

    for thread in client.iter_comment_threads(video_id):
        top = thread["snippet"]["topLevelComment"]
        top_id = top["id"]
        top_snippet = top["snippet"]
        top_published = datetime.fromisoformat(top_snippet["publishedAt"].replace("Z", "+00:00")).astimezone(timezone.utc)

        if incremental and watermark is not None and top_published <= watermark:
            # We are at/behind the watermark. Check if this exact comment is known; if so,
            # we can stop paging (comments are ordered by time desc).
            known = get_known_comment_ids([top_id])
            if top_id in known:
                logger.info("video=%s hit watermark (%s) at known comment %s; stopping early", video_id, watermark.isoformat(), top_id)
                stopped_early = True
                break

        try:
            rows.append(to_event(top_snippet, comment_id=top_id, parent_id=None, video_id=video_id, operator=operator, batch_id=batch_id))
        except Exception as e:
            logger.warning("skip top comment %s: %s", top_id, e)

        total_reply_count = thread["snippet"].get("totalReplyCount", 0)
        replies_inline = (thread.get("replies") or {}).get("comments", [])
        seen_reply_ids = set()
        for reply in replies_inline:
            rid = reply["id"]
            seen_reply_ids.add(rid)
            try:
                rows.append(to_event(reply["snippet"], comment_id=rid, parent_id=top_id, video_id=video_id, operator=operator, batch_id=batch_id))
            except Exception as e:
                logger.warning("skip reply %s: %s", rid, e)
        if total_reply_count > len(replies_inline):
            for reply in client.iter_replies(top_id):
                rid = reply["id"]
                if rid in seen_reply_ids:
                    continue
                try:
                    rows.append(to_event(reply["snippet"], comment_id=rid, parent_id=top_id, video_id=video_id, operator=operator, batch_id=batch_id))
                except Exception as e:
                    logger.warning("skip reply %s: %s", rid, e)
    return rows, stopped_early


def resolve_videos(client: YouTubeClient, operator: str, max_videos_per_operator: int) -> List[str]:
    explicit = [v for v in DEFAULT_VIDEO_IDS.get(operator, []) if v]
    if explicit:
        return explicit[:max_videos_per_operator]
    video_ids: List[str] = []
    for ch in DEFAULT_CHANNELS.get(operator, []):
        playlist_id = client.resolve_channel_uploads_playlist(ch)
        if not playlist_id:
            continue
        video_ids.extend(client.list_playlist_video_ids(playlist_id, max_videos_per_operator - len(video_ids)))
        if len(video_ids) >= max_videos_per_operator:
            break
    seen = set()
    out = []
    for vid in video_ids:
        if vid not in seen:
            seen.add(vid)
            out.append(vid)
    return out[:max_videos_per_operator]


def run_once(
    client: YouTubeClient,
    max_videos_per_operator: int,
    operators: List[str],
    *,
    mode: str,
    only_ids: Optional[set[str]] = None,
    poll_window_days: int = 90,
    poll_max_videos: int = 20,
) -> dict:
    batch_id = f"{mode}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    incremental = mode == "poll"
    total_attempted = 0
    total_changed = 0
    total_videos = 0
    total_stopped_early = 0
    curated = load_curated_videos(operators, only_ids)
    poll_selection = None
    if incremental:
        poll_selection = select_poll_videos(curated, operators, poll_window_days, poll_max_videos)
        estimate = sum(len(v) for v in poll_selection.values())
        logger.info("quota_estimate_units=%s (commentThreads.list only; replies extra)", estimate)
    for operator in operators:
        if curated is not None:
            if incremental:
                videos = poll_selection.get(operator, [])  # type: ignore[union-attr]
            else:
                videos = curated.get(operator, [])[:max_videos_per_operator]
        else:
            videos = resolve_videos(client, operator, max_videos_per_operator)
        source = "corpus" if curated is not None else "channels"
        logger.info("operator=%s videos=%s source=%s", operator, len(videos), source)
        for vid in videos:
            total_videos += 1
            rows, stopped_early = collect_for_video(client, vid, operator, batch_id, incremental=incremental)
            attempted, changed = upsert_comments(rows)
            total_attempted += attempted
            total_changed += changed
            total_stopped_early += 1 if stopped_early else 0
            logger.info("video=%s operator=%s fetched=%s attempted=%s changed=%s stopped_early=%s %s",
                        vid, operator, len(rows), attempted, changed, stopped_early, client.quota.report())
            time.sleep(0.2)
    summary = {
        "batch_id": batch_id,
        "mode": mode,
        "videos": total_videos,
        "attempted_rows": total_attempted,
        "changed_rows": total_changed,
        "stopped_early_videos": total_stopped_early,
        "quota": client.quota.report(),
    }
    logger.info("run done %s", summary)
    return summary


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Collect YouTube comments into Postgres (source for CDC).")
    p.add_argument("--mode", choices=["backfill", "poll"], default="backfill")
    p.add_argument("--interval-minutes", type=int, default=15)
    p.add_argument("--max-videos-per-operator", type=int, default=20, help="20 x 3 operators = 60 videos")
    p.add_argument("--operators", default="maroc_telecom,inwi,orange")
    p.add_argument(
        "--video-ids",
        default="",
        help="Comma-separated video IDs to poll from the curated corpus (test/demo use)",
    )
    p.add_argument("--poll-window-days", type=int, default=90, help="Poll only videos with a comment this recent")
    p.add_argument("--poll-max-videos", type=int, default=20, help="Hard cap per 15-minute poll cycle (cold start included)")
    p.add_argument("--once", action="store_true", help="Run one iteration even in poll mode")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    api_key = env("YOUTUBE_API_KEY", required=True)
    operators = [o.strip() for o in args.operators.split(",") if o.strip()]
    only_ids = {v.strip() for v in args.video_ids.split(",") if v.strip()} or None
    poll_kwargs = {
        "poll_window_days": args.poll_window_days,
        "poll_max_videos": args.poll_max_videos,
    }
    if args.mode == "backfill" or args.once:
        client = YouTubeClient(api_key)
        run_once(client, args.max_videos_per_operator, operators, mode=args.mode, only_ids=only_ids, **poll_kwargs)
        return

    logger.info("poll mode: every %s minutes (Ctrl+C to stop)", args.interval_minutes)
    while True:
        client = YouTubeClient(api_key)  # fresh quota counters per iteration
        try:
            run_once(client, args.max_videos_per_operator, operators, mode="poll", only_ids=only_ids, **poll_kwargs)
        except Exception as e:
            logger.exception("poll iteration failed: %s", e)
        time.sleep(args.interval_minutes * 60)


if __name__ == "__main__":
    main()
