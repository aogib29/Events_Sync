"""Dispatch-only Trellis sermon media worker. No Google Sheet or schedule.

The private Trellis queue grants an exact-week lease and remembers provider
receipts. On uncertain non-idempotent podcast creation, stop rather than upload
again. No credentials, signed download links, or provider response bodies are
printed in the public repository's Actions logs.
"""
from __future__ import annotations

import os
import re
import subprocess
import tempfile
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse
from zoneinfo import ZoneInfo
import requests

SERMONS = "6671ed65cb61325256e73270"
SPEAKERS = "69a336f18b2f1d8207f72087"
SERIES = "6671ee53d920cd99f7d8463f"
SHOW = "2817602"
CHICAGO = ZoneInfo("America/Chicago")


class Status(Exception):
    def __init__(self, event, reason):
        self.event, self.reason = event, reason
        super().__init__(reason)


class LeaseLost(Exception):
    pass


def attention(reason):
    raise Status("attention", reason)


def normalized(value):
    return re.sub(r"[^a-z0-9]", "", str(value or "").lower())


def slugify(value, week):
    part = re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")[:188].rstrip("-") or "sermon"
    return f"{part}-{week}"


def safe_https(value):
    if not isinstance(value, str):
        return False
    try:
        u = urlparse(value)
        return u.scheme == "https" and bool(u.hostname) and not u.username and not u.password
    except ValueError:
        return False


def numeric_id(value):
    s = str(value or "")
    return s if re.fullmatch(r"[0-9]{1,18}", s) else None


def fields(item):
    return (item or {}).get("fieldData") or {}


def item_day(item):
    return str(fields(item).get("sermon-date") or "")[:10]


def video_id(value):
    if isinstance(value, dict):
        # Webflow VideoLink fields can be returned as a URL plus provider metadata.
        for k in ("url", "link", "videoUrl"):
            matched = video_id(value.get(k))
            if matched:
                return matched
        return None
    if not isinstance(value, str):
        return None
    try:
        u = urlparse(value)
        if u.scheme == "https" and u.hostname in ("vimeo.com", "www.vimeo.com", "player.vimeo.com"):
            m = re.fullmatch(r"/(?:video/)?([0-9]{1,18})(?:/[a-zA-Z0-9]+)?/?", u.path)
            return m.group(1) if m else None
    except ValueError:
        pass
    return None


def local_day(value):
    if not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return dt.astimezone(CHICAGO).date() if dt.tzinfo else None
    except ValueError:
        return None


def in_recording_window(video, week):
    start = date.fromisoformat(week)
    dates = [local_day(video.get("created_time")), local_day(video.get("release_time"))]
    return any(d is not None and start <= d < start + timedelta(days=2) for d in dates)


def choose_video(videos, title, week):
    exact = [v for v in videos if normalized(v.get("name")) == normalized(title) and in_recording_window(v, week)]
    if not exact:
        raise Status("waiting", "waiting_video")
    if len(exact) != 1:
        attention("ambiguous_video")
    return exact[0]


def download_link(video):
    options = []
    for source in (video.get("download"), video.get("files")):
        if isinstance(source, dict):
            source = [i for v in source.values() for i in (v if isinstance(v, list) else [v])]
        for row in source or []:
            if not isinstance(row, dict):
                continue
            link = row.get("link")
            kind = str(row.get("type") or "").lower()
            if safe_https(link) and kind in ("", "video/mp4"):
                size = row.get("size")
                options.append((size if isinstance(size, (int, float)) and size > 0 else float("inf"), link))
    if not options:
        raise Status("waiting", "waiting_video")
    return min(options, key=lambda x: x[0])[1]


def extract_audio(source, destination):
    # Fixed arguments; ffmpeg reads a local media file only.
    try:
        subprocess.run(["ffmpeg", "-nostdin", "-v", "error", "-y", "-i", str(source),
                        "-vn", "-acodec", "libmp3lame", "-ac", "2", "-ab", "192k",
                        "-ar", "44100", str(destination)], check=True, timeout=1200,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError):
        raise Status("retry", "media_failed") from None
    if not destination.is_file() or destination.stat().st_size == 0:
        raise Status("retry", "media_failed")


class Control:
    def __init__(self, url, token, plan_id, attempt_id):
        host = urlparse(url).hostname if safe_https(url) else None
        if not host or not host.endswith(".supabase.co") or not url.rstrip("/").endswith("/functions/v1/trellis-sermon-publisher"):
            attention("invalid_configuration")
        self.url = url
        self.token = token
        self.ids = {"planId": str(uuid.UUID(plan_id)), "attemptId": str(uuid.UUID(attempt_id))}
        if len(token) < 32:
            attention("invalid_configuration")

    def call(self, action, **kwargs):
        try:
            r = requests.post(self.url, json={"action": action, **self.ids, **kwargs},
                              headers={"Authorization": f"Bearer {self.token}"}, timeout=(10, 55), allow_redirects=False)
            body = r.json()
        except (requests.RequestException, ValueError):
            if action == "finalize":
                raise Status("retry", "archive_unavailable") from None
            raise LeaseLost() from None
        if r.status_code == 409 and action == "claim":
            return None
        if not r.ok or not body.get("ok"):
            if action == "finalize":
                raise Status("attention" if body.get("error") == "archive_conflict" else "retry",
                             "archive_conflict" if body.get("error") == "archive_conflict" else "archive_unavailable")
            # Checkpoint rejection is a real conflict or an expired lease. No
            # subsequent external write is allowed after it.
            raise LeaseLost()
        return body.get("job") if action != "finalize" else True

    def claim(self):
        return self.call("claim")

    def report(self, event, **data):
        return self.call("report", event=event, data=data)

    def assert_active(self):
        self.report("assert")

    def finalize(self):
        self.call("finalize")


class Providers:
    def __init__(self, control):
        self.control = control
        self.tokens = {k: os.environ.get(v, "") for k, v in {
            "vimeo":"VIMEO_ACCESS_TOKEN", "webflow":"WEBFLOW_TOKEN", "spreaker":"SPREAKER_ACCESS_TOKEN"}.items()}
        if not all(self.tokens.values()):
            attention("invalid_configuration")
        self.session = requests.Session()

    def api(self, provider, method, path, *, params=None, payload=None, files=None, allow_missing=False):
        bases = {"vimeo":"https://api.vimeo.com", "webflow":"https://api.webflow.com/v2",
                 "spreaker":"https://api.spreaker.com/v2"}
        headers = {"Authorization":f"Bearer {self.tokens[provider]}", "Accept":"application/json"}
        if provider == "webflow":
            headers["accept-version"] = "2.0.0"
        if method != "GET":
            self.control.assert_active()
        try:
            r = self.session.request(method, bases[provider]+path, params=params, json=payload, files=files,
                                     headers=headers, timeout=(10, 240 if files else 40), allow_redirects=False)
            if allow_missing and r.status_code == 404:
                return None
            if not 200 <= r.status_code < 300:
                if method != "GET" and provider == "spreaker":
                    attention("podcast_uncertain")
                if r.status_code in (401,403):
                    attention("invalid_configuration")
                if r.status_code in (400, 409, 422):
                    attention("metadata_conflict" if provider == "webflow" else "provider_unavailable")
                raise Status("retry", "provider_unavailable")
            return r.json()
        except (requests.RequestException, ValueError):
            if method != "GET" and provider == "spreaker":
                attention("podcast_uncertain")
            raise Status("retry", "provider_unavailable") from None

    def find_video(self, title, week, explicit):
        common = "uri,link,name,created_time,release_time,user.uri,pictures,download,files"
        if explicit:
            me = self.api("vimeo","GET","/me",params={"fields":"uri"})
            v = self.api("vimeo","GET",f"/videos/{explicit}",params={"fields":common},allow_missing=True)
            if not v:
                raise Status("waiting","waiting_video")
            if not me.get("uri") or v.get("user",{}).get("uri") != me.get("uri"):
                attention("ambiguous_video")
        else:
            data = self.api("vimeo","GET","/me/videos",params={"sort":"date","direction":"desc","per_page":50,"fields":common})
            v = choose_video(data.get("data", []), title, week)
        uri = str(v.get("uri") or "")
        match = re.fullmatch(r"/videos/([0-9]{1,18})",uri)
        if not match or video_id(v.get("link")) != match.group(1):
            attention("ambiguous_video")
        if explicit and match.group(1) != explicit:
            attention("ambiguous_video")
        if not explicit:
            # A listing can match the title before it carries a usable file.
            # Recheck just this recording once, with the normal ownership guard.
            try:
                download_link(v)
            except Status as exc:
                if exc.reason != "waiting_video":
                    raise
                return self.find_video(title, week, match.group(1))
        return v, match.group(1)

    def list_items(self, collection):
        offset = 0
        for _ in range(100):
            result = self.api("webflow","GET",f"/collections/{collection}/items",params={"limit":100,"offset":offset})
            items = result.get("items")
            if not isinstance(items,list):
                raise Status("retry","provider_unavailable")
            yield from items
            if len(items)<100:
                return
            offset += len(items)
        attention("cms_conflict")

    def get_item(self, collection, ident, live=False):
        if not re.fullmatch(r"[a-f0-9]{24}", str(ident)):
            attention("cms_conflict")
        return self.api("webflow","GET",f"/collections/{collection}/items/{ident}"+("/live" if live else ""),allow_missing=True)

    def find_cms(self, week, stored_id):
        if stored_id:
            item = self.get_item(SERMONS, stored_id)
            if not item or item_day(item) != week:
                attention("cms_conflict")
        else:
            matches = [item for item in self.list_items(SERMONS) if item_day(item)==week]
            if len(matches)>1:
                attention("cms_conflict")
            item = matches[0] if matches else None
        if not item:
            return None, None
        if item.get("isArchived") or not item.get("id"):
            attention("cms_conflict")
        live = self.get_item(SERMONS,item["id"],live=True)
        # Stored or staged dates alone are NOT enough: a reused Friday ID
        # might still represent the previous Sunday in the live collection.
        if live and (live.get("isArchived") or item_day(live)!=week):
            attention("cms_conflict")
        if not live and item.get("lastPublished"):
            attention("cms_conflict")
        return item, live

    def relation(self, collection, name, create=False):
        if not name:
            return None
        exact = [i for i in self.list_items(collection) if normalized(fields(i).get("name"))==normalized(name)]
        if len(exact)>1 or (exact and exact[0].get("isArchived")):
            attention("metadata_conflict")
        if exact:
            live = self.get_item(collection,exact[0]["id"],True)
            if not live:
                attention("metadata_conflict")
            return live
        if not create:
            attention("metadata_conflict")
        slug = re.sub(r"[^a-z0-9]+","-",name.lower()).strip("-")
        if not slug:
            attention("metadata_conflict")
        item = self.api("webflow","POST",f"/collections/{collection}/items/live",
                        payload={"fieldData":{"name":name,"slug":slug},"isDraft":False,"isArchived":False})
        if not item.get("id"):
            raise Status("retry","provider_unavailable")
        return item

    def metadata(self, details, video, week, slug):
        schema = self.api("webflow","GET",f"/collections/{SERMONS}")
        by_slug = {f.get("slug"): f for f in schema.get("fields", [])}
        required = {"name","slug","sermon-date","description","preacher-2","speaker","bible-book","series-2","thumbnail-url","video-link","episode-id","embed-code"}
        if not required.issubset(by_slug):
            attention("metadata_conflict")
        book = by_slug["bible-book"]
        opts = book.get("validations",{}).get("options") or book.get("options") or []
        option = [o for o in opts if normalized(o.get("name"))==normalized(details["book"])]
        if len(option)!=1 or not option[0].get("id"):
            attention("metadata_conflict")
        series = self.relation(SERIES,details.get("series",""))
        speaker = self.relation(SPEAKERS,details["preacher"],create=True)
        thumb = ""
        mode=details.get("thumbnailMode","default")
        if mode=="custom_url":
            thumb=details.get("thumbnailUrl","")
        elif mode=="series_thumbnail":
            raw=fields(series).get("thumbnail") or fields(series).get("thumbnail-url")
            thumb=raw.get("url") if isinstance(raw,dict) else raw
        elif mode=="auto_vimeo":
            pics=(video.get("pictures") or {}).get("sizes") or []
            thumb=pics[-1].get("link") if pics else ""
        if mode!="default" and not safe_https(thumb):
            attention("metadata_conflict")
        result={"name":details["title"],"slug":slug,"sermon-date":week+"T12:00:00.000Z",
                "description":details["passage"],"preacher-2":details["preacher"],
                "speaker":speaker["id"],"bible-book":option[0]["id"]}
        if series:
            result["series-2"]=series["id"]
        if thumb:
            result["thumbnail-url"]=thumb
        return result

    def create_draft(self, data):
        item=self.api("webflow","POST",f"/collections/{SERMONS}/items",
                      payload={"fieldData":data,"isDraft":True,"isArchived":False})
        if not item.get("id"):
            raise Status("retry","provider_unavailable")
        return item

    def verify_episode(self, episode_id, title, week):
        response=self.api("spreaker","GET",f"/episodes/{episode_id}",allow_missing=True)
        raw=(response or {}).get("response") or {}
        ep=raw.get("episode") or raw
        # Recovery is exceptional: do not infer a match from a title alone.
        if numeric_id(ep.get("episode_id"))!=episode_id or normalized(ep.get("title"))!=normalized(title):
            attention("podcast_conflict")
        sid = ep.get("show_id") or (ep.get("show") or {}).get("show_id")
        stamped = str(ep.get("description") or "").rstrip().endswith("| "+week)
        date_value = ep.get("published_at") or ep.get("created_at") or ""
        ep_day = local_day(date_value)
        if ep_day is None:
            try:
                ep_day = date.fromisoformat(str(date_value)[:10])
            except ValueError:
                ep_day = None
        start = date.fromisoformat(week)
        if str(sid)!=SHOW or (not stamped and (not ep_day or not start<=ep_day<start+timedelta(days=2))):
            attention("podcast_conflict")
        if ep.get("type") not in (None,"RECORDED") or ep.get("visibility") not in (None,"PUBLIC"):
            attention("podcast_conflict")
        return episode_id

    def download_and_extract(self, video, directory):
        link=download_link(video)
        source=Path(directory)/"sermon.mp4";destination=Path(directory)/"sermon.mp3"
        # Signed media URLs are server-provided; no provider Authorization
        # header is forwarded, and redirect protocols are HTTPS only.
        try:
            subprocess.run(["curl","--fail","--silent","--location","--proto","=https",
                            "--proto-redir","=https","--max-redirs","5","--max-time","900",
                            "--max-filesize","4294967296","--output",str(source),link],
                           timeout=930,check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        except (OSError,subprocess.SubprocessError):
            raise Status("retry","media_failed") from None
        extract_audio(source,destination)
        return destination

    def upload_podcast(self, audio, details, week):
        # Caller has already durably recorded the intent. No automatic POST retry.
        try:
            with open(audio,"rb") as fp:
                data=self.api("spreaker","POST",f"/shows/{SHOW}/episodes",
                    files={"media_file":fp,"title":(None,details["title"]),
                           "description":(None,f"{details['passage']} | {details['preacher']} | {week}")})
            ep=numeric_id((data.get("response") or {}).get("episode",{}).get("episode_id"))
            if not ep:
                attention("podcast_uncertain")
            return ep
        except OSError:
            attention("podcast_uncertain")

    def publish(self, item_id, week, data, selected_video, episode_id):
        current,live=self.find_cms(week,item_id)
        if not current:
            attention("cms_conflict")
        for record in (current,live):
            if not record:
                continue
            existing_video=fields(record).get("video-link")
            existing_episode=numeric_id(fields(record).get("episode-id"))
            if (existing_video and video_id(existing_video)!=selected_video) or (existing_episode and existing_episode!=episode_id):
                attention("cms_conflict")
        self.api("webflow","PATCH",f"/collections/{SERMONS}/items/{item_id}",
                 payload={"fieldData":data,"isDraft":True,"isArchived":False})
        result=self.api("webflow","POST",f"/collections/{SERMONS}/items/publish",payload={"itemIds":[item_id]})
        if result.get("errors") or item_id not in (result.get("publishedItemIds") or []):
            raise Status("retry","provider_unavailable")
        return self.get_item(SERMONS,item_id,True)


def check_live(item, week, title, slug, selected_video, episode):
    if not item or item.get("isArchived") or item_day(item)!=week:
        return False
    f=fields(item)
    return (normalized(f.get("name"))==normalized(title) and f.get("slug")==slug
            and video_id(f.get("video-link"))==selected_video and numeric_id(f.get("episode-id"))==episode)


def publish_job(job, control, providers):
    details=job["details"];week=job["week"]
    stored=job.get("webflowId")
    item,live=providers.find_cms(week,stored)
    if job.get("websitePublished"):
        if not item or not check_live(live,week,details["title"],job["webflowSlug"],job["vimeoId"],job["episodeId"]):
            attention("cms_conflict")
        control.finalize()
        return
    explicit=job.get("vimeoId") or details.get("vimeoId") or None
    video,selected=providers.find_video(details["title"],week,explicit)
    control.report("video",id=selected)

    # A completed podcast/website belonging to this date can be reused.
    # Never replace different published media or a historical sermon.
    episode=job.get("episodeId")
    for record in (live,item):
        if not record:
            continue
        f=fields(record)
        previous_episode=numeric_id(f.get("episode-id"))
        previous_video=f.get("video-link")
        if (previous_video and video_id(previous_video)!=selected) or (previous_episode and not previous_video):
            attention("cms_conflict")
        if live is record and normalized(f.get("name"))!=normalized(details["title"]):
            attention("cms_conflict")
        if previous_episode:
            if episode and previous_episode!=episode:
                attention("podcast_conflict")
            episode=previous_episode

    base=None
    if item:
        item_id=item["id"];slug=fields(item).get("slug")
        # DB checks that this source ID is not associated with an older sermon
        # before making any changes to the existing staged item.
        control.report("draft",id=item_id,slug=slug)
    else:
        slug=slugify(details["title"],week)
        base=providers.metadata(details,video,week,slug)
        item=providers.create_draft(base)
        item_id=item["id"]
        if item_day(item)!=week or fields(item).get("slug")!=slug:
            attention("cms_conflict")
        control.report("draft",id=item_id,slug=slug)

    if episode:
        # Live verified same-week media is authoritative; a checkpoint is
        # already authoritative. A staged-only episode must be verified.
        if episode!=job.get("episodeId") and not (live and check_live(live,week,details["title"],slug,selected,episode)):
            providers.verify_episode(episode,details["title"],week)
        control.report("podcast",id=episode)
    elif job.get("podcastStarted"):
        recover=job.get("recoveryEpisodeId")
        if not recover:
            attention("podcast_uncertain")
        episode=providers.verify_episode(recover,details["title"],week)
        control.report("podcast",id=episode)
    else:
        # Validate CMS metadata and media before committing to the podcast.
        if base is None:
            base=providers.metadata(details,video,week,slug)
        with tempfile.TemporaryDirectory(prefix="trellis-sermon-") as directory:
            audio=providers.download_and_extract(video,directory)
            control.report("podcast_started")
            episode=providers.upload_podcast(audio,details,week)
            # Checkpoint immediately after the upload response, before any
            # additional provider calls. The database never repeats an uncertain POST.
            control.report("podcast",id=episode)

    if not check_live(live,week,details["title"],slug,selected,episode):
        if base is None:
            base=providers.metadata(details,video,week,slug)
        base.update({"video-link":video["link"],"episode-id":episode,
                     "embed-code":f"https://www.spreaker.com/episode/{re.sub(r'[^a-z0-9]+','-',details['title'].lower()).strip('-')}--{episode}"})
        live=providers.publish(item_id,week,base,selected,episode)
    if not check_live(live,week,details["title"],slug,selected,episode):
        raise Status("retry","provider_unavailable")
    control.report("published")
    control.finalize()


def outcome(message):
    # Only fixed status text and internal reason codes belong in Actions.
    print(message)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        try:
            with open(summary, "a", encoding="utf-8") as stream:
                print(message, file=stream)
        except OSError:
            pass  # Logging must never change the queue state.


def run(control, provider_factory=Providers):
    job=control.claim()
    if not job:
        outcome("Attempt already claimed or expired. No provider calls made by this runner.")
        return
    try:
        publish_job(job,control,provider_factory(control))
        outcome("Sermon publishing completed. Website, podcast and archive confirmed.")
    except Status as e:
        control.report(e.event,reason=e.reason)
        state = "Needs review" if e.event == "attention" else "Pending automatic retry"
        outcome(f"{state} ({e.reason}).")
        if e.event=="attention":
            raise SystemExit(1) from None
    except LeaseLost:
        print("Publication lease ended or checkpoint was rejected. No subsequent provider writes.")
        raise
    except Exception:
        # Keep provider responses and URLs out of logs. If a podcast POST was
        # attempted, the queue turns this into attention instead of re-upload.
        control.report("retry",reason="provider_unavailable")
        outcome("Publishing incomplete. Check the saved Trellis status before retrying.")


if __name__=="__main__":
    try:
        runner=Control(os.environ.get("TRELLIS_SERMON_WORKER_URL",""),
                       os.environ.get("TRELLIS_SERMON_WORKER_TOKEN",""),
                       os.environ.get("TRELLIS_SERMON_PLAN_ID",""),
                       os.environ.get("TRELLIS_SERMON_ATTEMPT_ID",""))
        run(runner)
    except (LeaseLost,Status,ValueError):
        print("Worker could not acquire or retain the authorized publishing lease.")
        raise SystemExit(1) from None
