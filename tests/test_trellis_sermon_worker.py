import copy
import io
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from contextlib import redirect_stdout

import trellis_sermon_worker as w

WEEK="2026-12-06"
ITEM="bbbbbbbbbbbbbbbbbbbbbbbb"
EPISODE="1234567"
DETAILS={"title":"Fixture sermon","passage":"Luke 1:1-4","preacher":"Fixture speaker","series":"Fixture series","book":"Luke","thumbnailMode":"default","thumbnailUrl":"","vimeoId":""}
def fixture_job(**kwargs):
    return {"week":WEEK,"details":copy.deepcopy(DETAILS),"webflowId":None,"webflowSlug":None,
            "vimeoId":None,"episodeId":None,"podcastStarted":False,"websitePublished":False,**kwargs}
def fixture_video(ident="123", title="Fixture sermon", timestamp="2026-12-06T19:00:00Z"):
    return {"name":title,"uri":"/videos/"+ident,"link":"https://vimeo.com/"+ident,"created_time":timestamp}
def item(week=WEEK,slug="fixture-sermon-"+WEEK,video=None,episode=None):
    fd={"name":DETAILS["title"],"slug":slug,"sermon-date":week+"T12:00:00.000Z"}
    if video:fd["video-link"]=video
    if episode:fd["episode-id"]=episode
    return {"id":ITEM,"isArchived":False,"fieldData":fd}

class Control:
    def __init__(self):
        self.job=fixture_job();self.events=[];self.finalized=0;self.fail_finalize=False
    def claim(self):
        return copy.deepcopy(self.job)
    def report(self,event,**data):
        self.events.append((event,data))
        if event=="video":self.job["vimeoId"]=data["id"]
        if event=="draft":self.job.update(webflowId=data["id"],webflowSlug=data["slug"])
        if event=="podcast_started":
            if self.job["podcastStarted"]:raise AssertionError("Repeated podcast POST")
            self.job["podcastStarted"]=True
        if event=="podcast":self.job["episodeId"]=data["id"]
        if event=="published":self.job["websitePublished"]=True
    def assert_active(self):
        pass
    def finalize(self):
        self.finalized+=1
        if self.fail_finalize:raise w.Status("retry","archive_unavailable")

class Providers:
    def __init__(self):
        self.staged=None;self.live=None;self.uploads=0;self.drafts=0;self.publishes=0;self.downloads=0
        self.fail_publish=False;self.fail_upload=False;self.verifications=0
    def find_cms(self,week,stored):
        return copy.deepcopy(self.staged),copy.deepcopy(self.live)
    def find_video(self,title,week,explicit):
        return fixture_video(explicit or "123"),explicit or "123"
    def metadata(self,details,video,week,slug):
        return {"name":details["title"],"slug":slug,"sermon-date":week+"T12:00:00.000Z"}
    def create_draft(self,data):
        self.drafts+=1;self.staged={"id":ITEM,"fieldData":data};return copy.deepcopy(self.staged)
    def download_and_extract(self,video,directory):
        self.downloads+=1;return Path(directory)/"fixture.mp3"
    def upload_podcast(self,audio,details,week):
        self.uploads+=1
        if self.fail_upload:raise w.Status("attention","podcast_uncertain")
        return EPISODE
    def verify_episode(self,episode_id,title,week):
        self.verifications+=1
        return episode_id
    def publish(self,item_id,week,data,selected,episode):
        self.publishes+=1
        if self.fail_publish:raise w.Status("retry","provider_unavailable")
        self.staged=self.live={"id":item_id,"fieldData":data}
        return copy.deepcopy(self.live)

class WorkerTests(unittest.TestCase):
    def setUp(self):
        # Keep fixture outcomes out of both the Actions log and the job summary.
        self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": ""}))

    def test_second_runner_rejected_before_provider_access(self):
        ident = "00000000-0000-4000-8000-000000000001"
        c = w.Control("https://fixture.supabase.co/functions/v1/trellis-sermon-publisher",
                      "x"*32, ident, ident)
        response = Mock(status_code=409)
        response.json.return_value = {"ok": False, "error": "lease_unavailable"}
        factory = Mock()
        with patch.object(w.requests, "post", return_value=response) as post:
            w.run(c, factory)
        self.assertEqual(post.call_count, 1)
        self.assertEqual(post.call_args.kwargs["json"]["action"], "claim")
        factory.assert_not_called()

    def test_listing_without_file_rechecks_only_selected_video(self):
        p = object.__new__(w.Providers)
        listing = fixture_video()
        direct = {**listing, "user":{"uri":"/users/777"},
                  "files":[{"link":"https://example.test/file.mp4","type":"video/mp4"}]}
        p.api = Mock(side_effect=[{"data":[listing]}, {"uri":"/users/777"}, direct])
        video, ident = p.find_video(DETAILS["title"], WEEK, None)
        self.assertEqual(ident, "123")
        self.assertEqual(p.api.call_args.args[2], "/videos/123")
        self.assertEqual(w.download_link(video), "https://example.test/file.mp4")

    def test_waiting_for_file_then_reuses_draft_and_uploads_once(self):
        c, p = Control(), Providers()
        download = p.download_and_extract
        p.download_and_extract = Mock(side_effect=w.Status("waiting","waiting_video"))
        with tempfile.TemporaryDirectory() as td:
            summary = Path(td)/"summary"
            with patch.dict(os.environ, {"GITHUB_STEP_SUMMARY":str(summary)}):
                w.run(c, lambda _: p)
                self.assertIn("Pending automatic retry (waiting_video)", summary.read_text())
                self.assertEqual((p.drafts,p.uploads,c.finalized),(1,0,0))
                self.assertFalse(c.job["podcastStarted"])
                p.download_and_extract = download
                w.run(c, lambda _: p)
                self.assertIn("publishing completed", summary.read_text())
        self.assertEqual((p.drafts,p.uploads,p.publishes,c.finalized),(1,1,1,1))

    def test_match_only_exact_recent_recording(self):
        old=fixture_video("1",timestamp="2026-11-29T19:00:00Z")
        new=fixture_video("2")
        other=fixture_video("3","Fixture sermon livestream")
        self.assertEqual(w.choose_video([old,other,new],DETAILS["title"],WEEK)["uri"],"/videos/2")
        with self.assertRaisesRegex(w.Status,"waiting_video"):w.choose_video([old,other],DETAILS["title"],WEEK)
        with self.assertRaisesRegex(w.Status,"ambiguous_video"):w.choose_video([new,fixture_video("4")],DETAILS["title"],WEEK)

    def test_date_matching_uses_local_day(self):
        self.assertTrue(w.in_recording_window(fixture_video(timestamp="2026-12-07T05:45:00Z"),WEEK))
        self.assertFalse(w.in_recording_window(fixture_video(timestamp="2026-12-06T05:45:00Z"),WEEK))

    def test_new_end_to_end(self):
        c=Control();p=Providers()
        w.publish_job(c.claim(),c,p)
        self.assertEqual((p.drafts,p.downloads,p.uploads,p.publishes,c.finalized),(1,1,1,1,1))
        self.assertEqual([x[0] for x in c.events],["video","draft","podcast_started","podcast","published"])
        self.assertEqual(p.live["fieldData"]["episode-id"],EPISODE)

    def test_late_video_does_not_create_draft(self):
        c=Control();p=Providers()
        p.find_video=Mock(side_effect=w.Status("waiting","waiting_video"))
        with self.assertRaisesRegex(w.Status,"waiting_video"):w.publish_job(c.claim(),c,p)
        self.assertEqual((p.drafts,p.uploads),(0,0))

    def test_retry_after_spreaker_success_does_not_duplicate(self):
        c=Control();p=Providers();p.fail_publish=True
        with self.assertRaisesRegex(w.Status,"provider_unavailable"):w.publish_job(c.claim(),c,p)
        self.assertEqual(c.job["episodeId"],EPISODE)
        p.fail_publish=False;w.publish_job(c.claim(),c,p)
        self.assertEqual((p.drafts,p.uploads,p.downloads),(1,1,1))
        self.assertTrue(c.job["websitePublished"])

    def test_retry_after_website_success_only_links_archive(self):
        c=Control();p=Providers();c.fail_finalize=True
        with self.assertRaisesRegex(w.Status,"archive_unavailable"):w.publish_job(c.claim(),c,p)
        self.assertTrue(c.job["websitePublished"])
        c.fail_finalize=False;w.publish_job(c.claim(),c,p)
        self.assertEqual((p.uploads,p.publishes,c.finalized),(1,1,2))

    def test_uncertain_podcast_never_reposts_and_can_recover(self):
        c=Control();p=Providers();p.fail_upload=True
        with self.assertRaisesRegex(w.Status,"podcast_uncertain"):w.publish_job(c.claim(),c,p)
        self.assertTrue(c.job["podcastStarted"]);self.assertIsNone(c.job["episodeId"])
        p.fail_upload=False
        with self.assertRaisesRegex(w.Status,"podcast_uncertain"):w.publish_job(c.claim(),c,p)
        self.assertEqual(p.uploads,1)
        c.job["recoveryEpisodeId"]=EPISODE
        w.publish_job(c.claim(),c,p)
        self.assertEqual((p.uploads,p.verifications),(1,1))

    def test_same_week_already_published_adopts_without_modification(self):
        c=Control();p=Providers()
        p.live=p.staged=item(video="https://vimeo.com/123",episode=EPISODE)
        w.publish_job(c.claim(),c,p)
        self.assertEqual((p.uploads,p.publishes,p.drafts,c.finalized),(0,0,0,1))

    def test_different_live_recording_is_never_overwritten(self):
        c=Control();p=Providers();p.live=p.staged=item(video="https://vimeo.com/999",episode=EPISODE)
        with self.assertRaisesRegex(w.Status,"cms_conflict"):w.publish_job(c.claim(),c,p)
        self.assertEqual((p.uploads,p.publishes),(0,0))

    def test_stale_staged_id_has_previous_live_date(self):
        p=object.__new__(w.Providers)
        p.list_items=Mock(return_value=[item()])
        p.get_item=Mock(return_value=item(week="2026-11-29"))
        with self.assertRaisesRegex(w.Status,"cms_conflict"):p.find_cms(WEEK,None)

    def test_multiple_drafts_not_guessed(self):
        p=object.__new__(w.Providers)
        p.list_items=Mock(return_value=[item(),item()])
        with self.assertRaisesRegex(w.Status,"cms_conflict"):p.find_cms(WEEK,None)

    def test_webflow_videolink_objects(self):
        self.assertEqual(w.video_id({"url":"https://vimeo.com/123","metadata":{}}),"123")
        self.assertIsNone(w.video_id("https://example.test/123"))

    def test_explicit_recording_must_belong_to_vimeo_account(self):
        p=object.__new__(w.Providers)
        p.api=Mock(side_effect=[{"uri":"/users/777"},{**fixture_video(),"user":{"uri":"/users/888"}}])
        with self.assertRaisesRegex(w.Status,"ambiguous_video"):p.find_video(DETAILS["title"],WEEK,"123")

    def test_book_option_and_series_image_resolved(self):
        p=object.__new__(w.Providers)
        slugs=["name","slug","sermon-date","description","preacher-2","speaker","bible-book","series-2","thumbnail-url","video-link","episode-id","embed-code"]
        p.api=Mock(return_value={"fields":[{"slug":s,"validations":{"options":[{"name":"Luke","id":"verified-option"}]}} for s in slugs]})
        p.relation=Mock(side_effect=[{"id":"series","fieldData":{"thumbnail":{"url":"https://example.test/art.jpg"}}},{"id":"speaker"}])
        data=p.metadata({**DETAILS,"thumbnailMode":"series_thumbnail"},fixture_video(),WEEK,"slug")
        self.assertEqual(data["bible-book"],"verified-option");self.assertEqual(data["thumbnail-url"],"https://example.test/art.jpg")

    def test_spreaker_recovery_requires_show_title_and_date(self):
        p=object.__new__(w.Providers)
        p.api=Mock(return_value={"response":{"episode":{"episode_id":EPISODE,"show_id":w.SHOW,"title":DETAILS["title"],"type":"RECORDED",
             "visibility":"PUBLIC","published_at":"2026-12-06 21:00:00","description":"Luke | Fixture speaker | "+WEEK}}})
        self.assertEqual(p.verify_episode(EPISODE,DETAILS["title"],WEEK),EPISODE)
        p.api.return_value["response"]["episode"]["show_id"]="another-show"
        with self.assertRaisesRegex(w.Status,"podcast_conflict"):p.verify_episode(EPISODE,DETAILS["title"],WEEK)

    def test_audio_conversion_real_ffmpeg(self):
        with tempfile.TemporaryDirectory() as td:
            src=Path(td)/"fixture.mp4";out=Path(td)/"fixture.mp3"
            subprocess.run(["ffmpeg","-v","error","-y","-f","lavfi","-i","sine=frequency=440:duration=1","-c:a","aac",str(src)],check=True)
            w.extract_audio(src,out)
            self.assertGreater(out.stat().st_size,1000)

    def test_workflow_has_no_schedule_trigger(self):
        text=(Path(__file__).resolve().parents[1]/".github/workflows/trellis-sermon-publish.yml").read_text()
        self.assertIn("workflow_dispatch:",text);self.assertNotIn("  schedule:",text)

if __name__=="__main__":
    unittest.main()
