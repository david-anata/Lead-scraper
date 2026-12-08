from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest import mock

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from sales_support_agent.models.database import Base
from sales_support_agent.models.content import ContentPublication, ContentPerformanceObservation
from sales_support_agent.services import content_performance as review
from sales_support_agent.services.content_intelligence import record_performance_observation
from sales_support_agent.services import website_ops_autonomy as ga4

NOW = datetime(2026, 12, 6, 12, tzinfo=timezone.utc)


@pytest.fixture
def db():
    engine = create_engine('sqlite:///:memory:')
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    engine.dispose()


def publication(db, key, days_old=2, channel='linkedin_company'):
    row = ContentPublication(id=key, run_id='run-'+key, channel=channel, destination='test',
        content_fingerprint=key, status='delivered', published_at=NOW-timedelta(days=days_old),
        public_url='https://example.com/'+key)
    db.add(row); db.commit()
    return row


def observation(db, pub, metrics, days=30, observed=NOW, available='available'):
    start,end=review.review_window(days,NOW)
    row=ContentPerformanceObservation(id=f'{pub.id}-{days}-{observed.isoformat()}',publication_id=pub.id,
        platform=pub.channel,window_started_at=start.astimezone(timezone.utc),window_ended_at=end.astimezone(timezone.utc),metrics_json=metrics,
        observed_at=observed,data_availability=available)
    db.add(row);db.commit()
    return row


def data(db,days=30):
    return review.content_performance_data(db,SimpleNamespace(),days=days,now=NOW)


def test_empty_channels_have_unavailable_metrics_and_no_ranked_rows(db):
    result=data(db)
    assert result['ranked']==[] and result['unavailable']==[]
    assert {c['channel'] for c in result['cards']} == {'blog','linkedin','instagram','x','tiktok'}
    assert all(c['reach'] is c['action'] is c['engagement'] is None for c in result['cards'])
    assert next(c for c in result['cards'] if c['channel']=='x')['copy']=="X isn't connected for performance yet."


def test_real_zero_is_ranked_and_missing_values_stay_unavailable(db):
    pub=publication(db,'zero');observation(db,pub,{'impressions':0,'clicks':0})
    result=data(db)
    assert result['ranked'][0]['rank_score']==0
    assert result['ranked'][0]['engagement'] is None
    assert result['ranked'][0]['action']==0


def test_selection_scores_never_become_performance_counts(db):
    pub=publication(db,'six-c');observation(db,pub,{'selection_score':0.99,'signal':1})
    result=data(db)
    assert result['ranked']==[] and len(result['unavailable'])==1


def test_observations_from_another_range_cannot_leak_into_selected_range(db):
    pub=publication(db,'ranges');observation(db,pub,{'impressions':500,'clicks':20},days=90)
    assert data(db,7)['ranked']==[]
    assert data(db,30)['ranked']==[]
    assert data(db,90)['ranked'][0]['action']==20


def test_publications_outside_range_and_today_are_excluded(db):
    publication(db,'old',days_old=15);publication(db,'today',days_old=0)
    assert data(db,7)['published_count']==0
    assert data(db,30)['published_count']==1


def test_action_zero_wins_over_reach_and_fallback_uses_reach(db):
    zero=publication(db,'zero');observation(db,zero,{'impressions':1000,'clicks':0})
    reach=publication(db,'reach');observation(db,reach,{'impressions':4})
    assert [r['id'] for r in data(db)['ranked']]==['reach','zero']


def test_linkedin_company_and_personal_are_one_card_with_separate_rows(db):
    for name,channel in [('company','linkedin_company'),('personal','linkedin_personal')]:
        pub=publication(db,name,channel=channel);observation(db,pub,{'impressions':10,'engagement':2,'clicks':0})
    result=data(db);card=next(c for c in result['cards'] if c['channel']=='linkedin')
    assert card['reach']==20 and card['engagement']==4 and card['action']==0
    assert len(result['ranked'])==2


def test_unknown_member_does_not_make_linkedin_total_look_complete(db):
    pub=publication(db,'known');observation(db,pub,{'impressions':10,'clicks':0})
    publication(db,'unknown',channel='linkedin_personal')
    card=next(c for c in data(db)['cards'] if c['channel']=='linkedin')
    assert card['reach'] is None and card['action'] is None


def test_failed_latest_observation_retains_previous_same_range_metrics(db):
    pub=publication(db,'retained')
    observation(db,pub,{'impressions':10},observed=NOW-timedelta(hours=1))
    observation(db,pub,{},available='unavailable')
    result=data(db)
    assert result['ranked'][0]['reach']==10
    card=next(c for c in result['cards'] if c['channel']=='linkedin')
    assert "Latest social metrics couldn't be loaded." in card['copy']
    assert 'never' not in card['copy']


@pytest.mark.parametrize('count',[1,4,7,10,12])
def test_highlights_do_not_repeat_rows_and_keep_bottom_lowest_first(db,count):
    for index in range(count):
        pub=publication(db,f'p{index:02}');observation(db,pub,{'clicks':index})
    result=data(db)
    assert len(result['top'])==min(count,5)
    assert len(result['bottom'])==min(max(count-5,0),5)
    assert not ({r['id'] for r in result['top']} & {r['id'] for r in result['bottom']})
    if result['bottom']:assert result['bottom'][0]['rank_score']==0


def test_denver_complete_calendar_days_handle_dst():
    start,end=review.review_window(7,datetime(2026,11,8,12,tzinfo=timezone.utc))
    assert start.date().isoformat()=='2026-11-01' and end.date().isoformat()=='2026-11-08'
    assert end.astimezone(timezone.utc)-start.astimezone(timezone.utc)==timedelta(hours=169)
    with pytest.raises(ValueError):review.review_window(8,NOW)


def test_bottom_highlight_ties_keep_most_recent_then_title(db):
    for index in range(5):
        pub=publication(db,f'winner{index}')
        observation(db,pub,{'clicks':100+index})
    for key,days in [('beta',2),('alpha',2),('old',3)]:
        pub=publication(db,key,days_old=days)
        observation(db,pub,{'clicks':1})
    assert [row['id'] for row in data(db)['bottom']]==['alpha','beta','old']


def test_bottom_highlight_ties_select_first_five_by_title_not_tail_of_descending_list(db):
    for index in range(5):
        pub=publication(db,f'winner{index}');observation(db,pub,{'clicks':100+index})
    for index in range(7):
        pub=publication(db,f'low{index}');observation(db,pub,{'clicks':1})
    assert [row['id'] for row in data(db)['bottom']]==[f'low{index}' for index in range(5)]


def test_ingestion_preserves_actual_counts_and_calibration_score(db):
    pub=publication(db,'ingest');start,end=review.review_window(30,NOW)
    row=record_performance_observation(db,publication_id=pub.id,platform=pub.channel,
        format_name='text',objective='test',window_started_at=start,window_ended_at=end,
        metrics={'start':0.8,'impressions':0,'engagement':3,'clicks':None},sample_confidence='high',actor='test')
    assert row.metrics_json=={'start':0.8,'selection_score':0.8,'impressions':0.0,'engagement':3.0}


@pytest.mark.parametrize('value',[-1,float('nan'),float('inf')])
def test_invalid_performance_counts_are_rejected(db,value):
    pub=publication(db,'invalid');start,end=review.review_window(30,NOW)
    with pytest.raises(ValueError):
        record_performance_observation(db,publication_id=pub.id,platform=pub.channel,format_name='text',objective='test',
            window_started_at=start,window_ended_at=end,metrics={'clicks':value},sample_confidence='high',actor='test')


def test_ga4_uses_explicit_range_and_requests_duration_without_fabricating_conversion_zero():
    settings=SimpleNamespace(google_service_account_json='{}',website_ops_ga4_property_id='123',
        website_ops_lookback_days=28,website_ops_ga4_primary_lead_event='generate_lead')
    calls=[]
    def post(url,**kwargs):
        calls.append(kwargs['json'])
        values=['12','4','72']
        rows=[{'dimensionValues':[{'value':'/blog/post'}],'metricValues':[{'value':x} for x in values]}] if len(calls)==1 else []
        return SimpleNamespace(ok=True,json=lambda:{'rows':rows,'metadata':{'timeZone':'America/Denver'}})
    start,end=review.review_window(7,NOW)
    with mock.patch.object(ga4,'_google_access_token',return_value='test'),mock.patch.object(ga4.requests,'post',side_effect=post):
        metrics,notes=ga4.fetch_ga4_snapshot(settings,['https://example.com/blog/post'],start_date=start.date(),
            end_date=(end-timedelta(days=1)).date(),include_duration=True)
    assert notes==[]
    assert {'name':'averageSessionDuration'} in calls[0]['metrics']
    assert calls[0]['dateRanges']==calls[1]['dateRanges']==[{'startDate':'2026-11-29','endDate':'2026-12-05'}]
    row=next(iter(metrics.values()))
    assert row['average_session_duration']==72 and row['sessions']==12
    assert row['lead_conversions'] is None


def test_ga4_does_not_relabel_a_different_property_timezone_as_denver():
    settings=SimpleNamespace(google_service_account_json='{}',website_ops_ga4_property_id='123')
    response=SimpleNamespace(ok=True,json=lambda:{'rows':[],'metadata':{'timeZone':'America/Los_Angeles'}})
    with mock.patch.object(ga4,'_google_access_token',return_value='test'),mock.patch.object(ga4.requests,'post',return_value=response):
        metrics,notes=ga4.fetch_ga4_snapshot(settings,['https://example.com/blog/post'],include_duration=True)
    assert not metrics and 'timezone' in notes[0]


def test_blog_cards_use_weighted_duration_and_only_in_range_publications_rank(db,monkeypatch):
    pages=[{'url':'https://example.com/blog/new','title':'New','published_at':NOW-timedelta(days=2)},
           {'url':'https://example.com/blog/old','title':'Old','published_at':NOW-timedelta(days=40)}]
    monkeypatch.setattr(review,'known_blog_pages',lambda settings:pages)
    with mock.patch.object(ga4,'fetch_ga4_snapshot',return_value=({p['url']:{'sessions':10,'average_session_duration':72,'lead_conversions':0,'trust_status':'trusted'} for p in pages},[])):
        result=data(db)
    card=next(c for c in result['cards'] if c['channel']=='blog')
    assert card['reach']==20 and card['engagement']==72 and card['action']==0
    assert [r['title'] for r in result['ranked']]==['New']
    assert review._metric(72,duration=True)=='1m 12s'


def test_render_links_change_range_and_escape_untrusted_titles(db,monkeypatch):
    pub=publication(db,'escaped')
    pub.public_url='https://example.com/<script>alert(1)</script>'
    db.commit()
    observation(db,pub,{'clicks':0},days=7)
    snapshot=data(db,7)
    monkeypatch.setattr(review,'content_performance_data',lambda *a,**k:snapshot)
    page=review.render_content_performance(db,SimpleNamespace(),user={'permissions':{'content.view'}},days=7)
    assert 'href="/admin/content?days=7" aria-current="page"' in page
    assert 'href="/admin/content?days=30"' in page and 'href="/admin/content?days=90"' in page
    assert 'Review and publish' not in page
    assert '<script>alert(1)</script>' not in page
    assert '&lt;script&gt;alert(1)&lt;/script&gt;' in page


def test_blog_provider_failure_keeps_social_metrics_and_truthful_blog_state(db,monkeypatch):
    pub=publication(db,'social');observation(db,pub,{'clicks':0,'impressions':4})
    monkeypatch.setattr(review,'known_blog_pages',lambda settings:[{
        'url':'https://example.com/blog','title':'Blog','published_at':NOW-timedelta(days=2)}])
    with mock.patch.object(ga4,'fetch_ga4_snapshot',side_effect=RuntimeError('provider unavailable')):
        result=data(db)
    assert next(c for c in result['cards'] if c['channel']=='blog')['reach'] is None
    assert next(c for c in result['cards'] if c['channel']=='linkedin')['action']==0
    assert next(c for c in result['cards'] if c['channel']=='blog')['copy']=="Blog traffic isn't available. Connect GA4 in Website Ops."
