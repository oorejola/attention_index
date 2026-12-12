def test_config_loads_three_artists_and_three_sources(config):
    artist_ids = []
    for artist in config.artists:
        artist_ids.append(artist.artist_id)
    assert artist_ids == ['bad_bunny', 'charli_xcx', 'cameron_winter']

    source_ids = []
    for source in config.sources:
        source_ids.append(source.source_id)
    assert source_ids == ['reddit', 'spotify', 'youtube']
    assert config.publish_interval_seconds == 900


def test_every_formula_input_has_a_source(config):
    metric_sources = config.metric_sources()
    assert metric_sources['youtube_views'].source_id == 'youtube'
    assert metric_sources['reddit_posts'].source_id == 'reddit'
    assert metric_sources['spotify_followers'].source_id == 'spotify'


def test_youtube_search_budget_fits_the_daily_quota(config):
    youtube = config.source('youtube')
    searches_per_day = (
        len(config.artists)
        * (86400 // youtube.cadence_seconds)
        * youtube.options['max_pages']
    )
    assert searches_per_day <= youtube.quotas['search']
