-- Demo seed data. Idempotent: safe to run on every `make up`.
-- Release 1 (OS 18.2.0) contains a planted culprit commit that matches the
-- demo fault (`pulsectl fault add --os 18.2 --model Phone16-Pro
-- --metric battery_drain_pct_hr --mult 1.25`) plus several decoy commits.

INSERT INTO releases (id, name, dimension, version, baseline_version, status, rollout_started_at)
VALUES
    (1, 'OS 18.2.0',  'os_version',  '18.2.0', '18.1.0', 'rolling_out', now() - interval '2 days'),
    (2, 'App 4.13.0', 'app_version', '4.13.0', '4.12.1', 'rolling_out', now() - interval '1 day')
ON CONFLICT (id) DO NOTHING;
SELECT setval('releases_id_seq', GREATEST((SELECT max(id) FROM releases), 1));

INSERT INTO commits (sha, release_id, author, title, body, files_changed, components, committed_at)
VALUES
    -- Planted culprit for the battery-drain demo.
    ('a3f9c2e17b4d8e6f0a1b2c3d4e5f60718293a4b5', 1, 'j.ortega',
     'BackgroundSync: poll location every 15s on Pro thermal profile',
     'Tighten the location polling interval from 120s to 15s for devices using the Pro thermal profile '
     '(Phone16-Pro) so geofence triggers fire faster. Polling now holds a partial wakelock while the GPS fix resolves.',
     ARRAY['platform/location/FusedPoller.kt', 'platform/sync/BackgroundSyncScheduler.kt', 'platform/power/ThermalProfiles.kt'],
     ARRAY['location', 'background-sync', 'power'], now() - interval '3 days'),

    -- Decoys.
    ('b81d4e0f2a9c37b5d6e1f0a2b3c4d5e6f7081920', 1, 'm.chen',
     'Camera: refactor HDR merge pipeline onto the ISP',
     'Moves HDR frame merging from the CPU to the image signal processor. Reduces capture latency by ~40ms.',
     ARRAY['camera/hdr/MergePipeline.cpp', 'camera/isp/IspBridge.cpp'],
     ARRAY['camera'], now() - interval '4 days'),
    ('c92e5f1a3b0d48c6e7f2a1b3c4d5e6f708192a3b', 1, 'a.patel',
     'Scheduler: prefer efficiency cores for short-lived background tasks',
     'Biases the scheduler toward efficiency cores for tasks under 5ms. Expected to reduce power draw slightly.',
     ARRAY['kernel/sched/core_affinity.c'],
     ARRAY['kernel', 'scheduler'], now() - interval '5 days'),
    ('d03f6a2b4c1e59d7f8a3b2c4d5e6f708192a3b4c', 1, 's.kim',
     'Settings: raise dark-mode contrast on list separators',
     'Accessibility fix: separators now meet WCAG AA contrast in dark mode.',
     ARRAY['ui/settings/ListSeparator.swift'],
     ARRAY['ui', 'settings'], now() - interval '6 days'),
    ('e14a7b3c5d2f6ae8a9b4c3d5e6f708192a3b4c5d', 1, 'r.gomez',
     'Networking: add TLS session resumption cache',
     'Caches TLS session tickets for 10 minutes to speed up reconnects to frequently used hosts.',
     ARRAY['net/tls/SessionCache.c', 'net/tls/Handshake.c'],
     ARRAY['networking'], now() - interval '7 days'),

    -- App 4.13.0 changelog.
    ('f25b8c4d6e3a7bf9b0c5d4e6f708192a3b4c5d6e', 2, 'l.nguyen',
     'Startup: eagerly initialise analytics SDK on main thread',
     'Moves analytics SDK initialisation from a background queue into Application.onCreate so the first '
     'session event is never dropped.',
     ARRAY['app/startup/AppInitializer.kt', 'app/analytics/AnalyticsBootstrap.kt'],
     ARRAY['startup', 'analytics'], now() - interval '2 days'),
    ('a36c9d5e7f4b8ca0c1d6e5f708192a3b4c5d6e7f', 2, 'p.singh',
     'Feed: prefetch next page of images',
     'Prefetches the next 20 feed images on Wi-Fi to make scrolling smoother.',
     ARRAY['app/feed/ImagePrefetcher.kt'],
     ARRAY['feed', 'networking'], now() - interval '3 days'),
    ('b47dae6f8a5c9db1d2e7f6a8192a3b4c5d6e7f80', 2, 'k.osei',
     'Checkout: fix double-tap on Pay button',
     'Debounces the Pay button to prevent duplicate orders.',
     ARRAY['app/checkout/PayButton.kt'],
     ARRAY['checkout', 'ui'], now() - interval '4 days')
ON CONFLICT (sha) DO NOTHING;
