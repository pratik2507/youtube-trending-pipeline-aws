-- Example questions on the Gold layer. Database: youtube_trending

-- 1. How long does a video stay on the trending list in each country?
SELECT region, videos, median_days_trending, avg_days_trending, median_days_to_trend
FROM region_summary
ORDER BY avg_days_trending DESC;

-- 2. Top three categories in India, month by month.
SELECT trending_month, category, slot_share_pct, median_views
FROM (
    SELECT *, rank() OVER (PARTITION BY trending_month ORDER BY trending_slots DESC) AS r
    FROM category_by_month WHERE region = 'IN'
)
WHERE r <= 3
ORDER BY trending_month, r;

-- 3. Videos that trended in all four countries.
SELECT video_id, max_by(title, peak_views) AS title, max(peak_views) AS peak_views
FROM video_lifetime
GROUP BY video_id
HAVING count(DISTINCT region) = 4
ORDER BY peak_views DESC
LIMIT 20;
