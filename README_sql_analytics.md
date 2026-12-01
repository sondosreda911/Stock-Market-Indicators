# Golden Cross Detection (SQL Analytics)

## الهدف
اكتشاف إشارات Golden Cross لـ 50 سهم باستخدام MA20 و MA50
من الجدول STOCK_MARKET_DB.DBT_DEV.FCT_STOCK_INDICATORS.

## منطق الإشارة
Golden Cross بيحصل لما:
- امبارح: MA20 <= MA50
- النهاردة: MA20 > MA50

بنستخدم LAG() مع PARTITION BY TICKER ORDER BY TRADE_DATE
علشان المقارنة تتم لكل سهم لوحده.

## الملفات
- golden_cross.sql: View الإشارات
- signal_report.sql: جدول SIGNAL_REPORT مع MERGE لمنع التكرار
- analytics.sql: استعلامات التحليل
- signal_report.csv: الـ Signal Report كامل (312 إشارة)

## منع التكرار
الـ MERGE على (TICKER, SIGNAL_DATE, SIGNAL_TYPE) بيمنع التكرار.
اختبار GROUP BY HAVING COUNT(*) > 1 رجّع 0 صفوف.

## النتايج
- إجمالي الإشارات: 312
- الفترة: 2024-11-14 إلى 2026-11-13
