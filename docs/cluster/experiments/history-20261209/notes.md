# Ghi chú bằng chứng bổ sung

Các số dưới đây có trong báo cáo nhưng không nằm trong báo cáo sinh tự động.
Chép lại từ đầu ra lệnh lúc chạy.

**Chấm điểm cửa sổ mới nhất (W1)** — `kubectl get jobs`, cột thời gian chạy:

| Job | Thời gian |
|---|---|
| w1-burst-15m | 114s |
| w1-burst-1h | 115s |
| w1-burst-24h | 2m7s (127 s) |

**Lệch 693 lượt theme trước khi sửa (2026-12-08):** Silver 186.111.998, Gold 186.111.305.

**Slot 07:45 UTC ngày 2026-12-12 thiếu ở Gold:** 634 sự kiện, 570 bài;
Gold 7.814.501, Silver 7.815.135. Sau khi Gold chạy tiếp: 7.815.135 = 7.815.135.

**695 bài GKG phát lại bị loại** — log job GKG Silver khi dựng lại từ đầu (2026-12-09):

```
[gkg-silver] batch=0 received=1999998 new=1999765 runtime=274.2s
[gkg-silver] batch=1 received=1999996 new=1999891 runtime=310.3s
[gkg-silver] batch=2 received=1999998 new=1999707 runtime=333.9s
[gkg-silver] batch=3 received=1856267 new=1856201 runtime=329.5s
```

Nhận 7.856.259, mới 7.855.564, chênh 695.
