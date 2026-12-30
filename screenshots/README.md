# Ảnh minh chứng — LAB 08 — Distributed Gossip & Quorum KV Store Simulator

Thư mục này đang **trống** (chưa có ảnh thực tế). Chụp trên máy của bạn rồi lưu đúng tên dưới đây.

| Tệp | Cách chụp | Phải thấy gì |
|---|---|---|
| `quorum-write.png` | Trong `lab8_gossip_quorum` chạy `python run_demo.py`; chụp phần kịch bản 1–2 | Thấy `SCENARIO 1: GIFFORD QUORUM WRITE NW=3` với S4/S5 stale, và `SCENARIO 2: PERIODIC PUSH-PULL ...` |
| `gossip-convergence.png` | Chụp phần cuối output `run_demo.py` | Các dòng `Cluster converged automatically: True`, `Cluster converged on tombstone: True` và `DEMO COMPLETE` |
| `tombstone.png` | Chụp kịch bản 4–5 trong cùng output | Tombstone version 2, `accepted=False` khi ghi lại version 1, `S4 still version=2 tombstone=True` |
| `tests.png` | Chạy `python test_quorum_gossip.py`; chụp cửa sổ terminal | Dòng `Ran 5 tests ... OK` |

## Cách chụp nhanh trên Windows

1. `Win + Shift + S` → chọn vùng → lưu vào thư mục này với tên đúng bảng trên.
2. Hoặc `Win + PrtSc` (chụp toàn màn hình, ảnh vào `Pictures\Screenshots`), rồi copy sang đây và đổi tên.
3. Sau khi có ảnh: mở `../README.md`, mục 11, thay ghi chú bằng `![mô tả](screenshots/<tên>.png)` v.v.

Không dùng ảnh từ Internet hoặc ảnh dựng lại từ kết quả không chạy.
